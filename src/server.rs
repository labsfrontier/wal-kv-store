use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{self, OwnedSemaphorePermit, Semaphore};
use tracing::{debug, info, warn};

use crate::error::Result;
use crate::protocol::{self, Command};
use crate::store::KvStore;

/// Default maximum inbound TCP command line size (5 MiB).
pub const DEFAULT_MAX_LINE_BYTES: usize = 5 * 1024 * 1024;

/// Default maximum number of concurrent client connections.
pub const DEFAULT_MAX_CONNECTIONS: usize = 256;

/// Configuration for [`KvServer`].
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub max_line_bytes: usize,
    pub max_connections: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            max_connections: DEFAULT_MAX_CONNECTIONS,
        }
    }
}

/// Async TCP server exposing [`KvStore`] over a line-delimited text protocol.
pub struct KvServer {
    listener: TcpListener,
    store: Arc<KvStore>,
    config: ServerConfig,
}

impl KvServer {
    /// Binds a TCP listener on `addr` using default server limits.
    pub async fn bind(addr: &str, store: Arc<KvStore>) -> Result<Self> {
        Self::bind_with_config(addr, store, ServerConfig::default()).await
    }

    /// Binds a TCP listener on `addr` using explicit [`ServerConfig`] limits.
    pub async fn bind_with_config(
        addr: &str,
        store: Arc<KvStore>,
        config: ServerConfig,
    ) -> Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        Ok(Self {
            listener,
            store,
            config,
        })
    }

    /// Returns the local socket address bound by this server (useful with port `0`).
    pub fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// Runs the accept loop until `shutdown` signals `true` or closes.
    pub async fn serve(self, mut shutdown: sync::watch::Receiver<bool>) -> Result<()> {
        let bound = self.listener.local_addr()?;
        info!(addr = %bound, "wal-kv-store TCP server listening");

        let permits = Arc::new(Semaphore::new(self.config.max_connections));
        let max_line_bytes = self.config.max_line_bytes;

        loop {
            if *shutdown.borrow() {
                break;
            }

            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                accepted = self.listener.accept() => {
                    let (mut stream, peer) = match accepted {
                        Ok(pair) => pair,
                        Err(err) => {
                            warn!(error = %err, "TCP accept error");
                            continue;
                        }
                    };

                    let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                        warn!(peer = %peer, "connection limit reached; rejecting");
                        let _ = stream.write_all(b"ERR server busy\n").await;
                        continue;
                    };

                    let store = Arc::clone(&self.store);
                    tokio::spawn(async move {
                        handle_connection(stream, peer, store, max_line_bytes, permit).await;
                    });
                }
            }
        }

        info!(addr = %bound, "wal-kv-store TCP server stopped");
        Ok(())
    }
}

enum ReadLine {
    Line(Vec<u8>),
    TooLong,
    Eof,
}

async fn handle_connection(
    stream: TcpStream,
    peer: SocketAddr,
    store: Arc<KvStore>,
    max_line_bytes: usize,
    _permit: OwnedSemaphorePermit,
) {
    debug!(peer = %peer, "client connected");
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    loop {
        match read_bounded_line(&mut reader, max_line_bytes).await {
            Ok(ReadLine::Eof) => break,
            Ok(ReadLine::TooLong) => {
                let msg = protocol::format_error_response("line exceeds maximum length");
                let _ = write_half.write_all(msg.as_bytes()).await;
                break;
            }
            Ok(ReadLine::Line(raw)) => {
                let text = match String::from_utf8(raw) {
                    Ok(s) => s,
                    Err(_) => {
                        let msg = protocol::format_error_response("invalid UTF-8 command");
                        if write_half.write_all(msg.as_bytes()).await.is_err() {
                            break;
                        }
                        continue;
                    }
                };

                let (response, close) = dispatch_command(&store, &text).await;
                let resp_bytes = response.as_bytes();
                if write_half.write_all(resp_bytes).await.is_err() {
                    break;
                }
                if close {
                    break;
                }
            }
            Err(err) => {
                debug!(peer = %peer, error = %err, "client read error");
                break;
            }
        }
    }

    debug!(peer = %peer, "client disconnected");
}

async fn dispatch_command(store: &KvStore, line: &str) -> (String, bool) {
    let command = match Command::parse(line) {
        Ok(cmd) => cmd,
        Err(err) => return (protocol::format_error_response(&err.to_string()), false),
    };

    match command {
        Command::Ping => ("PONG\n".to_string(), false),
        Command::Quit => ("BYE\n".to_string(), true),
        Command::Set { key, value } => match store.put(key, value).await {
            Ok(lsn) => (format!("OK lsn={lsn}\n"), false),
            Err(err) => (protocol::format_error_response(&err.to_string()), false),
        },
        Command::Get { key } => match store.get(&key) {
            Ok(val) => (protocol::format_get_response(val.as_deref()), false),
            Err(err) => (protocol::format_error_response(&err.to_string()), false),
        },
        Command::Del { key } => match store.delete(&key).await {
            Ok(true) => ("DELETED\n".to_string(), false),
            Ok(false) => ("NOT_FOUND\n".to_string(), false),
            Err(err) => (protocol::format_error_response(&err.to_string()), false),
        },
        Command::Clear => match store.clear().await {
            Ok(lsn) => (format!("OK lsn={lsn}\n"), false),
            Err(err) => (protocol::format_error_response(&err.to_string()), false),
        },
        Command::Compact => match store.compact().await {
            Ok(stats) => (protocol::format_compact_response(&stats), false),
            Err(err) => (protocol::format_error_response(&err.to_string()), false),
        },
        Command::Stats => match store.stats().await {
            Ok(stats) => match protocol::format_stats_response(&stats) {
                Ok(resp) => (resp, false),
                Err(err) => (protocol::format_error_response(&err.to_string()), false),
            },
            Err(err) => (protocol::format_error_response(&err.to_string()), false),
        },
    }
}

async fn read_bounded_line<R>(
    reader: &mut BufReader<R>,
    max_bytes: usize,
) -> std::io::Result<ReadLine>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut out = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if out.is_empty() {
                return Ok(ReadLine::Eof);
            }
            return Ok(ReadLine::Line(out));
        }

        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if out.len().saturating_add(take) > max_bytes {
                reader.consume(take);
                return Ok(ReadLine::TooLong);
            }
            out.extend_from_slice(&available[..take]);
            reader.consume(take);
            return Ok(ReadLine::Line(out));
        }

        let len = available.len();
        if out.len().saturating_add(len) > max_bytes {
            reader.consume(len);
            return Ok(ReadLine::TooLong);
        }
        out.extend_from_slice(available);
        reader.consume(len);
    }
}
