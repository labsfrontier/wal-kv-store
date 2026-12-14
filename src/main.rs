#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

use clap::{Parser, Subcommand, ValueEnum};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;
use wal_kv_store::{KvServer, KvStore, Result, StoreConfig, StoreError, SyncPolicy, WalRecord};

#[derive(Debug, Parser)]
#[command(
    name = "wal-kv-store",
    version,
    about = "Concurrent in-memory KV store with CRC32 Write-Ahead Log and async TCP server"
)]
struct Cli {
    #[command(subcommand)]
    command: CliCommand,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliSyncPolicy {
    AlwaysFsync,
    OsBuffered,
}

impl From<CliSyncPolicy> for SyncPolicy {
    fn from(value: CliSyncPolicy) -> Self {
        match value {
            CliSyncPolicy::AlwaysFsync => Self::AlwaysFsync,
            CliSyncPolicy::OsBuffered => Self::OsBuffered,
        }
    }
}

#[derive(Debug, Subcommand)]
enum CliCommand {
    /// Start the async TCP protocol server.
    Serve {
        /// Directory storing the active WAL file.
        #[arg(long)]
        data_dir: PathBuf,
        /// TCP address to bind.
        #[arg(long, default_value = "127.0.0.1:7379")]
        bind: String,
        /// Durability policy for WAL writes.
        #[arg(long, value_enum, default_value_t = CliSyncPolicy::AlwaysFsync)]
        sync_policy: CliSyncPolicy,
    },
    /// Insert or overwrite a key-value pair directly in the WAL store.
    Put {
        /// Directory storing the active WAL file.
        #[arg(long)]
        data_dir: PathBuf,
        /// Key to write.
        key: String,
        /// Value to store.
        value: String,
        /// Durability policy for WAL writes.
        #[arg(long, value_enum, default_value_t = CliSyncPolicy::AlwaysFsync)]
        sync_policy: CliSyncPolicy,
    },
    /// Read a key from the WAL store.
    Get {
        /// Directory storing the active WAL file.
        #[arg(long)]
        data_dir: PathBuf,
        /// Key to read.
        key: String,
    },
    /// Delete a key from the WAL store.
    Del {
        /// Directory storing the active WAL file.
        #[arg(long)]
        data_dir: PathBuf,
        /// Key to delete.
        key: String,
        /// Durability policy for WAL writes.
        #[arg(long, value_enum, default_value_t = CliSyncPolicy::AlwaysFsync)]
        sync_policy: CliSyncPolicy,
    },
    /// Clear all entries from the WAL store.
    Clear {
        /// Directory storing the active WAL file.
        #[arg(long)]
        data_dir: PathBuf,
        /// Durability policy for WAL writes.
        #[arg(long, value_enum, default_value_t = CliSyncPolicy::AlwaysFsync)]
        sync_policy: CliSyncPolicy,
    },
    /// Atomically compact the WAL to retain only live entries.
    Compact {
        /// Directory storing the active WAL file.
        #[arg(long)]
        data_dir: PathBuf,
    },
    /// Print JSON store statistics and WAL size.
    Stats {
        /// Directory storing the active WAL file.
        #[arg(long)]
        data_dir: PathBuf,
    },
    /// Run a live end-to-end concurrency, crash recovery, compaction, and TCP server demo.
    Demo {
        /// Optional data directory (uses an auto-cleaned temp directory when omitted).
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let default_level = match &cli.command {
        CliCommand::Serve { .. } => "info",
        _ => "warn",
    };
    init_tracing(default_level);

    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn init_tracing(default_level: &str) {
    let filter = match EnvFilter::try_from_default_env() {
        Ok(env) => env,
        Err(_) => EnvFilter::new(default_level),
    };
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_target(false)
        .try_init();
}

async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        CliCommand::Serve {
            data_dir,
            bind,
            sync_policy,
        } => run_serve(data_dir, &bind, sync_policy.into()).await,
        CliCommand::Put {
            data_dir,
            key,
            value,
            sync_policy,
        } => {
            let policy: SyncPolicy = sync_policy.into();
            let cfg = StoreConfig::new(data_dir).with_sync_policy(policy);
            let store = KvStore::open_with_config(cfg).await?;
            let lsn = store.put(key.as_bytes(), value.as_bytes()).await?;
            println!("OK key={key} lsn={lsn}");
            Ok(())
        }
        CliCommand::Get { data_dir, key } => {
            let store = KvStore::open(data_dir).await?;
            match store.get(key.as_bytes())? {
                Some(bytes) => {
                    let display = String::from_utf8_lossy(&bytes);
                    println!("{display}");
                }
                None => println!("NOT_FOUND"),
            }
            Ok(())
        }
        CliCommand::Del {
            data_dir,
            key,
            sync_policy,
        } => {
            let policy: SyncPolicy = sync_policy.into();
            let cfg = StoreConfig::new(data_dir).with_sync_policy(policy);
            let store = KvStore::open_with_config(cfg).await?;
            let existed = store.delete(key.as_bytes()).await?;
            if existed {
                println!("DELETED key={key}");
            } else {
                println!("NOT_FOUND key={key}");
            }
            Ok(())
        }
        CliCommand::Clear {
            data_dir,
            sync_policy,
        } => {
            let policy: SyncPolicy = sync_policy.into();
            let cfg = StoreConfig::new(data_dir).with_sync_policy(policy);
            let store = KvStore::open_with_config(cfg).await?;
            let lsn = store.clear().await?;
            println!("CLEARED lsn={lsn}");
            Ok(())
        }
        CliCommand::Compact { data_dir } => {
            let store = KvStore::open(data_dir).await?;
            let stats = store.compact().await?;
            println!(
                "COMPACTED bytes_before={} bytes_after={} entries={} lsn={}",
                stats.bytes_before, stats.bytes_after, stats.entries_retained, stats.last_lsn
            );
            Ok(())
        }
        CliCommand::Stats { data_dir } => {
            let store = KvStore::open(data_dir).await?;
            let stats = store.stats().await?;
            let json = serde_json::to_string_pretty(&stats)
                .map_err(|e| StoreError::Protocol(format!("failed to render stats: {e}")))?;
            println!("{json}");
            Ok(())
        }
        CliCommand::Demo { data_dir } => run_demo(data_dir).await,
    }
}

async fn run_serve(data_dir: PathBuf, bind: &str, sync_policy: SyncPolicy) -> Result<()> {
    let cfg = StoreConfig::new(data_dir).with_sync_policy(sync_policy);
    let store = Arc::new(KvStore::open_with_config(cfg).await?);
    let report = store.recovery_report();
    eprintln!(
        "recovered records={} live_keys={} last_lsn={} truncated_tail_bytes={}",
        report.records_replayed,
        report.live_keys,
        report.last_lsn,
        report.truncated_tail_bytes
    );

    let server = KvServer::bind(bind, store).await?;
    let local = server.local_addr()?;
    eprintln!("listening on {local}");

    let (tx, rx) = watch::channel(false);
    let shutdown_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = tx.send(true);
        }
    });

    let serve_result = server.serve(rx).await;
    shutdown_task.abort();
    serve_result
}

async fn run_demo(custom_dir: Option<PathBuf>) -> Result<()> {
    let temp_guard = match custom_dir {
        Some(_) => None,
        None => Some(tempfile::tempdir()?),
    };
    let data_dir = match (&custom_dir, &temp_guard) {
        (Some(path), _) => path.clone(),
        (None, Some(tmp)) => tmp.path().to_path_buf(),
        (None, None) => {
            return Err(StoreError::InvalidConfig(
                "missing demo data directory".to_string(),
            ));
        }
    };

    println!("=== wal-kv-store live demo ===");
    println!("data_dir: {}", data_dir.display());
    println!();

    // Stage 1: Concurrent multi-task writers & readers.
    let stage1_start = Instant::now();
    let policy = SyncPolicy::OsBuffered;
    let cfg = StoreConfig::new(&data_dir).with_sync_policy(policy);
    let store = Arc::new(KvStore::open_with_config(cfg).await?);

    let mut handles = Vec::new();
    for worker in 0..4usize {
        let shared = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            for round in 0..25usize {
                let slot = round % 5;
                let key = format!("worker:{worker}:slot:{slot}");
                let val = format!("revision-{round}-from-worker-{worker}");
                shared.put(key.as_bytes(), val.as_bytes()).await?;
                let _ = shared.get(key.as_bytes())?;
            }
            Result::Ok(())
        }));
    }
    for reader_id in 0..4usize {
        let shared = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            for round in 0..25usize {
                let slot = round % 5;
                let key = format!("worker:{reader_id}:slot:{slot}");
                let _ = shared.get(key.as_bytes())?;
            }
            Result::Ok(())
        }));
    }

    for handle in handles {
        let joined = handle
            .await
            .map_err(|e| StoreError::Protocol(format!("demo worker failed: {e}")))?;
        joined?;
    }

    let stats_s1 = store.stats().await?;
    let elapsed_s1 = stage1_start.elapsed().as_secs_f64() * 1000.0;
    println!("[1/5] Concurrent Workload (4 writers + 4 readers)");
    println!(
        "      puts={} gets={} live_keys={} last_lsn={} wal_bytes={} elapsed={elapsed_s1:.2}ms",
        stats_s1.total_puts,
        stats_s1.total_gets,
        stats_s1.live_keys,
        stats_s1.last_lsn,
        stats_s1.wal_size_bytes
    );

    let wal_path = store.wal_path();
    drop(store);

    // Stage 2: Simulated abrupt process crash & full WAL replay.
    let recovered = KvStore::open(&data_dir).await?;
    let rep = recovered.recovery_report();
    let recovered_lsn = rep.last_lsn;
    let sample = match recovered.get(b"worker:0:slot:4")? {
        Some(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        None => String::new(),
    };
    println!("[2/5] Simulated Crash & Full WAL Replay");
    println!(
        "      replayed_records={} live_keys={} last_lsn={} sample(worker:0:slot:4)={sample}",
        rep.records_replayed, rep.live_keys, recovered_lsn
    );
    drop(recovered);

    // Stage 3: Torn tail write recovery (power loss mid-append).
    let partial_record = WalRecord::put(
        recovered_lsn + 1,
        b"uncommitted:tx".to_vec(),
        b"half-written-payload-bytes".to_vec(),
    );
    let encoded = partial_record.encode()?;
    let torn_len = encoded.len() / 2;
    let mut raw_wal = OpenOptions::new().append(true).open(wal_path).await?;
    raw_wal.write_all(&encoded[..torn_len]).await?;
    raw_wal.sync_all().await?;
    drop(raw_wal);

    let after_torn = KvStore::open(&data_dir).await?;
    let torn_rep = after_torn.recovery_report();
    let missing = after_torn.get(b"uncommitted:tx")?.is_none();
    println!("[3/5] Torn Tail Write Recovery (injected {torn_len} partial bytes)");
    println!(
        "      truncated_tail_bytes={} live_keys={} uncommitted_absent={missing}",
        torn_rep.truncated_tail_bytes, torn_rep.live_keys
    );

    // Stage 4: Atomic WAL Compaction & Post-Compaction Crash Recovery.
    let compact = after_torn.compact().await?;
    let saved_pct = if compact.bytes_before > 0 {
        let saved = compact.bytes_before.saturating_sub(compact.bytes_after);
        (saved as f64 / compact.bytes_before as f64) * 100.0
    } else {
        0.0
    };
    drop(after_torn);

    let post_compact = Arc::new(KvStore::open(&data_dir).await?);
    let pc_rep = post_compact.recovery_report();
    println!("[4/5] Atomic WAL Compaction & Post-Compaction Recovery");
    println!(
        "      bytes: {} -> {} ({saved_pct:.1}% smaller) entries={} post_replay_lsn={}",
        compact.bytes_before, compact.bytes_after, compact.entries_retained, pc_rep.last_lsn
    );

    // Stage 5: Live Async TCP Server Roundtrip.
    let store_ref = Arc::clone(&post_compact);
    let server = KvServer::bind("127.0.0.1:0", store_ref).await?;
    let addr = server.local_addr()?;
    let (tx, rx) = watch::channel(false);
    let srv_handle = tokio::spawn(async move { server.serve(rx).await });

    let stream = TcpStream::connect(addr).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    println!("[5/5] Live Async TCP Protocol Roundtrip ({addr})");
    let cmds = [
        "PING",
        "SET service:status healthy",
        "GET service:status",
        "DEL service:status",
        "GET service:status",
        "COMPACT",
        "STATS",
    ];
    for cmd in cmds {
        let wire = format!("{cmd}\n");
        write_half.write_all(wire.as_bytes()).await?;
        let mut resp = String::new();
        reader.read_line(&mut resp).await?;
        println!("      > {cmd}");
        println!("      < {}", resp.trim_end());
    }

    let _ = tx.send(true);
    let _ = srv_handle.await;
    Ok(())
}
