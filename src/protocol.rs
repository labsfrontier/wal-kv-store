use std::fmt::Write as _;

use crate::error::{Result, StoreError};
use crate::store::StoreStats;
use crate::wal::CompactionStats;

/// Parsed client command received over the line-based TCP protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Health check (`PING` -> `PONG`).
    Ping,
    /// Store or overwrite a key-value entry (`SET <key> <value>`).
    Set { key: Vec<u8>, value: Vec<u8> },
    /// Fetch a key's value (`GET <key>`).
    Get { key: Vec<u8> },
    /// Delete a key (`DEL <key>`).
    Del { key: Vec<u8> },
    /// Clear all entries (`CLEAR`).
    Clear,
    /// Run atomic WAL compaction (`COMPACT`).
    Compact,
    /// Return JSON engine statistics (`STATS`).
    Stats,
    /// Gracefully close the TCP session (`QUIT`).
    Quit,
}

impl Command {
    /// Parses one raw protocol line (with or without trailing `\r\n`).
    pub fn parse(raw_line: &str) -> Result<Self> {
        let stripped = raw_line.strip_suffix('\n').unwrap_or(raw_line);
        let line = stripped.strip_suffix('\r').unwrap_or(stripped);

        if line.trim().is_empty() {
            return Err(StoreError::Protocol("empty command".to_string()));
        }

        let (verb_raw, rest) = match line.split_once(' ') {
            Some((v, r)) => (v, Some(r)),
            None => (line, None),
        };

        let verb = verb_raw.to_ascii_uppercase();
        match verb.as_str() {
            "PING" => parse_no_args(rest, "PING", Self::Ping),
            "CLEAR" => parse_no_args(rest, "CLEAR", Self::Clear),
            "COMPACT" => parse_no_args(rest, "COMPACT", Self::Compact),
            "STATS" => parse_no_args(rest, "STATS", Self::Stats),
            "QUIT" => parse_no_args(rest, "QUIT", Self::Quit),
            "GET" => {
                let key = parse_single_key(rest, "GET")?;
                Ok(Self::Get { key })
            }
            "DEL" => {
                let key = parse_single_key(rest, "DEL")?;
                Ok(Self::Del { key })
            }
            "SET" => parse_set(rest),
            _ => Err(StoreError::Protocol(format!(
                "unknown command: {verb_raw}"
            ))),
        }
    }
}

/// Formats a `GET` response line for an optional binary value.
pub fn format_get_response(value: Option<&[u8]>) -> String {
    let Some(bytes) = value else {
        return "NOT_FOUND\n".to_string();
    };
    match std::str::from_utf8(bytes) {
        Ok(text) if !text.contains('\r') && !text.contains('\n') => {
            format!("VALUE {text}\n")
        }
        _ => {
            let hex = encode_hex(bytes);
            format!("VALUE_HEX {hex}\n")
        }
    }
}

/// Formats a `COMPACT` response line.
pub fn format_compact_response(stats: &CompactionStats) -> String {
    let before = stats.bytes_before;
    let after = stats.bytes_after;
    let entries = stats.entries_retained;
    let lsn = stats.last_lsn;
    format!("OK bytes_before={before} bytes_after={after} entries={entries} lsn={lsn}\n")
}

/// Formats a `STATS` response line carrying single-line JSON metrics.
pub fn format_stats_response(stats: &StoreStats) -> Result<String> {
    let json = serde_json::to_string(stats)
        .map_err(|e| StoreError::Protocol(format!("failed to serialize stats: {e}")))?;
    Ok(format!("OK {json}\n"))
}

/// Formats a protocol error response while sanitizing control newlines.
pub fn format_error_response(message: &str) -> String {
    let clean = message.replace(['\r', '\n'], " ");
    format!("ERR {clean}\n")
}

fn parse_no_args(rest: Option<&str>, verb: &str, cmd: Command) -> Result<Command> {
    if rest.is_some() {
        return Err(StoreError::Protocol(format!("usage: {verb}")));
    }
    Ok(cmd)
}

fn parse_single_key(rest: Option<&str>, verb: &str) -> Result<Vec<u8>> {
    let Some(arg) = rest else {
        return Err(StoreError::Protocol(format!("usage: {verb} <key>")));
    };
    if arg.is_empty() || arg.chars().any(char::is_whitespace) {
        return Err(StoreError::Protocol(format!("usage: {verb} <key>")));
    }
    Ok(arg.as_bytes().to_vec())
}

fn parse_set(rest: Option<&str>) -> Result<Command> {
    let Some(args) = rest else {
        return Err(StoreError::Protocol("usage: SET <key> <value>".to_string()));
    };
    let Some((key, value)) = args.split_once(' ') else {
        return Err(StoreError::Protocol("usage: SET <key> <value>".to_string()));
    };
    if key.is_empty() || key.chars().any(char::is_whitespace) {
        return Err(StoreError::Protocol("usage: SET <key> <value>".to_string()));
    }
    Ok(Command::Set {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    })
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_valid_commands() -> Result<()> {
        assert_eq!(Command::parse("PING\r\n")?, Command::Ping);
        assert_eq!(Command::parse("ping")?, Command::Ping);
        assert_eq!(Command::parse("STATS\n")?, Command::Stats);
        assert_eq!(Command::parse("COMPACT")?, Command::Compact);
        assert_eq!(Command::parse("CLEAR")?, Command::Clear);
        assert_eq!(Command::parse("QUIT")?, Command::Quit);

        let get = Command::parse("GET user:1\n")?;
        assert_eq!(
            get,
            Command::Get {
                key: b"user:1".to_vec(),
            }
        );

        let del = Command::parse("DEL user:1\r\n")?;
        assert_eq!(
            del,
            Command::Del {
                key: b"user:1".to_vec(),
            }
        );

        let set = Command::parse("SET greeting hello world!\n")?;
        assert_eq!(
            set,
            Command::Set {
                key: b"greeting".to_vec(),
                value: b"hello world!".to_vec(),
            }
        );

        let set_empty = Command::parse("SET empty_key \n")?;
        assert_eq!(
            set_empty,
            Command::Set {
                key: b"empty_key".to_vec(),
                value: Vec::new(),
            }
        );
        Ok(())
    }

    #[test]
    fn rejects_malformed_commands() {
        let invalid = [
            "",
            "   \r\n",
            "PING extra",
            "GET",
            "GET a b",
            "DEL",
            "SET onlykey",
            "SET  leading_space_key",
            "STATS now",
            "UNKNOWN foo",
        ];
        for line in invalid {
            let parsed = Command::parse(line);
            assert!(parsed.is_err(), "expected error for: {line:?}");
        }
    }
}
