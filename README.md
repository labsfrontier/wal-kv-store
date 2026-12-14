<p align="center">
  <img src="assets/emblem.jpg" alt="WAL-KV-STORE — by LIMITLESS (Barbu Mario-Mihael)" width="100%" />
</p>

# wal-kv-store

**Author:** LIMITLESS (Barbu Mario-Mihael)

A production-grade, concurrent in-memory Key-Value storage engine in Rust backed by a disk-persistent **Write-Ahead Log (WAL)** for fast crash recovery, **IEEE CRC32** frame integrity verification, **atomic WAL compaction**, and an **async TCP protocol server** built on `tokio`.

## Highlights

- **Lock-Stratified Concurrency**: Fast, non-blocking concurrent reads via `Arc<RwLock<HashMap<Vec<u8>, Vec<u8>>>>` paired with strictly ordered durable writes serialized through a `tokio::sync::Mutex<WalWriter>` so on-disk WAL order and in-memory index updates remain linearizable.
- **Explicit Binary WAL Framing**: Custom versioned frame format (`"WKV1"`) with `Put`/`Delete`/`Clear` opcodes, monotonic `u64` Log Sequence Numbers (LSN), length-prefixed binary keys/values, and trailing IEEE CRC32 checksums (`crc32fast`).
- **Crash Recovery**: Replays the WAL on startup to rebuild exact in-memory state and highest LSN; gracefully recovers from torn/partial tail writes by truncating to the last valid record boundary while flagging mid-log CRC32 bit flips, invalid magic bytes, corrupt headers, and non-monotonic LSNs.
- **Crash-Safe Atomic Compaction**: Snapshots live entries without blocking readers, writes to `wal.log.compact.tmp`, calls `flush` + `sync_all`, atomically replaces `wal.log` via POSIX `rename`, fsyncs the parent directory, and reopens the active file descriptor. Orphaned `.compact.tmp` files left by a mid-compaction crash are cleaned automatically on startup.
- **Configurable Durability**: Choose between `SyncPolicy::AlwaysFsync` (fsync every mutation for strict durability) and `SyncPolicy::OsBuffered` (page-cache flush for high throughput).
- **Async TCP Server & CLI**: Bounded-concurrency `tokio::net::TcpListener` (`Semaphore` backpressure + bounded line reader preventing OOM attacks) plus a single-binary `clap` CLI (`serve`, `put`, `get`, `del`, `clear`, `compact`, `stats`, `demo`).
- **Memory & Panic Safety**: `#![forbid(unsafe_code)]`, `[lints.clippy]` denying `unwrap_used`, `expect_used`, `panic`, `todo`, and `unimplemented` across both production code and tests.

---

## Architecture

```text
                       +-----------------------------------------+
                       |    Clients (TCP Protocol / CLI / API)   |
                       +-------------------+---------------------+
                                           |
                    +----------------------+----------------------+
                    |                                             |
         GET / keys / len                             SET / DEL / CLEAR / COMPACT
         (Shared Read Path)                              (Ordered Write Path)
                    |                                             |
                    v                                             v
   +-----------------------------------+       +------------------------------------+
   |   Arc<std::sync::RwLock<HashMap>> |       |   tokio::sync::Mutex<WalWriter>    |
   |   - Unblocked concurrent reads    |<------|   1. Assign monotonic LSN (u64)    |
   |   - Never held across .await      | apply |   2. Encode "WKV1" frame + CRC32   |
   |   - Brief exclusive write after   | after |   3. Write + flush (+ sync_data)   |
   |     WAL durability succeeds       | WAL   |   4. Release after index update    |
   +-----------------------------------+       +-----------------+------------------+
                                                                 |
                                       +-------------------------+-------------------------+
                                       |                                                   |
                                       v                                                   v
                         +---------------------------+                     +-------------------------------+
                         |   Active WAL (`wal.log`)  |   atomic rename +   |  Compaction (`*.compact.tmp`) |
                         |   Append-only binary log  |<--------------------|  1. Snapshot live keys (read) |
                         |   Replayed on startup     |   parent dir fsync  |  2. Write live records + fsync|
                         +---------------------------+                     +-------------------------------+
```

---

## Binary WAL Record Layout

Every committed mutation (`Put`, `Delete`, `Clear`) is serialized as a self-contained, little-endian binary frame with a fixed 21-byte header and a trailing 4-byte IEEE CRC32 checksum (25 bytes framing overhead per record):

```text
Byte Offset:
 0        4    5        13        17        21          21+K           21+K+V      25+K+V
+--------+----+--------+---------+---------+-----------+--------------+-----------+
| Magic  |Type|  LSN   | Key Len | Val Len | Key Bytes | Value Bytes  |   CRC32   |
| "WKV1" | u8 | u64 LE | u32 LE  | u32 LE  |  [u8; K]  |   [u8; V]    |  u32 LE   |
|  4 B   | 1B |  8 B   |   4 B   |   4 B   |    K B    |     V B      |    4 B    |
+--------+----+--------+---------+---------+-----------+--------------+-----------+
|<------------------------ Covered by IEEE CRC32 Checksum ----------------------->|

Record Type Tags:
  1 = Put    (key_len > 0, value_len >= 0; empty values allowed)
  2 = Delete (key_len > 0, value_len == 0)
  3 = Clear  (key_len == 0, value_len == 0)
```

---

## Crash Recovery & Compaction Flow

1. **Startup Cleanup**: If an orphaned `wal.log.compact.tmp` exists from a crash during a prior compaction, it is safely deleted; the active `wal.log` remains intact and authoritative.
2. **Sequential Replay**: `WalWriter::open_and_recover` scans `wal.log` from byte offset `0`:
   - **Valid Frame**: Verifies `"WKV1"` magic, record tag, header length bounds, trailing IEEE CRC32, and strict LSN monotonicity (`record.lsn > last_lsn`), then applies `Put`/`Delete`/`Clear` to rebuild the in-memory `HashMap`.
   - **Torn / Partial Tail Write**: If EOF is reached mid-magic (`"W"`, `"WK"`, `"WKV"`), mid-header, mid-payload, or mid-checksum, recovery logs a structured `WARN`, truncates `wal.log` to the last valid record offset (`set_len` + `sync_all`), records `truncated_tail_bytes` in `RecoveryReport`, and continues cleanly.
   - **Data Corruption**: Any complete frame with a CRC32 mismatch (such as a mid-log bit flip), invalid magic bytes, unknown record type, corrupted length header, or regressed LSN immediately fails startup with a typed `StoreError` (`ChecksumMismatch`, `InvalidMagic`, `InvalidRecordType`, `CorruptHeader`, `NonMonotonicLsn`) rather than silently dropping committed data.
3. **Atomic Compaction**:
   - Acquires the WAL mutex (preventing concurrent mutations while keeping readers unblocked).
   - Snapshots and deterministically sorts live entries under a brief read lock.
   - Writes live `Put` records (or a single `Clear` checkpoint if empty) with monotonically advancing LSNs to `wal.log.compact.tmp`, calls `flush()` + `sync_all()`.
   - Atomically replaces `wal.log` with `rename`, calls `sync_all()` on the parent directory, and reopens the new inode positioned at EOF for subsequent appends.

---

## Quickstart

### Build & Test

```bash
cargo build --release
RUSTFLAGS="-D warnings" cargo test --all-targets
cargo test --doc
```

### Run the 5-Stage Live Demo

Runs concurrent multi-task writers/readers, simulated crash replay, torn-tail injection & recovery, atomic WAL compaction, and a live async TCP protocol roundtrip in an auto-cleaned temporary directory:

```bash
cargo run -- demo
```

Real captured output:

```text
=== wal-kv-store live demo ===
data_dir: /tmp/.tmpSkduG3

[1/5] Concurrent Workload (4 writers + 4 readers)
      puts=100 gets=200 live_keys=20 last_lsn=100 wal_bytes=6460 elapsed=3.62ms
[2/5] Simulated Crash & Full WAL Replay
      replayed_records=100 live_keys=20 last_lsn=100 sample(worker:0:slot:4)=revision-24-from-worker-0
2026-12-13T17:13:38.664149Z  WARN detected torn WAL tail write; truncating to last valid record boundary offset=6460 truncated_tail_bytes=32 path=/tmp/.tmpSkduG3/wal.log
[3/5] Torn Tail Write Recovery (injected 32 partial bytes)
      truncated_tail_bytes=32 live_keys=20 uncommitted_absent=true
[4/5] Atomic WAL Compaction & Post-Compaction Recovery
      bytes: 6460 -> 1300 (79.9% smaller) entries=20 post_replay_lsn=120
[5/5] Live Async TCP Protocol Roundtrip (127.0.0.1:37829)
      > PING
      < PONG
      > SET service:status healthy
      < OK lsn=121
      > GET service:status
      < VALUE healthy
      > DEL service:status
      < DELETED
      > GET service:status
      < NOT_FOUND
      > COMPACT
      < OK bytes_before=1385 bytes_after=1300 entries=20 lsn=142
      > STATS
      < OK {"live_keys":20,"last_lsn":142,"wal_size_bytes":1300,"total_puts":1,"total_deletes":1,"total_clears":0,"total_gets":2,"compactions":1,"truncated_tail_bytes_on_open":0,"sync_policy":"always_fsync"}
```

### Local CLI Operations & Async TCP Server

Captured local CLI session and live TCP session sharing the same WAL data directory:

```bash
$ wal-kv-store put --data-dir ./wal-data session:42 active
OK key=session:42 lsn=1
$ wal-kv-store put --data-dir ./wal-data session:42 renewed
OK key=session:42 lsn=2
$ wal-kv-store put --data-dir ./wal-data region eu-central-1
OK key=region lsn=3
$ wal-kv-store get --data-dir ./wal-data session:42
renewed
$ wal-kv-store del --data-dir ./wal-data region
DELETED key=region
$ wal-kv-store compact --data-dir ./wal-data
COMPACTED bytes_before=157 bytes_after=42 entries=1 lsn=5
$ wal-kv-store stats --data-dir ./wal-data
{
  "live_keys": 1,
  "last_lsn": 5,
  "wal_size_bytes": 42,
  "total_puts": 0,
  "total_deletes": 0,
  "total_clears": 0,
  "total_gets": 0,
  "compactions": 0,
  "truncated_tail_bytes_on_open": 0,
  "sync_policy": "always_fsync"
}

# Start the async TCP server against the same directory:
$ wal-kv-store serve --data-dir ./wal-data --bind 127.0.0.1:7379
```

Captured TCP client interaction (`nc 127.0.0.1 7379`):

```text
> PING
< PONG
> GET session:42
< VALUE renewed
> SET cluster:leader node-1
< OK lsn=6
> GET cluster:leader
< VALUE node-1
> STATS
< OK {"live_keys":2,"last_lsn":6,"wal_size_bytes":87,"total_puts":1,"total_deletes":0,"total_clears":0,"total_gets":2,"compactions":0,"truncated_tail_bytes_on_open":0,"sync_policy":"always_fsync"}
> DEL session:42
< DELETED
> COMPACT
< OK bytes_before=122 bytes_after=45 entries=1 lsn=8
> QUIT
< BYE
```

---

## TCP Protocol Reference

Line-delimited UTF-8 commands terminated by `\n` or `\r\n` (command verbs are case-insensitive):

| Command | Description | Response |
| --- | --- | --- |
| `PING` | Health check | `PONG` |
| `SET <key> <value>` | Durably store/overwrite key (values may contain spaces or be empty) | `OK lsn=<n>` |
| `GET <key>` | Fetch value for key | `VALUE <text>`, `VALUE_HEX <hex>`, or `NOT_FOUND` |
| `DEL <key>` | Durably delete key | `DELETED` or `NOT_FOUND` |
| `CLEAR` | Durably clear all keys | `OK lsn=<n>` |
| `COMPACT` | Run atomic WAL compaction | `OK bytes_before=<b> bytes_after=<a> entries=<e> lsn=<l>` |
| `STATS` | Retrieve live engine metrics as JSON | `OK <json>` |
| `QUIT` | Close the TCP connection cleanly | `BYE` |
| *(invalid / limit error)* | Syntax, validation, or line-length error | `ERR <message>` |

---

## Embedding as a Rust Library

```rust
use std::sync::Arc;
use wal_kv_store::{KvStore, Result, StoreConfig, SyncPolicy};

async fn example() -> Result<()> {
    let config = StoreConfig::new("./wal-data")
        .with_sync_policy(SyncPolicy::AlwaysFsync)
        .with_max_key_bytes(64 * 1024)
        .with_max_value_bytes(4 * 1024 * 1024);

    let store = Arc::new(KvStore::open_with_config(config).await?);

    let lsn = store.put(b"account:1001", b"balance=4200").await?;
    let val = store.get(b"account:1001")?;
    assert_eq!(lsn, 1);
    assert_eq!(val.as_deref(), Some(b"balance=4200".as_slice()));

    let compaction = store.compact().await?;
    println!("compacted to {} bytes", compaction.bytes_after);
    Ok(())
}
```

---

## Repository Layout

```text
wal-kv-store/
├── .github/workflows/ci.yml   # rustfmt --check, clippy -D warnings, cargo test & doc tests
├── Cargo.toml                 # Strict clippy/rust lints (forbid unsafe, deny unwrap/expect/panic)
├── LICENSE                    # Proprietary Source-Available Security License (All Rights Reserved)
├── README.md
├── src/
│   ├── error.rs               # Typed StoreError enum (thiserror)
│   ├── lib.rs                 # Public API exports + doc test
│   ├── main.rs                # clap CLI + 5-stage live demo
│   ├── protocol.rs            # Line-based TCP command parser & safe response formatter
│   ├── record.rs              # Binary "WKV1" WAL encoder/decoder + IEEE CRC32 verification
│   ├── server.rs              # Async tokio TCP server with Semaphore & bounded line reader
│   ├── store.rs               # Concurrent Arc<RwLock<HashMap>> KV store + atomic metrics
│   └── wal.rs                 # Async WAL persistence, crash recovery, atomic compaction
└── tests/
    └── integration_tests.rs   # 20 integration tests (crash recovery, corruption, concurrency, TCP)
```

---

## Verification & Quality Gates

- **26 automated tests** (`5` unit + `20` integration + `1` doc test) covering CRUD/overwrites, full restart replay, torn-tail recovery at every cut offset (including partial magic prefixes), mid-log CRC32 bit-flip detection, invalid magic/record-type/header rejection, non-monotonic LSN rejection, atomic compaction + post-compaction recovery + empty-store compaction + orphaned temp file cleanup, 16-task concurrent readers & writers, empty values & key/value limits, `Clear` replay, metrics/LSN monotonicity, full TCP roundtrips, malformed/oversized TCP lines, 10 concurrent TCP clients, connection-limit backpressure, and binary-value hex framing.
- **Zero `unsafe`**, **zero `.unwrap()` / `.expect()` / `panic!()` / `todo!()` / `unimplemented!()`** across all `.rs` files.
- **CI Workflow**: GitHub Actions checks `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, and `cargo test --doc`.

## License

**Proprietary Source-Available License — Strict Security & Evaluation Only (All Rights Reserved).** Copyright (c) 2026 **LIMITLESS (Barbu Mario-Mihael)**. Strictly for authorized technical/security evaluation; modification, redistribution, commercial use, or resale without prior explicit written consent of the author is prohibited. See [LICENSE](LICENSE).