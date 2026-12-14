use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::fs::{self, OpenOptions};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::watch;
use wal_kv_store::{
    KvServer, KvStore, ServerConfig, StoreConfig, StoreError, StoreStats, SyncPolicy, WalRecord,
};

type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

struct RunningServer {
    addr: SocketAddr,
    shutdown: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<wal_kv_store::Result<()>>,
}

impl RunningServer {
    async fn start(store: Arc<KvStore>, config: ServerConfig) -> std::io::Result<Self> {
        let server = KvServer::bind_with_config("127.0.0.1:0", store, config)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let addr = server
            .local_addr()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let (shutdown, rx) = watch::channel(false);
        let handle = tokio::spawn(async move { server.serve(rx).await });
        Ok(Self {
            addr,
            shutdown,
            handle,
        })
    }

    async fn stop(self) -> TestResult {
        let _ = self.shutdown.send(true);
        let timeout = Duration::from_secs(3);
        let join_res = tokio::time::timeout(timeout, self.handle).await?;
        join_res??;
        Ok(())
    }
}

async fn send_cmd(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    cmd: &str,
) -> std::io::Result<String> {
    let wire = format!("{cmd}\n");
    writer.write_all(wire.as_bytes()).await?;
    let mut line = String::new();
    let timeout = Duration::from_secs(3);
    let read_fut = reader.read_line(&mut line);
    tokio::time::timeout(timeout, read_fut)
        .await
        .map_err(|_| std::io::Error::other("timed out reading server reply"))??;
    Ok(line)
}

#[tokio::test]
async fn put_get_overwrite_and_delete() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = KvStore::open(dir.path()).await?;

    assert!(store.is_empty()?);
    assert_eq!(store.get(b"missing")?, None);

    let lsn1 = store.put(b"user:1", b"alice").await?;
    let lsn2 = store.put(b"user:2", b"bob").await?;
    let lsn3 = store.put(b"user:1", b"alice-v2").await?;

    assert_eq!(lsn1, 1);
    assert_eq!(lsn2, 2);
    assert_eq!(lsn3, 3);
    assert_eq!(store.len()?, 2);
    let v1 = store.get(b"user:1")?;
    let v2 = store.get(b"user:2")?;
    assert_eq!(v1.as_deref(), Some(b"alice-v2".as_slice()));
    assert_eq!(v2.as_deref(), Some(b"bob".as_slice()));

    let keys = store.keys()?;
    assert_eq!(keys, vec![b"user:1".to_vec(), b"user:2".to_vec()]);

    let deleted_existing = store.delete(b"user:1").await?;
    let deleted_missing = store.delete(b"user:1").await?;
    assert!(deleted_existing);
    assert!(!deleted_missing);
    assert_eq!(store.get(b"user:1")?, None);
    assert_eq!(store.len()?, 1);
    Ok(())
}

#[tokio::test]
async fn restart_crash_recovery_rebuilds_exact_state() -> TestResult {
    let dir = tempfile::tempdir()?;
    {
        let store = KvStore::open(dir.path()).await?;
        store.put(b"k1", b"v1").await?;
        store.put(b"k2", b"v2").await?;
        store.put(b"k1", b"v1-updated").await?;
        store.put(b"k3", b"v3").await?;
        store.delete(b"k2").await?;
    }

    let recovered = KvStore::open(dir.path()).await?;
    let report = recovered.recovery_report();
    assert_eq!(report.records_replayed, 5);
    assert_eq!(report.live_keys, 2);
    assert_eq!(report.last_lsn, 5);
    assert_eq!(report.truncated_tail_bytes, 0);

    let v1 = recovered.get(b"k1")?;
    let v3 = recovered.get(b"k3")?;
    assert_eq!(v1.as_deref(), Some(b"v1-updated".as_slice()));
    assert_eq!(recovered.get(b"k2")?, None);
    assert_eq!(v3.as_deref(), Some(b"v3".as_slice()));

    let next_lsn = recovered.put(b"k4", b"v4").await?;
    assert_eq!(next_lsn, 6);
    Ok(())
}

#[tokio::test]
async fn torn_tail_write_is_truncated_and_recovered() -> TestResult {
    let dir = tempfile::tempdir()?;
    let wal_path = {
        let store = KvStore::open(dir.path()).await?;
        store.put(b"committed:1", b"ok-1").await?;
        store.put(b"committed:2", b"ok-2").await?;
        store.wal_path()
    };

    let valid_len = fs::metadata(&wal_path).await?.len();

    // Simulate power loss mid-append by writing half of record #3.
    let key = b"torn:key".to_vec();
    let val = b"partial-payload-never-committed".to_vec();
    let torn = WalRecord::put(3, key, val).encode()?;
    let partial_len = torn.len() / 2;

    let mut raw = OpenOptions::new().append(true).open(&wal_path).await?;
    raw.write_all(&torn[..partial_len]).await?;
    raw.sync_all().await?;
    drop(raw);

    let recovered = KvStore::open(dir.path()).await?;
    let report = recovered.recovery_report();
    assert_eq!(report.records_replayed, 2);
    assert_eq!(report.last_lsn, 2);
    assert_eq!(report.valid_bytes, valid_len);
    assert_eq!(report.truncated_tail_bytes, partial_len as u64);
    assert_eq!(recovered.get(b"torn:key")?, None);

    let trimmed_len = fs::metadata(&wal_path).await?.len();
    assert_eq!(trimmed_len, valid_len);

    // Ensure subsequent writes append cleanly after truncation and survive another restart.
    let lsn3 = recovered.put(b"after:recovery", b"durable").await?;
    assert_eq!(lsn3, 3);
    drop(recovered);

    let reopened = KvStore::open(dir.path()).await?;
    assert_eq!(reopened.recovery_report().truncated_tail_bytes, 0);
    let val = reopened.get(b"after:recovery")?;
    assert_eq!(val.as_deref(), Some(b"durable".as_slice()));
    Ok(())
}

#[tokio::test]
async fn torn_magic_prefix_tail_is_truncated_cleanly() -> TestResult {
    let dir = tempfile::tempdir()?;
    let wal_path = {
        let store = KvStore::open(dir.path()).await?;
        store.put(b"a", b"1").await?;
        store.wal_path()
    };

    let mut raw = OpenOptions::new().append(true).open(wal_path).await?;
    raw.write_all(b"WK").await?;
    raw.sync_all().await?;
    drop(raw);

    let recovered = KvStore::open(dir.path()).await?;
    assert_eq!(recovered.recovery_report().truncated_tail_bytes, 2);
    let val = recovered.get(b"a")?;
    assert_eq!(val.as_deref(), Some(b"1".as_slice()));
    Ok(())
}

#[tokio::test]
async fn mid_log_crc32_corruption_is_flagged() -> TestResult {
    let dir = tempfile::tempdir()?;
    let wal_path = {
        let store = KvStore::open(dir.path()).await?;
        store.put(b"rec1", b"first-record").await?;
        store.put(b"rec2", b"second-record-payload").await?;
        store.put(b"rec3", b"third-record").await?;
        store.wal_path()
    };

    let rec1 = WalRecord::put(1, b"rec1".to_vec(), b"first-record".to_vec());
    let rec1_len = rec1.encode()?.len();
    let mut bytes = fs::read(&wal_path).await?;
    let flip_idx = rec1_len + wal_kv_store::HEADER_LEN + 2;
    bytes[flip_idx] ^= 0x80;
    fs::write(wal_path, bytes).await?;

    let err = KvStore::open(dir.path()).await;
    assert!(matches!(err, Err(StoreError::ChecksumMismatch { lsn: 2, .. })));
    Ok(())
}

#[tokio::test]
async fn invalid_magic_and_header_are_rejected() -> TestResult {
    let dir1 = tempfile::tempdir()?;
    let bad_magic_path = dir1.path().join("wal.log");
    fs::write(bad_magic_path, b"NOPE_GARBAGE_BYTES_0123456789").await?;
    let res1 = KvStore::open(dir1.path()).await;
    assert!(matches!(res1, Err(StoreError::InvalidMagic { offset: 0, .. })));

    let dir2 = tempfile::tempdir()?;
    let bad_type_path = dir2.path().join("wal.log");
    let rec2 = WalRecord::put(1, b"k".to_vec(), b"v".to_vec());
    let mut raw = rec2.encode()?.to_vec();
    raw[4] = 99;
    fs::write(bad_type_path, raw).await?;
    let res2 = KvStore::open(dir2.path()).await;
    assert!(matches!(
        res2,
        Err(StoreError::InvalidRecordType { offset: 0, tag: 99 })
    ));

    let dir3 = tempfile::tempdir()?;
    let bad_len_path = dir3.path().join("wal.log");
    let rec3 = WalRecord::put(1, b"k".to_vec(), b"v".to_vec());
    let mut raw_len = rec3.encode()?.to_vec();
    let huge_len = (10_000_000u32).to_le_bytes();
    raw_len[13..17].copy_from_slice(&huge_len);
    fs::write(bad_len_path, raw_len).await?;
    let res3 = KvStore::open(dir3.path()).await;
    assert!(matches!(res3, Err(StoreError::CorruptHeader { offset: 0, .. })));
    Ok(())
}

#[tokio::test]
async fn non_monotonic_lsn_is_rejected_on_recovery() -> TestResult {
    let dir = tempfile::tempdir()?;
    let wal_path = dir.path().join("wal.log");

    let rec1 = WalRecord::put(5, b"k1".to_vec(), b"v1".to_vec());
    let rec2 = WalRecord::put(5, b"k2".to_vec(), b"v2".to_vec());
    let r1 = rec1.encode()?;
    let r2 = rec2.encode()?;

    let mut combined = Vec::with_capacity(r1.len() + r2.len());
    combined.extend_from_slice(&r1);
    combined.extend_from_slice(&r2);
    fs::write(wal_path, combined).await?;

    let res = KvStore::open(dir.path()).await;
    assert!(matches!(
        res,
        Err(StoreError::NonMonotonicLsn {
            previous: 5,
            found: 5,
            ..
        })
    ));
    Ok(())
}

#[tokio::test]
async fn compaction_shrinks_wal_and_survives_restart() -> TestResult {
    let dir = tempfile::tempdir()?;
    let policy = SyncPolicy::OsBuffered;
    let cfg = StoreConfig::new(dir.path()).with_sync_policy(policy);
    let store = KvStore::open_with_config(cfg).await?;

    for idx in 0..80usize {
        let val = format!("version-{idx:03}-with-padding-bytes");
        store.put(b"hot:key", val.as_bytes()).await?;
    }
    store.put(b"temp:key", b"to-be-deleted").await?;
    store.delete(b"temp:key").await?;
    store.put(b"keep:key", b"persistent").await?;

    let stats_before = store.stats().await?;
    let compact = store.compact().await?;

    assert_eq!(compact.bytes_before, stats_before.wal_size_bytes);
    assert!(compact.bytes_after < compact.bytes_before / 5);
    assert_eq!(compact.entries_retained, 2);
    assert!(compact.last_lsn > stats_before.last_lsn);

    // Write after compaction to prove the active file handle was switched cleanly.
    let post_lsn = store.put(b"post:compact", b"after").await?;
    assert_eq!(post_lsn, compact.last_lsn + 1);
    drop(store);

    let recovered = KvStore::open(dir.path()).await?;
    assert_eq!(recovered.len()?, 3);
    assert_eq!(
        recovered.get(b"hot:key")?.as_deref(),
        Some(b"version-079-with-padding-bytes".as_slice())
    );
    assert_eq!(
        recovered.get(b"keep:key")?.as_deref(),
        Some(b"persistent".as_slice())
    );
    assert_eq!(
        recovered.get(b"post:compact")?.as_deref(),
        Some(b"after".as_slice())
    );
    assert_eq!(recovered.get(b"temp:key")?, None);
    assert_eq!(recovered.recovery_report().last_lsn, post_lsn);
    Ok(())
}

#[tokio::test]
async fn compaction_of_empty_store_preserves_monotonic_lsn() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = KvStore::open(dir.path()).await?;
    store.put(b"k1", b"v1").await?;
    store.put(b"k2", b"v2").await?;
    store.clear().await?;

    let compact = store.compact().await?;
    assert_eq!(compact.entries_retained, 0);
    assert!(compact.bytes_after < compact.bytes_before);
    assert_eq!(compact.last_lsn, 4);
    drop(store);

    let reopened = KvStore::open(dir.path()).await?;
    assert!(reopened.is_empty()?);
    assert_eq!(reopened.recovery_report().last_lsn, 4);
    let next_lsn = reopened.put(b"fresh", b"value").await?;
    assert_eq!(next_lsn, 5);
    Ok(())
}

#[tokio::test]
async fn orphaned_compaction_temp_file_is_cleaned_on_open() -> TestResult {
    let dir = tempfile::tempdir()?;
    {
        let store = KvStore::open(dir.path()).await?;
        store.put(b"safe", b"committed").await?;
    }

    let orphan_tmp = dir.path().join("wal.log.compact.tmp");
    fs::write(&orphan_tmp, b"incomplete-compaction-garbage").await?;
    assert!(orphan_tmp.exists());

    let recovered = KvStore::open(dir.path()).await?;
    assert!(!orphan_tmp.exists());
    assert_eq!(
        recovered.get(b"safe")?.as_deref(),
        Some(b"committed".as_slice())
    );
    Ok(())
}

#[tokio::test]
async fn concurrent_multi_task_readers_and_writers() -> TestResult {
    let dir = tempfile::tempdir()?;
    let policy = SyncPolicy::OsBuffered;
    let cfg = StoreConfig::new(dir.path()).with_sync_policy(policy);
    let store = Arc::new(KvStore::open_with_config(cfg).await?);

    let mut handles = Vec::new();
    for writer_id in 0..8usize {
        let shared = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            for seq in 0..30usize {
                let key = format!("w{writer_id}:k{seq}");
                let val = format!("val-{writer_id}-{seq}");
                shared.put(key.as_bytes(), val.as_bytes()).await?;
            }
            wal_kv_store::Result::Ok(())
        }));
    }

    for reader_id in 0..8usize {
        let shared = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            for seq in 0..60usize {
                let slot = seq % 30;
                let key = format!("w{reader_id}:k{slot}");
                let _ = shared.get(key.as_bytes())?;
            }
            wal_kv_store::Result::Ok(())
        }));
    }

    for handle in handles {
        handle.await??;
    }

    let stats = store.stats().await?;
    assert_eq!(stats.live_keys, 240);
    assert_eq!(stats.total_puts, 240);
    assert_eq!(stats.last_lsn, 240);
    drop(store);

    let recovered = KvStore::open(dir.path()).await?;
    assert_eq!(recovered.len()?, 240);
    assert_eq!(recovered.recovery_report().last_lsn, 240);
    for writer_id in 0..8usize {
        let key = format!("w{writer_id}:k29");
        let expected = format!("val-{writer_id}-29");
        assert_eq!(
            recovered.get(key.as_bytes())?.as_deref(),
            Some(expected.as_bytes())
        );
    }
    Ok(())
}

#[tokio::test]
async fn empty_values_supported_and_empty_keys_rejected() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = KvStore::open(dir.path()).await?;

    let empty_put = store.put(b"", b"val").await;
    assert!(matches!(empty_put, Err(StoreError::EmptyKey)));
    let empty_get = store.get(b"");
    assert!(matches!(empty_get, Err(StoreError::EmptyKey)));
    let empty_del = store.delete(b"").await;
    assert!(matches!(empty_del, Err(StoreError::EmptyKey)));

    store.put(b"flag:enabled", b"").await?;
    let live_empty = store.get(b"flag:enabled")?;
    assert_eq!(live_empty.as_deref(), Some(b"".as_slice()));
    store.compact().await?;
    drop(store);

    let recovered = KvStore::open(dir.path()).await?;
    let rec_empty = recovered.get(b"flag:enabled")?;
    assert_eq!(rec_empty.as_deref(), Some(b"".as_slice()));
    Ok(())
}

#[tokio::test]
async fn oversized_key_and_value_limits_are_enforced() -> TestResult {
    let dir = tempfile::tempdir()?;
    let cfg = StoreConfig::new(dir.path())
        .with_max_key_bytes(8)
        .with_max_value_bytes(16);
    let store = KvStore::open_with_config(cfg).await?;

    let big_key = vec![b'k'; 9];
    let big_val = vec![b'v'; 17];

    let k_err = store.put(big_key, b"ok").await;
    assert!(matches!(k_err, Err(StoreError::KeyTooLarge { len: 9, max: 8 })));

    let v_err = store.put(b"ok", big_val).await;
    assert!(matches!(v_err, Err(StoreError::ValueTooLarge { len: 17, max: 16 })));

    let stats = store.stats().await?;
    assert_eq!(stats.last_lsn, 0);
    assert_eq!(stats.wal_size_bytes, 0);

    // Also verify invalid store configuration is rejected cleanly.
    let bad_cfg = StoreConfig::new(dir.path()).with_max_key_bytes(0);
    let cfg_err = KvStore::open_with_config(bad_cfg).await;
    assert!(matches!(cfg_err, Err(StoreError::InvalidConfig(_))));
    Ok(())
}

#[tokio::test]
async fn clear_operation_replays_accurately() -> TestResult {
    let dir = tempfile::tempdir()?;
    {
        let store = KvStore::open(dir.path()).await?;
        store.put(b"old:1", b"a").await?;
        store.put(b"old:2", b"b").await?;
        let clear_lsn = store.clear().await?;
        assert_eq!(clear_lsn, 3);
        assert!(store.is_empty()?);
        store.put(b"new:1", b"c").await?;
    }

    let recovered = KvStore::open(dir.path()).await?;
    assert_eq!(recovered.len()?, 1);
    assert_eq!(recovered.get(b"old:1")?, None);
    assert_eq!(recovered.get(b"old:2")?, None);
    let new_val = recovered.get(b"new:1")?;
    assert_eq!(new_val.as_deref(), Some(b"c".as_slice()));
    assert_eq!(recovered.recovery_report().last_lsn, 4);
    Ok(())
}

#[tokio::test]
async fn metrics_and_lsn_monotonicity() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = KvStore::open(dir.path()).await?;

    let l1 = store.put(b"a", b"1").await?;
    let l2 = store.put(b"b", b"2").await?;
    let _ = store.get(b"a")?;
    let _ = store.get(b"missing")?;
    let _ = store.delete(b"a").await?;
    let l4 = store.clear().await?;
    let l5 = store.put(b"c", b"3").await?;
    let compact = store.compact().await?;

    assert_eq!(l1, 1);
    assert_eq!(l2, 2);
    assert_eq!(l4, 4);
    assert_eq!(l5, 5);
    assert_eq!(compact.last_lsn, 6);

    let stats = store.stats().await?;
    assert_eq!(stats.live_keys, 1);
    assert_eq!(stats.last_lsn, 6);
    assert_eq!(stats.total_puts, 3);
    assert_eq!(stats.total_deletes, 1);
    assert_eq!(stats.total_clears, 1);
    assert_eq!(stats.total_gets, 2);
    assert_eq!(stats.compactions, 1);
    assert_eq!(stats.sync_policy, SyncPolicy::AlwaysFsync);
    Ok(())
}

#[tokio::test]
async fn tcp_server_full_protocol_roundtrip() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(KvStore::open(dir.path()).await?);
    let server = RunningServer::start(store, ServerConfig::default()).await?;

    let stream = TcpStream::connect(server.addr).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let pong = send_cmd(&mut reader, &mut write_half, "PING").await?;
    assert_eq!(pong, "PONG\n");

    let set1 = send_cmd(&mut reader, &mut write_half, "SET greeting hello world").await?;
    assert_eq!(set1, "OK lsn=1\n");

    let get1 = send_cmd(&mut reader, &mut write_half, "GET greeting").await?;
    assert_eq!(get1, "VALUE hello world\n");

    let set_empty = send_cmd(&mut reader, &mut write_half, "SET empty ").await?;
    assert_eq!(set_empty, "OK lsn=2\n");

    let get_empty = send_cmd(&mut reader, &mut write_half, "GET empty").await?;
    assert_eq!(get_empty, "VALUE \n");

    let del1 = send_cmd(&mut reader, &mut write_half, "DEL greeting").await?;
    assert_eq!(del1, "DELETED\n");

    let get_missing = send_cmd(&mut reader, &mut write_half, "GET greeting").await?;
    assert_eq!(get_missing, "NOT_FOUND\n");

    let compact = send_cmd(&mut reader, &mut write_half, "COMPACT").await?;
    assert!(compact.starts_with("OK bytes_before="));

    let stats_line = send_cmd(&mut reader, &mut write_half, "STATS").await?;
    let json_body = stats_line
        .strip_prefix("OK ")
        .ok_or("expected OK prefix on STATS")?;
    let parsed: StoreStats = serde_json::from_str(json_body.trim())?;
    assert_eq!(parsed.live_keys, 1);
    assert_eq!(parsed.compactions, 1);

    let bye = send_cmd(&mut reader, &mut write_half, "QUIT").await?;
    assert_eq!(bye, "BYE\n");

    server.stop().await
}

#[tokio::test]
async fn tcp_server_rejects_malformed_and_oversized_commands() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(KvStore::open(dir.path()).await?);
    let srv_cfg = ServerConfig {
        max_line_bytes: 64,
        max_connections: 16,
    };
    let server = RunningServer::start(store, srv_cfg).await?;

    let stream = TcpStream::connect(server.addr).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let bad_cmds = ["", "FOOBAR", "SET missing_val", "GET a b", "PING extra"];
    for cmd in bad_cmds {
        let reply = send_cmd(&mut reader, &mut write_half, cmd).await?;
        assert!(
            reply.starts_with("ERR "),
            "expected ERR for {cmd:?}, got {reply:?}"
        );
    }

    // Connection stays alive after syntax errors.
    let ok_reply = send_cmd(&mut reader, &mut write_half, "PING").await?;
    assert_eq!(ok_reply, "PONG\n");

    // Oversized line triggers bounded-line protection cleanly.
    let huge_line = "SET k ".to_string() + &"x".repeat(128);
    let oversize_reply = send_cmd(&mut reader, &mut write_half, &huge_line).await?;
    assert!(oversize_reply.starts_with("ERR line exceeds maximum length"));

    // New client still works cleanly after previous client was disconnected.
    let stream2 = TcpStream::connect(server.addr).await?;
    let (r2, mut w2) = stream2.into_split();
    let mut reader2 = BufReader::new(r2);
    let ping2 = send_cmd(&mut reader2, &mut w2, "PING").await?;
    assert_eq!(ping2, "PONG\n");

    server.stop().await
}

#[tokio::test]
async fn tcp_server_handles_concurrent_clients() -> TestResult {
    let dir = tempfile::tempdir()?;
    let policy = SyncPolicy::OsBuffered;
    let cfg = StoreConfig::new(dir.path()).with_sync_policy(policy);
    let store = Arc::new(KvStore::open_with_config(cfg).await?);
    let server = RunningServer::start(Arc::clone(&store), ServerConfig::default()).await?;

    let mut tasks = Vec::new();
    for client_id in 0..10usize {
        let addr = server.addr;
        tasks.push(tokio::spawn(async move {
            let stream = TcpStream::connect(addr).await?;
            let (read_half, mut write_half) = stream.into_split();
            let mut reader = BufReader::new(read_half);

            for step in 0..10usize {
                let set_cmd = format!("SET c{client_id}:k{step} v{client_id}_{step}");
                let set_resp = send_cmd(&mut reader, &mut write_half, &set_cmd).await?;
                assert!(set_resp.starts_with("OK lsn="));

                let get_cmd = format!("GET c{client_id}:k{step}");
                let get_resp = send_cmd(&mut reader, &mut write_half, &get_cmd).await?;
                let expected = format!("VALUE v{client_id}_{step}\n");
                assert_eq!(get_resp, expected);
            }
            std::io::Result::Ok(())
        }));
    }

    for task in tasks {
        task.await??;
    }

    let stats = store.stats().await?;
    assert_eq!(stats.live_keys, 100);
    assert_eq!(stats.last_lsn, 100);

    server.stop().await
}

#[tokio::test]
async fn tcp_server_enforces_max_connections_backpressure() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(KvStore::open(dir.path()).await?);
    let srv_cfg = ServerConfig {
        max_line_bytes: 1024,
        max_connections: 1,
    };
    let server = RunningServer::start(store, srv_cfg).await?;

    let client1 = TcpStream::connect(server.addr).await?;
    let (r1, mut w1) = client1.into_split();
    let mut reader1 = BufReader::new(r1);
    let pong = send_cmd(&mut reader1, &mut w1, "PING").await?;
    assert_eq!(pong, "PONG\n");

    // While client1 holds the sole connection permit, client2 gets rejected cleanly.
    let client2 = TcpStream::connect(server.addr).await?;
    let mut reader2 = BufReader::new(client2);
    let mut busy_line = String::new();
    let timeout = Duration::from_secs(2);
    let read_fut = reader2.read_line(&mut busy_line);
    tokio::time::timeout(timeout, read_fut).await??;
    assert_eq!(busy_line, "ERR server busy\n");

    drop(reader1);
    drop(w1);
    server.stop().await
}

#[tokio::test]
async fn tcp_server_encodes_binary_values_safely() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(KvStore::open(dir.path()).await?);
    store.put(b"bin:blob", [0xdeu8, 0xad, 0x0a, 0xff]).await?;

    let server = RunningServer::start(store, ServerConfig::default()).await?;
    let stream = TcpStream::connect(server.addr).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let reply = send_cmd(&mut reader, &mut write_half, "GET bin:blob").await?;
    assert_eq!(reply, "VALUE_HEX dead0aff\n");

    server.stop().await
}
