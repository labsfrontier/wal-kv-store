use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as TokioMutex;

use crate::error::{Result, StoreError};
use crate::record::RecordType;
use crate::wal::{CompactionStats, RecoveryReport, SyncPolicy, WalWriter};

/// Default maximum permitted key size in bytes (64 KiB).
pub const DEFAULT_MAX_KEY_BYTES: usize = 64 * 1024;

/// Default maximum permitted value size in bytes (4 MiB).
pub const DEFAULT_MAX_VALUE_BYTES: usize = 4 * 1024 * 1024;

/// Default WAL file name created inside the configured data directory.
pub const DEFAULT_WAL_FILE_NAME: &str = "wal.log";

type KvMap = HashMap<Vec<u8>, Vec<u8>>;

/// Runtime configuration for [`KvStore`].
#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub data_dir: PathBuf,
    pub sync_policy: SyncPolicy,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub wal_file_name: String,
}

impl StoreConfig {
    /// Creates a new configuration rooted at `data_dir` with safe production defaults.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            sync_policy: SyncPolicy::AlwaysFsync,
            max_key_bytes: DEFAULT_MAX_KEY_BYTES,
            max_value_bytes: DEFAULT_MAX_VALUE_BYTES,
            wal_file_name: DEFAULT_WAL_FILE_NAME.to_string(),
        }
    }

    /// Configures the WAL durability policy.
    pub fn with_sync_policy(mut self, sync_policy: SyncPolicy) -> Self {
        self.sync_policy = sync_policy;
        self
    }

    /// Configures the maximum key size in bytes.
    pub fn with_max_key_bytes(mut self, max_key_bytes: usize) -> Self {
        self.max_key_bytes = max_key_bytes;
        self
    }

    /// Configures the maximum value size in bytes.
    pub fn with_max_value_bytes(mut self, max_value_bytes: usize) -> Self {
        self.max_value_bytes = max_value_bytes;
        self
    }

    /// Configures the WAL filename inside `data_dir`.
    pub fn with_wal_file_name(mut self, wal_file_name: impl Into<String>) -> Self {
        self.wal_file_name = wal_file_name.into();
        self
    }

    fn validate(&self) -> Result<()> {
        if self.max_key_bytes == 0 {
            return Err(StoreError::InvalidConfig(
                "max_key_bytes must be greater than zero".to_string(),
            ));
        }
        let bad_name = self.wal_file_name.is_empty()
            || self.wal_file_name.contains('/')
            || self.wal_file_name.contains('\\');
        if bad_name {
            return Err(StoreError::InvalidConfig(
                "wal_file_name must be a non-empty file name".to_string(),
            ));
        }
        Ok(())
    }
}

/// Live operational statistics for [`KvStore`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreStats {
    pub live_keys: usize,
    pub last_lsn: u64,
    pub wal_size_bytes: u64,
    pub total_puts: u64,
    pub total_deletes: u64,
    pub total_clears: u64,
    pub total_gets: u64,
    pub compactions: u64,
    pub truncated_tail_bytes_on_open: u64,
    pub sync_policy: SyncPolicy,
}

#[derive(Default)]
struct StoreMetrics {
    total_puts: AtomicU64,
    total_deletes: AtomicU64,
    total_clears: AtomicU64,
    total_gets: AtomicU64,
    compactions: AtomicU64,
}

/// Concurrent in-memory key-value engine backed by an ordered async Write-Ahead Log.
///
/// Reads acquire a shared `RwLock` read guard directly against the in-memory `HashMap`
/// without blocking on WAL disk I/O. Mutations serialize through an async `tokio::sync::Mutex`
/// around the WAL writer so disk record order and in-memory state updates stay strictly
/// linearizable.
pub struct KvStore {
    data: Arc<RwLock<KvMap>>,
    wal: TokioMutex<WalWriter>,
    config: StoreConfig,
    recovery_report: RecoveryReport,
    metrics: StoreMetrics,
}

impl KvStore {
    /// Opens or creates a store in `data_dir` using [`StoreConfig::new`] defaults.
    pub async fn open(data_dir: impl Into<PathBuf>) -> Result<Self> {
        Self::open_with_config(StoreConfig::new(data_dir)).await
    }

    /// Opens or creates a store with an explicit [`StoreConfig`], replaying any existing WAL.
    pub async fn open_with_config(config: StoreConfig) -> Result<Self> {
        config.validate()?;
        let recovered = WalWriter::open_and_recover(
            config.data_dir.clone(),
            &config.wal_file_name,
            config.sync_policy,
            config.max_key_bytes,
            config.max_value_bytes,
        )
        .await?;

        Ok(Self {
            data: Arc::new(RwLock::new(recovered.entries)),
            wal: TokioMutex::new(recovered.writer),
            config,
            recovery_report: recovered.report,
            metrics: StoreMetrics::default(),
        })
    }

    /// Returns the WAL replay summary produced when this store instance opened.
    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.recovery_report
    }

    /// Returns the full path to the active WAL file on disk.
    pub fn wal_path(&self) -> PathBuf {
        self.config.data_dir.join(&self.config.wal_file_name)
    }

    /// Retrieves a copy of the value stored for `key`, or `None` if absent.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.validate_key(key)?;
        let value = {
            let map = self.read_index()?;
            map.get(key).cloned()
        };
        self.metrics.total_gets.fetch_add(1, Ordering::Relaxed);
        Ok(value)
    }

    /// Returns the current number of live keys in memory.
    pub fn len(&self) -> Result<usize> {
        let map = self.read_index()?;
        Ok(map.len())
    }

    /// Returns `true` if the store currently holds no live keys.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Returns a deterministically sorted snapshot of all live keys.
    pub fn keys(&self) -> Result<Vec<Vec<u8>>> {
        let mut keys: Vec<Vec<u8>> = {
            let map = self.read_index()?;
            map.keys().cloned().collect()
        };
        keys.sort();
        Ok(keys)
    }

    /// Durably appends a `Put` record to the WAL, then updates the in-memory index.
    ///
    /// Returns the monotonically increasing LSN committed for this mutation.
    pub async fn put(
        &self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> Result<u64> {
        let key = key.into();
        let value = value.into();
        self.validate_key(&key)?;
        self.validate_value(&value)?;

        let mut wal = self.wal.lock().await;
        let lsn = wal.append(RecordType::Put, &key, &value).await?;
        {
            let mut map = self.write_index()?;
            map.insert(key, value);
        }
        drop(wal);

        self.metrics.total_puts.fetch_add(1, Ordering::Relaxed);
        Ok(lsn)
    }

    /// Durably appends a `Delete` record to the WAL, then removes `key` from memory.
    ///
    /// Returns `true` if the key existed before deletion.
    pub async fn delete(&self, key: &[u8]) -> Result<bool> {
        self.validate_key(key)?;

        let mut wal = self.wal.lock().await;
        let _lsn = wal.append(RecordType::Delete, key, b"").await?;
        let existed = {
            let mut map = self.write_index()?;
            map.remove(key).is_some()
        };
        drop(wal);

        self.metrics.total_deletes.fetch_add(1, Ordering::Relaxed);
        Ok(existed)
    }

    /// Durably appends a `Clear` record to the WAL, then clears all in-memory entries.
    ///
    /// Returns the monotonically increasing LSN committed for this operation.
    pub async fn clear(&self) -> Result<u64> {
        let mut wal = self.wal.lock().await;
        let lsn = wal.append(RecordType::Clear, b"", b"").await?;
        {
            let mut map = self.write_index()?;
            map.clear();
        }
        drop(wal);

        self.metrics.total_clears.fetch_add(1, Ordering::Relaxed);
        Ok(lsn)
    }

    /// Atomically compacts the WAL so only currently live entries remain on disk.
    ///
    /// Readers stay unblocked while the checkpoint file is written and fsynced.
    pub async fn compact(&self) -> Result<CompactionStats> {
        let mut wal = self.wal.lock().await;
        let mut snapshot: Vec<(Vec<u8>, Vec<u8>)> = {
            let map = self.read_index()?;
            map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
        };
        snapshot.sort_by(|a, b| a.0.cmp(&b.0));

        let stats = wal.compact(&snapshot).await?;
        drop(wal);

        self.metrics.compactions.fetch_add(1, Ordering::Relaxed);
        Ok(stats)
    }

    /// Collects a point-in-time snapshot of engine counters, LSN, and WAL file size.
    pub async fn stats(&self) -> Result<StoreStats> {
        let wal = self.wal.lock().await;
        let last_lsn = wal.last_lsn();
        let wal_size_bytes = wal.file_size();
        drop(wal);

        let live_keys = self.len()?;
        Ok(StoreStats {
            live_keys,
            last_lsn,
            wal_size_bytes,
            total_puts: self.metrics.total_puts.load(Ordering::Relaxed),
            total_deletes: self.metrics.total_deletes.load(Ordering::Relaxed),
            total_clears: self.metrics.total_clears.load(Ordering::Relaxed),
            total_gets: self.metrics.total_gets.load(Ordering::Relaxed),
            compactions: self.metrics.compactions.load(Ordering::Relaxed),
            truncated_tail_bytes_on_open: self.recovery_report.truncated_tail_bytes,
            sync_policy: self.config.sync_policy,
        })
    }

    fn validate_key(&self, key: &[u8]) -> Result<()> {
        if key.is_empty() {
            return Err(StoreError::EmptyKey);
        }
        if key.len() > self.config.max_key_bytes {
            return Err(StoreError::KeyTooLarge {
                len: key.len(),
                max: self.config.max_key_bytes,
            });
        }
        Ok(())
    }

    fn validate_value(&self, value: &[u8]) -> Result<()> {
        if value.len() > self.config.max_value_bytes {
            return Err(StoreError::ValueTooLarge {
                len: value.len(),
                max: self.config.max_value_bytes,
            });
        }
        Ok(())
    }

    fn read_index(&self) -> Result<RwLockReadGuard<'_, KvMap>> {
        self.data.read().map_err(|_| StoreError::LockPoisoned)
    }

    fn write_index(&self) -> Result<RwLockWriteGuard<'_, KvMap>> {
        self.data.write().map_err(|_| StoreError::LockPoisoned)
    }
}
