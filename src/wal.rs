use std::collections::HashMap;
use std::io::{ErrorKind, SeekFrom};
use std::path::{Path, PathBuf};

use bytes::BytesMut;
use serde::{Deserialize, Serialize};
use tokio::fs::{self, File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tracing::{info, warn};

use crate::error::{Result, StoreError};
use crate::record::{self, DecodeOutcome, RecordType};

/// Durability policy controlling when WAL appends are synchronized to stable storage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncPolicy {
    /// Call `sync_data` after every WAL append for strict crash durability.
    #[default]
    AlwaysFsync,
    /// Flush userspace buffers to the OS page cache without calling `fsync` per write.
    OsBuffered,
}

/// Summary of WAL replay performed when opening a store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub records_replayed: u64,
    pub live_keys: usize,
    pub last_lsn: u64,
    pub valid_bytes: u64,
    pub truncated_tail_bytes: u64,
}

/// Summary returned after an atomic WAL compaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionStats {
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub entries_retained: usize,
    pub last_lsn: u64,
}

/// Result of opening and replaying a WAL file from disk.
pub struct WalRecovery {
    pub entries: HashMap<Vec<u8>, Vec<u8>>,
    pub report: RecoveryReport,
    pub writer: WalWriter,
}

/// Ordered async WAL writer backed by `tokio::fs::File`.
pub struct WalWriter {
    data_dir: PathBuf,
    wal_path: PathBuf,
    file: File,
    sync_policy: SyncPolicy,
    last_lsn: u64,
    file_size: u64,
}

impl WalWriter {
    /// Opens or creates the WAL in `data_dir`, replays all committed records, and truncates any
    /// incomplete torn tail write left by an abrupt crash.
    pub async fn open_and_recover(
        data_dir: PathBuf,
        wal_file_name: &str,
        sync_policy: SyncPolicy,
        max_key_bytes: usize,
        max_value_bytes: usize,
    ) -> Result<WalRecovery> {
        fs::create_dir_all(&data_dir).await?;

        let wal_path = data_dir.join(wal_file_name);
        let tmp_path = temp_compaction_path(&wal_path);
        remove_if_exists(&tmp_path).await?;

        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&wal_path)
            .await?;

        let mut raw = Vec::new();
        file.read_to_end(&mut raw).await?;

        let mut entries = HashMap::new();
        let mut offset: usize = 0;
        let mut last_lsn: u64 = 0;
        let mut records_replayed: u64 = 0;
        let mut truncated_tail_bytes: u64 = 0;

        while offset < raw.len() {
            let outcome = record::decode_at(&raw, offset, max_key_bytes, max_value_bytes)?;
            match outcome {
                DecodeOutcome::Record {
                    record,
                    next_offset,
                } => {
                    if record.lsn == 0 || record.lsn <= last_lsn {
                        return Err(StoreError::NonMonotonicLsn {
                            offset: offset as u64,
                            previous: last_lsn,
                            found: record.lsn,
                        });
                    }

                    match record.record_type {
                        RecordType::Put => {
                            entries.insert(record.key, record.value);
                        }
                        RecordType::Delete => {
                            entries.remove(&record.key);
                        }
                        RecordType::Clear => {
                            entries.clear();
                        }
                    }

                    last_lsn = record.lsn;
                    records_replayed += 1;
                    offset = next_offset;
                }
                DecodeOutcome::TornTail(remaining_bytes) => {
                    truncated_tail_bytes = remaining_bytes as u64;
                    warn!(
                        offset,
                        truncated_tail_bytes,
                        path = %wal_path.display(),
                        "detected torn WAL tail write; truncating to last valid record boundary"
                    );
                    file.set_len(offset as u64).await?;
                    file.sync_all().await?;
                    break;
                }
            }
        }

        let valid_bytes = offset as u64;
        file.seek(SeekFrom::Start(valid_bytes)).await?;

        let report = RecoveryReport {
            records_replayed,
            live_keys: entries.len(),
            last_lsn,
            valid_bytes,
            truncated_tail_bytes,
        };

        info!(
            records_replayed,
            live_keys = report.live_keys,
            last_lsn,
            valid_bytes,
            truncated_tail_bytes,
            "WAL recovery complete"
        );

        let writer = Self {
            data_dir,
            wal_path,
            file,
            sync_policy,
            last_lsn,
            file_size: valid_bytes,
        };

        Ok(WalRecovery {
            entries,
            report,
            writer,
        })
    }

    /// Appends one durable mutation record and returns the newly assigned LSN.
    pub async fn append(
        &mut self,
        record_type: RecordType,
        key: &[u8],
        value: &[u8],
    ) -> Result<u64> {
        let next_lsn = checked_next_lsn(self.last_lsn)?;
        let mut frame = BytesMut::new();
        record::encode_parts_into(record_type, next_lsn, key, value, &mut frame)?;

        let write_result = self.write_frame_bytes(&frame).await;
        if let Err(err) = write_result {
            let _ = self.file.set_len(self.file_size).await;
            let _ = self.file.seek(SeekFrom::Start(self.file_size)).await;
            return Err(err);
        }

        self.last_lsn = next_lsn;
        self.file_size += frame.len() as u64;
        Ok(next_lsn)
    }

    /// Atomically checkpoints live entries into a temporary WAL, fsyncs it, renames it over
    /// the active WAL, fsyncs the parent directory, and switches the active file handle.
    pub async fn compact(&mut self, snapshot: &[(Vec<u8>, Vec<u8>)]) -> Result<CompactionStats> {
        let bytes_before = self.file_size;
        let tmp_path = temp_compaction_path(&self.wal_path);

        let mut next_lsn = self.last_lsn;
        let mut payload = BytesMut::new();

        if snapshot.is_empty() {
            next_lsn = checked_next_lsn(next_lsn)?;
            record::encode_parts_into(RecordType::Clear, next_lsn, b"", b"", &mut payload)?;
        } else {
            for (key, value) in snapshot {
                next_lsn = checked_next_lsn(next_lsn)?;
                record::encode_parts_into(RecordType::Put, next_lsn, key, value, &mut payload)?;
            }
        }

        let mut tmp_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)
            .await?;

        tmp_file.write_all(&payload).await?;
        tmp_file.flush().await?;
        tmp_file.sync_all().await?;
        drop(tmp_file);

        fs::rename(tmp_path, &self.wal_path).await?;
        sync_directory(&self.data_dir).await?;

        let mut new_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.wal_path)
            .await?;
        let bytes_after = payload.len() as u64;
        new_file.seek(SeekFrom::Start(bytes_after)).await?;

        self.file = new_file;
        self.last_lsn = next_lsn;
        self.file_size = bytes_after;

        info!(
            bytes_before,
            bytes_after,
            entries_retained = snapshot.len(),
            last_lsn = next_lsn,
            "atomic WAL compaction complete"
        );

        Ok(CompactionStats {
            bytes_before,
            bytes_after,
            entries_retained: snapshot.len(),
            last_lsn: next_lsn,
        })
    }

    /// Returns the highest committed Log Sequence Number.
    pub const fn last_lsn(&self) -> u64 {
        self.last_lsn
    }

    /// Returns the active WAL file size in bytes.
    pub const fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Returns the active WAL file path.
    pub fn wal_path(&self) -> &Path {
        &self.wal_path
    }

    async fn write_frame_bytes(&mut self, frame: &[u8]) -> Result<()> {
        self.file.write_all(frame).await?;
        self.file.flush().await?;
        if self.sync_policy == SyncPolicy::AlwaysFsync {
            self.file.sync_data().await?;
        }
        Ok(())
    }
}

fn temp_compaction_path(wal_path: &Path) -> PathBuf {
    let mut os = wal_path.as_os_str().to_os_string();
    os.push(".compact.tmp");
    PathBuf::from(os)
}

async fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path).await {
        Ok(()) => {
            warn!(
                path = %path.display(),
                "removed leftover temporary compaction file from previous crash"
            );
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

async fn sync_directory(dir: &Path) -> Result<()> {
    let handle = File::open(dir).await?;
    handle.sync_all().await?;
    Ok(())
}

fn checked_next_lsn(current: u64) -> Result<u64> {
    current.checked_add(1).ok_or(StoreError::LsnOverflow)
}
