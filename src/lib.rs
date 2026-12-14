#![forbid(unsafe_code)]

//! `wal-kv-store`: concurrent in-memory key-value storage engine backed by a CRC32-verified
//! Write-Ahead Log (WAL), atomic checkpoint compaction, and an async TCP server.
//!
//! # Quick Example
//!
//! ```no_run
//! use wal_kv_store::{KvStore, Result};
//!
//! # async fn run() -> Result<()> {
//! let dir = tempfile::tempdir()?;
//! let store = KvStore::open(dir.path()).await?;
//! let lsn = store.put(b"user:42", b"alice").await?;
//! let val = store.get(b"user:42")?;
//! assert_eq!(lsn, 1);
//! assert_eq!(val.as_deref(), Some(b"alice".as_slice()));
//! # Ok(())
//! # }
//! ```

pub mod error;
pub mod protocol;
pub mod record;
pub mod server;
pub mod store;
pub mod wal;

pub use error::{Result, StoreError};
pub use protocol::Command;
pub use record::{RecordType, WalRecord};
pub use server::{KvServer, ServerConfig};
pub use store::{KvStore, StoreConfig, StoreStats};
pub use wal::{CompactionStats, RecoveryReport, SyncPolicy};

pub use record::{CRC_LEN, HEADER_LEN, MIN_RECORD_LEN, WAL_MAGIC};
pub use server::{DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_LINE_BYTES};
pub use store::{DEFAULT_MAX_KEY_BYTES, DEFAULT_MAX_VALUE_BYTES, DEFAULT_WAL_FILE_NAME};
