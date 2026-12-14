use thiserror::Error;

/// Convenience result alias for `wal-kv-store` operations.
pub type Result<T> = std::result::Result<T, StoreError>;

/// Structured error type for WAL persistence, crash recovery, and protocol handling.
#[derive(Debug, Error)]
pub enum StoreError {
    /// Underlying filesystem or network I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Keys cannot be zero-length.
    #[error("key must not be empty")]
    EmptyKey,

    /// Key exceeded the configured maximum byte length.
    #[error("key length {len} exceeds max {max} bytes")]
    KeyTooLarge { len: usize, max: usize },

    /// Value exceeded the configured maximum byte length.
    #[error("value length {len} exceeds max {max} bytes")]
    ValueTooLarge { len: usize, max: usize },

    /// Record magic header did not match `"WKV1"`.
    #[error("invalid WAL magic at offset {offset}: {found:?}")]
    InvalidMagic { offset: u64, found: [u8; 4] },

    /// Unknown record type tag in WAL header.
    #[error("invalid WAL record type {tag} at offset {offset}")]
    InvalidRecordType { offset: u64, tag: u8 },

    /// Header length or structural constraint failed validation.
    #[error("corrupt WAL header at offset {offset}: {reason}")]
    CorruptHeader { offset: u64, reason: String },

    /// Trailing IEEE CRC32 did not match record payload bytes.
    #[error("CRC32 mismatch at {offset} (lsn {lsn}): {expected:08x}!={actual:08x}")]
    ChecksumMismatch {
        offset: u64,
        lsn: u64,
        expected: u32,
        actual: u32,
    },

    /// Log Sequence Number (LSN) failed strict monotonicity during WAL replay.
    #[error("non-monotonic LSN at {offset}: {previous} -> {found}")]
    NonMonotonicLsn {
        offset: u64,
        previous: u64,
        found: u64,
    },

    /// LSN counter reached `u64::MAX` and cannot be incremented safely.
    #[error("log sequence number overflow")]
    LsnOverflow,

    /// In-memory `RwLock` was poisoned by an external panic.
    #[error("internal in-memory index lock poisoned")]
    LockPoisoned,

    /// Invalid configuration parameters supplied to the store.
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),

    /// Malformed or unsupported TCP protocol command.
    #[error("protocol error: {0}")]
    Protocol(String),
}
