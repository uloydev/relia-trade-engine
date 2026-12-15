//! Storage errors.

/// Failures from WAL, metadata, or snapshot persistence.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt log: {0}")]
    CorruptLog(String),
    #[error("corrupt snapshot: {0}")]
    CorruptSnapshot(String),
    #[error("corrupt metadata: {0}")]
    CorruptMeta(String),
    #[error("invalid wal header: {0}")]
    InvalidHeader(String),
    #[error("unsupported wal format version {0}")]
    UnsupportedVersion(u16),
    #[error("shard mismatch: file has {file}, requested {requested}")]
    ShardMismatch { file: u32, requested: u32 },
    #[error("serialization error: {0}")]
    Serialization(String),
    #[error("log sequence is not contiguous: expected {expected}, got {got}")]
    NonContiguous { expected: u64, got: u64 },
    #[error("log entry is too large: {0} bytes")]
    FrameTooLarge(u32),
    #[error("snapshot body checksum mismatch")]
    SnapshotChecksum,
}
