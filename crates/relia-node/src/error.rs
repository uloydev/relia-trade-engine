//! Node startup and runtime errors.

use relia_store::StoreError;

/// Failures that can occur while wiring the node.
#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("seed error: {0}")]
    Seed(String),
    #[error("serialization error: {0}")]
    Serialization(String),
    #[error("corrupt wal record: {0}")]
    CorruptWal(String),
    #[error("no demo account found in state")]
    NoAccount,
    #[error("legacy WAL layout detected: {0}")]
    LegacyWal(String),
    #[error("invalid raft configuration: {0}")]
    RaftConfig(String),
    #[error("raft error: {0}")]
    Raft(String),
    #[error("tls error: {0}")]
    Tls(String),
    #[error("compliance error: {0}")]
    Compliance(String),
    #[error("raft leader was not elected within {0}s")]
    StartupTimeout(u64),
}
