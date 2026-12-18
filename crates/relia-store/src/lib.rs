//! Durable storage primitives: framed WAL, atomic metadata, snapshots, and openraft adapters.
//!
//! This is the only crate that touches the filesystem. Format contracts are in
//! `docs/22-database-contracts.md` section 3.

mod core_state;
pub mod diagnostics;
mod error;
mod meta;
mod raft;
#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
mod segmented;
mod snapshot;
mod wal;

pub use core_state::{
    state_hash, ApplyObserver, CoreStateMachine, LogBatch, LogBatchItem, LogCommand, LogPayload,
    LOG_BATCH_VERSION, LOG_COMMAND_VERSION,
};
pub use error::StoreError;
pub use meta::{MetaStore, PersistedMeta};
pub use raft::{
    AppliedState, ReliaRaftConfig, ReliaStateMachine, WalLogStore, SINGLE_VOTER_NODE_ID,
};
#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
pub use segmented::{fixture_replay_entry, FixtureProof, SegmentedLogStore, SegmentedMode};
pub use snapshot::{
    decode_snapshot_bytes, SnapshotManifest, SnapshotRecord, SnapshotStore, SNAPSHOT_VERSION,
};
pub use wal::{
    decode_wal_bytes, DecodedWal, RecordType, Wal, WalEntry, WalOpenInfo, FRAME_HEADER_LEN,
    FRAME_TRAILER_LEN, MAX_FRAME_PAYLOAD, WAL_HEADER_LEN, WAL_MAGIC, WAL_VERSION,
};
