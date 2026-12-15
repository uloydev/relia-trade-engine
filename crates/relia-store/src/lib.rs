//! Durable storage primitives: framed WAL, atomic metadata, snapshots, and openraft adapters.
//!
//! This is the only crate that touches the filesystem. Format contracts are in
//! `docs/22-database-contracts.md` section 3.

mod error;
mod meta;
mod raft;
mod snapshot;
mod wal;

pub use error::StoreError;
pub use meta::{MetaStore, PersistedMeta};
pub use raft::{
    AppliedState, ReliaRaftConfig, ReliaStateMachine, WalLogStore, SINGLE_VOTER_NODE_ID,
};
pub use snapshot::{SnapshotManifest, SnapshotRecord, SnapshotStore, SNAPSHOT_VERSION};
pub use wal::{
    RecordType, Wal, WalEntry, WalOpenInfo, FRAME_HEADER_LEN, FRAME_TRAILER_LEN, MAX_FRAME_PAYLOAD,
    WAL_HEADER_LEN, WAL_MAGIC, WAL_VERSION,
};
