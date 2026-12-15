//! Durable engine snapshot with manifest, body checksum, and atomic replacement.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::meta::atomic_write;

/// Current snapshot file format version.
pub const SNAPSHOT_VERSION: u16 = 1;

/// Snapshot manifest from `docs/22-database-contracts.md` section 3.4.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotManifest {
    pub v: u16,
    pub shard_id: u32,
    pub schema_version: u32,
    pub last_applied_seq: u64,
    pub last_log_index: u64,
    pub last_log_term: u64,
    pub quote_seqs: BTreeMap<u32, u64>,
    pub state_hash: String,
    pub created_at_micros: u64,
    pub compression: String,
    pub body_checksum: u32,
}

impl SnapshotManifest {
    /// New manifest with the current format version and zero checksum (filled on write).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        shard_id: u32,
        schema_version: u32,
        last_applied_seq: u64,
        last_log_index: u64,
        last_log_term: u64,
        state_hash: impl Into<String>,
        created_at_micros: u64,
        compression: impl Into<String>,
    ) -> Self {
        Self {
            v: SNAPSHOT_VERSION,
            shard_id,
            schema_version,
            last_applied_seq,
            last_log_index,
            last_log_term,
            quote_seqs: BTreeMap::new(),
            state_hash: state_hash.into(),
            created_at_micros,
            compression: compression.into(),
            body_checksum: 0,
        }
    }
}

/// Snapshot manifest plus opaque state body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRecord {
    pub manifest: SnapshotManifest,
    pub body: Vec<u8>,
}

/// Decode and validate snapshot bytes without touching the filesystem.
pub fn decode_snapshot_bytes(bytes: &[u8]) -> Result<SnapshotRecord, StoreError> {
    let record: SnapshotRecord = postcard::from_bytes(bytes)
        .map_err(|e| StoreError::CorruptSnapshot(format!("snapshot decode: {e}")))?;
    if record.manifest.v != SNAPSHOT_VERSION {
        return Err(StoreError::UnsupportedVersion(record.manifest.v));
    }
    let actual = crc32c::crc32c(&record.body);
    if actual != record.manifest.body_checksum {
        return Err(StoreError::SnapshotChecksum);
    }
    Ok(record)
}

/// Single-slot snapshot store: one current snapshot replaced atomically.
#[derive(Debug, Clone)]
pub struct SnapshotStore {
    path: PathBuf,
}

impl SnapshotStore {
    /// Snapshot file at `<dir>/snapshot.bin`.
    pub fn new(dir: impl AsRef<Path>) -> Self {
        Self {
            path: dir.as_ref().join("snapshot.bin"),
        }
    }

    /// Snapshot file path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Write a new snapshot atomically and return its manifest with the body checksum filled.
    pub fn write(
        &self,
        mut manifest: SnapshotManifest,
        body: &[u8],
    ) -> Result<SnapshotManifest, StoreError> {
        if manifest.v != SNAPSHOT_VERSION {
            return Err(StoreError::UnsupportedVersion(manifest.v));
        }
        manifest.body_checksum = crc32c::crc32c(body);
        let record = SnapshotRecord {
            manifest: manifest.clone(),
            body: body.to_vec(),
        };
        let bytes = postcard::to_allocvec(&record)
            .map_err(|e| StoreError::Serialization(format!("snapshot encode: {e}")))?;
        atomic_write(&self.path, &bytes)?;
        Ok(manifest)
    }

    /// Load the current snapshot; a missing file returns `None`.
    pub fn load(&self) -> Result<Option<SnapshotRecord>, StoreError> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        decode_snapshot_bytes(&bytes).map(Some)
    }

    /// Whether a snapshot file exists.
    pub fn exists(&self) -> bool {
        self.path.exists()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(index: u64) -> SnapshotManifest {
        let mut m = SnapshotManifest::new(
            0,
            1,
            index,
            index,
            7,
            "blake3:test",
            1_734_268_800_000_000,
            "none",
        );
        m.quote_seqs.insert(1001, 884_421);
        m
    }

    #[test]
    fn snapshot_round_trip_and_replace() {
        let dir = tempfile::tempdir().unwrap();
        let store = SnapshotStore::new(dir.path());
        assert_eq!(store.load().unwrap(), None);
        let written = store.write(manifest(10), b"state-10").unwrap();
        assert_ne!(written.body_checksum, 0);
        let loaded = store.load().unwrap().unwrap();
        assert_eq!(loaded.manifest, written);
        assert_eq!(loaded.body, b"state-10");
        assert_eq!(loaded.manifest.quote_seqs.get(&1001), Some(&884_421));

        store.write(manifest(11), b"state-11").unwrap();
        let loaded = store.load().unwrap().unwrap();
        assert_eq!(loaded.manifest.last_applied_seq, 11);
        assert_eq!(loaded.body, b"state-11");
    }

    #[test]
    fn corrupted_snapshot_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let store = SnapshotStore::new(dir.path());
        store.write(manifest(10), b"state-10").unwrap();
        let path = store.path().to_path_buf();
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(&path, bytes).unwrap();
        let result = store.load();
        assert!(matches!(
            result,
            Err(StoreError::CorruptSnapshot(_)) | Err(StoreError::SnapshotChecksum)
        ));
    }
}
