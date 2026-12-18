//! Durable engine snapshot with manifest, body checksum, and atomic replacement.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::meta::{stage_write, StagedWrite};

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
        manifest: SnapshotManifest,
        body: &[u8],
    ) -> Result<SnapshotManifest, StoreError> {
        let (manifest, staged) = self.stage(manifest, body)?;
        staged.publish()?;
        Ok(manifest)
    }

    pub(crate) fn stage(
        &self,
        mut manifest: SnapshotManifest,
        body: &[u8],
    ) -> Result<(SnapshotManifest, StagedWrite), StoreError> {
        if manifest.v != SNAPSHOT_VERSION {
            return Err(StoreError::UnsupportedVersion(manifest.v));
        }
        manifest.body_checksum = crc32c::crc32c(body);
        // Postcard encodes the tuple in the same field order as SnapshotRecord.
        let bytes = postcard::to_allocvec(&(&manifest, body))
            .map_err(|e| StoreError::Serialization(format!("snapshot encode: {e}")))?;
        Ok((manifest, stage_write(&self.path, &bytes)?))
    }

    /// Load the current snapshot; a missing file returns `None`.
    pub fn load(&self) -> Result<Option<SnapshotRecord>, StoreError> {
        self.open_current()?.map(Self::read_record).transpose()
    }

    pub(crate) fn open_current(&self) -> Result<Option<File>, StoreError> {
        match File::open(&self.path) {
            Ok(file) => Ok(Some(file)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    pub(crate) fn read_record(mut file: File) -> Result<SnapshotRecord, StoreError> {
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        decode_snapshot_bytes(&bytes)
    }

    /// Whether a snapshot file exists.
    pub fn exists(&self) -> bool {
        self.path.exists()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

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
    fn snapshot_process_interruption_keeps_only_complete_generations() {
        const CHILD_DIR: &str = "RELIA_TEST_SNAPSHOT_INTERRUPT_DIR";
        const CHILD_STEP: &str = "RELIA_TEST_SNAPSHOT_INTERRUPT_STEP";
        if let Some(dir) = std::env::var_os(CHILD_DIR) {
            let store = SnapshotStore::new(dir);
            let (_, staged) = store.stage(manifest(11), b"state-11").unwrap();
            match std::env::var(CHILD_STEP).unwrap().as_str() {
                "staged" => std::mem::forget(staged),
                "renamed" => {
                    fs::rename(
                        store.path().with_file_name(".snapshot.bin.tmp"),
                        store.path(),
                    )
                    .unwrap();
                    std::mem::forget(staged);
                }
                "published" => staged.publish().unwrap(),
                step => panic!("unknown interruption step: {step}"),
            }
            std::process::exit(71);
        }

        for (step, expected) in [("staged", 10), ("renamed", 11), ("published", 11)] {
            let dir = tempfile::tempdir().unwrap();
            let store = SnapshotStore::new(dir.path());
            store.write(manifest(10), b"state-10").unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "snapshot::tests::snapshot_process_interruption_keeps_only_complete_generations"])
                .env(CHILD_DIR, dir.path())
                .env(CHILD_STEP, step)
                .output().unwrap();
            assert_eq!(output.status.code(), Some(71), "{output:?}");
            let reopened = store.load().unwrap().unwrap();
            assert_eq!(reopened.manifest.last_log_index, expected);
            assert_eq!(reopened.body, format!("state-{expected}").into_bytes());
        }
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
