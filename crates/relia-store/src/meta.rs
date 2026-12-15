//! Small atomic metadata file for vote, purged pointer, and committed pointer.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::StoreError;

const META_MAGIC: [u8; 4] = *b"RMET";
const META_VERSION: u16 = 1;

/// Durable Raft metadata persisted outside the append-only log.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedMeta {
    pub vote_term: Option<u64>,
    pub vote_node: Option<u64>,
    pub vote_committed: bool,
    pub last_purged_index: Option<u64>,
    pub last_purged_term: Option<u64>,
    pub committed_index: Option<u64>,
    pub committed_term: Option<u64>,
}

impl PersistedMeta {
    /// Persist a vote from its components.
    pub fn set_vote(&mut self, term: u64, node: u64, committed: bool) {
        self.vote_term = Some(term);
        self.vote_node = Some(node);
        self.vote_committed = committed;
    }

    /// The saved vote as `(term, node_id, committed)`.
    pub fn vote(&self) -> Option<(u64, u64, bool)> {
        Some((self.vote_term?, self.vote_node?, self.vote_committed))
    }

    /// Persist the last purged log pointer.
    pub fn set_last_purged(&mut self, index: u64, term: u64) {
        self.last_purged_index = Some(index);
        self.last_purged_term = Some(term);
    }

    /// The last purged log pointer as `(index, term)`.
    pub fn last_purged(&self) -> Option<(u64, u64)> {
        Some((self.last_purged_index?, self.last_purged_term?))
    }

    /// Persist the committed log pointer.
    pub fn set_committed(&mut self, index: u64, term: u64) {
        self.committed_index = Some(index);
        self.committed_term = Some(term);
    }

    /// The committed log pointer as `(index, term)`.
    pub fn committed(&self) -> Option<(u64, u64)> {
        Some((self.committed_index?, self.committed_term?))
    }
}

/// Metadata file: `[magic 4][version 2][payload_len 4][postcard payload][crc32c 4]`.
#[derive(Debug, Clone)]
pub struct MetaStore {
    path: PathBuf,
}

impl MetaStore {
    /// Metadata store rooted at `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Load metadata; a missing file is the default state.
    pub fn load(&self) -> Result<PersistedMeta, StoreError> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(PersistedMeta::default());
            }
            Err(err) => return Err(err.into()),
        };
        if bytes.len() < 14 {
            return Err(StoreError::CorruptMeta("meta file too short".into()));
        }
        if bytes[0..4] != META_MAGIC {
            return Err(StoreError::CorruptMeta("bad meta magic".into()));
        }
        let version = u16::from_le_bytes([bytes[4], bytes[5]]);
        if version != META_VERSION {
            return Err(StoreError::UnsupportedVersion(version));
        }
        let len = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
        if bytes.len() != 10 + len + 4 {
            return Err(StoreError::CorruptMeta("meta length mismatch".into()));
        }
        let crc_offset = 10 + len;
        let stored = u32::from_le_bytes([
            bytes[crc_offset],
            bytes[crc_offset + 1],
            bytes[crc_offset + 2],
            bytes[crc_offset + 3],
        ]);
        let actual = crc32c::crc32c(&bytes[4..crc_offset]);
        if stored != actual {
            return Err(StoreError::CorruptMeta("meta crc mismatch".into()));
        }
        postcard::from_bytes(&bytes[10..crc_offset])
            .map_err(|e| StoreError::CorruptMeta(format!("meta decode: {e}")))
    }

    /// Atomically write metadata: temp file, fsync, rename, fsync directory.
    pub fn store(&self, meta: &PersistedMeta) -> Result<(), StoreError> {
        if let Some(parent) = self.path.parent() {
            seed_dir(parent)?;
        }
        let payload = postcard::to_allocvec(meta)
            .map_err(|e| StoreError::Serialization(format!("meta encode: {e}")))?;
        let len = u32::try_from(payload.len())
            .map_err(|_| StoreError::Serialization("meta payload too large".into()))?;
        let mut bytes = Vec::with_capacity(10 + payload.len() + 4);
        bytes.extend_from_slice(&META_MAGIC);
        bytes.extend_from_slice(&META_VERSION.to_le_bytes());
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(&payload);
        let crc = crc32c::crc32c(&bytes[4..]);
        bytes.extend_from_slice(&crc.to_le_bytes());
        atomic_write(&self.path, &bytes)
    }
}

fn seed_dir(dir: &Path) -> Result<(), StoreError> {
    fs::create_dir_all(dir)?;
    Ok(())
}

/// Write `bytes` to `path` using a same-directory temp file and rename.
pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    let parent = path
        .parent()
        .ok_or_else(|| StoreError::Io(std::io::Error::other("path has no parent")))?;
    fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(
        ".{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("relia-store")
    ));
    {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    sync_dir(parent)?;
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<(), StoreError> {
    #[cfg(unix)]
    {
        let file = File::open(dir)?;
        file.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_round_trip_and_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::new(dir.path().join("wal.meta"));
        assert_eq!(store.load().unwrap(), PersistedMeta::default());
        let mut meta = PersistedMeta::default();
        meta.set_vote(7, 1, true);
        meta.set_last_purged(12, 3);
        meta.set_committed(14, 4);
        store.store(&meta).unwrap();
        assert_eq!(store.load().unwrap(), meta);
        assert_eq!(store.load().unwrap().vote(), Some((7, 1, true)));
        assert_eq!(store.load().unwrap().last_purged(), Some((12, 3)));
        assert_eq!(store.load().unwrap().committed(), Some((14, 4)));

        let path = dir.path().join("wal.meta");
        let mut bytes = fs::read(&path).unwrap();
        bytes[12] ^= 0xff;
        fs::write(&path, bytes).unwrap();
        assert!(matches!(store.load(), Err(StoreError::CorruptMeta(_))));
    }
}
