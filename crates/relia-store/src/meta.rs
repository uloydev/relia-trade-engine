//! Small atomic metadata file for vote, purged pointer, and committed pointer.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use openraft::LogId;
use serde::{Deserialize, Serialize};

use crate::diagnostics::{Stage, Timer};
use crate::error::StoreError;

const META_MAGIC: [u8; 4] = *b"RMET";
const META_VERSION: u16 = 1;
const META_V2_MAGIC: [u8; 4] = *b"RM2S";
const META_V2_VERSION: u16 = 2;
const META_SLOT_COUNT: usize = 2;
const META_SLOT_SIZE: usize = 512;
const META_SLOT_HEADER_LEN: usize = 20;
const META_SLOT_TRAILER_LEN: usize = 4;
const META_MAX_PAYLOAD: usize = META_SLOT_SIZE - META_SLOT_HEADER_LEN - META_SLOT_TRAILER_LEN;
const META_FILE_LEN: usize = META_SLOT_SIZE * META_SLOT_COUNT;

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
    #[serde(skip)]
    pub last_purged_node: Option<u64>,
    #[serde(skip)]
    pub committed_node: Option<u64>,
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
        self.last_purged_node = None;
    }

    /// The last purged log pointer as `(index, term)`.
    pub fn last_purged(&self) -> Option<(u64, u64)> {
        Some((self.last_purged_index?, self.last_purged_term?))
    }

    /// Persist the committed log pointer.
    pub fn set_committed(&mut self, index: u64, term: u64) {
        self.committed_index = Some(index);
        self.committed_term = Some(term);
        self.committed_node = None;
    }

    /// The committed log pointer as `(index, term)`.
    pub fn committed(&self) -> Option<(u64, u64)> {
        Some((self.committed_index?, self.committed_term?))
    }
}

/// Metadata file: v2 is two fixed 512-byte slots written alternately with pwrite and one fsync.
///
/// Slot layout: `[magic 4][version 2][reserved 2][seq 8][payload_len 4][payload][padding][crc32c 4]`.
/// The CRC covers bytes `4..508` of the slot. Loading also accepts legacy v1 files.
#[derive(Debug)]
struct SlotCache {
    initialized: bool,
    next_seq: u64,
    next_slot: usize,
}

#[derive(Debug, Clone)]
pub struct MetaStore {
    path: PathBuf,
    cache: Arc<Mutex<SlotCache>>,
}

impl MetaStore {
    /// Metadata store rooted at `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            cache: Arc::new(Mutex::new(SlotCache {
                initialized: false,
                next_seq: 1,
                next_slot: 0,
            })),
        }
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
        if bytes.len() >= META_MAGIC.len() && bytes[0..4] == META_MAGIC {
            if let Ok(mut cache) = self.cache.lock() {
                cache.initialized = true;
                cache.next_seq = 1;
                cache.next_slot = 0;
            }
            return load_v1(&bytes);
        }
        if bytes.len() < 14 {
            return Err(StoreError::CorruptMeta("meta file too short".into()));
        }
        if bytes.len() != META_FILE_LEN {
            return Err(StoreError::CorruptMeta("meta length mismatch".into()));
        }
        let mut best: Option<(u64, usize, PersistedMeta)> = None;
        for index in 0..META_SLOT_COUNT {
            let start = index * META_SLOT_SIZE;
            let slot = &bytes[start..start + META_SLOT_SIZE];
            if let Some((seq, meta)) = decode_slot(slot) {
                if best
                    .as_ref()
                    .map(|(best_seq, _, _)| seq > *best_seq)
                    .unwrap_or(true)
                {
                    best = Some((seq, index, meta));
                }
            }
        }
        match best {
            Some((seq, index, meta)) => {
                if let Ok(mut cache) = self.cache.lock() {
                    cache.initialized = true;
                    cache.next_seq = seq.saturating_add(1);
                    cache.next_slot = 1 - index;
                }
                Ok(meta)
            }
            None => Err(StoreError::CorruptMeta("no valid meta slot".into())),
        }
    }

    /// Durable metadata write using a dual-slot file, pwrite, and one fsync.
    pub fn store(&self, meta: &PersistedMeta) -> Result<(), StoreError> {
        self.store_with_context(meta, None)
    }

    pub(crate) fn store_with_context(
        &self,
        meta: &PersistedMeta,
        committed: Option<LogId<u64>>,
    ) -> Result<(), StoreError> {
        if let Some(parent) = self.path.parent() {
            seed_dir(parent)?;
        }
        let mut payload = postcard::to_allocvec(meta)
            .map_err(|e| StoreError::Serialization(format!("meta encode: {e}")))?;
        if meta.last_purged_node.is_some() || meta.committed_node.is_some() {
            payload = postcard::to_extend(&(meta.last_purged_node, meta.committed_node), payload)
                .map_err(|e| StoreError::Serialization(format!("meta leader encode: {e}")))?;
        }
        if payload.len() > META_MAX_PAYLOAD {
            return Err(StoreError::Serialization("meta payload too large".into()));
        }
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| StoreError::Io(std::io::Error::other("meta cache poisoned")))?;
        if !cache.initialized {
            let (next_seq, next_slot) = next_slot(&self.path)?;
            cache.next_seq = next_seq;
            cache.next_slot = next_slot;
            cache.initialized = true;
        }
        let (seq, slot_index) = (cache.next_seq, cache.next_slot);
        let slot = encode_slot(seq, &payload)?;
        let file = match OpenOptions::new().read(true).write(true).open(&self.path) {
            Ok(file) if file.metadata()?.len() == META_FILE_LEN as u64 => Some(file),
            Ok(_) => None,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(err) => return Err(err.into()),
        };
        if let Some(file) = file {
            pwrite_all(&file, (slot_index * META_SLOT_SIZE) as u64, &slot)?;
            let _sync = Timer::scope(Stage::MetaSlotSync, committed, 1);
            file.sync_all()?;
        } else {
            let mut bytes = vec![0; META_FILE_LEN];
            let offset = slot_index * META_SLOT_SIZE;
            bytes[offset..offset + META_SLOT_SIZE].copy_from_slice(&slot);
            atomic_write(&self.path, &bytes)?;
        }
        cache.next_seq = seq.saturating_add(1);
        cache.next_slot = 1 - slot_index;
        Ok(())
    }
}

fn load_v1(bytes: &[u8]) -> Result<PersistedMeta, StoreError> {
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

fn encode_slot(seq: u64, payload: &[u8]) -> Result<[u8; META_SLOT_SIZE], StoreError> {
    let len = u32::try_from(payload.len())
        .map_err(|_| StoreError::Serialization("meta payload too large".into()))?;
    if payload.len() > META_MAX_PAYLOAD {
        return Err(StoreError::Serialization("meta payload too large".into()));
    }
    let mut slot = [0u8; META_SLOT_SIZE];
    slot[0..4].copy_from_slice(&META_V2_MAGIC);
    slot[4..6].copy_from_slice(&META_V2_VERSION.to_le_bytes());
    slot[8..16].copy_from_slice(&seq.to_le_bytes());
    slot[16..20].copy_from_slice(&len.to_le_bytes());
    slot[META_SLOT_HEADER_LEN..META_SLOT_HEADER_LEN + payload.len()].copy_from_slice(payload);
    let crc_start = META_SLOT_SIZE - META_SLOT_TRAILER_LEN;
    let crc = crc32c::crc32c(&slot[4..crc_start]);
    slot[crc_start..].copy_from_slice(&crc.to_le_bytes());
    Ok(slot)
}

fn decode_slot(slot: &[u8]) -> Option<(u64, PersistedMeta)> {
    if slot.len() != META_SLOT_SIZE || slot[0..4] != META_V2_MAGIC {
        return None;
    }
    let version = u16::from_le_bytes([slot[4], slot[5]]);
    if version != META_V2_VERSION {
        return None;
    }
    let seq = u64::from_le_bytes(slot[8..16].try_into().ok()?);
    let len = u32::from_le_bytes(slot[16..20].try_into().ok()?) as usize;
    if len > META_MAX_PAYLOAD {
        return None;
    }
    let crc_start = META_SLOT_SIZE - META_SLOT_TRAILER_LEN;
    let stored = u32::from_le_bytes(slot[crc_start..].try_into().ok()?);
    let actual = crc32c::crc32c(&slot[4..crc_start]);
    if stored != actual {
        return None;
    }
    let (mut meta, remainder) = postcard::take_from_bytes::<PersistedMeta>(
        &slot[META_SLOT_HEADER_LEN..META_SLOT_HEADER_LEN + len],
    )
    .ok()?;
    if !remainder.is_empty() {
        let ((purged, committed), tail) =
            postcard::take_from_bytes::<(Option<u64>, Option<u64>)>(remainder).ok()?;
        if !tail.is_empty() {
            return None;
        }
        meta.last_purged_node = purged;
        meta.committed_node = committed;
    }
    Some((seq, meta))
}

fn next_slot(path: &Path) -> Result<(u64, usize), StoreError> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok((1, 0)),
        Err(err) => return Err(err.into()),
    };
    if bytes.len() == META_FILE_LEN {
        let mut best: Option<(u64, usize)> = None;
        for index in 0..META_SLOT_COUNT {
            let start = index * META_SLOT_SIZE;
            let slot = &bytes[start..start + META_SLOT_SIZE];
            if let Some((seq, _)) = decode_slot(slot) {
                if best
                    .as_ref()
                    .map(|(best_seq, _)| seq > *best_seq)
                    .unwrap_or(true)
                {
                    best = Some((seq, index));
                }
            }
        }
        if let Some((seq, index)) = best {
            return Ok((seq.saturating_add(1), 1 - index));
        }
    }
    Ok((1, 0))
}

pub(crate) fn pwrite_all(file: &File, offset: u64, bytes: &[u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(bytes, offset)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Seek, SeekFrom};
        let mut clone = file.try_clone()?;
        clone.seek(SeekFrom::Start(offset))?;
        clone.write_all(bytes)?;
        Ok(())
    }
}

fn seed_dir(dir: &Path) -> Result<(), StoreError> {
    fs::create_dir_all(dir)?;
    Ok(())
}

/// Write `bytes` to `path` using a same-directory temp file and rename.
pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    stage_write(path, bytes)?.publish()
}

pub(crate) struct StagedWrite {
    tmp: Option<PathBuf>,
    path: PathBuf,
}

impl StagedWrite {
    pub(crate) fn publish(mut self) -> Result<(), StoreError> {
        if let Some(tmp) = &self.tmp {
            fs::rename(tmp, &self.path)?;
            self.tmp = None;
        }
        sync_dir(
            self.path
                .parent()
                .ok_or_else(|| std::io::Error::other("staged path has no parent"))?,
        )
    }
}

impl Drop for StagedWrite {
    fn drop(&mut self) {
        if let Some(tmp) = &self.tmp {
            let _ = fs::remove_file(tmp);
        }
    }
}

pub(crate) fn stage_write(path: &Path, bytes: &[u8]) -> Result<StagedWrite, StoreError> {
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
    let mut file = File::create(&tmp)?;
    let stage = StagedWrite {
        tmp: Some(tmp),
        path: path.to_owned(),
    };
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(stage)
}

pub(crate) fn sync_dir(dir: &Path) -> Result<(), StoreError> {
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

    #[test]
    fn meta_v2_recovers_older_slot_and_rejects_both_corrupt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.meta");
        let store = MetaStore::new(&path);
        let mut first = PersistedMeta::default();
        first.set_vote(1, 1, true);
        store.store(&first).unwrap();
        let mut second = first.clone();
        second.set_committed(9, 2);
        store.store(&second).unwrap();
        assert_eq!(store.load().unwrap(), second);
        let bytes = fs::read(&path).unwrap();
        assert_eq!(bytes.len(), META_FILE_LEN);
        // Newest write alternates into slot 1.
        assert_eq!(&bytes[META_SLOT_SIZE..META_SLOT_SIZE + 4], &META_V2_MAGIC);

        // Corrupt newest slot: loader falls back to the previous valid slot.
        let mut corrupt_newest = bytes.clone();
        corrupt_newest[META_SLOT_SIZE + 30] ^= 0xff;
        fs::write(&path, &corrupt_newest).unwrap();
        assert_eq!(store.load().unwrap(), first);

        // A clean write after recovery targets the invalid slot and keeps the valid one.
        store.store(&second).unwrap();
        assert_eq!(store.load().unwrap(), second);

        // Corrupt both slots: fail closed.
        let mut corrupt_both = fs::read(&path).unwrap();
        corrupt_both[30] ^= 0xff;
        corrupt_both[META_SLOT_SIZE + 30] ^= 0xff;
        fs::write(&path, &corrupt_both).unwrap();
        assert!(matches!(store.load(), Err(StoreError::CorruptMeta(_))));
    }

    #[test]
    fn meta_loads_legacy_v1_and_upgrades_to_v2() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.meta");
        let store = MetaStore::new(&path);
        let mut legacy = PersistedMeta::default();
        legacy.set_vote(4, 1, false);
        legacy.set_committed(5, 2);
        let payload = postcard::to_allocvec(&legacy).unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&META_MAGIC);
        bytes.extend_from_slice(&META_VERSION.to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&payload);
        let crc = crc32c::crc32c(&bytes[4..]);
        bytes.extend_from_slice(&crc.to_le_bytes());
        fs::write(&path, &bytes).unwrap();
        assert_eq!(store.load().unwrap(), legacy);

        let mut upgraded = legacy.clone();
        upgraded.set_committed(10, 3);
        store.store(&upgraded).unwrap();
        assert_eq!(store.load().unwrap(), upgraded);
        assert_eq!(fs::read(&path).unwrap().len(), META_FILE_LEN);
    }
}
