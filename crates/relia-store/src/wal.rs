//! Framed append-only write-ahead log with CRC32C and torn-tail recovery.
//!
//! File header (16 bytes, little-endian):
//! `[magic u32 = 0x52454C31][version u16 = 1][shard_id u16][reserved u32 = 0][header crc32c u32]`.
//!
//! Frame: `[payload_len u32][seq u64][term u64][record_type u16][payload][crc32c u32]`.
//! The frame CRC covers bytes from `seq` through the payload.
//! Tag bit 15 means the payload starts with an eight-byte little-endian Raft leader id.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};

use relia_types::Seq;
use serde::{Deserialize, Serialize};

use crate::diagnostics::{Stage, Timer};
use crate::error::StoreError;
use crate::meta::{atomic_write, pwrite_all, sync_dir};
use crate::raft::wal_log_id;

const WAL_PREALLOC_BYTES: u64 = 1024 * 1024;
const LEADER_ID_FLAG: u16 = 1 << 15;
const LEADER_ID_LEN: usize = 8;

/// WAL magic as documented in `docs/22-database-contracts.md`.
pub const WAL_MAGIC: u32 = 0x5245_4C31;
/// WAL format version written by this build.
pub const WAL_VERSION: u16 = 1;
/// 16-byte file header.
pub const WAL_HEADER_LEN: usize = 16;
/// 22-byte frame header before the payload.
pub const FRAME_HEADER_LEN: usize = 22;
/// 4-byte trailing CRC.
pub const FRAME_TRAILER_LEN: usize = 4;
/// Upper bound that protects recovery from a corrupt length field.
pub const MAX_FRAME_PAYLOAD: u32 = 64 * 1024 * 1024;
const MAX_SNAPSHOT_TAIL_BYTES: u64 = 128 * 1024 * 1024;

/// Log record kind stored in the WAL frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordType {
    Command = 1,
    Noop = 2,
    Membership = 3,
    SnapshotMarker = 4,
}

impl RecordType {
    /// Decode the numeric frame tag.
    pub const fn from_u16(value: u16) -> Option<Self> {
        match value {
            1 => Some(Self::Command),
            2 => Some(Self::Noop),
            3 => Some(Self::Membership),
            4 => Some(Self::SnapshotMarker),
            _ => None,
        }
    }

    /// Numeric frame tag.
    pub const fn as_u16(self) -> u16 {
        self as u16
    }
}

/// One durable log record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalEntry {
    pub seq: Seq,
    pub term: u64,
    pub leader_node_id: Option<u64>,
    pub record_type: RecordType,
    pub payload: Vec<u8>,
}

impl WalEntry {
    /// Construct a log record.
    pub fn new(seq: Seq, term: u64, record_type: RecordType, payload: Vec<u8>) -> Self {
        Self {
            seq,
            term,
            leader_node_id: None,
            record_type,
            payload,
        }
    }

    fn encoded_payload_len(&self) -> usize {
        self.payload.len() + self.leader_node_id.map_or(0, |_| LEADER_ID_LEN)
    }
}

/// Outcome of opening a WAL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WalOpenInfo {
    /// Whether a partial or bad-CRC tail was discarded on open.
    pub torn_tail_recovered: bool,
    /// Number of valid frames loaded.
    pub frames: usize,
}

/// Append-only WAL handle. Every append is followed by `sync_all` before returning.
#[derive(Debug)]
pub struct Wal {
    path: PathBuf,
    file: File,
    shard_id: u32,
    entries: Vec<WalEntry>,
    offsets: Vec<u64>,
    next_offset: u64,
    preallocated_end: u64,
    encode_buf: Vec<u8>,
    torn_tail_recovered: bool,
}

pub(crate) struct SnapshotTail {
    file: File,
    offset: u64,
    len: usize,
    shard_id: u32,
}

impl SnapshotTail {
    pub(crate) fn read(mut self) -> Result<Vec<WalEntry>, StoreError> {
        let mut bytes = encode_header(self.shard_id as u16);
        bytes.resize(WAL_HEADER_LEN + self.len, 0);
        self.file.seek(SeekFrom::Start(self.offset))?;
        self.file.read_exact(&mut bytes[WAL_HEADER_LEN..])?;
        let decoded = decode_wal_bytes(&bytes, self.shard_id)?;
        if decoded.torn_tail {
            return Err(StoreError::CorruptLog(
                "torn snapshot replay interval".into(),
            ));
        }
        Ok(decoded.entries)
    }
}

impl Wal {
    /// Open or create a WAL for `shard_id` at `path`.
    ///
    /// A short frame or bad CRC at EOF is discarded and the file is truncated to the last valid
    /// frame. A bad CRC or invalid tag before EOF is `CORRUPT_LOG` and fails closed.
    pub fn open(path: impl Into<PathBuf>, shard_id: u32) -> Result<Self, StoreError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let shard_u16 = u16::try_from(shard_id).map_err(|_| StoreError::ShardMismatch {
            file: 0,
            requested: shard_id,
        })?;

        let bytes_opt = match fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(err) => return Err(err.into()),
        };

        let (file, entries, offsets, next_offset, torn) = match bytes_opt {
            None => {
                let mut file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&path)?;
                let header = encode_header(shard_u16);
                file.write_all(&header)?;
                file.sync_all()?;
                sync_dir(
                    path.parent()
                        .filter(|dir| !dir.as_os_str().is_empty())
                        .unwrap_or(Path::new(".")),
                )?;
                (file, Vec::new(), Vec::new(), WAL_HEADER_LEN as u64, false)
            }
            Some(bytes) => {
                let decoded = decode_wal_bytes(&bytes, shard_id)?;
                let file = OpenOptions::new().read(true).write(true).open(&path)?;
                if decoded.torn_tail {
                    file.set_len(decoded.valid_len)?;
                    file.sync_all()?;
                }
                (
                    file,
                    decoded.entries,
                    decoded.offsets,
                    decoded.valid_len,
                    decoded.torn_tail,
                )
            }
        };
        let preallocated_end = next_offset;
        Ok(Self {
            path,
            file,
            shard_id,
            entries,
            offsets,
            next_offset,
            preallocated_end,
            encode_buf: Vec::new(),
            torn_tail_recovered: torn,
        })
    }

    /// Whether a torn tail was recovered when the WAL was opened.
    pub const fn torn_tail_recovered(&self) -> bool {
        self.torn_tail_recovered
    }

    /// Shard id bound to this WAL.
    pub const fn shard_id(&self) -> u32 {
        self.shard_id
    }

    /// Number of valid frames currently in the log.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the log is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// All valid entries in sequence order.
    pub fn entries(&self) -> &[WalEntry] {
        &self.entries
    }

    /// First and last sequence numbers, if any.
    pub fn seq_bounds(&self) -> Option<(u64, u64)> {
        match (self.entries.first(), self.entries.last()) {
            (Some(first), Some(last)) => Some((first.seq.get(), last.seq.get())),
            _ => None,
        }
    }

    pub(crate) fn pin_snapshot_tail(
        &self,
        first: u64,
        last: openraft::LogId<u64>,
    ) -> Result<SnapshotTail, StoreError> {
        let start = self.entries.partition_point(|e| e.seq.get() < first);
        let end = self.entries.partition_point(|e| e.seq.get() <= last.index);
        if start >= end
            || self.entries[start].seq.get() != first
            || wal_log_id(&self.entries[end - 1]) != last
        {
            return Err(StoreError::CorruptLog(
                "snapshot replay interval is missing".into(),
            ));
        }
        let offset = self.offsets[start];
        let len = self.offsets.get(end).copied().unwrap_or(self.next_offset) - offset;
        if len > MAX_SNAPSHOT_TAIL_BYTES {
            return Err(StoreError::CorruptLog(format!(
                "snapshot replay interval exceeds {MAX_SNAPSHOT_TAIL_BYTES} bytes"
            )));
        }
        // A purge renames the WAL; this descriptor keeps its old inode readable.
        Ok(SnapshotTail {
            file: File::open(&self.path)?,
            offset,
            len: len as usize,
            shard_id: self.shard_id,
        })
    }

    /// Read entries in `[start, end)`.
    pub fn read_range(&self, start: u64, end: u64) -> Vec<WalEntry> {
        if start >= end {
            return Vec::new();
        }
        self.read_bounds(start..end)
    }

    /// Read entries matching a Rust range of sequence numbers.
    pub fn read_bounds<R: RangeBounds<u64>>(&self, range: R) -> Vec<WalEntry> {
        let start = match range.start_bound() {
            Bound::Included(value) => self.entries.partition_point(|e| e.seq.get() < *value),
            Bound::Excluded(value) => self.entries.partition_point(|e| e.seq.get() <= *value),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(value) => self.entries.partition_point(|e| e.seq.get() <= *value),
            Bound::Excluded(value) => self.entries.partition_point(|e| e.seq.get() < *value),
            Bound::Unbounded => self.entries.len(),
        };
        if start >= end {
            return Vec::new();
        }
        self.entries[start..end].to_vec()
    }

    /// Append one record and fsync before returning.
    pub fn append(&mut self, entry: WalEntry) -> Result<(), StoreError> {
        self.append_batch(&[entry])
    }

    /// Append a consecutive batch and issue one fsync before returning.
    pub fn append_batch(&mut self, entries: &[WalEntry]) -> Result<(), StoreError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut expected = self.entries.last().map(|e| e.seq.get() + 1);
        for entry in entries {
            let seq = entry.seq.get();
            if let Some(want) = expected {
                if seq != want {
                    return Err(StoreError::NonContiguous {
                        expected: want,
                        got: seq,
                    });
                }
            }
            if entry.payload.len() > MAX_FRAME_PAYLOAD as usize {
                return Err(StoreError::FrameTooLarge(entry.payload.len() as u32));
            }
            expected = Some(seq + 1);
        }

        let encode = Timer::start();
        let total_bytes: usize = entries
            .iter()
            .map(|entry| FRAME_HEADER_LEN + entry.encoded_payload_len() + FRAME_TRAILER_LEN)
            .sum();
        let mut encoded = std::mem::take(&mut self.encode_buf);
        encoded.clear();
        if encoded.capacity() < total_bytes {
            encoded.reserve(total_bytes - encoded.capacity());
        }
        let mut new_offsets = Vec::with_capacity(entries.len());
        let base_offset = self.next_offset;
        let mut cursor = base_offset;
        for entry in entries {
            new_offsets.push(cursor);
            let before = encoded.len();
            encode_frame_into(entry, &mut encoded)?;
            cursor += (encoded.len() - before) as u64;
        }
        let encode = encode.stop();
        let write = Timer::start();
        self.ensure_preallocated(cursor)?;
        pwrite_all(&self.file, base_offset, &encoded)?;
        let write = write.stop();
        let sync = Timer::start();
        self.file.sync_all()?;
        let sync = sync.stop();
        self.entries.reserve(entries.len());
        self.offsets.reserve(entries.len());
        self.entries.extend_from_slice(entries);
        self.offsets.extend(new_offsets);
        self.next_offset = cursor;
        self.encode_buf = encoded;
        let id = entries.last().map(wal_log_id);
        #[cfg(feature = "fresh-trace")]
        if crate::diagnostics::fresh::active() {
            use crate::diagnostics::fresh::{endpoints, log_key, record, Event};
            if let (Some(encode), Some(write), Some(sync)) =
                (endpoints(encode), endpoints(write), endpoints(sync))
            {
                for entry in entries {
                    record(Event::Wal {
                        log: log_key(wal_log_id(entry)),
                        entries: entries.len(),
                        encode,
                        write,
                        sync,
                    });
                }
            }
        }
        encode.record(Stage::WalEncode, id, entries.len());
        write.record(Stage::WalWrite, id, entries.len());
        sync.record(Stage::WalSync, id, entries.len());
        Ok(())
    }

    /// Truncate entries from `seq` inclusive onward (openraft conflict truncation).
    ///
    /// Returns the number of removed entries. If no entry has `seq >= target`, this is a no-op.
    pub fn truncate_from(&mut self, seq: Seq) -> Result<usize, StoreError> {
        let index = self
            .entries
            .iter()
            .position(|e| e.seq >= seq)
            .unwrap_or(self.entries.len());
        if index == self.entries.len() {
            return Ok(0);
        }
        let new_len = if index == 0 {
            WAL_HEADER_LEN as u64
        } else {
            self.offsets[index]
        };
        self.file.set_len(new_len)?;
        self.file.sync_all()?;
        let removed = self.entries.len() - index;
        self.entries.truncate(index);
        self.offsets.truncate(index);
        self.next_offset = new_len;
        self.preallocated_end = new_len;
        Ok(removed)
    }

    /// Purge entries up to and including `seq`.
    ///
    /// Returns the last removed `(seq, term)` so callers can persist the purged pointer.
    pub fn purge_upto(&mut self, seq: Seq) -> Result<Option<(Seq, u64)>, StoreError> {
        let keep_start = self
            .entries
            .iter()
            .position(|e| e.seq > seq)
            .unwrap_or(self.entries.len());
        if keep_start == 0 {
            return Ok(None);
        }
        let removed_last = self.entries[keep_start - 1].clone();
        let remaining: Vec<WalEntry> = self.entries[keep_start..].to_vec();

        let mut bytes = encode_header(self.shard_id as u16);
        let mut offsets = Vec::with_capacity(remaining.len());
        let mut cursor = WAL_HEADER_LEN as u64;
        for entry in &remaining {
            offsets.push(cursor);
            let frame = encode_frame(entry)?;
            cursor += frame.len() as u64;
            bytes.extend_from_slice(&frame);
        }
        // Rewriting under a temp file and rename keeps the WAL file all-or-nothing.
        atomic_write(&self.path, &bytes)?;
        let file = OpenOptions::new().read(true).write(true).open(&self.path)?;
        self.file = file;
        self.entries = remaining;
        self.offsets = offsets;
        self.next_offset = cursor;
        self.preallocated_end = cursor;
        Ok(Some((removed_last.seq, removed_last.term)))
    }

    /// Path on disk.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn ensure_preallocated(&mut self, cursor: u64) -> Result<(), StoreError> {
        if self.preallocated_end == u64::MAX || cursor <= self.preallocated_end {
            return Ok(());
        }
        let target = cursor.saturating_add(WAL_PREALLOC_BYTES);
        if target <= self.preallocated_end {
            return Ok(());
        }
        let start = self.preallocated_end.max(WAL_HEADER_LEN as u64);
        let len = target.saturating_sub(start);
        #[cfg(target_os = "linux")]
        {
            match rustix::fs::fallocate(
                &self.file,
                rustix::fs::FallocateFlags::KEEP_SIZE,
                start,
                len,
            ) {
                Ok(()) => self.preallocated_end = target,
                Err(_) => self.preallocated_end = u64::MAX,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (start, len);
            self.preallocated_end = u64::MAX;
        }
        Ok(())
    }

    /// Force the WAL file to durable storage.
    pub fn sync(&mut self) -> Result<(), StoreError> {
        self.file.sync_all()?;
        Ok(())
    }
}

/// Result of decoding a WAL byte buffer without touching the filesystem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedWal {
    pub entries: Vec<WalEntry>,
    pub offsets: Vec<u64>,
    pub torn_tail: bool,
    pub valid_len: u64,
}

/// Pure WAL decoder used by `Wal::open` and fuzz targets.
pub fn decode_wal_bytes(bytes: &[u8], shard_id: u32) -> Result<DecodedWal, StoreError> {
    let _ = u16::try_from(shard_id).map_err(|_| StoreError::ShardMismatch {
        file: 0,
        requested: shard_id,
    })?;
    if bytes.len() < WAL_HEADER_LEN {
        return Err(StoreError::InvalidHeader("file shorter than header".into()));
    }
    let header = &bytes[..WAL_HEADER_LEN];
    validate_header(header, shard_id)?;

    let mut torn = false;
    let mut entries = Vec::new();
    let mut offsets = Vec::new();
    let mut cursor = WAL_HEADER_LEN;
    let mut last_seq: Option<u64> = None;
    loop {
        if cursor == bytes.len() {
            break;
        }
        let remaining = bytes.len() - cursor;
        if remaining < FRAME_HEADER_LEN + FRAME_TRAILER_LEN {
            torn = true;
            break;
        }
        let len = u32::from_le_bytes([
            bytes[cursor],
            bytes[cursor + 1],
            bytes[cursor + 2],
            bytes[cursor + 3],
        ]);
        if len > MAX_FRAME_PAYLOAD {
            return Err(StoreError::CorruptLog(format!(
                "frame length {len} exceeds limit at offset {cursor}"
            )));
        }
        let frame_len = FRAME_HEADER_LEN
            .checked_add(len as usize)
            .and_then(|v| v.checked_add(FRAME_TRAILER_LEN))
            .ok_or_else(|| StoreError::CorruptLog("frame length overflow".into()))?;
        let frame_end = cursor
            .checked_add(frame_len)
            .ok_or_else(|| StoreError::CorruptLog("frame offset overflow".into()))?;
        if frame_end > bytes.len() {
            torn = true;
            break;
        }
        let crc_start = cursor + 4;
        let crc_end = frame_end - FRAME_TRAILER_LEN;
        let stored = u32::from_le_bytes([
            bytes[crc_end],
            bytes[crc_end + 1],
            bytes[crc_end + 2],
            bytes[crc_end + 3],
        ]);
        let actual = crc32c::crc32c(&bytes[crc_start..crc_end]);
        if stored != actual {
            if frame_end == bytes.len() {
                torn = true;
                break;
            }
            return Err(StoreError::CorruptLog(format!(
                "crc mismatch at offset {cursor}"
            )));
        }
        let seq = u64::from_le_bytes(
            bytes[cursor + 4..cursor + 12]
                .try_into()
                .map_err(|_| StoreError::CorruptLog("seq slice".into()))?,
        );
        let term = u64::from_le_bytes(
            bytes[cursor + 12..cursor + 20]
                .try_into()
                .map_err(|_| StoreError::CorruptLog("term slice".into()))?,
        );
        let tag = u16::from_le_bytes([bytes[cursor + 20], bytes[cursor + 21]]);
        let record_type = RecordType::from_u16(tag & !LEADER_ID_FLAG)
            .ok_or_else(|| StoreError::CorruptLog(format!("unknown record type {tag}")))?;
        if let Some(prev) = last_seq {
            if seq != prev.saturating_add(1) {
                return Err(StoreError::CorruptLog(format!(
                    "non-contiguous seq: {prev} then {seq}"
                )));
            }
        }
        last_seq = Some(seq);
        let mut body = &bytes[cursor + FRAME_HEADER_LEN..crc_end];
        let leader_node_id = if tag & LEADER_ID_FLAG != 0 {
            let (id, payload) = body.split_at_checked(LEADER_ID_LEN).ok_or_else(|| {
                StoreError::CorruptLog(format!("missing leader id at offset {cursor}"))
            })?;
            body = payload;
            Some(u64::from_le_bytes(id.try_into().map_err(|_| {
                StoreError::CorruptLog("invalid leader id length".into())
            })?))
        } else {
            None
        };
        entries.push(WalEntry {
            seq: Seq::new(seq),
            term,
            leader_node_id,
            record_type,
            payload: body.to_vec(),
        });
        offsets.push(cursor as u64);
        cursor = frame_end;
    }
    Ok(DecodedWal {
        entries,
        offsets,
        torn_tail: torn,
        valid_len: cursor as u64,
    })
}

fn encode_header(shard_id: u16) -> Vec<u8> {
    let mut header = vec![0u8; WAL_HEADER_LEN];
    header[0..4].copy_from_slice(&WAL_MAGIC.to_le_bytes());
    header[4..6].copy_from_slice(&WAL_VERSION.to_le_bytes());
    header[6..8].copy_from_slice(&shard_id.to_le_bytes());
    header[8..12].copy_from_slice(&0u32.to_le_bytes());
    let crc = crc32c::crc32c(&header[0..12]);
    header[12..16].copy_from_slice(&crc.to_le_bytes());
    header
}

fn validate_header(header: &[u8], requested_shard: u32) -> Result<(), StoreError> {
    let magic = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    if magic != WAL_MAGIC {
        return Err(StoreError::InvalidHeader(format!(
            "bad magic {magic:#010x}"
        )));
    }
    let version = u16::from_le_bytes([header[4], header[5]]);
    if version != WAL_VERSION {
        return Err(StoreError::UnsupportedVersion(version));
    }
    let stored_crc = u32::from_le_bytes([header[12], header[13], header[14], header[15]]);
    let actual_crc = crc32c::crc32c(&header[0..12]);
    if stored_crc != actual_crc {
        return Err(StoreError::InvalidHeader("header crc mismatch".into()));
    }
    let file_shard = u32::from(u16::from_le_bytes([header[6], header[7]]));
    if file_shard != requested_shard {
        return Err(StoreError::ShardMismatch {
            file: file_shard,
            requested: requested_shard,
        });
    }
    Ok(())
}

fn encode_frame(entry: &WalEntry) -> Result<Vec<u8>, StoreError> {
    let total = FRAME_HEADER_LEN + entry.encoded_payload_len() + FRAME_TRAILER_LEN;
    let mut frame = Vec::with_capacity(total);
    encode_frame_into(entry, &mut frame)?;
    Ok(frame)
}

fn encode_frame_into(entry: &WalEntry, frame: &mut Vec<u8>) -> Result<(), StoreError> {
    let payload_len = u32::try_from(entry.encoded_payload_len())
        .map_err(|_| StoreError::FrameTooLarge(u32::MAX))?;
    if payload_len > MAX_FRAME_PAYLOAD {
        return Err(StoreError::FrameTooLarge(payload_len));
    }
    let start = frame.len();
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&entry.seq.get().to_le_bytes());
    frame.extend_from_slice(&entry.term.to_le_bytes());
    let tag = entry.record_type.as_u16() | entry.leader_node_id.map_or(0, |_| LEADER_ID_FLAG);
    frame.extend_from_slice(&tag.to_le_bytes());
    if let Some(node_id) = entry.leader_node_id {
        frame.extend_from_slice(&node_id.to_le_bytes());
    }
    frame.extend_from_slice(&entry.payload);
    let crc = crc32c::crc32c(&frame[start + 4..]);
    frame.extend_from_slice(&crc.to_le_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn entry(seq: u64, term: u64, bytes: &[u8]) -> WalEntry {
        WalEntry::new(Seq::new(seq), term, RecordType::Command, bytes.to_vec())
    }

    #[test]
    fn append_read_and_reopen_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        {
            let mut wal = Wal::open(&path, 0).unwrap();
            assert_eq!(wal.len(), 0);
            assert!(!wal.torn_tail_recovered());
            wal.append(entry(1, 1, b"one")).unwrap();
            wal.append_batch(&[entry(2, 1, b"two"), entry(3, 2, b"three")])
                .unwrap();
            assert_eq!(wal.seq_bounds(), Some((1, 3)));
            assert_eq!(wal.read_range(2, 4).len(), 2);
            assert_eq!(wal.read_bounds(2..=3).len(), 2);
            assert_eq!(wal.read_bounds(..).len(), 3);
        }
        let wal = Wal::open(&path, 0).unwrap();
        assert_eq!(wal.len(), 3);
        assert!(!wal.torn_tail_recovered());
        assert_eq!(wal.entries()[2].payload, b"three");
        assert_eq!(wal.entries()[2].term, 2);
    }

    #[test]
    fn torn_tail_is_discarded_and_concatenation_continues() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        {
            let mut wal = Wal::open(&path, 0).unwrap();
            wal.append(entry(1, 1, b"one")).unwrap();
            wal.append(entry(2, 1, b"two")).unwrap();
        }
        let mut raw = OpenOptions::new().append(true).open(&path).unwrap();
        // A partial length + header with no payload or CRC.
        raw.write_all(&[40, 0, 0, 0, 9, 9, 9]).unwrap();
        drop(raw);

        let mut wal = Wal::open(&path, 0).unwrap();
        assert!(wal.torn_tail_recovered());
        assert_eq!(wal.len(), 2);

        // New appends after recovery must be readable.
        wal.append(entry(3, 2, b"three")).unwrap();
        drop(wal);
        let reopened = Wal::open(&path, 0).unwrap();
        assert!(!reopened.torn_tail_recovered());
        assert_eq!(reopened.len(), 3);
        assert_eq!(reopened.entries()[2].seq, Seq::new(3));
    }

    #[test]
    fn bad_crc_at_eof_is_torn_tail_but_mid_log_is_corrupt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        {
            let mut wal = Wal::open(&path, 0).unwrap();
            wal.append(entry(1, 1, b"one")).unwrap();
            wal.append(entry(2, 1, b"two")).unwrap();
        }
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        let corrupted_eof = dir.path().join("eof.log");
        fs::write(&corrupted_eof, &bytes).unwrap();
        let wal = Wal::open(&corrupted_eof, 0).unwrap();
        assert!(wal.torn_tail_recovered());
        assert_eq!(wal.len(), 1);

        // Corrupt the first frame's CRC while a later frame follows.
        let mut bytes = fs::read(&path).unwrap();
        bytes[WAL_HEADER_LEN + 5] ^= 0xff;
        let corrupted_mid = dir.path().join("mid.log");
        fs::write(&corrupted_mid, &bytes).unwrap();
        let result = Wal::open(&corrupted_mid, 0);
        assert!(matches!(result, Err(StoreError::CorruptLog(_))));
    }

    #[test]
    fn header_and_shard_mismatch_fail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        {
            let mut wal = Wal::open(&path, 3).unwrap();
            wal.append(entry(1, 1, b"one")).unwrap();
        }
        assert!(matches!(
            Wal::open(&path, 4),
            Err(StoreError::ShardMismatch {
                file: 3,
                requested: 4
            })
        ));
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 0xff;
        let bad = dir.path().join("bad.log");
        fs::write(&bad, bytes).unwrap();
        assert!(matches!(
            Wal::open(&bad, 3),
            Err(StoreError::InvalidHeader(_))
        ));
    }

    #[test]
    fn truncate_and_purge_are_durable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let mut wal = Wal::open(&path, 0).unwrap();
        for seq in 1..=5 {
            wal.append(entry(seq, 1, format!("e{seq}").as_bytes()))
                .unwrap();
        }
        assert_eq!(wal.truncate_from(Seq::new(4)).unwrap(), 2);
        assert_eq!(wal.seq_bounds(), Some((1, 3)));
        let purged = wal.purge_upto(Seq::new(2)).unwrap();
        assert_eq!(purged, Some((Seq::new(2), 1)));
        assert_eq!(wal.seq_bounds(), Some((3, 3)));
        // Appending just after purge continues contiguously.
        wal.append(entry(4, 2, b"e4")).unwrap();
        drop(wal);

        let reopened = Wal::open(&path, 0).unwrap();
        assert_eq!(reopened.seq_bounds(), Some((3, 4)));
        assert_eq!(reopened.entries()[0].payload, b"e3");
        assert_eq!(reopened.entries()[1].payload, b"e4");
    }

    #[test]
    fn range_reads_respect_purge_truncate_and_nonzero_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let mut wal = Wal::open(&path, 0).unwrap();
        for seq in 10..=20 {
            wal.append(entry(seq, 1, b"x")).unwrap();
        }
        assert_eq!(wal.seq_bounds(), Some((10, 20)));
        assert_eq!(
            wal.read_range(12, 15)
                .iter()
                .map(|e| e.seq.get())
                .collect::<Vec<_>>(),
            vec![12, 13, 14]
        );
        assert_eq!(
            wal.read_bounds(12..=14)
                .iter()
                .map(|e| e.seq.get())
                .collect::<Vec<_>>(),
            vec![12, 13, 14]
        );
        assert_eq!(
            wal.read_bounds((Bound::Excluded(12), Bound::Unbounded))
                .iter()
                .map(|e| e.seq.get())
                .collect::<Vec<_>>(),
            vec![13, 14, 15, 16, 17, 18, 19, 20]
        );
        assert!(wal.read_range(1, 5).is_empty());
        assert!(wal.read_range(21, 30).is_empty());

        wal.purge_upto(Seq::new(14)).unwrap();
        assert_eq!(wal.seq_bounds(), Some((15, 20)));
        assert_eq!(
            wal.read_range(10, 17)
                .iter()
                .map(|e| e.seq.get())
                .collect::<Vec<_>>(),
            vec![15, 16]
        );
        wal.truncate_from(Seq::new(18)).unwrap();
        assert_eq!(wal.seq_bounds(), Some((15, 17)));
        assert_eq!(
            wal.read_bounds(16..)
                .iter()
                .map(|e| e.seq.get())
                .collect::<Vec<_>>(),
            vec![16, 17]
        );
        assert_eq!(
            wal.read_bounds(..=16)
                .iter()
                .map(|e| e.seq.get())
                .collect::<Vec<_>>(),
            vec![15, 16]
        );
    }

    #[test]
    fn non_contiguous_append_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let mut wal = Wal::open(&path, 0).unwrap();
        wal.append(entry(1, 1, b"one")).unwrap();
        assert!(matches!(
            wal.append(entry(3, 1, b"three")),
            Err(StoreError::NonContiguous {
                expected: 2,
                got: 3
            })
        ));
        assert_eq!(wal.len(), 1);
    }
    #[test]
    fn decoder_never_panics_on_truncations_and_bitflips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.log");
        {
            let mut wal = Wal::open(&path, 0).unwrap();
            wal.append(entry(1, 1, b"alpha")).unwrap();
            wal.append(entry(2, 1, b"beta-payload")).unwrap();
            wal.append(entry(3, 2, b"gamma")).unwrap();
        }
        let original = fs::read(&path).unwrap();
        let fuzz_dir = tempfile::tempdir().unwrap();
        // Every truncation point from empty file to full frame.
        for cut in 0..=original.len() {
            let candidate = fuzz_dir.path().join("cut.log");
            fs::write(&candidate, &original[..cut]).unwrap();
            let _ = Wal::open(&candidate, 0);
        }
        // Every single-byte bit flip (8 masks per byte) must return Ok or Err, never panic.
        for index in 0..original.len() {
            for mask in [0x01u8, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80] {
                let mut bytes = original.clone();
                bytes[index] ^= mask;
                let candidate = fuzz_dir.path().join("flip.log");
                fs::write(&candidate, &bytes).unwrap();
                let result = Wal::open(&candidate, 0);
                if let Ok(wal) = result {
                    for record in wal.entries() {
                        assert!(!record.payload.is_empty());
                    }
                }
            }
        }
    }
}
