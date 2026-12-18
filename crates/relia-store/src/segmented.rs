//! Linux-only storage experiment. A directory at `wal.log` fences unmodified legacy readers.

mod install;
mod journal;
#[cfg(test)]
mod layout_tests;
mod raft_adapter;
mod writer;

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use openraft::{Entry, LogId, Vote};
use rustix::fs::{flock, FlockOperation};
use serde::Serialize;
use tokio::sync::watch;

use crate::core_state::DurableSnapshot;
use crate::meta::sync_dir;
use crate::raft::{entry_to_wal, wal_to_entry};
use crate::{CoreStateMachine, PersistedMeta, ReliaRaftConfig, StoreError, WalEntry};
pub(crate) use install::{disk_stamp, InstallIntent, SnapshotStamp, MAX_SNAPSHOT_FILE};
use journal::{Event, Journal};
use writer::{CommitMode, LogicalState, Writer};

/// Selected at initialization; changing arms requires a fresh fixture.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentedMode {
    Strict,
    Piggyback,
}

/// Source proof, collected without opening a writer or changing a stopped copy.
#[derive(Debug)]
pub struct FixtureProof {
    pub clean: bool,
    pub committed: Option<LogId<u64>>,
    pub persisted_hint: Option<LogId<u64>>,
    pub last_log_id: Option<LogId<u64>>,
    pub meta: PersistedMeta,
    pub entries: Vec<WalEntry>,
}

/// Reuse the Raft adapter's entry decoding when replaying a stopped copy.
pub fn fixture_replay_entry(entry: WalEntry) -> Result<Entry<ReliaRaftConfig>, StoreError> {
    wal_to_entry(entry)
}

#[derive(Debug, Serialize)]
struct CleanCut {
    shard: u32,
    applied: Option<LogId<u64>>,
    local_tip: Option<LogId<u64>>,
    purged: Option<LogId<u64>>,
    vote: Option<Vote<u64>>,
}

fn invalid(msg: &str) -> StoreError {
    StoreError::CorruptLog(msg.into())
}

fn identity(shard: u32, mode: SegmentedMode) -> [u8; 16] {
    let mut bytes = *b"RLSF\x03\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";
    bytes[6] = u8::from(mode == SegmentedMode::Piggyback);
    bytes[8..12].copy_from_slice(&shard.to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..12]);
    bytes[12..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

fn bounded_read(path: &Path, max: usize) -> Result<Vec<u8>, StoreError> {
    let m = fs::symlink_metadata(path)?;
    if !m.is_file() || m.len() > max as u64 {
        return Err(invalid("invalid fixture metadata file type or size"));
    }
    let mut bytes = vec![];
    File::open(path)?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 != m.len() {
        return Err(invalid("fixture metadata size changed"));
    }
    Ok(bytes)
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(bytes)?;
    Ok(file.sync_all()?)
}

fn lock_root(root: &Path, op: FlockOperation) -> Result<File, StoreError> {
    if !fs::symlink_metadata(root)?.is_dir() {
        return Err(invalid("fixture root must be a directory"));
    }
    let fd = File::open(root)?;
    flock(&fd, op).map_err(std::io::Error::from)?;
    Ok(fd)
}

// Only existing node sidecars may coexist with the fence. A regular wal.log or wal.meta is legacy.
fn layout(root: &Path, shard: u32) -> Result<SegmentedMode, StoreError> {
    for e in root.read_dir()? {
        let e = e?;
        let ty = e.file_type()?;
        match e.file_name().to_str() {
            Some("wal.log" | "export" | "fixture-compliance") if ty.is_dir() => (),
            Some("snapshot.bin" | ".snapshot.bin.tmp")
                if ty.is_file() && e.metadata()?.len() <= MAX_SNAPSHOT_FILE => {}
            _ => return Err(invalid("legacy, mixed, or unrecognized fixture root")),
        }
    }
    let fence = root.join("wal.log");
    for e in fence.read_dir()? {
        let e = e?;
        let ty = e.file_type()?;
        match e.file_name().to_str() {
            Some("segments") if ty.is_dir() => (),
            Some("identity" | "clean") if ty.is_file() => (),
            _ => return Err(invalid("unknown segmented fixture component")),
        }
    }
    let bytes = bounded_read(&fence.join("identity"), 16)?;
    [SegmentedMode::Strict, SegmentedMode::Piggyback]
        .into_iter()
        .find(|mode| bytes == identity(shard, *mode))
        .ok_or_else(|| invalid("fixture identity, version, shard or checksum mismatch"))
}

fn ordered(a: LogId<u64>, b: LogId<u64>) -> bool {
    a == b
        || (a.index < b.index
            && (a.leader_id == b.leader_id || a.leader_id.term < b.leader_id.term))
}

fn proven_cut(
    state: &LogicalState,
    snapshot: Option<LogId<u64>>,
) -> Result<Option<LogId<u64>>, StoreError> {
    let purged = state.log_state().last_purged_log_id;
    if purged.is_some_and(|p| !snapshot.is_some_and(|s| ordered(p, s))) {
        return Err(invalid("no matching snapshot covers fixture purge"));
    }
    let hint = state.persisted_hint();
    if let Some(s) = snapshot {
        if state
            .read_entries(s.index..=s.index)
            .first()
            .is_some_and(|e| e.log_id != s)
            || hint.is_some_and(|h| !ordered(h, s) && !ordered(s, h))
        {
            return Err(invalid("snapshot conflicts with fixture log or hint"));
        }
        if hint.is_none_or(|h| h.index < s.index) {
            return Ok(Some(s));
        }
    }
    Ok(hint)
}

fn clean_cut(shard: u32, state: &LogicalState, committed: Option<LogId<u64>>) -> CleanCut {
    let log = state.log_state();
    CleanCut {
        shard,
        applied: committed,
        local_tip: log.last_log_id,
        purged: log.last_purged_log_id,
        vote: state.read_vote(),
    }
}

fn clean_bytes(root: &Path, cut: &CleanCut) -> Result<Vec<u8>, StoreError> {
    // Different fresh fixtures can have identical votes and log IDs.
    let genesis = bounded_read(&root.join("wal.log/segments/genesis"), 48)?;
    let mut prefix = b"RLCL\x01".to_vec();
    prefix.extend_from_slice(blake3::hash(&genesis).as_bytes());
    let mut bytes =
        postcard::to_extend(cut, prefix).map_err(|e| StoreError::Serialization(e.to_string()))?;
    bytes.extend_from_slice(&crc32c::crc32c(&bytes).to_le_bytes());
    Ok(bytes)
}

fn check_marker(root: &Path, cut: &CleanCut) -> Result<bool, StoreError> {
    match bounded_read(&root.join("wal.log/clean"), 256) {
        Ok(bytes) if bytes == clean_bytes(root, cut)? => Ok(true),
        Ok(_) => Err(invalid("clean stop marker conflicts with recovered state")),
        Err(StoreError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

/// Non-default fixture adapter. Opening takes an exclusive lock through writer shutdown.
#[derive(Debug, Clone)]
pub struct SegmentedLogStore {
    writer: Writer,
    machine: Arc<CoreStateMachine>,
    snapshot_fence: watch::Receiver<DurableSnapshot>,
    root: PathBuf,
    shard: u32,
    marker_lock: Arc<Mutex<Option<File>>>,
}

impl SegmentedLogStore {
    /// Call on a blocking thread, with a fresh, empty fixture directory or its recognized successor.
    pub fn open_fixture(
        root: &Path,
        shard: u32,
        machine: &CoreStateMachine,
        mode: SegmentedMode,
    ) -> Result<Self, StoreError> {
        let fd = lock_root(root, FlockOperation::NonBlockingLockExclusive)?;
        let fresh = root.read_dir()?.next().transpose()?.is_none();
        if !fresh && layout(root, shard)? != mode {
            return Err(invalid("cannot switch WAL arms on reopen"));
        }
        let snapshot_fence = machine.fixture_snapshot(root, shard)?;
        let snapshot =
            (*snapshot_fence.borrow()).map_err(|_| invalid("failed fixture snapshot"))?;
        let fence = root.join("wal.log");
        let path = fence.join("segments");
        let mut state = LogicalState::default();
        let mut journal = if fresh {
            if let Some(parent) = root.canonicalize()?.parent() {
                sync_dir(parent)?;
            }
            fs::create_dir(&fence)?;
            sync_dir(root)?;
            write_new(&fence.join("identity"), &identity(shard, mode))?;
            fs::create_dir(&path)?;
            sync_dir(&fence)?;
            Journal::create(&path, shard)?
        } else {
            Journal::recover(&path, shard, |event| match event {
                Event::Base(bytes) => state.load_checkpoint(bytes),
                Event::Record(bytes) => state.replay(bytes),
            })?
        };
        let resolved = install::recover(root, snapshot, &mut state, Some(&mut journal))?;
        let commit = proven_cut(&state, snapshot)?;
        state.protect_snapshot(snapshot)?;
        if !resolved && check_marker(root, &clean_cut(shard, &state, commit))? {
            fs::remove_file(fence.join("clean"))?;
            sync_dir(&fence)?;
        }
        let policy = match mode {
            SegmentedMode::Strict => CommitMode::Strict,
            SegmentedMode::Piggyback => CommitMode::Piggyback,
        };
        let writer = Writer::start(journal, state, policy, fd.try_clone()?)?;
        Ok(Self {
            root: root.to_path_buf(),
            shard,
            snapshot_fence,
            writer,
            machine: Arc::new(machine.clone()),
            marker_lock: Arc::new(Mutex::new(Some(fd))),
        })
    }

    /// Inspect a stopped root. Reject a snapshot cutoff not proved by this root's own bytes.
    pub fn inspect_fixture(
        root: &Path,
        shard: u32,
        snapshot: Option<LogId<u64>>,
    ) -> Result<FixtureProof, StoreError> {
        let _lock = lock_root(root, FlockOperation::NonBlockingLockShared)?;
        layout(root, shard)?;
        let machine = CoreStateMachine::open(
            root,
            shard,
            relia_core::State::new(relia_types::ShardId::new(shard)),
            None,
        )?;
        if *machine.fixture_snapshot(root, shard)?.borrow() != Ok(snapshot) {
            return Err(invalid("stopped snapshot does not prove supplied cutoff"));
        }
        let mut state = LogicalState::default();
        Journal::inspect(&root.join("wal.log/segments"), shard, |event| match event {
            Event::Base(bytes) => state.load_checkpoint(bytes),
            Event::Record(bytes) => state.replay(bytes),
        })?;
        install::recover(root, snapshot, &mut state, None)?;
        let committed = proven_cut(&state, snapshot)?;
        let cut = clean_cut(shard, &state, committed);
        let clean = check_marker(root, &cut)?;
        let mut meta = PersistedMeta::default();
        if let Some(v) = cut.vote {
            meta.set_vote(v.leader_id.term, v.leader_id.node_id, v.committed);
        }
        if let Some(c) = committed {
            meta.set_committed(c.index, c.leader_id.term);
            meta.committed_node = Some(c.leader_id.node_id);
        }
        if let Some(p) = cut.purged {
            meta.set_last_purged(p.index, p.leader_id.term);
            meta.last_purged_node = Some(p.leader_id.node_id);
        }
        let entries = state
            .read_entries(..)
            .into_iter()
            .map(entry_to_wal)
            .collect::<Result<_, _>>()?;
        Ok(FixtureProof {
            clean,
            persisted_hint: state.persisted_hint(),
            committed,
            entries,
            meta,
            last_log_id: cut.local_tip,
        })
    }

    /// Signals storage failure, including when no proposal is pending.
    pub fn failure(&self) -> watch::Receiver<Option<String>> {
        self.writer.failure()
    }

    /// Deterministic fixture-only failure injection; never used by production paths.
    #[cfg(feature = "segmented-fixture")]
    pub fn inject_failure_for_test(&self, message: impl Into<String>) {
        self.writer.force_failure(message);
    }

    /// Number of retained Raft entries, excluding control records.
    pub fn entry_count(&self) -> Result<usize, StoreError> {
        self.writer.entry_count()
    }

    fn take_shutdown_lock(&self) -> Result<File, StoreError> {
        self.marker_lock
            .lock()
            .map_err(|_| invalid("fixture shutdown lock poisoned"))?
            .take()
            .ok_or_else(|| invalid("shutdown already started"))
    }

    /// Drain workers after a failed launch or an unproved shutdown without publishing a clean cut.
    pub async fn shutdown_unclean(&self) -> Result<(), StoreError> {
        let _guard = self.take_shutdown_lock()?;
        self.writer.shutdown().await
    }

    /// Caller must first quiesce Raft, state machine, and all producers. Never certify a failed shutdown.
    pub async fn shutdown(&self, applied: Option<LogId<u64>>) -> Result<(), StoreError> {
        let guard = self.take_shutdown_lock()?;
        let barrier = self.writer.barrier(applied).await.and_then(|()| {
            if self.writer.persisted_hint()? == applied {
                Ok(())
            } else {
                Err(invalid("final commit hint differs from applied cutoff"))
            }
        });
        self.writer.shutdown().await?;
        barrier?;
        let root = self.root.clone();
        let shard = self.shard;
        if self.machine.applied()?.0 != applied {
            return Err(invalid("shutdown cutoff does not match local apply"));
        }
        let snapshot =
            (*self.snapshot_fence.borrow()).map_err(|_| invalid("failed fixture snapshot"))?;
        tokio::task::spawn_blocking(move || {
            let _lock = guard;
            let mut state = LogicalState::default();
            Journal::inspect(&root.join("wal.log/segments"), shard, |event| match event {
                Event::Base(bytes) => state.load_checkpoint(bytes),
                Event::Record(bytes) => state.replay(bytes),
            })?;
            if install::recover(&root, snapshot, &mut state, None)? {
                return Err(invalid("snapshot install incomplete at shutdown"));
            }
            if applied != proven_cut(&state, snapshot)? || applied != state.persisted_hint() {
                return Err(invalid("cannot prove exact applied tip on clean stop"));
            }
            let fence = root.join("wal.log");
            write_new(
                &fence.join("clean"),
                &clean_bytes(&root, &clean_cut(shard, &state, applied))?,
            )?;
            sync_dir(&fence)
        })
        .await
        .map_err(|e| StoreError::Io(std::io::Error::other(e)))?
    }
}
