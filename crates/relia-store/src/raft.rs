//! openraft 0.9 storage adapters over the framed WAL and snapshot store.
//!
//! Legacy single-voter records omit leader identity and imply node 1.

use std::fmt::Debug;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use openraft::storage::{
    LogFlushed, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::{
    BasicNode, CommittedLeaderId, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, LogState,
    Membership, OptionalSend, Snapshot, SnapshotMeta, StorageError, StoredMembership, Vote,
};
use relia_types::Seq;
use serde::{Deserialize, Serialize};

use crate::core_state::{covers_snapshot, CoreStateMachine, DurableSnapshot};
use crate::diagnostics::{Stage, Timer};
use crate::error::StoreError;
use crate::meta::{MetaStore, PersistedMeta};
use crate::snapshot::{SnapshotManifest, SnapshotStore};
use crate::wal::{RecordType, SnapshotTail, Wal, WalEntry};

/// Single-voter node id used to reconstruct `LogId` values from the WAL frame.
pub const SINGLE_VOTER_NODE_ID: u64 = 1;

openraft::declare_raft_types!(
    /// openraft type configuration for the Relia store and node.
    pub ReliaRaftConfig:
        D = Vec<u8>,
        R = Vec<u8>,
        NodeId = u64,
        Node = BasicNode,
);

fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, StoreError> {
    mutex
        .lock()
        .map_err(|_| StoreError::Io(std::io::Error::other("storage mutex poisoned")))
}

pub(crate) fn storage_io(
    err: StoreError,
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
) -> StorageError<u64> {
    StorageError::from_io_error(subject, verb, std::io::Error::other(err.to_string()))
}

fn decode_err(
    err: postcard::Error,
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
) -> StorageError<u64> {
    storage_io(
        StoreError::Serialization(format!("postcard decode: {err}")),
        subject,
        verb,
    )
}

#[cfg(test)]
pub(crate) fn log_id_from_parts(index: u64, term: u64) -> LogId<u64> {
    durable_log_id(index, term, None)
}

fn durable_log_id(index: u64, term: u64, node_id: Option<u64>) -> LogId<u64> {
    LogId::new(
        CommittedLeaderId::new(term, node_id.unwrap_or(SINGLE_VOTER_NODE_ID)),
        index,
    )
}

pub(crate) fn wal_log_id(entry: &WalEntry) -> LogId<u64> {
    durable_log_id(entry.seq.get(), entry.term, entry.leader_node_id)
}

pub(crate) fn entry_to_wal(entry: Entry<ReliaRaftConfig>) -> Result<WalEntry, StoreError> {
    let seq = Seq::new(entry.log_id.index);
    let term = entry.log_id.leader_id.term;
    let (kind, payload) = match entry.payload {
        EntryPayload::Blank => (RecordType::Noop, Vec::new()),
        EntryPayload::Normal(data) => (RecordType::Command, data),
        EntryPayload::Membership(membership) => {
            let payload = postcard::to_allocvec(&membership)
                .map_err(|e| StoreError::Serialization(format!("membership encode: {e}")))?;
            (RecordType::Membership, payload)
        }
    };
    let mut frame = WalEntry::new(seq, term, kind, payload);
    let leader = entry.log_id.leader_id.node_id;
    frame.leader_node_id = (leader != SINGLE_VOTER_NODE_ID).then_some(leader);
    Ok(frame)
}

pub(crate) fn wal_to_entry(entry: WalEntry) -> Result<Entry<ReliaRaftConfig>, StoreError> {
    let log_id = wal_log_id(&entry);
    let payload = match entry.record_type {
        RecordType::Command => EntryPayload::Normal(entry.payload),
        RecordType::Noop | RecordType::SnapshotMarker => EntryPayload::Blank,
        RecordType::Membership => {
            let membership: Membership<u64, BasicNode> = postcard::from_bytes(&entry.payload)
                .map_err(|e| StoreError::Serialization(format!("membership decode: {e}")))?;
            EntryPayload::Membership(membership)
        }
    };
    Ok(Entry { log_id, payload })
}

#[derive(Debug, Default)]
struct StorageCounters {
    meta_writes: AtomicU64,
    save_committed_calls: AtomicU64,
    entries: AtomicU64,
}

#[derive(Debug)]
struct LogInner {
    wal: Wal,
    meta_store: MetaStore,
    meta: PersistedMeta,
    counters: Arc<StorageCounters>,
}

fn persist_meta(inner: &mut LogInner, committed: Option<LogId<u64>>) -> Result<(), StoreError> {
    let meta = inner.meta.clone();
    inner.meta_store.store_with_context(&meta, committed)?;
    inner.counters.meta_writes.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

/// Durable openraft log store backed by the framed WAL.
#[derive(Debug, Clone)]
pub struct WalLogStore {
    inner: Arc<Mutex<LogInner>>,
    counters: Arc<StorageCounters>,
    shard_id: u32,
    snapshot_fence: Option<tokio::sync::watch::Receiver<DurableSnapshot>>,
}

impl WalLogStore {
    /// Open or create the log store under `dir` for `shard_id`.
    pub fn open(dir: impl AsRef<Path>, shard_id: u32) -> Result<Self, StoreError> {
        let dir = dir.as_ref();
        Self::open_inner(dir, shard_id, None)
    }

    /// Open the production WAL only after checking the recovered core snapshot against its purge boundary.
    pub fn open_for_core(
        dir: impl AsRef<Path>,
        shard_id: u32,
        machine: &CoreStateMachine,
    ) -> Result<Self, StoreError> {
        Self::open_inner(dir.as_ref(), shard_id, Some(machine.durable_snapshot()))
    }

    fn open_inner(
        dir: &Path,
        shard_id: u32,
        snapshot_fence: Option<tokio::sync::watch::Receiver<DurableSnapshot>>,
    ) -> Result<Self, StoreError> {
        std::fs::create_dir_all(dir)?;
        let meta_store = MetaStore::new(dir.join("wal.meta"));
        let meta = meta_store.load()?;
        if let Some(fence) = &snapshot_fence {
            let durable = (*fence.borrow())
                .map_err(|_| StoreError::CorruptSnapshot("snapshot publication failed".into()))?;
            if let Some((index, term)) = meta.last_purged() {
                let purged = durable_log_id(index, term, meta.last_purged_node);
                if !covers_snapshot(durable, purged) {
                    return Err(StoreError::CorruptSnapshot(format!(
                        "snapshot does not cover persisted purge boundary {purged}"
                    )));
                }
            }
        }
        let mut wal = Wal::open(dir.join("wal.log"), shard_id)?;
        if let Some((index, _)) = meta.last_purged() {
            wal.purge_upto(Seq::new(index))?;
        }
        let counters = Arc::new(StorageCounters {
            entries: AtomicU64::new(wal.len() as u64),
            ..StorageCounters::default()
        });
        Ok(Self {
            inner: Arc::new(Mutex::new(LogInner {
                wal,
                meta_store,
                meta,
                counters: counters.clone(),
            })),
            counters,
            shard_id,
            snapshot_fence,
        })
    }

    pub(crate) fn pin_snapshot_tail(
        &self,
        first: u64,
        last: LogId<u64>,
    ) -> Result<SnapshotTail, StoreError> {
        let inner = lock(&self.inner)?;
        let committed = inner
            .meta
            .committed()
            .map(|(index, term)| durable_log_id(index, term, inner.meta.committed_node));
        if !covers_snapshot(committed, last) {
            return Err(StoreError::CorruptLog(format!(
                "snapshot cutoff {last} is not durably committed"
            )));
        }
        inner.wal.pin_snapshot_tail(first, last)
    }

    async fn wait_for_snapshot(&mut self, log_id: LogId<u64>) -> Result<(), StoreError> {
        let Some(fence) = self.snapshot_fence.as_mut() else {
            return Ok(());
        };
        covering_snapshot(fence, log_id).await.map(|_| ())
    }

    /// Shard id of this log.
    pub const fn shard_id(&self) -> u32 {
        self.shard_id
    }

    /// Whether a torn tail was discarded during the last open.
    pub fn torn_tail_recovered(&self) -> Result<bool, StoreError> {
        Ok(lock(&self.inner)?.wal.torn_tail_recovered())
    }

    /// Current number of durable entries.
    pub fn entry_count(&self) -> Result<usize, StoreError> {
        Ok(self.counters.entries.load(Ordering::Relaxed) as usize)
    }

    /// Whether the WAL uses the pre-openraft direct-loop layout.
    pub fn is_legacy_wal(&self) -> Result<bool, StoreError> {
        let inner = lock(&self.inner)?;
        if inner.meta.vote().is_some()
            || inner.meta.committed().is_some()
            || inner.meta.last_purged().is_some()
        {
            return Ok(false);
        }
        Ok(inner
            .wal
            .entries()
            .first()
            .map(|entry| entry.record_type == RecordType::Command)
            .unwrap_or(false))
    }

    /// Directory-independent low-level read used by tests and tooling.
    pub fn read_range(&self, start: u64, end: u64) -> Result<Vec<WalEntry>, StoreError> {
        Ok(lock(&self.inner)?.wal.read_range(start, end))
    }

    /// Number of durable metadata file writes performed by this process.
    pub fn meta_write_count(&self) -> Result<u64, StoreError> {
        Ok(self.counters.meta_writes.load(Ordering::Relaxed))
    }

    /// Snapshot of storage counters without taking three separate locks during a metrics scrape.
    pub fn metric_counts(&self) -> Result<(u64, u64, usize), StoreError> {
        Ok((
            self.counters.meta_writes.load(Ordering::Relaxed),
            self.counters.save_committed_calls.load(Ordering::Relaxed),
            self.counters.entries.load(Ordering::Relaxed) as usize,
        ))
    }

    /// Number of `save_committed` calls received from openraft.
    pub fn save_committed_call_count(&self) -> Result<u64, StoreError> {
        Ok(self.counters.save_committed_calls.load(Ordering::Relaxed))
    }
}

// Follower purge can arrive before the install worker publishes its snapshot.
pub(crate) async fn covering_snapshot(
    fence: &mut tokio::sync::watch::Receiver<DurableSnapshot>,
    log_id: LogId<u64>,
) -> Result<LogId<u64>, StoreError> {
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        fence.wait_for(|cut| cut.is_err() || cut.is_ok_and(|id| covers_snapshot(id, log_id))),
    )
    .await;
    result
        .ok()
        .and_then(Result::ok)
        .and_then(|cut| (*cut).ok().flatten())
        .ok_or_else(|| StoreError::CorruptSnapshot(format!("no durable snapshot covers {log_id}")))
}

impl RaftLogReader<ReliaRaftConfig> for WalLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<ReliaRaftConfig>>, StorageError<u64>> {
        let entries = {
            let inner = lock(&self.inner)
                .map_err(|e| storage_io(e, ErrorSubject::Logs, ErrorVerb::Read))?;
            inner.wal.read_bounds(range)
        };
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries {
            out.push(
                wal_to_entry(entry)
                    .map_err(|err| storage_io(err, ErrorSubject::Logs, ErrorVerb::Read))?,
            );
        }
        Ok(out)
    }
}

impl RaftLogStorage<ReliaRaftConfig> for WalLogStore {
    type LogReader = WalLogStore;

    async fn get_log_state(&mut self) -> Result<LogState<ReliaRaftConfig>, StorageError<u64>> {
        let inner =
            lock(&self.inner).map_err(|e| storage_io(e, ErrorSubject::Logs, ErrorVerb::Read))?;
        let last_purged_log_id = inner
            .meta
            .last_purged()
            .map(|(index, term)| durable_log_id(index, term, inner.meta.last_purged_node));
        let last_log_id = match inner.wal.entries().last() {
            Some(entry) => Some(wal_log_id(entry)),
            None => last_purged_log_id,
        };
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        let mut inner =
            lock(&self.inner).map_err(|e| storage_io(e, ErrorSubject::Vote, ErrorVerb::Write))?;
        let changed = inner.meta.vote()
            != Some((vote.leader_id.term, vote.leader_id.node_id, vote.committed));
        if !changed {
            return Ok(());
        }
        inner
            .meta
            .set_vote(vote.leader_id.term, vote.leader_id.node_id, vote.committed);
        persist_meta(&mut inner, None)
            .map_err(|e| storage_io(e, ErrorSubject::Vote, ErrorVerb::Write))
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        let inner =
            lock(&self.inner).map_err(|e| storage_io(e, ErrorSubject::Vote, ErrorVerb::Read))?;
        Ok(inner.meta.vote().map(|(term, node_id, committed)| Vote {
            leader_id: openraft::LeaderId::new(term, node_id),
            committed,
        }))
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<u64>>,
    ) -> Result<(), StorageError<u64>> {
        let wait = Timer::start();
        let mut inner =
            lock(&self.inner).map_err(|e| storage_io(e, ErrorSubject::Store, ErrorVerb::Write))?;
        wait.finish(Stage::StorageLockWait, committed, 1);
        inner
            .counters
            .save_committed_calls
            .fetch_add(1, Ordering::Relaxed);
        let old = inner
            .meta
            .committed()
            .map(|(index, term)| durable_log_id(index, term, inner.meta.committed_node));
        if old == committed {
            return Ok(());
        }
        match committed {
            Some(log_id) => {
                let node = log_id.leader_id.node_id;
                inner
                    .meta
                    .set_committed(log_id.index, log_id.leader_id.term);
                inner.meta.committed_node = (node != SINGLE_VOTER_NODE_ID).then_some(node);
            }
            None => {
                inner.meta.committed_index = None;
                inner.meta.committed_term = None;
                inner.meta.committed_node = None;
            }
        }
        let _persist = Timer::scope(Stage::CommittedMetaPersist, committed, 1);
        persist_meta(&mut inner, committed)
            .map_err(|e| storage_io(e, ErrorSubject::Store, ErrorVerb::Write))
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, StorageError<u64>> {
        let inner =
            lock(&self.inner).map_err(|e| storage_io(e, ErrorSubject::Store, ErrorVerb::Read))?;
        Ok(inner
            .meta
            .committed()
            .map(|(index, term)| durable_log_id(index, term, inner.meta.committed_node)))
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<ReliaRaftConfig>,
    ) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<ReliaRaftConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut wal_entries = Vec::new();
        for entry in entries {
            match entry_to_wal(entry) {
                Ok(wal_entry) => wal_entries.push(wal_entry),
                Err(err) => {
                    callback.log_io_completed(Err(std::io::Error::other(err.to_string())));
                    return Err(storage_io(err, ErrorSubject::Logs, ErrorVerb::Write));
                }
            }
        }
        let result = {
            let wait = Timer::start();
            let mut inner = lock(&self.inner)
                .map_err(|e| storage_io(e, ErrorSubject::Logs, ErrorVerb::Write))?;
            wait.finish(
                Stage::StorageLockWait,
                wal_entries.last().map(wal_log_id),
                wal_entries.len(),
            );
            let result = inner.wal.append_batch(&wal_entries);
            if result.is_ok() {
                inner
                    .counters
                    .entries
                    .store(inner.wal.len() as u64, Ordering::Relaxed);
            }
            result
        };
        match result {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(err) => {
                callback.log_io_completed(Err(std::io::Error::other(err.to_string())));
                Err(storage_io(err, ErrorSubject::Logs, ErrorVerb::Write))
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        let mut inner =
            lock(&self.inner).map_err(|e| storage_io(e, ErrorSubject::Logs, ErrorVerb::Delete))?;
        let result = inner.wal.truncate_from(Seq::new(log_id.index));
        if result.is_ok() {
            inner
                .counters
                .entries
                .store(inner.wal.len() as u64, Ordering::Relaxed);
        }
        result
            .map(|_| ())
            .map_err(|e| storage_io(e, ErrorSubject::Log(log_id), ErrorVerb::Delete))
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        self.wait_for_snapshot(log_id)
            .await
            .map_err(|err| storage_io(err, ErrorSubject::Log(log_id), ErrorVerb::Delete))?;
        let wait = Timer::start();
        let mut inner =
            lock(&self.inner).map_err(|e| storage_io(e, ErrorSubject::Logs, ErrorVerb::Delete))?;
        wait.finish(Stage::StorageLockWait, Some(log_id), 1);
        let _purge = Timer::scope(Stage::Purge, Some(log_id), 1);
        let previous = inner
            .meta
            .last_purged()
            .map(|(index, term)| durable_log_id(index, term, inner.meta.last_purged_node));
        if previous.is_some_and(|id| id.index > log_id.index) {
            return Ok(());
        }
        // Persist the boundary before removing bytes so restart can finish a partial purge.
        if previous != Some(log_id) {
            let old = inner.meta.clone();
            inner
                .meta
                .set_last_purged(log_id.index, log_id.leader_id.term);
            let node = log_id.leader_id.node_id;
            inner.meta.last_purged_node = (node != SINGLE_VOTER_NODE_ID).then_some(node);
            if let Err(err) = persist_meta(&mut inner, None) {
                inner.meta = old;
                return Err(storage_io(err, ErrorSubject::Store, ErrorVerb::Write));
            }
        }
        let result = inner.wal.purge_upto(Seq::new(log_id.index));
        if result.is_ok() {
            inner
                .counters
                .entries
                .store(inner.wal.len() as u64, Ordering::Relaxed);
        }
        result
            .map(|_| ())
            .map_err(|e| storage_io(e, ErrorSubject::Log(log_id), ErrorVerb::Delete))
    }
}

/// Applied log id and membership returned by the state machine.
pub type AppliedState = (Option<LogId<u64>>, StoredMembership<u64, BasicNode>);

/// State machine data persisted in snapshots.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct StateData {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    applied: Vec<Vec<u8>>,
}

#[derive(Debug)]
struct MachineInner {
    state: StateData,
    snapshots: SnapshotStore,
    shard_id: u32,
}

/// Simple openraft state machine that records applied normal payloads and persists snapshots.
#[derive(Debug, Clone)]
pub struct ReliaStateMachine {
    inner: Arc<Mutex<MachineInner>>,
}

impl ReliaStateMachine {
    /// Open the state machine under `dir`, restoring the current snapshot when present.
    pub fn open(dir: impl AsRef<Path>, shard_id: u32) -> Result<Self, StoreError> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let snapshots = SnapshotStore::new(dir);
        let state = match snapshots.load()? {
            Some(record) => postcard::from_bytes(&record.body)
                .map_err(|e| StoreError::CorruptSnapshot(format!("state decode: {e}")))?,
            None => StateData::default(),
        };
        Ok(Self {
            inner: Arc::new(Mutex::new(MachineInner {
                state,
                snapshots,
                shard_id,
            })),
        })
    }

    /// Last applied log id and membership as recorded in the state machine.
    pub fn applied(&self) -> Result<AppliedState, StoreError> {
        let inner = lock(&self.inner)?;
        Ok((
            inner.state.last_applied,
            inner.state.last_membership.clone(),
        ))
    }

    /// Read the currently applied payloads (tests and diagnostics).
    pub fn applied_payloads(&self) -> Result<Vec<Vec<u8>>, StoreError> {
        Ok(lock(&self.inner)?.state.applied.clone())
    }
}

impl RaftStateMachine<ReliaRaftConfig> for ReliaStateMachine {
    type SnapshotBuilder = ReliaStateMachine;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        let inner = lock(&self.inner)
            .map_err(|e| storage_io(e, ErrorSubject::StateMachine, ErrorVerb::Read))?;
        Ok((
            inner.state.last_applied,
            inner.state.last_membership.clone(),
        ))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Vec<u8>>, StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<ReliaRaftConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut inner = lock(&self.inner)
            .map_err(|e| storage_io(e, ErrorSubject::StateMachine, ErrorVerb::Write))?;
        let mut responses = Vec::new();
        for entry in entries {
            let log_id = entry.log_id;
            if let Some(prev) = inner.state.last_applied {
                let expected = prev.index.saturating_add(1);
                if log_id.index != expected {
                    return Err(storage_io(
                        StoreError::NonContiguous {
                            expected,
                            got: log_id.index,
                        },
                        ErrorSubject::Apply(log_id),
                        ErrorVerb::Write,
                    ));
                }
            }
            let response = match &entry.payload {
                EntryPayload::Blank => Vec::new(),
                EntryPayload::Normal(data) => {
                    inner.state.applied.push(data.clone());
                    data.clone()
                }
                EntryPayload::Membership(membership) => {
                    inner.state.last_membership =
                        StoredMembership::new(Some(log_id), membership.clone());
                    Vec::new()
                }
            };
            inner.state.last_applied = Some(log_id);
            responses.push(response);
        }
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<u64>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
        let body = snapshot.into_inner();
        let mut state: StateData = postcard::from_bytes(&body)
            .map_err(|e| decode_err(e, ErrorSubject::Snapshot(None), ErrorVerb::Read))?;
        if let Some(log_id) = meta.last_log_id {
            state.last_applied = Some(log_id);
        }
        state.last_membership = meta.last_membership.clone();
        let mut inner = lock(&self.inner)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        let new_body = postcard::to_allocvec(&state).map_err(|e| {
            storage_io(
                StoreError::Serialization(e.to_string()),
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
            )
        })?;
        let last_index = state.last_applied.map(|l| l.index).unwrap_or(0);
        let last_term = state.last_applied.map(|l| l.leader_id.term).unwrap_or(0);
        let manifest = SnapshotManifest::new(
            inner.shard_id,
            1,
            last_index,
            last_index,
            last_term,
            "crc32c:installed",
            meta.last_log_id.map(|_| 0).unwrap_or(0),
            "none",
        );
        inner
            .snapshots
            .write(manifest, &new_body)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        inner.state = state;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<ReliaRaftConfig>>, StorageError<u64>> {
        let inner = lock(&self.inner)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Read))?;
        let record = inner
            .snapshots
            .load()
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Read))?;
        let Some(record) = record else {
            return Ok(None);
        };
        let state: StateData = postcard::from_bytes(&record.body)
            .map_err(|e| decode_err(e, ErrorSubject::Snapshot(None), ErrorVerb::Read))?;
        let meta = SnapshotMeta {
            last_log_id: state.last_applied,
            last_membership: state.last_membership,
            snapshot_id: format!("snap-{}", record.manifest.last_log_index),
        };
        Ok(Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(record.body)),
        }))
    }
}

impl RaftSnapshotBuilder<ReliaRaftConfig> for ReliaStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<ReliaRaftConfig>, StorageError<u64>> {
        let inner = lock(&self.inner)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        let body = postcard::to_allocvec(&inner.state).map_err(|e| {
            storage_io(
                StoreError::Serialization(e.to_string()),
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
            )
        })?;
        let last_index = inner.state.last_applied.map(|l| l.index).unwrap_or(0);
        let last_term = inner
            .state
            .last_applied
            .map(|l| l.leader_id.term)
            .unwrap_or(0);
        let manifest = SnapshotManifest::new(
            inner.shard_id,
            1,
            last_index,
            last_index,
            last_term,
            format!("crc32c:{:08x}", crc32c::crc32c(&body)),
            0,
            "none",
        );
        inner
            .snapshots
            .write(manifest, &body)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        let meta = SnapshotMeta {
            last_log_id: inner.state.last_applied,
            last_membership: inner.state.last_membership.clone(),
            snapshot_id: format!("snap-{last_index}"),
        };
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(body)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::storage::RaftLogStorageExt;

    fn entry(index: u64, term: u64, payload: Vec<u8>) -> Entry<ReliaRaftConfig> {
        Entry {
            log_id: log_id_from_parts(index, term),
            payload: EntryPayload::Normal(payload),
        }
    }

    #[tokio::test]
    async fn log_store_round_trip_vote_and_purge() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = WalLogStore::open(dir.path(), 0).unwrap();
        assert_eq!(store.get_log_state().await.unwrap().last_log_id, None);

        let vote = Vote::new_committed(3, SINGLE_VOTER_NODE_ID);
        store.save_vote(&vote).await.unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));

        store
            .blocking_append(vec![
                entry(1, 3, b"one".to_vec()),
                entry(2, 3, b"two".to_vec()),
            ])
            .await
            .unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, Some(log_id_from_parts(2, 3)));
        assert_eq!(state.last_purged_log_id, None);
        let entries = store.try_get_log_entries(1..3).await.unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].payload, EntryPayload::Normal(b"two".to_vec()));

        store.purge(log_id_from_parts(1, 3)).await.unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(log_id_from_parts(1, 3)));
        assert_eq!(state.last_log_id, Some(log_id_from_parts(2, 3)));
        store.truncate(log_id_from_parts(2, 3)).await.unwrap();
        assert_eq!(
            store.get_log_state().await.unwrap().last_log_id,
            Some(log_id_from_parts(1, 3))
        );
        drop(store);

        // Metadata and log survive a reopen.
        let mut reopened = WalLogStore::open(dir.path(), 0).unwrap();
        assert_eq!(reopened.read_vote().await.unwrap(), Some(vote));
        let state = reopened.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(log_id_from_parts(1, 3)));
        assert_eq!(state.last_log_id, Some(log_id_from_parts(1, 3)));
        reopened
            .blocking_append(vec![entry(2, 4, b"new-two".to_vec())])
            .await
            .unwrap();
        let entries = reopened.try_get_log_entries(1..3).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].log_id, log_id_from_parts(2, 4));
    }

    #[tokio::test]
    async fn restart_finishes_interrupted_purge_and_preserves_leader_ids() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let purged = durable_log_id(4, 2, Some(3));
        let committed = durable_log_id(5, 3, Some(2));
        let uncommitted = durable_log_id(6, 4, Some(3));
        let mut wal = Wal::open(path.join("wal.log"), 0).unwrap();
        for log_id in [purged, committed, uncommitted] {
            wal.append(
                entry_to_wal(Entry {
                    log_id,
                    payload: EntryPayload::Blank,
                })
                .unwrap(),
            )
            .unwrap();
        }
        drop(wal);
        // Crash after persisting the purge boundary but before replacing wal.log.
        let mut meta = PersistedMeta::default();
        meta.set_last_purged(4, 2);
        meta.last_purged_node = Some(3);
        meta.set_committed(5, 3);
        meta.committed_node = Some(2);
        MetaStore::new(path.join("wal.meta")).store(&meta).unwrap();
        let mut store = WalLogStore::open(path, 0).unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(purged));
        assert_eq!(state.last_log_id, Some(uncommitted));
        assert_eq!(store.read_committed().await.unwrap(), Some(committed));
        let remaining = store.try_get_log_entries(..).await.unwrap();
        let ids: Vec<_> = remaining.iter().map(|entry| entry.log_id).collect();
        assert_eq!(ids, [committed, uncommitted]);
    }

    #[tokio::test]
    async fn save_committed_dedupes_unchanged_metadata_writes() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = WalLogStore::open(dir.path(), 0).unwrap();
        assert_eq!(store.save_committed_call_count().unwrap(), 0);
        assert_eq!(store.meta_write_count().unwrap(), 0);

        let first = log_id_from_parts(1, 1);
        store.save_committed(Some(first)).await.unwrap();
        store.save_committed(Some(first)).await.unwrap();
        store.save_committed(None).await.unwrap();
        store.save_committed(None).await.unwrap();
        assert_eq!(store.save_committed_call_count().unwrap(), 4);
        assert_eq!(store.meta_write_count().unwrap(), 2);
        assert_eq!(store.read_committed().await.unwrap(), None);

        let second = log_id_from_parts(2, 1);
        store.save_committed(Some(second)).await.unwrap();
        store.save_committed(Some(second)).await.unwrap();
        assert_eq!(store.save_committed_call_count().unwrap(), 6);
        assert_eq!(store.meta_write_count().unwrap(), 3);
        assert_eq!(store.read_committed().await.unwrap(), Some(second));
    }

    #[tokio::test]
    async fn state_machine_apply_and_snapshot_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let mut sm = ReliaStateMachine::open(dir.path(), 0).unwrap();
        let responses = sm
            .apply(vec![entry(1, 1, b"a".to_vec()), entry(2, 1, b"b".to_vec())])
            .await
            .unwrap();
        assert_eq!(responses, vec![b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(
            sm.applied_state().await.unwrap().0,
            Some(log_id_from_parts(2, 1))
        );
        let snapshot = sm.build_snapshot().await.unwrap();
        assert_eq!(snapshot.meta.last_log_id, Some(log_id_from_parts(2, 1)));
        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta.last_log_id, Some(log_id_from_parts(2, 1)));

        // Reopen restores state from the snapshot.
        drop(sm);
        let mut restored = ReliaStateMachine::open(dir.path(), 0).unwrap();
        assert_eq!(
            restored.applied_state().await.unwrap().0,
            Some(log_id_from_parts(2, 1))
        );
        assert_eq!(
            restored.applied_payloads().unwrap(),
            vec![b"a".to_vec(), b"b".to_vec()]
        );
        // Receive the snapshot body into a fresh machine.
        let received = Box::new(Cursor::new(current.snapshot.into_inner()));
        restored
            .install_snapshot(&current.meta, received)
            .await
            .unwrap();
        let current_meta = restored.get_current_snapshot().await.unwrap().unwrap().meta;
        assert_eq!(current_meta.last_log_id, Some(log_id_from_parts(2, 1)));
    }

    #[tokio::test]
    async fn apply_rejects_non_contiguous_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut sm = ReliaStateMachine::open(dir.path(), 0).unwrap();
        sm.apply(vec![entry(1, 1, b"a".to_vec())]).await.unwrap();
        let err = sm
            .apply(vec![entry(3, 1, b"c".to_vec())])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("contiguous"));
    }
}
