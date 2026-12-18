use super::super::ordered;
use super::*;
use openraft::EntryPayload;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::ops::Bound;

pub(super) const MAX_RECORD: usize = crate::wal::MAX_FRAME_PAYLOAD as usize + 64;

#[derive(Debug, Serialize, Deserialize)]
pub(super) enum Record {
    Entry(Entry<ReliaRaftConfig>),
    Vote(Vote<u64>),
    Truncate(LogId<u64>),
    Purge {
        boundary: LogId<u64>,
        snapshot: LogId<u64>,
    },
    Hint(Option<LogId<u64>>),
    InstallPrepare(InstallIntent),
    InstallResolve(bool),
}

fn codec(e: postcard::Error) -> StoreError {
    StoreError::Serialization(e.to_string())
}

impl Record {
    pub(super) fn charge(&self) -> Result<usize, StoreError> {
        let payload = match self {
            Self::Entry(e) => match &e.payload {
                EntryPayload::Normal(v) => v.len(),
                EntryPayload::Membership(m) => {
                    postcard::experimental::serialized_size(m).map_err(codec)?
                }
                EntryPayload::Blank => 0,
            },
            _ => 0,
        };
        if payload > crate::wal::MAX_FRAME_PAYLOAD as usize {
            return Err(StoreError::FrameTooLarge(
                payload.try_into().unwrap_or(u32::MAX),
            ));
        }
        Ok(payload + 64)
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>, StoreError> {
        let mut out = Vec::with_capacity(self.charge()?);
        out.push(1);
        postcard::to_extend(self, out).map_err(codec)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct CheckpointState {
    entries: Vec<Entry<ReliaRaftConfig>>,
    vote: Option<Vote<u64>>,
    purged: Option<LogId<u64>>,
    known: Option<LogId<u64>>,
    persisted: Option<LogId<u64>>,
    installed: Option<SnapshotStamp>,
}

#[derive(Debug, Default)]
pub(crate) struct LogicalState {
    pub(super) entries: VecDeque<Entry<ReliaRaftConfig>>,
    vote: Option<Vote<u64>>,
    purged: Option<LogId<u64>>,
    pub(super) known: Option<LogId<u64>>,
    pub(super) persisted: Option<LogId<u64>>,
    pending: Option<InstallIntent>,
    installed: Option<SnapshotStamp>,
}

impl LogicalState {
    pub(crate) fn pending_install(&self) -> Option<InstallIntent> {
        self.pending
    }

    pub(crate) fn last_installed(&self) -> Option<SnapshotStamp> {
        self.installed
    }

    /// Caller matched a validated snapshot file to one side of the durable intent.
    pub(crate) fn resolve_install(
        &mut self,
        journal: &mut Journal,
        committed: bool,
    ) -> Result<(), StoreError> {
        let resolve = Record::InstallResolve(committed);
        self.validate(&resolve)?;
        journal.append(&resolve.encode()?)?;
        journal.sync()?;
        self.apply(resolve);
        Ok(())
    }

    pub(crate) fn resolve_install_in_memory(&mut self, committed: bool) -> Result<(), StoreError> {
        let r = Record::InstallResolve(committed);
        self.validate(&r)?;
        self.apply(r);
        Ok(())
    }

    fn validate_prepare(&self, i: InstallIntent) -> Result<(), StoreError> {
        let new = i
            .new
            .cut
            .ok_or_else(|| bad("install cannot advance to empty snapshot"))?;
        if self.known != self.persisted {
            return Err(bad("prepare before durable hint barrier"));
        }
        if let Some(last) = self.installed {
            let old = i.old.ok_or_else(|| bad("missing old installed snapshot"))?;
            if old != last
                && !last
                    .cut
                    .zip(old.cut)
                    .is_some_and(|(a, b)| a.index < b.index && ordered(a, b))
            {
                return Err(bad("old snapshot conflicts with installed snapshot"));
            }
        }
        let old_cut = i.old.and_then(|s| s.cut);
        if self
            .purged
            .is_some_and(|p| !old_cut.is_some_and(|old| ordered(p, old)))
        {
            return Err(bad("old snapshot does not cover purge boundary"));
        }
        if let Some(old) = old_cut {
            if old.index >= new.index
                || !ordered(old, new)
                || self.id(old.index) != Some(old)
                || !self.known.is_some_and(|k| ordered(old, k))
            {
                return Err(bad("install does not extend proven old snapshot"));
            }
        }
        if let Some(k) = self.known {
            if new.index <= k.index {
                if !ordered(new, k) || self.id(new.index) != Some(new) {
                    return Err(bad("install conflicts with committed log"));
                }
            } else if !ordered(k, new) {
                return Err(bad("install regresses committed leader identity"));
            }
        }
        Ok(())
    }
    pub(crate) fn replay(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        if bytes.len() > MAX_RECORD || bytes.first() != Some(&1) {
            return Err(bad("invalid logical WAL version or length"));
        }
        let (record, tail): (Record, _) = postcard::take_from_bytes(&bytes[1..]).map_err(codec)?;
        if !tail.is_empty() {
            return Err(bad("trailing logical WAL bytes"));
        }
        record.charge()?;
        self.validate(&record)?;
        self.apply(record);
        Ok(())
    }

    pub(crate) fn encode_checkpoint(&self) -> Result<Vec<u8>, StoreError> {
        if self.pending.is_some() {
            return Err(bad("cannot checkpoint unfinished snapshot install"));
        }
        let state = CheckpointState {
            entries: self.entries.iter().cloned().collect(),
            vote: self.vote,
            purged: self.purged,
            known: self.known,
            persisted: self.persisted,
            installed: self.installed,
        };
        let out = vec![1];
        postcard::to_extend(&state, out).map_err(codec)
    }

    pub(crate) fn load_checkpoint(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        if !self.entries.is_empty()
            || self.vote.is_some()
            || self.purged.is_some()
            || self.known.is_some()
            || self.persisted.is_some()
            || self.pending.is_some()
            || self.installed.is_some()
        {
            return Err(bad("checkpoint must initialize empty logical state"));
        }
        if bytes.first() != Some(&1) {
            return Err(bad("invalid logical checkpoint version"));
        }
        let (state, tail): (CheckpointState, _) =
            postcard::take_from_bytes(&bytes[1..]).map_err(codec)?;
        if !tail.is_empty() {
            return Err(bad("trailing logical checkpoint bytes"));
        }
        let mut prev = state.purged;
        for entry in &state.entries {
            Self::next(prev, entry.log_id)?;
            prev = Some(entry.log_id);
        }
        self.entries = state.entries.into();
        self.vote = state.vote;
        self.purged = state.purged;
        self.known = state.known;
        self.persisted = state.persisted;
        self.installed = state.installed;
        for hint in [self.known, self.persisted].into_iter().flatten() {
            if self.id(hint.index) != Some(hint) {
                return Err(bad("checkpoint commit hint outside durable log"));
            }
        }
        if let Some(installed) = self.installed {
            match (installed.cut, self.purged) {
                (Some(cut), Some(purged)) if ordered(cut, purged) => {}
                _ => return Err(bad("checkpoint installed snapshot conflicts with purge")),
            }
        }
        Ok(())
    }

    pub(crate) fn log_state(&self) -> LogState<ReliaRaftConfig> {
        LogState {
            last_purged_log_id: self.purged,
            last_log_id: self.entries.back().map(|e| e.log_id).or(self.purged),
        }
    }
    pub(crate) fn persisted_hint(&self) -> Option<LogId<u64>> {
        self.persisted
    }
    pub(crate) fn protect_snapshot(
        &mut self,
        snapshot: Option<LogId<u64>>,
    ) -> Result<(), StoreError> {
        if let Some(id) = snapshot {
            if self.id(id.index) != Some(id) {
                return Err(bad("cannot verify snapshot identity in durable log"));
            }
            if self.known.is_none_or(|k| ordered(k, id)) {
                self.known = Some(id);
            } else if !self.known.is_some_and(|k| ordered(id, k)) {
                return Err(bad("snapshot conflicts with commit hint"));
            }
        }
        Ok(())
    }
    pub(crate) fn read_vote(&self) -> Option<Vote<u64>> {
        self.vote
    }
    pub(crate) fn read_entries(&self, range: impl RangeBounds<u64>) -> Vec<Entry<ReliaRaftConfig>> {
        let start = match range.start_bound() {
            Bound::Unbounded => 0,
            Bound::Included(i) => self.entries.partition_point(|e| e.log_id.index < *i),
            Bound::Excluded(i) => self.entries.partition_point(|e| e.log_id.index <= *i),
        };
        let end = match range.end_bound() {
            Bound::Unbounded => self.entries.len(),
            Bound::Included(i) => self.entries.partition_point(|e| e.log_id.index <= *i),
            Bound::Excluded(i) => self.entries.partition_point(|e| e.log_id.index < *i),
        };
        self.entries.range(start.min(end)..end).cloned().collect()
    }

    fn id(&self, i: u64) -> Option<LogId<u64>> {
        if let Some(id) = self.purged.filter(|id| id.index == i) {
            return Some(id);
        }
        let offset = usize::try_from(i.checked_sub(self.entries.front()?.log_id.index)?).ok()?;
        self.entries.get(offset).map(|e| e.log_id)
    }

    pub(super) fn next(prev: Option<LogId<u64>>, id: LogId<u64>) -> Result<(), StoreError> {
        let expected = match prev {
            None => 0,
            Some(p) => p
                .index
                .checked_add(1)
                .ok_or_else(|| bad("log index overflow"))?,
        };
        if id.index != expected {
            return Err(StoreError::NonContiguous {
                expected,
                got: id.index,
            });
        }
        if prev.is_some_and(|p| !ordered(p, id)) {
            return Err(bad("conflicting log leader identity"));
        }
        Ok(())
    }

    pub(super) fn validate(&self, r: &Record) -> Result<(), StoreError> {
        if self.pending.is_some() != matches!(r, Record::InstallResolve(_)) {
            return Err(bad("invalid prepare/resolve ordering"));
        }
        match r {
            Record::InstallPrepare(intent) => self.validate_prepare(*intent)?,
            Record::InstallResolve(_) => (),
            Record::Entry(e) => Self::next(self.log_state().last_log_id, e.log_id)?,
            Record::Vote(v) => {
                if self.vote.is_some_and(|old| {
                    *v < old
                        || (v.leader_id.term == old.leader_id.term
                            && old.committed
                            && v.leader_id != old.leader_id)
                }) {
                    return Err(bad("vote regression or conflict"));
                }
            }
            Record::Hint(next) => {
                if self
                    .known
                    .is_some_and(|old| !next.is_some_and(|id| ordered(old, id)))
                {
                    return Err(bad("commit hint regression"));
                }
                if let Some(id) = next {
                    if self.id(id.index) != Some(*id) {
                        return Err(bad("commit hint outside durable prefix or conflicting ID"));
                    }
                }
            }
            Record::Truncate(id) => {
                if [self.known, self.purged]
                    .into_iter()
                    .flatten()
                    .any(|k| k.index >= id.index)
                {
                    return Err(bad("truncate crosses committed or purged prefix"));
                }
                if self.id(id.index).is_some_and(|old| old != *id) {
                    return Err(bad("truncate ID mismatch"));
                }
            }
            Record::Purge { boundary, snapshot } => {
                if !ordered(*boundary, *snapshot)
                    || self.purged.is_some_and(|old| !ordered(old, *boundary))
                    || self.id(boundary.index).is_some_and(|old| old != *boundary)
                    || self.id(snapshot.index) != Some(*snapshot)
                {
                    return Err(bad("purge conflicts with snapshot or log"));
                }
                for old in [self.known, self.log_state().last_log_id]
                    .into_iter()
                    .flatten()
                {
                    if !ordered(old, *boundary) && !ordered(*boundary, old) {
                        return Err(bad("purge would join incompatible logs"));
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn cut(&self, id: LogId<u64>) -> Result<(), StoreError> {
        if self.id(id.index) != Some(id) || !self.known.is_some_and(|known| ordered(id, known)) {
            return Err(bad("snapshot cutoff is not known committed"));
        }
        Ok(())
    }

    pub(super) fn apply(&mut self, r: Record) {
        match r {
            Record::InstallPrepare(intent) => self.pending = Some(intent),
            Record::InstallResolve(committed) => {
                if let Some(intent) = self.pending.take().filter(|_| committed) {
                    if let Some(cut) = intent.new.cut {
                        if self.id(cut.index) == Some(cut) {
                            self.entries.drain(
                                ..self
                                    .entries
                                    .partition_point(|e| e.log_id.index <= cut.index),
                            );
                        } else {
                            self.entries.clear();
                        }
                        self.purged = Some(cut);
                        if self.known.is_none_or(|k| k.index < cut.index) {
                            self.known = Some(cut);
                        }
                        self.persisted = self.known;
                        self.installed = Some(intent.new);
                    }
                }
            }
            Record::Entry(e) => self.entries.push_back(e),
            Record::Vote(v) => self.vote = Some(v),
            Record::Hint(id) => {
                self.known = id;
                self.persisted = id;
            }
            Record::Truncate(id) => self
                .entries
                .truncate(self.entries.partition_point(|e| e.log_id.index < id.index)),
            Record::Purge { boundary, snapshot } => {
                self.entries.drain(
                    ..self
                        .entries
                        .partition_point(|e| e.log_id.index <= boundary.index),
                );
                self.purged = Some(boundary);
                // The caller fenced publication of this exact snapshot before submitting purge.
                if self.known.is_none_or(|old| old.index < snapshot.index) {
                    self.known = Some(snapshot);
                }
            }
        }
    }
}
