//! OpenRaft storage boundary for disposable segmented fixtures.

use std::{fmt::Debug, ops::RangeBounds};

use openraft::storage::{LogFlushed, RaftLogReader, RaftLogStorage};
use openraft::{Entry, ErrorSubject, ErrorVerb, LogId, LogState, OptionalSend, StorageError, Vote};

use super::journal::Event;
use super::{invalid, ordered, proven_cut, writer::LogicalState, SegmentedLogStore};
use crate::raft::{covering_snapshot, storage_io, ReliaRaftConfig};
use crate::StoreError;

impl SegmentedLogStore {
    pub(crate) const MAX_SNAPSHOT_FILE: u64 = super::install::MAX_SNAPSHOT_FILE;

    pub(crate) fn install_fixture_snapshot(
        &self,
        intent: super::InstallIntent,
        publish: impl FnOnce() -> Result<(), StoreError> + Send + 'static,
    ) -> Result<(), StoreError> {
        tokio::runtime::Handle::current().block_on(self.writer.install_snapshot(intent, publish))
    }

    pub(crate) fn check_snapshot_fence(
        &self,
        fence: &tokio::sync::watch::Receiver<crate::core_state::DurableSnapshot>,
    ) -> Result<(), StoreError> {
        if !self.snapshot_fence.same_channel(fence) {
            return Err(invalid("snapshot builder belongs to a different fixture"));
        }
        Ok(())
    }

    // Called only from the snapshot's spawn_blocking worker, outside the live state lock.
    pub(crate) fn snapshot_entries(
        &self,
        base: Option<LogId<u64>>,
        first: u64,
        last: LogId<u64>,
    ) -> Result<Vec<Entry<ReliaRaftConfig>>, StoreError> {
        let pin = tokio::runtime::Handle::current().block_on(self.writer.pin_snapshot(last))?;
        let mut disk = LogicalState::default();
        let mut budget = 128 * 1024 * 1024_usize;
        pin.replay(|event| match event {
            Event::Base(bytes) => {
                budget = budget
                    .checked_sub(bytes.len())
                    .ok_or_else(|| invalid("pinned logical history exceeds 128 MiB"))?;
                disk.load_checkpoint(bytes)
            }
            Event::Record(record) => {
                budget = budget
                    .checked_sub(record.len())
                    .ok_or_else(|| invalid("pinned logical history exceeds 128 MiB"))?;
                disk.replay(record)
            }
        })?;
        proven_cut(&disk, base)?;
        if !disk.persisted_hint().is_some_and(|h| ordered(last, h)) {
            return Err(invalid(
                "pinned journal has no commit hint covering snapshot cut",
            ));
        }
        let entries = disk.read_entries(first..=last.index);
        if entries.first().is_none_or(|e| e.log_id.index != first)
            || entries.last().is_none_or(|e| e.log_id != last)
            || entries
                .windows(2)
                .any(|w| w[0].log_id.index.checked_add(1) != Some(w[1].log_id.index))
        {
            return Err(invalid(
                "pinned journal lacks consecutive entries through requested full LogId",
            ));
        }
        Ok(entries)
    }
}

impl RaftLogReader<ReliaRaftConfig> for SegmentedLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<ReliaRaftConfig>>, StorageError<u64>> {
        self.writer
            .read_entries(range)
            .map_err(|e| storage_io(e, ErrorSubject::Logs, ErrorVerb::Read))
    }
}

impl RaftLogStorage<ReliaRaftConfig> for SegmentedLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<ReliaRaftConfig>, StorageError<u64>> {
        self.writer
            .log_state()
            .map_err(|e| storage_io(e, ErrorSubject::Logs, ErrorVerb::Read))
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        self.writer
            .vote(*vote)
            .await
            .map_err(|e| storage_io(e, ErrorSubject::Vote, ErrorVerb::Write))
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        self.writer
            .read_vote()
            .map_err(|e| storage_io(e, ErrorSubject::Vote, ErrorVerb::Read))
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<u64>>,
    ) -> Result<(), StorageError<u64>> {
        self.writer
            .hint(committed)
            .await
            .map_err(|e| storage_io(e, ErrorSubject::Store, ErrorVerb::Write))
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, StorageError<u64>> {
        self.writer
            .read_committed()
            .map_err(|e| storage_io(e, ErrorSubject::Store, ErrorVerb::Read))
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
        self.writer
            .append(entries, callback)
            .await
            .map_err(|e| storage_io(e, ErrorSubject::Logs, ErrorVerb::Write))
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        self.writer
            .truncate(log_id)
            .await
            .map_err(|e| storage_io(e, ErrorSubject::Log(log_id), ErrorVerb::Delete))
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        let delete = |e| storage_io(e, ErrorSubject::Log(log_id), ErrorVerb::Delete);
        let durable = covering_snapshot(&mut self.snapshot_fence, log_id)
            .await
            .map_err(delete)?;
        self.writer.purge(log_id, durable).await.map_err(delete)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{SegmentedLogStore, SegmentedMode};
    use crate::{CoreStateMachine, ReliaRaftConfig};
    use openraft::storage::{
        RaftLogReader, RaftLogStorage, RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine,
        StorageHelper,
    };
    use openraft::testing::{StoreBuilder, Suite};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, StorageError, Vote};
    use relia_core::State;
    use relia_types::ShardId;
    use std::ops::Bound::{Excluded, Included, Unbounded};
    use tempfile::TempDir;

    fn genesis() -> State {
        State::new(ShardId::new(0))
    }

    struct Fixture(SegmentedMode);

    impl StoreBuilder<ReliaRaftConfig, SegmentedLogStore, CoreStateMachine, TempDir> for Fixture {
        async fn build(
            &self,
        ) -> Result<(TempDir, SegmentedLogStore, CoreStateMachine), StorageError<u64>> {
            let dir = tempfile::tempdir().unwrap();
            let sm = CoreStateMachine::open(dir.path(), 0, genesis(), None).unwrap();
            let log = SegmentedLogStore::open_fixture(dir.path(), 0, &sm, self.0).unwrap();
            let sm = sm
                .with_segmented_snapshot_replay(log.clone(), genesis())
                .unwrap();
            Ok((dir, log, sm))
        }
    }

    type Upstream = Suite<ReliaRaftConfig, SegmentedLogStore, CoreStateMachine, Fixture, TempDir>;

    #[tokio::test]
    async fn openraft_storage_suite_with_consecutive_genesis_and_snapshot_fence() {
        for mode in [SegmentedMode::Strict, SegmentedMode::Piggyback] {
            // Other 0.9.26 cases purge with no snapshot, start above genesis, skip an
            // applied index, or snapshot applied entries never appended/committed to this log.
            macro_rules! run {
                ($case:ident) => {{
                    let (_dir, log, sm) = Fixture(mode).build().await.unwrap();
                    Upstream::$case(log.clone(), sm).await.unwrap();
                    log.shutdown_unclean().await.unwrap();
                }};
            }
            run!(get_initial_state_without_init);
            run!(last_membership_in_log_initial);
            run!(get_membership_initial);
            run!(initial_logs);
            run!(save_vote);
            run!(get_log_entries);
            run!(limited_get_log_entries);
            run!(delete_logs_since_11);
            run!(delete_logs_since_0);
            run!(apply_single);
            run!(apply_multiple);
        }
    }

    fn blank(index: u64) -> Entry<ReliaRaftConfig> {
        let leader = if index == 0 {
            CommittedLeaderId::default()
        } else {
            CommittedLeaderId::new(4, 3)
        };
        Entry {
            log_id: LogId::new(leader, index),
            payload: EntryPayload::Blank,
        }
    }

    #[tokio::test]
    async fn reader_distinguishes_inclusive_exclusive_and_unbounded_ends() {
        for mode in [SegmentedMode::Strict, SegmentedMode::Piggyback] {
            let (_dir, mut log, _sm) = Fixture(mode).build().await.unwrap();
            log.save_vote(&Vote::new_committed(4, 3)).await.unwrap();
            log.blocking_append((0..4).map(blank)).await.unwrap();
            for (bounds, want) in [
                ((Excluded(1), Included(3)), vec![2, 3]),
                ((Included(1), Excluded(3)), vec![1, 2]),
                ((Unbounded, Excluded(0)), vec![]),
                ((Excluded(u64::MAX), Unbounded), vec![]),
                ((Included(3), Excluded(2)), vec![]),
                ((Unbounded, Unbounded), vec![0, 1, 2, 3]),
            ] {
                let got = log.try_get_log_entries(bounds).await.unwrap();
                assert_eq!(got.iter().map(|e| e.log_id.index).collect::<Vec<_>>(), want);
            }
            log.shutdown_unclean().await.unwrap();
        }
    }

    #[tokio::test]
    async fn snapshot_and_recovery_stop_at_commit_not_local_tip() {
        for mode in [SegmentedMode::Strict, SegmentedMode::Piggyback] {
            let (dir, mut log, mut sm) = Fixture(mode).build().await.unwrap();
            let mut base = blank(0);
            base.payload =
                EntryPayload::Membership(openraft::Membership::new(vec![[1, 2, 3].into()], None));
            log.save_vote(&Vote::new_committed(4, 3)).await.unwrap();
            log.blocking_append([base.clone(), blank(1), blank(2), blank(3)])
                .await
                .unwrap();
            log.save_committed(Some(blank(1).log_id)).await.unwrap();
            sm.apply([base, blank(1)]).await.unwrap();
            let snapshot = sm.build_snapshot().await.unwrap();
            assert_eq!(snapshot.meta.last_log_id, Some(blank(1).log_id));
            assert_eq!(
                snapshot.meta.last_membership.log_id(),
                &Some(blank(0).log_id)
            );
            log.purge(blank(1).log_id).await.unwrap();
            log.save_committed(Some(blank(2).log_id)).await.unwrap();
            sm.apply([blank(2)]).await.unwrap();
            log.shutdown(Some(blank(2).log_id)).await.unwrap();
            drop((log, sm));

            let recovered = CoreStateMachine::open(dir.path(), 0, genesis(), None).unwrap();
            let mut log = SegmentedLogStore::open_fixture(dir.path(), 0, &recovered, mode).unwrap();
            let mut sm = recovered
                .with_segmented_snapshot_replay(log.clone(), genesis())
                .unwrap();
            StorageHelper::new(&mut log, &mut sm)
                .get_initial_state()
                .await
                .unwrap();
            assert_eq!(sm.applied().unwrap().0, Some(blank(2).log_id));
            assert_eq!(
                log.get_log_state().await.unwrap().last_log_id,
                Some(blank(3).log_id)
            );
            assert_eq!(
                sm.build_snapshot().await.unwrap().meta.last_log_id,
                Some(blank(2).log_id)
            );
            log.shutdown(Some(blank(2).log_id)).await.unwrap();
        }
    }

    #[tokio::test]
    async fn snapshot_rejects_durable_but_uncommitted_applied_cut() {
        for mode in [SegmentedMode::Strict, SegmentedMode::Piggyback] {
            let (dir, mut log, mut sm) = Fixture(mode).build().await.unwrap();
            log.save_vote(&Vote::new_committed(4, 3)).await.unwrap();
            log.blocking_append([blank(0), blank(1)]).await.unwrap();
            log.save_committed(Some(blank(0).log_id)).await.unwrap();
            sm.apply([blank(0), blank(1)]).await.unwrap();
            assert!(sm.build_snapshot().await.is_err());
            assert!(log.purge(blank(1).log_id).await.is_err());
            assert!(!dir.path().join("snapshot.bin").exists());
            // An invalid pin can poison the writer; neither outcome certifies a clean stop.
            let _ = log.shutdown_unclean().await;
            assert!(!dir.path().join("wal.log/clean").exists());
        }
    }

    #[tokio::test]
    async fn remote_install_establishes_absent_cut_and_allows_consecutive_tail() {
        let source = tempfile::tempdir().unwrap();
        let mut source_sm = CoreStateMachine::open(source.path(), 0, genesis(), None).unwrap();
        let mut m = blank(1);
        m.payload =
            EntryPayload::Membership(openraft::Membership::new(vec![[1, 2, 3].into()], None));
        source_sm.apply([blank(0), m]).await.unwrap();
        let snap = source_sm.build_snapshot().await.unwrap();
        for mode in [SegmentedMode::Strict, SegmentedMode::Piggyback] {
            let (dir, mut log, mut sm) = Fixture(mode).build().await.unwrap();
            log.save_vote(&Vote::new_committed(4, 3)).await.unwrap();
            sm.install_snapshot(&snap.meta, snap.snapshot.clone())
                .await
                .unwrap();
            sm.install_snapshot(&snap.meta, snap.snapshot.clone())
                .await
                .unwrap();
            assert_eq!(
                sm.applied().unwrap(),
                (snap.meta.last_log_id, snap.meta.last_membership.clone())
            );
            log.purge(blank(1).log_id).await.unwrap();
            log.blocking_append([blank(2), blank(3)]).await.unwrap();
            log.save_committed(Some(blank(2).log_id)).await.unwrap();
            sm.apply([blank(2)]).await.unwrap();
            log.shutdown_unclean().await.unwrap();
            drop((log, sm));
            let raw =
                SegmentedLogStore::inspect_fixture(dir.path(), 0, snap.meta.last_log_id).unwrap();
            assert!(!raw.clean);
            assert_eq!(raw.committed, Some(blank(2).log_id));
            assert_eq!(raw.last_log_id, Some(blank(3).log_id));

            let recovered = CoreStateMachine::open(dir.path(), 0, genesis(), None).unwrap();
            let mut log = SegmentedLogStore::open_fixture(dir.path(), 0, &recovered, mode).unwrap();
            let mut sm = recovered
                .with_segmented_snapshot_replay(log.clone(), genesis())
                .unwrap();
            StorageHelper::new(&mut log, &mut sm)
                .get_initial_state()
                .await
                .unwrap();
            let local = sm.build_snapshot().await.unwrap();
            assert_eq!(local.meta.last_log_id, Some(blank(2).log_id));
            assert_eq!(local.meta.last_membership, snap.meta.last_membership);
            log.shutdown(local.meta.last_log_id).await.unwrap();
            let clean =
                SegmentedLogStore::inspect_fixture(dir.path(), 0, local.meta.last_log_id).unwrap();
            assert!(clean.clean);
            assert_eq!(clean.committed, local.meta.last_log_id);
        }
    }

    #[tokio::test]
    async fn snapshot_revalidates_disk_even_if_raft_reader_still_has_cached_entry() {
        use std::os::unix::fs::FileExt;

        for mode in [SegmentedMode::Strict, SegmentedMode::Piggyback] {
            let (dir, mut log, mut sm) = Fixture(mode).build().await.unwrap();
            log.blocking_append([blank(0)]).await.unwrap();
            log.save_committed(Some(blank(0).log_id)).await.unwrap();
            sm.apply([blank(0)]).await.unwrap();
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(dir.path().join("wal.log/segments/epoch-0000000000000001"))
                .unwrap();
            // First RLWA header starts just after the 48-byte segment header.
            file.write_all_at(b"!", 48).unwrap();
            file.sync_data().unwrap();
            assert_eq!(
                log.try_get_log_entries(0..=0).await.unwrap(),
                vec![blank(0)]
            );
            assert!(sm.build_snapshot().await.is_err());
            assert!(sm.snapshot_manifest().is_err());
            assert!(!dir.path().join("snapshot.bin").exists());
            let _ = log.shutdown_unclean().await;
        }
    }
}
