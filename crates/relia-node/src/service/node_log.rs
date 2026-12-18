use std::fmt::Debug;

use openraft::storage::{LogFlushed, RaftLogReader, RaftLogStorage};
use openraft::{Entry, LogId, LogState, OptionalSend, StorageError, Vote};
use relia_store::{ReliaRaftConfig, StoreError, WalLogStore};

#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
use relia_store::SegmentedLogStore;

#[derive(Clone, Debug)]
pub(super) enum NodeLogStore {
    Legacy(WalLogStore),
    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    Segmented(SegmentedLogStore),
}

impl NodeLogStore {
    pub(super) fn entry_count(&self) -> Result<usize, StoreError> {
        match self {
            Self::Legacy(store) => store.entry_count(),
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.entry_count(),
        }
    }
    #[cfg(test)]
    pub(super) fn meta_write_count(&self) -> Result<u64, StoreError> {
        match self {
            Self::Legacy(store) => store.meta_write_count(),
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(_) => Ok(0),
        }
    }

    pub(super) fn metric_counts(&self) -> Result<(u64, u64, usize), StoreError> {
        match self {
            Self::Legacy(store) => store.metric_counts(),
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => Ok((0, 0, store.entry_count()?)),
        }
    }

    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    pub(super) fn segmented(&self) -> Option<&SegmentedLogStore> {
        match self {
            Self::Segmented(store) => Some(store),
            Self::Legacy(_) => None,
        }
    }

    pub(super) fn failure_watch(&self) -> Option<tokio::sync::watch::Receiver<Option<String>>> {
        match self {
            Self::Legacy(_) => None,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => Some(store.failure()),
        }
    }
}

impl RaftLogReader<ReliaRaftConfig> for NodeLogStore {
    async fn try_get_log_entries<RB: std::ops::RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<ReliaRaftConfig>>, StorageError<u64>> {
        match self {
            Self::Legacy(store) => store.try_get_log_entries(range).await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.try_get_log_entries(range).await,
        }
    }
}

impl RaftLogStorage<ReliaRaftConfig> for NodeLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<ReliaRaftConfig>, StorageError<u64>> {
        match self {
            Self::Legacy(store) => store.get_log_state().await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.get_log_state().await,
        }
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        match self {
            Self::Legacy(store) => store.save_vote(vote).await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.save_vote(vote).await,
        }
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        match self {
            Self::Legacy(store) => store.read_vote().await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.read_vote().await,
        }
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<u64>>,
    ) -> Result<(), StorageError<u64>> {
        match self {
            Self::Legacy(store) => store.save_committed(committed).await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.save_committed(committed).await,
        }
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, StorageError<u64>> {
        match self {
            Self::Legacy(store) => store.read_committed().await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.read_committed().await,
        }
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
        match self {
            Self::Legacy(store) => store.append(entries, callback).await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.append(entries, callback).await,
        }
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        match self {
            Self::Legacy(store) => store.truncate(log_id).await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.truncate(log_id).await,
        }
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        match self {
            Self::Legacy(store) => store.purge(log_id).await,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            Self::Segmented(store) => store.purge(log_id).await,
        }
    }
}
