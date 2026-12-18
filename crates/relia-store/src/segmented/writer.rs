//! The worker publishes only synced log entries. A piggyback hint may be known before it is synced.

mod state;
#[cfg(test)]
mod tests;
mod worker;
use super::journal::{Journal, JournalPin};
use super::{InstallIntent, SnapshotStamp};
use crate::{ReliaRaftConfig, StoreError};
use openraft::storage::LogFlushed;
use openraft::{Entry, LogId, LogState, Vote};
pub(crate) use state::LogicalState;
use state::{Record, MAX_RECORD};
use std::fs::File;
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, RwLock};
use std::thread;
use tokio::sync::{oneshot, watch, OwnedSemaphorePermit, Semaphore};

const MAX_OPS: usize = 256;
const TARGET: usize = 2 * 1024 * 1024;
fn bad(msg: &str) -> StoreError {
    StoreError::CorruptLog(msg.into())
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum CommitMode {
    Strict,
    Piggyback,
}

enum Op {
    Append(Vec<Record>),
    Control(Record),
    Barrier(Option<LogId<u64>>),
    Pin(LogId<u64>),
    Install(
        InstallIntent,
        Box<dyn FnOnce() -> Result<(), StoreError> + Send>,
    ),
    Shutdown,
    #[cfg(test)]
    Panic,
}

type Permits = (OwnedSemaphorePermit, OwnedSemaphorePermit);
type Completion = (Option<JournalPin>, Permits);
struct Request {
    op: Op,
    callback: Callback,
    bytes: usize,
    permits: Permits,
    done: oneshot::Sender<Completion>,
}

#[derive(Default)]
struct Callback(Option<LogFlushed<ReliaRaftConfig>>);
impl Drop for Callback {
    fn drop(&mut self) {
        if let Some(cb) = self.0.take() {
            cb.log_io_completed(Err(std::io::Error::other("WAL append did not complete")));
        }
    }
}
impl Request {
    fn complete(mut self, pin: Option<JournalPin>) {
        if let Some(cb) = self.callback.0.take() {
            cb.log_io_completed(Ok(()));
        }
        let _ = self.done.send((pin, self.permits));
    }
}

#[derive(Debug)]
struct Shared {
    state: RwLock<LogicalState>,
    failure: watch::Sender<Option<String>>,
    count: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    stopped: AtomicBool,
    #[cfg(test)]
    fail_hint_sync: AtomicBool,
}

impl Shared {
    fn check(&self) -> Result<(), StoreError> {
        if let Some(msg) = &*self.failure.borrow() {
            return Err(StoreError::Io(std::io::Error::other(msg.clone())));
        }
        Ok(())
    }
    fn fail(&self, msg: String) {
        self.failure.send_if_modified(|old| {
            if old.is_none() {
                *old = Some(msg);
                true
            } else {
                false
            }
        });
        self.count.close();
        self.bytes.close();
    }
    fn read<T>(&self, f: impl FnOnce(&LogicalState) -> T) -> Result<T, StoreError> {
        self.check()?;
        let state = self
            .state
            .read()
            .map_err(|_| bad("writer state poisoned"))?;
        let value = f(&state);
        self.check()?;
        Ok(value)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Writer {
    shared: Arc<Shared>,
    tx: mpsc::SyncSender<Request>,
    admission: Arc<tokio::sync::Mutex<()>>,
    join: Arc<Mutex<Option<thread::JoinHandle<()>>>>,
}

impl Writer {
    pub(crate) fn start(
        journal: Journal,
        state: LogicalState,
        mode: CommitMode,
        guard: File,
    ) -> Result<Self, StoreError> {
        if state.pending_install().is_some() {
            return Err(bad("cannot serve unresolved snapshot install"));
        }
        let (tx, rx) = mpsc::sync_channel(MAX_OPS);
        let shared = Arc::new(Shared {
            state: RwLock::new(state),
            failure: journal.failure_sender(),
            count: Arc::new(Semaphore::new(MAX_OPS)),
            bytes: Arc::new(Semaphore::new(MAX_RECORD)),
            stopped: AtomicBool::new(false),
            #[cfg(test)]
            fail_hint_sync: AtomicBool::new(false),
        });
        shared.check()?;
        let s = shared.clone();
        let join = thread::Builder::new()
            .name("segmented-wal".into())
            .spawn(move || {
                let _guard = guard;
                let mut journal = journal;
                let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    worker::run(&mut journal, &rx, &s, mode)
                }));
                match run {
                    Ok(Ok(())) => (),
                    Ok(Err(err)) => s.fail(err.to_string()),
                    Err(_) => s.fail("WAL writer panicked".into()),
                }
            })?;
        Ok(Self {
            shared,
            tx,
            admission: Default::default(),
            join: Arc::new(Mutex::new(Some(join))),
        })
    }
    pub(crate) fn failure(&self) -> watch::Receiver<Option<String>> {
        self.shared.failure.subscribe()
    }
    #[cfg(feature = "segmented-fixture")]
    pub(crate) fn force_failure(&self, message: impl Into<String>) {
        self.shared.fail(message.into());
    }
    pub(crate) fn entry_count(&self) -> Result<usize, StoreError> {
        self.view(|s| s.entries.len())
    }
    pub(crate) fn read_entries(
        &self,
        range: impl RangeBounds<u64>,
    ) -> Result<Vec<Entry<ReliaRaftConfig>>, StoreError> {
        self.view(|s| s.read_entries(range))
    }
    pub(crate) fn log_state(&self) -> Result<LogState<ReliaRaftConfig>, StoreError> {
        self.view(LogicalState::log_state)
    }
    pub(crate) fn read_vote(&self) -> Result<Option<Vote<u64>>, StoreError> {
        self.view(LogicalState::read_vote)
    }
    pub(crate) fn read_committed(&self) -> Result<Option<LogId<u64>>, StoreError> {
        self.view(|s| s.known)
    }
    pub(crate) fn persisted_hint(&self) -> Result<Option<LogId<u64>>, StoreError> {
        self.view(LogicalState::persisted_hint)
    }
    fn view<T>(&self, f: impl FnOnce(&LogicalState) -> T) -> Result<T, StoreError> {
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(bad("WAL writer closed"));
        }
        self.shared.read(|st| {
            if st.pending_install().is_some() {
                Err(bad("snapshot publication in progress"))
            } else {
                Ok(f(st))
            }
        })?
    }

    // Caller holds admission across permit acquisition and send; a small control op cannot overtake a large append.
    async fn enqueue(
        &self,
        op: Op,
        bytes: usize,
        callback: Callback,
    ) -> Result<oneshot::Receiver<Completion>, StoreError> {
        self.shared.check()?;
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(bad("WAL writer closed"));
        }
        let items = match &op {
            Op::Append(records) => records.len().max(1),
            _ => 1,
        };
        if items > MAX_OPS || bytes > MAX_RECORD {
            return Err(bad("operation exceeds bounded WAL admission"));
        }
        let count = self
            .shared
            .count
            .clone()
            .acquire_many_owned(items as u32)
            .await
            .map_err(|_| bad("WAL admission closed"))?;
        let bytes_permit = self
            .shared
            .bytes
            .clone()
            .acquire_many_owned(bytes.max(1) as u32)
            .await
            .map_err(|_| bad("WAL admission closed"))?;
        self.shared.check()?;
        let (done, rx) = oneshot::channel();
        let stop = matches!(op, Op::Shutdown);
        let request = Request {
            op,
            bytes,
            callback,
            permits: (count, bytes_permit),
            done,
        };
        if self.tx.try_send(request).is_err() {
            self.shared
                .fail("WAL queue disconnected or overbooked".into());
            return Err(bad("WAL send failed"));
        }
        if stop {
            self.shared.stopped.store(true, Ordering::Release);
        }
        Ok(rx)
    }
    async fn wait(
        &self,
        rx: oneshot::Receiver<Completion>,
    ) -> Result<Option<JournalPin>, StoreError> {
        match rx.await {
            Ok((pin, _permits)) => {
                self.shared.check()?;
                Ok(pin)
            }
            Err(_) => {
                // A failing operation drops its reply while unwinding the run loop. Don't
                // return an error to the caller while reads can still observe a healthy store.
                let mut failure = self.failure();
                let _ = failure.wait_for(|v| v.is_some()).await;
                self.shared.check()?;
                Err(bad("WAL worker dropped completion"))
            }
        }
    }
    async fn submit(&self, op: Op) -> Result<Option<JournalPin>, StoreError> {
        let lock = self.admission.lock().await;
        // The snapshot writer owns one separately bounded body. Never queue another
        // payload alongside its publication closure or outstanding completion.
        let bytes = if matches!(&op, Op::Install(..)) {
            MAX_RECORD
        } else {
            64
        };
        let rx = self.enqueue(op, bytes, Callback::default()).await?;
        drop(lock);
        self.wait(rx).await
    }
    pub(crate) async fn append<I: IntoIterator<Item = Entry<ReliaRaftConfig>>>(
        &self,
        entries: I,
        callback: LogFlushed<ReliaRaftConfig>,
    ) -> Result<(), StoreError> {
        let callback = Callback(Some(callback));
        let lock = self.admission.lock().await;
        let mut batch = Vec::new();
        let mut bytes = 0;
        for entry in entries {
            let r = Record::Entry(entry);
            let size = r.charge()?;
            if !batch.is_empty() && (batch.len() == MAX_OPS || bytes + size > TARGET) {
                let rx = self
                    .enqueue(
                        Op::Append(std::mem::take(&mut batch)),
                        bytes,
                        Callback::default(),
                    )
                    .await?;
                self.wait(rx).await?;
                bytes = 0;
            }
            batch.push(r);
            bytes += size;
        }
        let rx = self.enqueue(Op::Append(batch), bytes, callback).await?;
        drop(lock);
        self.wait(rx).await.map(|_| ())
    }
    pub(crate) async fn vote(&self, v: Vote<u64>) -> Result<(), StoreError> {
        self.submit(Op::Control(Record::Vote(v))).await.map(|_| ())
    }
    pub(crate) async fn hint(&self, h: Option<LogId<u64>>) -> Result<(), StoreError> {
        self.submit(Op::Control(Record::Hint(h))).await.map(|_| ())
    }
    pub(crate) async fn truncate(&self, id: LogId<u64>) -> Result<(), StoreError> {
        self.submit(Op::Control(Record::Truncate(id)))
            .await
            .map(|_| ())
    }
    pub(crate) async fn purge(
        &self,
        boundary: LogId<u64>,
        snapshot: LogId<u64>,
    ) -> Result<(), StoreError> {
        self.submit(Op::Control(Record::Purge { boundary, snapshot }))
            .await
            .map(|_| ())
    }
    pub(crate) async fn barrier(&self, cut: Option<LogId<u64>>) -> Result<(), StoreError> {
        self.submit(Op::Barrier(cut)).await.map(|_| ())
    }
    pub(crate) async fn pin_snapshot(&self, last: LogId<u64>) -> Result<JournalPin, StoreError> {
        self.submit(Op::Pin(last))
            .await?
            .ok_or_else(|| bad("missing WAL pin"))
    }
    pub(crate) async fn install_snapshot(
        &self,
        intent: InstallIntent,
        publish: impl FnOnce() -> Result<(), StoreError> + Send + 'static,
    ) -> Result<(), StoreError> {
        self.submit(Op::Install(intent, Box::new(publish)))
            .await
            .map(|_| ())
    }
    pub(crate) async fn shutdown(&self) -> Result<(), StoreError> {
        let result = self.submit(Op::Shutdown).await;
        let join = self
            .join
            .lock()
            .map_err(|_| bad("join lock poisoned"))?
            .take();
        if let Some(j) = join {
            tokio::task::spawn_blocking(move || j.join().map_err(|_| bad("WAL writer panicked")))
                .await
                .map_err(|e| StoreError::Io(std::io::Error::other(e)))??;
        }
        self.shared.check()?;
        result.map(|_| ())
    }
}
