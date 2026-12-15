//! Deterministic core state machine for the openraft runtime.

use std::fmt;
use std::io::Cursor;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use openraft::storage::RaftStateMachine;
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, OptionalSend, Snapshot,
    SnapshotMeta, StorageError, StoredMembership,
};
use relia_core::{apply_command, CommandEnvelope, CommandResponse, EventEnvelope, State};
use relia_types::Timestamp;
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::raft::{log_id_from_parts, storage_io, ReliaRaftConfig};
use crate::snapshot::{SnapshotManifest, SnapshotStore};

/// Current `LogCommand` payload version.
pub const LOG_COMMAND_VERSION: u16 = 1;

/// Payload stored inside `RecordType::Command` WAL frames.
///
/// Field order and types match the pre-openraft node record so existing WAL frame payloads decode
/// unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogCommand {
    pub v: u16,
    pub ts_micros: u64,
    pub term: u64,
    pub command: CommandEnvelope,
}

impl LogCommand {
    /// Construct a version-1 log command.
    pub fn new(ts_micros: u64, term: u64, command: CommandEnvelope) -> Self {
        Self {
            v: LOG_COMMAND_VERSION,
            ts_micros,
            term,
            command,
        }
    }

    /// Encode for an openraft normal entry.
    pub fn encode(&self) -> Result<Vec<u8>, StoreError> {
        postcard::to_allocvec(self)
            .map_err(|e| StoreError::Serialization(format!("log command encode: {e}")))
    }

    /// Decode from an openraft normal entry payload.
    pub fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        postcard::from_bytes(bytes)
            .map_err(|e| StoreError::Serialization(format!("log command decode: {e}")))
    }
}

/// Observer notified after each applied core command.
pub trait ApplyObserver: Send + Sync + 'static {
    /// Called with the command response, derived events, post-apply state, and log index.
    fn on_apply(
        &self,
        response: &CommandResponse,
        events: &[EventEnvelope],
        state: &State,
        log_index: u64,
    );
}

/// BLAKE3 hash of canonical postcard state bytes.
pub fn state_hash(state: &State) -> Result<String, StoreError> {
    let bytes = postcard::to_allocvec(state)
        .map_err(|e| StoreError::Serialization(format!("state encode: {e}")))?;
    Ok(format!("blake3:{}", blake3::hash(&bytes).to_hex()))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CoreStateData {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    state: State,
}

struct CoreInner {
    data: CoreStateData,
    snapshots: SnapshotStore,
    shard_id: u32,
    observer: Option<Arc<dyn ApplyObserver>>,
}

/// openraft state machine over the deterministic [`State`].
#[derive(Clone)]
pub struct CoreStateMachine {
    inner: Arc<Mutex<CoreInner>>,
    view: Arc<RwLock<Arc<State>>>,
}

impl fmt::Debug for CoreStateMachine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoreStateMachine")
            .field("shard_id", &self.inner.lock().map(|g| g.shard_id).ok())
            .finish()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, StoreError> {
    mutex
        .lock()
        .map_err(|_| StoreError::Io(std::io::Error::other("core state mutex poisoned")))
}

fn snapshot_manifest(shard_id: u32, data: &CoreStateData) -> Result<SnapshotManifest, StoreError> {
    let last_index = data.last_applied.map(|l| l.index).unwrap_or(0);
    let last_term = data.last_applied.map(|l| l.leader_id.term).unwrap_or(0);
    let mut manifest = SnapshotManifest::new(
        shard_id,
        data.state.schema_version,
        data.state.last_seq.get(),
        last_index,
        last_term,
        state_hash(&data.state)?,
        0,
        "none",
    );
    manifest.quote_seqs = data
        .state
        .quotes
        .iter()
        .map(|(id, quote)| (id.get(), quote.quote_seq))
        .collect();
    Ok(manifest)
}

fn decode_state_data(body: &[u8]) -> Result<CoreStateData, StoreError> {
    postcard::from_bytes(body)
        .map_err(|e| StoreError::CorruptSnapshot(format!("core state decode: {e}")))
}

type AppliedState = (Option<LogId<u64>>, StoredMembership<u64, BasicNode>);

impl CoreStateMachine {
    /// Open the state machine, restoring the persisted snapshot when present.
    pub fn open(
        dir: impl AsRef<Path>,
        shard_id: u32,
        initial_state: State,
        observer: Option<Arc<dyn ApplyObserver>>,
    ) -> Result<Self, StoreError> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let snapshots = SnapshotStore::new(dir);
        let data = match snapshots.load()? {
            Some(record) => {
                if record.manifest.shard_id != shard_id {
                    return Err(StoreError::CorruptSnapshot(format!(
                        "snapshot shard {} does not match {}",
                        record.manifest.shard_id, shard_id
                    )));
                }
                let data: CoreStateData = postcard::from_bytes(&record.body)
                    .map_err(|e| StoreError::CorruptSnapshot(format!("core state decode: {e}")))?;
                if state_hash(&data.state)? != record.manifest.state_hash {
                    return Err(StoreError::CorruptSnapshot(
                        "snapshot state hash mismatch".into(),
                    ));
                }
                data
            }
            None => CoreStateData {
                last_applied: None,
                last_membership: StoredMembership::default(),
                state: initial_state,
            },
        };
        let view = Arc::new(data.state.clone());
        Ok(Self {
            inner: Arc::new(Mutex::new(CoreInner {
                data,
                snapshots,
                shard_id,
                observer,
            })),
            view: Arc::new(RwLock::new(view)),
        })
    }

    /// Immutable state snapshot published after the latest apply or snapshot install.
    pub fn snapshot_view(&self) -> Arc<State> {
        match self.view.read() {
            Ok(guard) => Arc::clone(&guard),
            Err(poisoned) => Arc::clone(&poisoned.into_inner()),
        }
    }

    /// Last applied log id and membership.
    pub fn applied(&self) -> Result<AppliedState, StoreError> {
        let inner = lock(&self.inner)?;
        Ok((inner.data.last_applied, inner.data.last_membership.clone()))
    }

    fn publish(&self, state: &State) -> Result<(), StoreError> {
        let mut view = self
            .view
            .write()
            .map_err(|_| StoreError::Io(std::io::Error::other("snapshot view poisoned")))?;
        *view = Arc::new(state.clone());
        Ok(())
    }
}

impl RaftStateMachine<ReliaRaftConfig> for CoreStateMachine {
    type SnapshotBuilder = CoreStateMachine;

    async fn applied_state(&mut self) -> Result<AppliedState, StorageError<u64>> {
        let inner = lock(&self.inner)
            .map_err(|e| storage_io(e, ErrorSubject::StateMachine, ErrorVerb::Read))?;
        Ok((inner.data.last_applied, inner.data.last_membership.clone()))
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
            let expected = inner
                .data
                .last_applied
                .map(|prev| prev.index.saturating_add(1))
                .unwrap_or(0);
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
            let response = match &entry.payload {
                EntryPayload::Blank => Vec::new(),
                EntryPayload::Membership(membership) => {
                    inner.data.last_membership =
                        StoredMembership::new(Some(log_id), membership.clone());
                    Vec::new()
                }
                EntryPayload::Normal(data) => {
                    let log_command = LogCommand::decode(data).map_err(|e| {
                        storage_io(e, ErrorSubject::Apply(log_id), ErrorVerb::Write)
                    })?;
                    if log_command.v != LOG_COMMAND_VERSION {
                        return Err(storage_io(
                            StoreError::Serialization(format!(
                                "unsupported log command version {}",
                                log_command.v
                            )),
                            ErrorSubject::Apply(log_id),
                            ErrorVerb::Write,
                        ));
                    }
                    let outcome = apply_command(
                        &mut inner.data.state,
                        &log_command.command,
                        Timestamp::from_micros(log_command.ts_micros),
                        log_id.leader_id.term,
                    );
                    let encoded = postcard::to_allocvec(&outcome.response).map_err(|e| {
                        storage_io(
                            StoreError::Serialization(format!("response encode: {e}")),
                            ErrorSubject::Apply(log_id),
                            ErrorVerb::Write,
                        )
                    })?;
                    if let Some(observer) = inner.observer.clone() {
                        observer.on_apply(
                            &outcome.response,
                            &outcome.events,
                            &inner.data.state,
                            log_id.index,
                        );
                    }
                    encoded
                }
            };
            inner.data.last_applied = Some(log_id);
            responses.push(response);
        }
        let state = inner.data.state.clone();
        drop(inner);
        self.publish(&state)
            .map_err(|e| storage_io(e, ErrorSubject::StateMachine, ErrorVerb::Write))?;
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
        let mut data = decode_state_data(&body)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Read))?;
        if let Some(log_id) = meta.last_log_id {
            data.last_applied = Some(log_id);
        }
        data.last_membership = meta.last_membership.clone();
        let mut inner = lock(&self.inner)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        let manifest = snapshot_manifest(inner.shard_id, &data)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        let stored_body = postcard::to_allocvec(&data).map_err(|e| {
            storage_io(
                StoreError::Serialization(format!("snapshot encode: {e}")),
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
            )
        })?;
        inner
            .snapshots
            .write(manifest, &stored_body)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        inner.data = data;
        let state = inner.data.state.clone();
        drop(inner);
        self.publish(&state)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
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
        let data = decode_state_data(&record.body)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Read))?;
        let last_log_id = Some(log_id_from_parts(
            record.manifest.last_log_index,
            record.manifest.last_log_term,
        ));
        let meta = SnapshotMeta {
            last_log_id,
            last_membership: data.last_membership,
            snapshot_id: format!("snap-{}", record.manifest.last_log_index),
        };
        Ok(Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(record.body)),
        }))
    }
}

impl openraft::storage::RaftSnapshotBuilder<ReliaRaftConfig> for CoreStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<ReliaRaftConfig>, StorageError<u64>> {
        let inner = lock(&self.inner)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        let body = postcard::to_allocvec(&inner.data).map_err(|e| {
            storage_io(
                StoreError::Serialization(format!("snapshot encode: {e}")),
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
            )
        })?;
        let manifest = snapshot_manifest(inner.shard_id, &inner.data)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        inner
            .snapshots
            .write(manifest, &body)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Write))?;
        let last_index = inner.data.last_applied.map(|l| l.index).unwrap_or(0);
        let meta = SnapshotMeta {
            last_log_id: inner.data.last_applied,
            last_membership: inner.data.last_membership.clone(),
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
    use openraft::storage::RaftSnapshotBuilder;
    use relia_core::{Command, SymbolSpec, COMMAND_VERSION};
    use relia_types::{GroupId, Money, Price, Qty, ShardId, SymbolId, TenantId};

    fn initial_state() -> State {
        let mut state = State::new(ShardId::new(0));
        state.add_symbol(SymbolSpec {
            symbol_id: SymbolId::new(1001),
            symbol: "EURUSD".into(),
            display_name: "EUR/USD".into(),
            price_scale: 5,
            tick_size: Price::parse("0.00001", 5).unwrap(),
            qty_scale: 2,
            min_qty: Qty::parse("0.01", 2).unwrap(),
            max_qty: Qty::parse("100.00", 2).unwrap(),
            qty_step: Qty::parse("0.01", 2).unwrap(),
            contract_size: 100_000,
            profit_currency: "USD".into(),
            margin_currency: "USD".into(),
            trading_open: true,
            frozen: false,
        });
        state
    }

    fn envelope(
        payload: Command,
        key: &str,
        account: Option<relia_types::AccountId>,
    ) -> CommandEnvelope {
        CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: format!("cmd-{key}"),
            idempotency_key: key.into(),
            tenant_id: TenantId::new(1),
            shard_id: ShardId::new(0),
            account_id: account,
            issued_at_micros: 0,
            payload,
        }
    }

    fn entry(
        index: u64,
        term: u64,
        payload: EntryPayload<ReliaRaftConfig>,
    ) -> Entry<ReliaRaftConfig> {
        Entry {
            log_id: log_id_from_parts(index, term),
            payload,
        }
    }

    fn normal(index: u64, term: u64, ts: u64, command: CommandEnvelope) -> Entry<ReliaRaftConfig> {
        let bytes = LogCommand::new(ts, term, command).encode().unwrap();
        entry(index, term, EntryPayload::Normal(bytes))
    }

    #[tokio::test]
    async fn core_state_machine_applies_commands_and_restores_snapshot_tail() {
        let dir = tempfile::tempdir().unwrap();
        let mut sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let membership =
            openraft::Membership::new(vec![std::collections::BTreeSet::from([1])], None);
        let open = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            "open",
            None,
        );
        let deposit = envelope(
            Command::Deposit {
                amount: Money::parse("1000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "deposit",
            Some(relia_types::AccountId::new(1)),
        );
        let responses = sm
            .apply(vec![
                entry(0, 0, EntryPayload::Membership(membership)),
                normal(1, 1, 1_000, open),
                normal(2, 1, 2_000, deposit),
            ])
            .await
            .unwrap();
        assert_eq!(responses.len(), 3);
        assert!(responses[0].is_empty());
        let open_resp: CommandResponse = postcard::from_bytes(&responses[1]).unwrap();
        assert!(open_resp.is_ok());
        let deposit_resp: CommandResponse = postcard::from_bytes(&responses[2]).unwrap();
        assert!(deposit_resp.is_ok());
        assert_eq!(
            sm.snapshot_view().accounts[&relia_types::AccountId::new(1)]
                .balance
                .to_string(),
            "1000.00"
        );
        assert_eq!(sm.applied().unwrap().0.unwrap().index, 2);

        let snapshot = sm.build_snapshot().await.unwrap();
        let head_hash = state_hash(&sm.snapshot_view()).unwrap();
        assert_eq!(snapshot.meta.last_log_id.unwrap().index, 2);

        // A new machine restores the snapshot and applies the tail.
        let mut restored = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        assert_eq!(state_hash(&restored.snapshot_view()).unwrap(), head_hash);
        let quote = envelope(
            Command::RecordQuote {
                symbol_id: SymbolId::new(1001),
                bid: Price::parse("1.08421", 5).unwrap(),
                ask: Price::parse("1.08433", 5).unwrap(),
                quote_seq: 1,
                source_ts_micros: 3_000,
                accepted: true,
            },
            "",
            None,
        );
        restored
            .apply(vec![normal(3, 1, 3_000, quote)])
            .await
            .unwrap();
        assert_eq!(restored.applied().unwrap().0.unwrap().index, 3);
        assert!(restored
            .snapshot_view()
            .quotes
            .contains_key(&SymbolId::new(1001)));
    }

    #[tokio::test]
    async fn core_state_machine_rejects_gap() {
        let dir = tempfile::tempdir().unwrap();
        let mut sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let err = sm
            .apply(vec![entry(1, 1, EntryPayload::Blank)])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("contiguous"));
    }
}
