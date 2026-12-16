//! Node service: single-voter openraft runtime with the API backend.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use openraft::error::{ClientWriteError, RaftError};
use openraft::{BasicNode, Raft};
use relia_api::{
    AccountView, ApiError, Backend, BarView, ChallengeRulesRequest, ChallengeView,
    ClosePositionRequest, DealerQueueView, DepositRequest, ExposureView, LoginRequest,
    LoginResponse, ModifyOrderRequest, OrderResult, OrderView, PlaceOrderRequest, PositionView,
    QuoteView, Session, StartChallengeRequest, SymbolView, WithdrawRequest,
};
use relia_core::{
    Challenge, ChallengePhase, ChallengeRules, Clock, Command, CommandEnvelope, CommandResponse,
    OrderState, OrderType, RuleCode, Side, State, SymbolSpec, TimeInForce, COMMAND_VERSION,
    STALE_AFTER_MICROS,
};
use relia_store::{
    ApplyObserver, CoreStateMachine, LogBatch, LogBatchItem, LogCommand, ReliaRaftConfig,
    WalLogStore, SINGLE_VOTER_NODE_ID,
};
use relia_types::{
    AccountId, ChallengeId, ErrorCode, GroupId, Money, OrderId, Price, Qty, ShardId, SymbolId,
    TenantId, Timestamp,
};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

use crate::compliance::{AuditAction, ComplianceStore};
use crate::error::NodeError;
use crate::export::{ProjectionExporter, SqlSink};
use crate::metrics::{refresh_gauges, NodeMetrics};
use crate::network::{serve_raft_rpc, TcpRaftNetworkFactory};
use crate::seed::{
    demo_initial_deposit, demo_shard, demo_symbols, hex_string, quote_bases, synthetic_quote,
    DemoSeed, QuoteBase,
};

/// Node configuration.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub data_dir: PathBuf,
    pub session_ttl_micros: u64,
    /// Automatic snapshot after this many applied log entries (openraft `LogsSinceLast` policy).
    pub snapshot_every_entries: u64,
    /// Keep this many log entries before the snapshot for tail replay after compaction.
    pub compaction_keep_entries: u64,
    /// Time-based snapshot interval; zero disables time-based triggering.
    pub snapshot_interval_micros: u64,
    /// Raft node id (1 for a single-voter node).
    pub node_id: u64,
    /// Listen address for Raft RPCs; `None` keeps the node local-only.
    pub raft_listen_addr: Option<String>,
    /// Peer node id to Raft RPC address map.
    pub raft_peers: BTreeMap<u64, String>,
    /// Initial voter set; empty means `{node_id}`.
    pub raft_initial_members: BTreeSet<u64>,
    /// Raft heartbeat interval in milliseconds.
    pub raft_heartbeat_interval_ms: u64,
    /// Raft election timeout minimum in milliseconds.
    pub raft_election_timeout_min_ms: u64,
    /// Raft election timeout maximum in milliseconds.
    pub raft_election_timeout_max_ms: u64,
    /// Minimum audit retention window in days.
    pub audit_retention_days: u64,
    /// Explicitly grant the demo identity access to desk-wide data on this shard.
    pub allow_demo_dealing: bool,
}

impl NodeConfig {
    /// Default local config under `.relia` with a one hour session TTL.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            session_ttl_micros: 3_600 * 1_000_000,
            snapshot_every_entries: 5_000,
            compaction_keep_entries: 100,
            snapshot_interval_micros: 300_000_000,
            node_id: SINGLE_VOTER_NODE_ID,
            raft_listen_addr: None,
            raft_peers: BTreeMap::new(),
            raft_initial_members: BTreeSet::new(),
            raft_heartbeat_interval_ms: 100,
            raft_election_timeout_min_ms: 300,
            raft_election_timeout_max_ms: 600,
            audit_retention_days: 2_555,
            allow_demo_dealing: false,
        }
    }
}

const WRITER_QUEUE_CAPACITY: usize = 1024;
const WRITER_MAX_BATCH_COMMANDS: usize = 64;
const WRITER_MAX_BATCH_BYTES: usize = 256 * 1024;

struct WriteRequest {
    envelope: CommandEnvelope,
    ts_micros: u64,
    response: oneshot::Sender<Result<CommandResponse, ApiError>>,
}

enum WriterMessage {
    Command(Box<WriteRequest>),
    Group(Vec<WriteRequest>),
}

fn envelope_byte_hint(envelope: &CommandEnvelope) -> usize {
    128 + envelope.command_id.len() + envelope.idempotency_key.len()
}

fn try_push_request(
    batch: &mut Vec<WriteRequest>,
    batch_bytes: &mut usize,
    request: WriteRequest,
) -> Option<WriteRequest> {
    let hint = envelope_byte_hint(&request.envelope);
    if !batch.is_empty()
        && (batch.len() >= WRITER_MAX_BATCH_COMMANDS
            || batch_bytes.saturating_add(hint) > WRITER_MAX_BATCH_BYTES)
    {
        return Some(request);
    }
    *batch_bytes = batch_bytes.saturating_add(hint);
    batch.push(request);
    None
}

fn push_writer_message(
    batch: &mut Vec<WriteRequest>,
    batch_bytes: &mut usize,
    message: WriterMessage,
) -> Option<WriterMessage> {
    match message {
        WriterMessage::Command(request) => try_push_request(batch, batch_bytes, *request)
            .map(|request| WriterMessage::Command(Box::new(request))),
        WriterMessage::Group(requests) => {
            let group_bytes: usize = requests
                .iter()
                .map(|request| envelope_byte_hint(&request.envelope))
                .sum();
            if !batch.is_empty()
                && (batch.len().saturating_add(requests.len()) > WRITER_MAX_BATCH_COMMANDS
                    || batch_bytes.saturating_add(group_bytes) > WRITER_MAX_BATCH_BYTES)
            {
                return Some(WriterMessage::Group(requests));
            }
            for request in requests {
                *batch_bytes = batch_bytes.saturating_add(envelope_byte_hint(&request.envelope));
                batch.push(request);
            }
            None
        }
    }
}

async fn flush_writer_batch(
    batch: Vec<WriteRequest>,
    raft: &Raft<ReliaRaftConfig>,
    log_store: &WalLogStore,
    metrics: &NodeMetrics,
) {
    let batch_len = batch.len();
    metrics.raft_batch_flushes.fetch_add(1, Ordering::Relaxed);
    metrics
        .raft_batch_commands
        .fetch_add(batch_len as u64, Ordering::Relaxed);
    let mut depth = metrics.command_queue_depth.load(Ordering::Relaxed);
    loop {
        let next = depth.saturating_sub(batch_len as u64);
        match metrics.command_queue_depth.compare_exchange_weak(
            depth,
            next,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(actual) => depth = actual,
        }
    }
    let mut senders = Vec::with_capacity(batch_len);
    let mut commands = Vec::with_capacity(batch_len);
    for request in batch {
        senders.push(request.response);
        commands.push((request.envelope, request.ts_micros));
    }
    let term = raft.metrics().borrow().current_term;
    let is_batch = commands.len() > 1;
    let payload = if is_batch {
        let items = commands
            .into_iter()
            .map(|(command, ts_micros)| LogBatchItem { ts_micros, command })
            .collect();
        LogBatch::new(items).encode()
    } else {
        let (command, ts_micros) = commands.into_iter().next().expect("non-empty writer batch");
        LogCommand::new(ts_micros, term, command).encode()
    };
    let payload = match payload {
        Ok(payload) => payload,
        Err(err) => {
            let error = ApiError::new(
                ErrorCode::Internal,
                format!("log command encode failed: {err}"),
            );
            for sender in senders {
                let _ = sender.send(Err(error.clone()));
            }
            return;
        }
    };
    let written =
        match tokio::time::timeout(Duration::from_secs(5), raft.client_write(payload)).await {
            Ok(written) => written,
            Err(_) => {
                for sender in senders {
                    let _ = sender.send(Err(ApiError::from_code(ErrorCode::Timeout)));
                }
                return;
            }
        };
    match written {
        Ok(written) => {
            if is_batch {
                match postcard::from_bytes::<Vec<CommandResponse>>(&written.data) {
                    Ok(responses) if responses.len() == senders.len() => {
                        for (sender, response) in senders.into_iter().zip(responses) {
                            let _ = sender.send(Ok(response));
                        }
                    }
                    Ok(responses) => {
                        let error = ApiError::new(
                            ErrorCode::Internal,
                            format!(
                                "batch response length mismatch: expected {}, got {}",
                                senders.len(),
                                responses.len()
                            ),
                        );
                        for sender in senders {
                            let _ = sender.send(Err(error.clone()));
                        }
                    }
                    Err(err) => {
                        let error = ApiError::new(
                            ErrorCode::Internal,
                            format!("batch response decode failed: {err}"),
                        );
                        for sender in senders {
                            let _ = sender.send(Err(error.clone()));
                        }
                    }
                }
            } else {
                let result = postcard::from_bytes::<CommandResponse>(&written.data).map_err(|e| {
                    ApiError::new(
                        ErrorCode::Internal,
                        format!("command response decode failed: {e}"),
                    )
                });
                if let Some(sender) = senders.into_iter().next() {
                    let _ = sender.send(result);
                }
            }
        }
        Err(err) => {
            let error = map_write_error(err);
            for sender in senders {
                let _ = sender.send(Err(error.clone()));
            }
        }
    }
    if let Ok(entries) = log_store.entry_count() {
        metrics.wal_entries.store(entries as u64, Ordering::Relaxed);
    }
}

async fn writer_loop(
    mut receiver: mpsc::Receiver<WriterMessage>,
    raft: Raft<ReliaRaftConfig>,
    log_store: WalLogStore,
    metrics: Arc<NodeMetrics>,
) {
    let mut pending: Option<WriterMessage> = None;
    loop {
        let first = match pending.take() {
            Some(message) => message,
            None => match receiver.recv().await {
                Some(message) => message,
                None => break,
            },
        };
        let mut batch = Vec::new();
        let mut batch_bytes = 0usize;
        if let Some(deferred) = push_writer_message(&mut batch, &mut batch_bytes, first) {
            pending = Some(deferred);
        }
        loop {
            match receiver.try_recv() {
                Ok(message) => {
                    if let Some(deferred) =
                        push_writer_message(&mut batch, &mut batch_bytes, message)
                    {
                        pending = Some(deferred);
                        break;
                    }
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => break,
            }
        }
        flush_writer_batch(batch, &raft, &log_store, &metrics).await;
    }
}

#[derive(Debug, Clone)]
struct StoredSession {
    session: Session,
    expires_at_micros: u64,
}

/// Single-node engine service implementing the HTTP backend.
pub struct NodeService {
    seed: DemoSeed,
    account_id: AccountId,
    raft: Raft<ReliaRaftConfig>,
    log_store: WalLogStore,
    state_machine: CoreStateMachine,
    sessions: Mutex<HashMap<String, StoredSession>>,
    metrics: Arc<NodeMetrics>,
    clock: Arc<dyn Clock + Send + Sync>,
    quote_bases: BTreeMap<SymbolId, QuoteBase>,
    session_ttl_micros: u64,
    command_counter: AtomicU64,
    write_guard: tokio::sync::Mutex<()>,
    writer_tx: mpsc::Sender<WriterMessage>,
    last_quote_tick_micros: AtomicU64,
    snapshot_every_entries: u64,
    compaction_keep_entries: u64,
    snapshot_interval_micros: u64,
    last_snapshot_at_micros: AtomicU64,
    last_snapshot_index: AtomicU64,
    rpc_calls: Arc<AtomicU64>,
    data_dir: PathBuf,
    compliance: Arc<ComplianceStore>,
    audit_drain: Arc<Mutex<()>>,
    subject_id: String,
    allow_demo_dealing: bool,
    exporter: Arc<Mutex<ProjectionExporter>>,
    export_checkpoint_seq: Arc<AtomicU64>,
    node_id: u64,
    raft_addr: Option<SocketAddr>,
    raft_server_shutdown: Mutex<Option<oneshot::Sender<()>>>,
    raft_server_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl fmt::Debug for NodeService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeService")
            .field("account_id", &self.account_id)
            .field("data_dir", &self.data_dir)
            .finish()
    }
}

fn demo_subject_id(tenant: u32, account: AccountId) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"relia:demo-subject:v1");
    hasher.update(tenant.to_le_bytes());
    hasher.update(account.get().to_le_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, ApiError> {
    mutex
        .lock()
        .map_err(|_| ApiError::new(ErrorCode::Internal, "Service state is unavailable. Retry."))
}

fn map_write_error(err: RaftError<u64, ClientWriteError<u64, BasicNode>>) -> ApiError {
    match err {
        RaftError::APIError(ClientWriteError::ForwardToLeader(_)) => {
            ApiError::from_code(ErrorCode::NotLeader)
        }
        RaftError::APIError(ClientWriteError::ChangeMembershipError(_)) => {
            ApiError::from_code(ErrorCode::Internal)
        }
        RaftError::Fatal(fatal) => {
            tracing::error!(error = %fatal, "raft client write failed");
            ApiError::from_code(ErrorCode::Unavailable)
        }
    }
}

async fn wait_for_leader(raft: &Raft<ReliaRaftConfig>) -> Result<(), NodeError> {
    let mut metrics = raft.metrics();
    let wait = async {
        loop {
            {
                let current = metrics.borrow();
                if current.running_state.is_ok() && current.current_leader.is_some() {
                    return Ok(());
                }
            }
            metrics
                .changed()
                .await
                .map_err(|_| NodeError::Raft("raft metrics channel closed".into()))?;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .map_err(|_| NodeError::StartupTimeout(10))?
}

async fn write_raft_command(
    raft: &Raft<ReliaRaftConfig>,
    envelope: CommandEnvelope,
    ts_micros: u64,
) -> Result<CommandResponse, NodeError> {
    let term = raft.metrics().borrow().current_term;
    let record = LogCommand::new(ts_micros, term, envelope);
    let payload = record
        .encode()
        .map_err(|e| NodeError::Serialization(e.to_string()))?;
    let response = raft
        .client_write(payload)
        .await
        .map_err(|e| NodeError::Raft(e.to_string()))?;
    postcard::from_bytes(&response.data)
        .map_err(|e| NodeError::Serialization(format!("command response decode: {e}")))
}

async fn seed_raft(
    raft: &Raft<ReliaRaftConfig>,
    seed: &DemoSeed,
    ts_micros: u64,
) -> Result<(), NodeError> {
    let tenant = TenantId::new(seed.tenant_id);
    let open = CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: "seed-1".into(),
        idempotency_key: "seed:open".into(),
        tenant_id: tenant,
        shard_id: demo_shard(),
        account_id: None,
        issued_at_micros: ts_micros,
        payload: Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(1),
        },
    };
    let opened = write_raft_command(raft, open, ts_micros).await?;
    if let Some(code) = opened.code {
        return Err(NodeError::Seed(format!(
            "seed account open rejected: {code}"
        )));
    }
    let account_id = opened.account_id.ok_or(NodeError::NoAccount)?;

    let deposit = CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: "seed-2".into(),
        idempotency_key: "seed:deposit".into(),
        tenant_id: tenant,
        shard_id: demo_shard(),
        account_id: Some(account_id),
        issued_at_micros: ts_micros,
        payload: Command::Deposit {
            amount: demo_initial_deposit(),
            currency: "USD".into(),
            reference: "demo seed".into(),
        },
    };
    let deposited = write_raft_command(raft, deposit, ts_micros).await?;
    if let Some(code) = deposited.code {
        return Err(NodeError::Seed(format!("seed deposit rejected: {code}")));
    }

    for (index, (base, quote_ccy, rate, scale)) in [
        ("EUR", "USD", "1.08433", 5u8),
        ("USD", "EUR", "0.92223", 5),
        ("GBP", "USD", "1.27116", 5),
        ("USD", "GBP", "0.78668", 5),
        ("USD", "JPY", "149.52400", 5),
        ("JPY", "USD", "0.00669", 5),
    ]
    .into_iter()
    .enumerate()
    {
        let rate = relia_types::Price::parse(rate, scale)
            .map_err(|e| NodeError::Seed(format!("seed rate parse: {e}")))?;
        let command = CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: format!("seed-rate-{}", index + 1),
            idempotency_key: String::new(),
            tenant_id: tenant,
            shard_id: demo_shard(),
            account_id: None,
            issued_at_micros: ts_micros,
            payload: Command::RecordConversionRate {
                base_currency: base.into(),
                quote_currency: quote_ccy.into(),
                rate,
                rate_seq: 1,
                source_ts_micros: ts_micros,
                accepted: true,
            },
        };
        let response = write_raft_command(raft, command, ts_micros).await?;
        if let Some(code) = response.code {
            return Err(NodeError::Seed(format!(
                "seed conversion rate rejected: {code}"
            )));
        }
    }

    for (index, base) in quote_bases().into_iter().enumerate() {
        let (bid, ask, source_ts) = synthetic_quote(&base, 1, ts_micros);
        let quote = CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: format!("seed-quote-{}", index + 1),
            idempotency_key: String::new(),
            tenant_id: tenant,
            shard_id: demo_shard(),
            account_id: None,
            issued_at_micros: ts_micros,
            payload: Command::RecordQuote {
                symbol_id: base.symbol_id,
                bid,
                ask,
                quote_seq: 1,
                source_ts_micros: source_ts,
                accepted: true,
            },
        };
        let response = write_raft_command(raft, quote, ts_micros).await?;
        if let Some(code) = response.code {
            return Err(NodeError::Seed(format!("seed quote rejected: {code}")));
        }
    }
    Ok(())
}

impl NodeService {
    /// Restore local Raft state, or bootstrap the configured initial membership.
    pub async fn open(
        config: NodeConfig,
        seed: DemoSeed,
        clock: Arc<dyn Clock + Send + Sync>,
    ) -> Result<Arc<Self>, NodeError> {
        if config.node_id == 0
            || (config.raft_initial_members.len() > 1 && config.raft_listen_addr.is_none())
        {
            return Err(NodeError::RaftConfig(
                "Raft requires a nonzero node ID and a listener for multiple voters".into(),
            ));
        }
        for peer in config
            .raft_initial_members
            .iter()
            .filter(|id| **id != config.node_id)
        {
            if !config.raft_peers.contains_key(peer) {
                return Err(NodeError::RaftConfig(format!(
                    "missing Raft address for node {peer}"
                )));
            }
        }
        std::fs::create_dir_all(&config.data_dir)?;
        let shard = demo_shard();
        let log_store = WalLogStore::open(&config.data_dir, shard.get())?;
        if log_store.is_legacy_wal()? {
            return Err(NodeError::LegacyWal(format!(
                "delete {} and restart to create an openraft-compatible log",
                config.data_dir.display()
            )));
        }

        let mut initial_state = State::new(shard);
        for spec in demo_symbols() {
            initial_state.add_symbol(spec);
        }
        let metrics = Arc::new(NodeMetrics::default());
        let observer: Arc<dyn ApplyObserver> = metrics.clone();
        let state_machine =
            CoreStateMachine::open(&config.data_dir, shard.get(), initial_state, Some(observer))?;

        let node_id = config.node_id;
        let raft_config = openraft::Config {
            cluster_name: "relia".into(),
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(
                config.snapshot_every_entries.max(1),
            ),
            max_in_snapshot_log_to_keep: config.compaction_keep_entries.max(1),
            purge_batch_size: 64,
            heartbeat_interval: config.raft_heartbeat_interval_ms.max(1),
            election_timeout_min: config.raft_election_timeout_min_ms.max(2),
            election_timeout_max: config.raft_election_timeout_max_ms.max(3),
            ..Default::default()
        }
        .validate()
        .map_err(|e| NodeError::RaftConfig(e.to_string()))?;
        let network = TcpRaftNetworkFactory::new(config.raft_peers.clone());
        let rpc_calls = network.rpc_calls();
        let raft = Raft::new(
            node_id,
            Arc::new(raft_config),
            network,
            log_store.clone(),
            state_machine.clone(),
        )
        .await
        .map_err(|e| NodeError::Raft(e.to_string()))?;

        let mut raft_addr = None;
        let mut raft_server_shutdown = None;
        let mut raft_server_task = None;
        if let Some(listen) = &config.raft_listen_addr {
            let listener = TcpListener::bind(listen).await?;
            raft_addr = listener.local_addr().ok();
            let (shutdown_tx, shutdown_rx) = oneshot::channel();
            raft_server_shutdown = Some(shutdown_tx);
            let server_raft = raft.clone();
            raft_server_task = Some(tokio::spawn(serve_raft_rpc(
                listener,
                server_raft,
                shutdown_rx,
            )));
        }

        let initial_members = if config.raft_initial_members.is_empty() {
            BTreeSet::from([node_id])
        } else {
            config.raft_initial_members.clone()
        };
        let is_initial_member = initial_members.contains(&node_id);
        let is_bootstrap_leader = initial_members.iter().next().copied() == Some(node_id);
        if is_bootstrap_leader
            && !raft
                .is_initialized()
                .await
                .map_err(|e| NodeError::Raft(e.to_string()))?
        {
            let nodes: BTreeMap<u64, BasicNode> = initial_members
                .iter()
                .map(|id| {
                    let addr = config
                        .raft_peers
                        .get(id)
                        .cloned()
                        .or_else(|| {
                            (*id == node_id)
                                .then(|| raft_addr.map(|addr| addr.to_string()))
                                .flatten()
                        })
                        .unwrap_or_default();
                    (*id, BasicNode::new(addr))
                })
                .collect();
            raft.initialize(nodes)
                .await
                .map_err(|e| NodeError::Raft(e.to_string()))?;
        }
        if is_initial_member {
            wait_for_leader(&raft).await?;
        }

        let leader_now = raft.metrics().borrow().current_leader;
        if is_initial_member
            && leader_now == Some(node_id)
            && state_machine.snapshot_view().accounts.is_empty()
        {
            tokio::time::timeout(
                Duration::from_secs(10),
                seed_raft(&raft, &seed, clock.now_micros().as_micros()),
            )
            .await
            .map_err(|_| NodeError::StartupTimeout(10))??;
        }

        let snapshot = state_machine.snapshot_view();
        let account_id = snapshot
            .accounts
            .keys()
            .next()
            .copied()
            .unwrap_or_else(|| AccountId::new(1));
        let initial_wal_entries = log_store.entry_count()? as u64;
        let initial_snapshot_index = state_machine
            .snapshot_manifest()?
            .map(|manifest| manifest.last_log_index)
            .unwrap_or(0);
        metrics
            .wal_entries
            .store(initial_wal_entries, Ordering::Relaxed);
        metrics
            .startup_wal_entries
            .store(initial_wal_entries, Ordering::Relaxed);
        metrics
            .startup_snapshot_index
            .store(initial_snapshot_index, Ordering::Relaxed);
        metrics
            .snapshot_last_index
            .store(initial_snapshot_index, Ordering::Relaxed);
        metrics
            .last_seq
            .store(snapshot.last_seq.get(), Ordering::Relaxed);
        refresh_gauges(&metrics, &snapshot);
        let quote_bases = quote_bases()
            .into_iter()
            .map(|b| (b.symbol_id, b))
            .collect();
        let command_counter = snapshot.last_seq.get().saturating_add(1).max(1);
        let open_now_micros = clock.now_micros().as_micros();
        let compliance = Arc::new(ComplianceStore::open(
            config.data_dir.join("compliance"),
            config.audit_retention_days,
        )?);
        let subject_id = demo_subject_id(seed.tenant_id, account_id);
        compliance.ensure_subject(
            &subject_id,
            &seed.email,
            relia_types::Timestamp::from_micros(open_now_micros),
        )?;
        let exporter = ProjectionExporter::open(config.data_dir.join("export"))?;
        let export_checkpoint_seq = Arc::new(AtomicU64::new(exporter.checkpoint().last_seq));
        let (writer_tx, writer_rx) = mpsc::channel(WRITER_QUEUE_CAPACITY);
        tokio::spawn(writer_loop(
            writer_rx,
            raft.clone(),
            log_store.clone(),
            metrics.clone(),
        ));
        let service = Arc::new(Self {
            seed,
            account_id,
            raft,
            log_store,
            state_machine,
            sessions: Mutex::new(HashMap::new()),
            metrics,
            clock,
            quote_bases,
            session_ttl_micros: config.session_ttl_micros,
            command_counter: AtomicU64::new(command_counter),
            write_guard: tokio::sync::Mutex::new(()),
            writer_tx,
            last_quote_tick_micros: AtomicU64::new(0),
            snapshot_every_entries: config.snapshot_every_entries.max(1),
            compaction_keep_entries: config.compaction_keep_entries,
            snapshot_interval_micros: config.snapshot_interval_micros,
            last_snapshot_at_micros: AtomicU64::new(open_now_micros),
            last_snapshot_index: AtomicU64::new(initial_snapshot_index),
            rpc_calls,
            data_dir: config.data_dir,
            compliance,
            audit_drain: Arc::new(Mutex::new(())),
            subject_id,
            allow_demo_dealing: config.allow_demo_dealing,
            exporter: Arc::new(Mutex::new(exporter)),
            export_checkpoint_seq,
            node_id,
            raft_addr,
            raft_server_shutdown: Mutex::new(raft_server_shutdown),
            raft_server_task: Mutex::new(raft_server_task),
        });
        service.sync_committed_audit().await?;
        Ok(service)
    }

    /// Immutable state snapshot for tests and public convenience.
    pub fn state_snapshot(&self) -> Arc<State> {
        self.state_machine.snapshot_view()
    }

    fn with_state<R>(&self, f: impl FnOnce(&State) -> Result<R, ApiError>) -> Result<R, ApiError> {
        self.state_machine
            .with_state(f)
            .map_err(|e| ApiError::new(ErrorCode::Internal, format!("state unavailable: {e}")))?
    }

    fn authorize_desk(&self, session: &Session) -> Result<(), ApiError> {
        if self.allow_demo_dealing
            && session.tenant_id == TenantId::new(self.seed.tenant_id)
            && session.account_ids.contains(&self.account_id)
        {
            Ok(())
        } else {
            Err(ApiError::from_code(ErrorCode::Forbidden))
        }
    }

    /// Current Raft leader node id.
    pub fn leader(&self) -> Option<u64> {
        self.raft.metrics().borrow().current_leader
    }

    /// Count of remote RPC attempts; zero for a healthy single-voter node.
    pub fn remote_rpc_calls(&self) -> u64 {
        self.rpc_calls.load(Ordering::Relaxed)
    }

    /// Configured Raft node id.
    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    /// Bound Raft RPC listen address, when the node has one.
    pub fn raft_addr(&self) -> Option<SocketAddr> {
        self.raft_addr
    }

    /// Last applied Raft log index.
    pub fn applied_index(&self) -> u64 {
        self.raft
            .metrics()
            .borrow()
            .last_applied
            .map(|log_id| log_id.index)
            .unwrap_or(0)
    }

    /// Add a learner voter to the Raft cluster and wait for it to catch up.
    pub async fn add_learner(&self, node_id: u64, addr: &str) -> Result<(), ApiError> {
        self.raft
            .add_learner(node_id, BasicNode::new(addr), true)
            .await
            .map_err(map_write_error)?;
        Ok(())
    }

    /// Commit a new Raft voter membership set.
    pub async fn change_membership(&self, members: BTreeSet<u64>) -> Result<(), ApiError> {
        self.raft
            .change_membership(members, false)
            .await
            .map_err(map_write_error)?;
        Ok(())
    }

    /// Stop serving Raft RPCs and shut down the local Raft core.
    pub async fn shutdown(&self) {
        if let Ok(mut guard) = self.raft_server_shutdown.lock() {
            if let Some(tx) = guard.take() {
                let _ = tx.send(());
            }
        }
        let server_task = self
            .raft_server_task
            .lock()
            .ok()
            .and_then(|mut guard| guard.take());
        if let Some(handle) = server_task {
            handle.abort();
            let _ = handle.await;
        }
        let _ = self.raft.shutdown().await;
    }

    /// Trigger a state-machine snapshot, wait for it to land, purge old logs, and update metrics.
    pub async fn trigger_snapshot(&self) -> Result<(), ApiError> {
        let applied_before = self
            .state_machine
            .applied()
            .map_err(|e| ApiError::new(ErrorCode::Internal, format!("applied unavailable: {e}")))?
            .0
            .map(|log_id| log_id.index)
            .unwrap_or(0);
        let started = std::time::Instant::now();
        self.raft.trigger().snapshot().await.map_err(|fatal| {
            tracing::error!(error = %fatal, "raft snapshot trigger failed");
            ApiError::from_code(ErrorCode::SnapshotFailed)
        })?;
        let completed = self
            .raft
            .wait(Some(Duration::from_secs(10)))
            .metrics(
                |metrics| {
                    metrics
                        .snapshot
                        .is_some_and(|id| id.index >= applied_before)
                },
                "persisted snapshot",
            )
            .await
            .map_err(|err| {
                tracing::warn!(error = %err, "snapshot did not complete");
                ApiError::from_code(ErrorCode::SnapshotFailed)
            })?;
        let elapsed = started.elapsed().as_micros() as u64;
        self.metrics
            .snapshot_seconds_micros
            .store(elapsed, Ordering::Relaxed);
        if let Some(snapshot) = completed.snapshot {
            let previous = self
                .last_snapshot_index
                .fetch_max(snapshot.index, Ordering::Relaxed);
            if snapshot.index > previous {
                self.metrics.snapshots_total.fetch_add(1, Ordering::Relaxed);
            }
            self.metrics
                .snapshot_last_index
                .store(snapshot.index, Ordering::Relaxed);
        }
        self.last_snapshot_at_micros
            .store(self.clock.now_micros().as_micros(), Ordering::Relaxed);
        self.purge_compacted().await?;
        Ok(())
    }

    async fn purge_compacted(&self) -> Result<(), ApiError> {
        let metrics = self.raft.metrics();
        let Some(snapshot) = metrics.borrow().snapshot else {
            return Ok(());
        };
        let keep = self.compaction_keep_entries;
        let target = snapshot.index.saturating_sub(keep);
        if target == 0 {
            return Ok(());
        }
        let purged = self
            .raft
            .metrics()
            .borrow()
            .purged
            .map(|log_id| log_id.index)
            .unwrap_or(0);
        if purged >= target {
            return Ok(());
        }
        self.raft
            .trigger()
            .purge_log(target)
            .await
            .map_err(|fatal| {
                tracing::error!(error = %fatal, "raft log purge failed");
                ApiError::from_code(ErrorCode::Internal)
            })?;
        Ok(())
    }

    async fn audit(
        &self,
        kind: AuditAction,
        account_id: Option<AccountId>,
    ) -> Result<(), ApiError> {
        let ts = self.clock.now_micros();
        let store = self.compliance.clone();
        let subject = account_id.map(|_| self.subject_id.clone());
        tokio::task::spawn_blocking(move || {
            store.record_action(kind, subject.as_deref(), account_id, ts)
        })
        .await
        .map_err(|_| ApiError::from_code(ErrorCode::Unavailable))?
        .map_err(|err| {
            tracing::warn!(error = %err, "audit append failed");
            ApiError::from_code(ErrorCode::Unavailable)
        })?;
        Ok(())
    }

    /// Reconcile the local audit cursor from committed, snapshot-retained deals.
    pub async fn sync_committed_audit(&self) -> Result<(), NodeError> {
        let store = self.compliance.clone();
        let drain = self.audit_drain.clone();
        let machine = self.state_machine.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = drain
                .lock()
                .map_err(|_| NodeError::Compliance("audit drain poisoned".into()))?;
            let mut last = relia_types::DealId::new(store.last_committed_deal_id()?);
            let target =
                machine.with_state(|state| state.deals.last_key_value().map(|(id, _)| *id))?;
            if let Some(target) = target {
                while last < target {
                    let pending = machine.with_state(|state| {
                        state
                            .deals
                            .range((
                                std::ops::Bound::Excluded(last),
                                std::ops::Bound::Included(target),
                            ))
                            .take(512)
                            .map(|(_, deal)| deal.clone())
                            .collect::<Vec<_>>()
                    })?;
                    let end = pending
                        .last()
                        .ok_or_else(|| {
                            NodeError::Compliance("committed deal range disappeared".into())
                        })?
                        .id;
                    store.append_committed_deals(&pending)?;
                    last = end;
                }
            }
            store.append_committed_deals(std::iter::empty())
        })
        .await
        .map_err(|err| NodeError::Compliance(format!("audit task: {err}")))?
    }

    /// Compliance store handle (tests/operators).
    pub fn compliance(&self) -> Arc<ComplianceStore> {
        Arc::clone(&self.compliance)
    }

    /// Publish committed projections. Call from a blocking thread, not the trade path.
    pub fn export_projections(&self, sink: &mut dyn SqlSink) -> Result<(usize, u64), ApiError> {
        let state = self.state_snapshot();
        let mut exporter = lock_mutex(&self.exporter)?;
        let ops = exporter.export(&state, sink).map_err(|err| {
            tracing::warn!(error = %err, "projection export failed");
            ApiError::from_code(ErrorCode::Internal)
        })?;
        self.export_checkpoint_seq
            .store(exporter.checkpoint().last_seq, Ordering::Relaxed);
        Ok((ops, exporter.lag(&state)))
    }

    /// Trigger a snapshot when entry-count or time thresholds are due.
    pub async fn maybe_snapshot(&self) -> Result<bool, ApiError> {
        let applied = self
            .state_machine
            .applied()
            .map_err(|e| ApiError::new(ErrorCode::Internal, format!("applied unavailable: {e}")))?
            .0
            .map(|log_id| log_id.index)
            .unwrap_or(0);
        let snapshot = self.raft.metrics().borrow().snapshot;
        if let Some(snapshot) = snapshot {
            let previous = self
                .last_snapshot_index
                .fetch_max(snapshot.index, Ordering::Relaxed);
            if snapshot.index > previous {
                self.last_snapshot_at_micros
                    .store(self.clock.now_micros().as_micros(), Ordering::Relaxed);
                self.metrics.snapshots_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        let last_index = self.last_snapshot_index.load(Ordering::Relaxed);
        let now = self.clock.now_micros().as_micros();
        let last_time = self.last_snapshot_at_micros.load(Ordering::Relaxed);
        let due_entries = applied.saturating_sub(last_index) >= self.snapshot_every_entries;
        let due_time = self.snapshot_interval_micros > 0
            && applied > last_index
            && now.saturating_sub(last_time) >= self.snapshot_interval_micros;
        if due_entries || due_time {
            self.trigger_snapshot().await?;
            Ok(true)
        } else {
            self.purge_compacted().await?;
            Ok(false)
        }
    }

    /// Force or lazily refresh synthetic quotes.
    pub async fn tick_quotes(&self, force: bool) -> Result<(), ApiError> {
        if self.leader() != Some(self.node_id) {
            return if force {
                Err(ApiError::from_code(ErrorCode::NotLeader))
            } else {
                Ok(())
            };
        }
        let now = self.clock.now_micros().as_micros();
        let _guard = self.write_guard.lock().await;
        let last = self.last_quote_tick_micros.load(Ordering::Relaxed);
        if force || last == 0 || now >= last.saturating_add(1_000_000) {
            self.tick_locked(now).await?;
            self.last_quote_tick_micros.store(now, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn tick_locked(&self, now_micros: u64) -> Result<(), ApiError> {
        let symbols: Vec<(SymbolId, u64)> = self.with_state(|state| {
            Ok(state
                .symbols
                .values()
                .map(|spec| {
                    let next_seq = state
                        .quotes
                        .get(&spec.symbol_id)
                        .map(|q| q.quote_seq.saturating_add(1))
                        .unwrap_or(1);
                    (spec.symbol_id, next_seq)
                })
                .collect())
        })?;
        let mut commands = Vec::with_capacity(symbols.len());
        for (symbol_id, next_seq) in symbols {
            let Some(base) = self.quote_bases.get(&symbol_id).copied() else {
                continue;
            };
            let (bid, ask, source_ts) = synthetic_quote(&base, next_seq, now_micros);
            let envelope = self.next_command(
                TenantId::new(self.seed.tenant_id),
                None,
                "",
                Command::RecordQuote {
                    symbol_id,
                    bid,
                    ask,
                    quote_seq: next_seq,
                    source_ts_micros: source_ts,
                    accepted: true,
                },
                now_micros,
            );
            commands.push((envelope, now_micros));
        }
        let responses = self.submit_commands(commands).await?;
        for response in responses {
            if let Some(code) = response.code {
                return Err(ApiError::from_code(code));
            }
            self.metrics.quote_ticks.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn next_command(
        &self,
        tenant_id: TenantId,
        account_id: Option<AccountId>,
        idempotency_key: &str,
        payload: Command,
        ts_micros: u64,
    ) -> CommandEnvelope {
        let id = self.command_counter.fetch_add(1, Ordering::Relaxed);
        CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: format!("cmd-{id}"),
            idempotency_key: idempotency_key.to_string(),
            tenant_id,
            shard_id: demo_shard(),
            account_id,
            issued_at_micros: ts_micros,
            payload,
        }
    }

    async fn submit_command(
        &self,
        envelope: &CommandEnvelope,
        ts_micros: u64,
    ) -> Result<CommandResponse, ApiError> {
        let (response_tx, response_rx) = oneshot::channel();
        let permit = self
            .writer_tx
            .reserve()
            .await
            .map_err(|_| ApiError::from_code(ErrorCode::Unavailable))?;
        self.metrics
            .command_queue_depth
            .fetch_add(1, Ordering::Relaxed);
        permit.send(WriterMessage::Command(Box::new(WriteRequest {
            envelope: envelope.clone(),
            ts_micros,
            response: response_tx,
        })));
        response_rx
            .await
            .map_err(|_| ApiError::from_code(ErrorCode::Unavailable))?
    }

    async fn submit_commands(
        &self,
        commands: Vec<(CommandEnvelope, u64)>,
    ) -> Result<Vec<CommandResponse>, ApiError> {
        if commands.is_empty() {
            return Ok(Vec::new());
        }
        if commands.len() == 1 {
            let (envelope, ts_micros) = commands.into_iter().next().expect("one command");
            return Ok(vec![self.submit_command(&envelope, ts_micros).await?]);
        }
        let count = commands.len();
        let mut requests = Vec::with_capacity(count);
        let mut receivers = Vec::with_capacity(count);
        for (envelope, ts_micros) in commands {
            let (response_tx, response_rx) = oneshot::channel();
            requests.push(WriteRequest {
                envelope,
                ts_micros,
                response: response_tx,
            });
            receivers.push(response_rx);
        }
        let permit = self
            .writer_tx
            .reserve()
            .await
            .map_err(|_| ApiError::from_code(ErrorCode::Unavailable))?;
        self.metrics
            .command_queue_depth
            .fetch_add(count as u64, Ordering::Relaxed);
        permit.send(WriterMessage::Group(requests));
        let mut results = Vec::with_capacity(count);
        for receiver in receivers {
            results.push(
                receiver
                    .await
                    .map_err(|_| ApiError::from_code(ErrorCode::Unavailable))?,
            );
        }
        results.into_iter().collect()
    }

    fn authorize_account(&self, session: &Session, account_id: AccountId) -> Result<(), ApiError> {
        if !session.account_ids.contains(&account_id) {
            return Err(ApiError::from_code(ErrorCode::Forbidden));
        }
        Ok(())
    }

    fn authorize_challenge_start(&self, session: &Session) -> Result<(), ApiError> {
        if !session.has_scope("admin") && !session.has_scope("trade") {
            return Err(ApiError::from_code(ErrorCode::Forbidden));
        }
        Ok(())
    }

    fn account_for_session<'a>(
        &self,
        state: &'a State,
        session: &Session,
        account_id: AccountId,
    ) -> Result<&'a relia_core::Account, ApiError> {
        self.authorize_account(session, account_id)?;
        let account = state
            .accounts
            .get(&account_id)
            .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
        if account.tenant_id.get() != session.tenant_id.get() {
            return Err(ApiError::from_code(ErrorCode::TenantMismatch));
        }
        Ok(account)
    }

    fn issue_session(&self, now_micros: u64) -> Result<StoredSession, ApiError> {
        let mut random = [0; 24];
        getrandom::fill(&mut random).map_err(|_| ApiError::from_code(ErrorCode::Unavailable))?;
        let token = hex_string(&random);
        let expires = now_micros.saturating_add(self.session_ttl_micros);
        let session = Session {
            token: token.clone(),
            email: self.seed.email.clone(),
            tenant_id: TenantId::new(self.seed.tenant_id),
            account_ids: vec![self.account_id],
            scopes: vec!["read".into(), "trade".into(), "admin".into()],
        };
        Ok(StoredSession {
            session,
            expires_at_micros: expires,
        })
    }
}

fn symbol_view(spec: &SymbolSpec, now: Timestamp) -> SymbolView {
    SymbolView {
        symbol_id: spec.symbol_id.get(),
        symbol: spec.symbol.clone(),
        display_name: spec.display_name.clone(),
        price_scale: spec.price_scale,
        tick_size: spec.tick_size.to_string(),
        qty_scale: spec.qty_scale,
        min_qty: spec.min_qty.to_string(),
        max_qty: spec.max_qty.to_string(),
        qty_step: spec.qty_step.to_string(),
        contract_size: spec.contract_size,
        session_status: if spec.calendar.is_open(now) {
            "open".into()
        } else {
            "closed".into()
        },
        next_session_close_micros: spec.calendar.next_close(now).map(|ts| ts.as_micros()),
        stops_level_ticks: spec.stops_level_ticks,
        freeze_level_ticks: spec.freeze_level_ticks,
        frozen: spec.frozen,
        asset_class: match spec.asset_class {
            relia_core::AssetClass::Fx => "fx",
            relia_core::AssetClass::Index => "index",
            relia_core::AssetClass::Commodity => "commodity",
            relia_core::AssetClass::Crypto => "crypto",
            relia_core::AssetClass::Future => "future",
        }
        .into(),
        profit_currency: spec.profit_currency.clone(),
        margin_currency: spec.margin_currency.clone(),
        spread_markup_bps: spec.spread_markup_bps,
        price_rounding: match spec.price_rounding {
            relia_core::PriceRounding::HalfEven => "half_even",
            relia_core::PriceRounding::HalfUp => "half_up",
            relia_core::PriceRounding::Down => "down",
        }
        .into(),
        execution_profile: match spec.execution_profile {
            relia_core::ExecutionProfile::Instant => "instant",
            relia_core::ExecutionProfile::Request => "request",
            relia_core::ExecutionProfile::Market => "market",
            relia_core::ExecutionProfile::Exchange => "exchange",
        }
        .into(),
        version: spec.version,
    }
}

fn account_view(acc: &relia_core::Account) -> AccountView {
    AccountView {
        account_id: acc.id,
        currency: acc.currency.clone(),
        leverage: acc.leverage,
        status: format!("{:?}", acc.status).to_lowercase(),
        balance: acc.balance.to_string(),
        credit: acc.credit.to_string(),
        equity: acc.equity.to_string(),
        floating_pnl: acc.floating_pnl.to_string(),
        used_margin: acc.used_margin.to_string(),
        free_margin: acc.free_margin.to_string(),
        margin_level_bps: acc.margin_level_bps,
        positions_count: acc.positions.len(),
    }
}

fn position_view(state: &State, pos: &relia_core::Position) -> PositionView {
    let symbol = state
        .symbols
        .get(&pos.symbol_id)
        .map(|s| s.symbol.clone())
        .unwrap_or_else(|| format!("SYM{}", pos.symbol_id.get()));
    let side = if pos.qty.is_negative() { "sell" } else { "buy" };
    let qty_abs = pos
        .qty
        .minor()
        .checked_abs()
        .and_then(|minor| Qty::try_new(minor, pos.qty.scale()).ok())
        .unwrap_or(pos.qty);
    let (stop_loss, take_profit) = protective_levels(state, pos.account_id, pos.symbol_id);
    PositionView {
        symbol_id: pos.symbol_id.get(),
        symbol,
        side: side.into(),
        qty: qty_abs.to_string(),
        entry_price: pos.entry_price.to_string(),
        mark_price: pos.last_price.to_string(),
        unrealized_pnl: pos.unrealized_pnl.to_string(),
        required_margin: pos.required_margin.to_string(),
        stop_loss,
        take_profit,
    }
}

fn protective_levels(
    state: &State,
    account_id: AccountId,
    symbol_id: SymbolId,
) -> (Option<String>, Option<String>) {
    let mut stop_loss = None;
    let mut take_profit = None;
    let Some(order_ids) = state.pending_by_symbol.get(&symbol_id) else {
        return (stop_loss, take_profit);
    };
    for order_id in order_ids {
        let Some(order) = state.orders.get(order_id) else {
            continue;
        };
        if order.account_id != account_id
            || order.parent_order_id.is_none()
            || order.state != OrderState::Active
        {
            continue;
        }
        match order.order_type {
            OrderType::Stop if stop_loss.is_none() => {
                stop_loss = order.stop_price.map(|price| price.to_string());
            }
            OrderType::Limit if take_profit.is_none() => {
                take_profit = order.limit_price.map(|price| price.to_string());
            }
            _ => {}
        }
    }
    (stop_loss, take_profit)
}

fn order_state_str(order: &relia_core::Order) -> &'static str {
    match order.state {
        OrderState::Accepted => "accepted",
        OrderState::PartiallyFilled => "partially_filled",
        OrderState::Filled => "filled",
        OrderState::Rejected => "rejected",
        OrderState::Cancelled => "cancelled",
        OrderState::Expired => "expired",
        OrderState::Pending => "pending",
        OrderState::Active => "active",
    }
}

fn time_in_force_str(time_in_force: TimeInForce) -> &'static str {
    match time_in_force {
        TimeInForce::Gtc => "gtc",
        TimeInForce::Day => "day",
        TimeInForce::Gtd => "gtd",
    }
}

fn order_type_str(order_type: OrderType) -> &'static str {
    match order_type {
        OrderType::Market => "market",
        OrderType::Limit => "limit",
        OrderType::Stop => "stop",
        OrderType::StopLimit => "stop_limit",
    }
}

fn order_view(state: &State, order: &relia_core::Order) -> OrderView {
    let symbol = state
        .symbols
        .get(&order.symbol_id)
        .map(|s| s.symbol.clone())
        .unwrap_or_else(|| format!("SYM{}", order.symbol_id.get()));
    let deal = order.deal_id.and_then(|id| state.deals.get(&id));
    let realized = deal.map(|deal| deal.realized_pnl.to_string());
    let slippage = deal.and_then(|deal| deal.slippage).map(|p| p.to_string());
    OrderView {
        order_id: order.id.get(),
        client_order_id: order.client_order_id.clone(),
        symbol_id: order.symbol_id.get(),
        symbol,
        side: if order.side == Side::Buy {
            "buy"
        } else {
            "sell"
        }
        .into(),
        order_type: order_type_str(order.order_type).into(),
        qty: order.qty.to_string(),
        state: order_state_str(order).into(),
        limit_price: order.limit_price.map(|p| p.to_string()),
        stop_price: order.stop_price.map(|p| p.to_string()),
        time_in_force: time_in_force_str(order.time_in_force).into(),
        expires_at_micros: order.expires_at_micros.map(|ts| ts.as_micros()),
        triggered: order.triggered,
        triggered_ts_micros: order.triggered_ts_micros.map(|ts| ts.as_micros()),
        updated_ts_micros: order.updated_ts_micros.map(|ts| ts.as_micros()),
        fill_price: order.fill_price.map(|p| p.to_string()),
        slippage,
        sl: order.sl.map(|p| p.to_string()),
        tp: order.tp.map(|p| p.to_string()),
        parent_order_id: order.parent_order_id.map(|id| id.get()),
        deal_id: order.deal_id.map(|id| id.get()),
        reject_code: order.reject_code.map(|c| c.as_str().to_string()),
        realized_pnl: realized,
        created_ts_micros: order.created_ts_micros.as_micros(),
    }
}

fn quote_view(
    state: &State,
    symbol: &str,
    quote: &relia_core::QuoteState,
    base: Option<&QuoteBase>,
    now_micros: u64,
) -> QuoteView {
    let spread = quote
        .ask
        .checked_sub(quote.bid)
        .map(|p| p.to_string())
        .unwrap_or_else(|_| "0".into());
    let stale = now_micros > quote.last_update_micros.as_micros()
        && now_micros - quote.last_update_micros.as_micros() > STALE_AFTER_MICROS;
    let change_bps = match base {
        Some(base) if base.base_bid.minor() != 0 => {
            let diff = i128::from(quote.bid.minor()) - i128::from(base.base_bid.minor());
            let bps = diff * 10_000 / i128::from(base.base_bid.minor());
            i64::try_from(bps).unwrap_or(0)
        }
        _ => 0,
    };
    let _ = state;
    QuoteView {
        symbol_id: quote.symbol_id.get(),
        symbol: symbol.to_string(),
        bid: quote.bid.to_string(),
        ask: quote.ask.to_string(),
        spread,
        quote_seq: quote.quote_seq,
        source_ts_micros: quote.source_ts_micros.as_micros(),
        last_update_micros: quote.last_update_micros.as_micros(),
        stale,
        change_bps,
    }
}

fn parse_side(value: &str) -> Result<Side, ApiError> {
    match value.to_ascii_lowercase().as_str() {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        _ => Err(ApiError::new(
            ErrorCode::InvalidArgument,
            "Side must be buy or sell.",
        )),
    }
}

fn parse_order_type(value: &str) -> Result<OrderType, ApiError> {
    match value.to_ascii_lowercase().as_str() {
        "market" => Ok(OrderType::Market),
        "limit" => Ok(OrderType::Limit),
        "stop" => Ok(OrderType::Stop),
        "stop_limit" | "stop-limit" => Ok(OrderType::StopLimit),
        _ => Err(ApiError::new(
            ErrorCode::InvalidArgument,
            "Order type is not recognized.",
        )),
    }
}

fn parse_time_in_force(value: Option<&str>) -> Result<TimeInForce, ApiError> {
    match value.unwrap_or("gtc").trim().to_ascii_lowercase().as_str() {
        "gtc" => Ok(TimeInForce::Gtc),
        "day" => Ok(TimeInForce::Day),
        "gtd" => Ok(TimeInForce::Gtd),
        _ => Err(ApiError::new(
            ErrorCode::InvalidArgument,
            "Time in force must be gtc, day, or gtd.",
        )),
    }
}

fn parse_optional_price(value: Option<&str>, scale: u8) -> Result<Option<Price>, ApiError> {
    match value {
        None => Ok(None),
        Some(raw) => Price::parse(raw.trim(), scale).map(Some).map_err(|_| {
            ApiError::new(
                ErrorCode::InvalidArgument,
                "Price must be a decimal number at the symbol price scale.",
            )
        }),
    }
}

fn parse_optional_price_update(
    value: Option<&str>,
    scale: u8,
) -> Result<(Option<Price>, bool), ApiError> {
    match value {
        None => Ok((None, false)),
        Some(raw) if raw.trim().is_empty() => Ok((None, true)),
        Some(raw) => Price::parse(raw.trim(), scale)
            .map(|price| (Some(price), false))
            .map_err(|_| {
                ApiError::new(
                    ErrorCode::InvalidArgument,
                    "Price must be a decimal number at the symbol price scale.",
                )
            }),
    }
}

fn parse_decimal_amount(value: &str, scale: u8) -> Result<Qty, ApiError> {
    Qty::parse(value.trim(), scale).map_err(|_| {
        ApiError::new(
            ErrorCode::InvalidArgument,
            "Quantity must be a decimal number at the symbol scale.",
        )
    })
}

fn parse_money(value: &str, scale: u8) -> Result<Money, ApiError> {
    Money::parse(value.trim(), scale).map_err(|_| {
        ApiError::new(
            ErrorCode::InvalidArgument,
            "Amount must be a decimal number with 2 places.",
        )
    })
}

fn parse_challenge_rules(request: &ChallengeRulesRequest) -> Result<ChallengeRules, ApiError> {
    let profit_target = parse_money(&request.profit_target, 2)?;
    let max_daily_loss = parse_money(&request.max_daily_loss, 2)?;
    let max_total_drawdown = parse_money(&request.max_total_drawdown, 2)?;
    if !profit_target.is_positive()
        || !max_daily_loss.is_positive()
        || !max_total_drawdown.is_positive()
    {
        return Err(ApiError::new(
            ErrorCode::InvalidArgument,
            "Challenge money limits must be positive.",
        ));
    }
    if let Some(bps) = request.max_consistency_bps {
        if !(0..=10_000).contains(&bps) {
            return Err(ApiError::new(
                ErrorCode::InvalidArgument,
                "Consistency limit must be between 0 and 10000 bps.",
            ));
        }
    }
    Ok(ChallengeRules {
        profit_target,
        max_daily_loss,
        max_total_drawdown,
        min_trading_days: request.min_trading_days,
        max_consistency_bps: request.max_consistency_bps,
    })
}

fn challenge_phase_str(phase: ChallengePhase) -> &'static str {
    match phase {
        ChallengePhase::Phase1 => "phase1",
        ChallengePhase::Phase2 => "phase2",
        ChallengePhase::Funded => "funded",
    }
}

fn rule_code_str(code: RuleCode) -> &'static str {
    match code {
        RuleCode::ProfitTarget => "profit_target",
        RuleCode::MaxDailyLoss => "max_daily_loss",
        RuleCode::MaxTotalDrawdown => "max_total_drawdown",
        RuleCode::MinTradingDays => "min_trading_days",
        RuleCode::Consistency => "consistency",
    }
}

fn challenge_view(state: &State, challenge: &Challenge) -> ChallengeView {
    let equity = state
        .accounts
        .get(&challenge.account_id)
        .map(|a| a.equity)
        .unwrap_or(challenge.start_balance);
    let progress = equity
        .checked_sub(challenge.start_balance)
        .unwrap_or(Money::zero(2).unwrap_or(challenge.start_balance));
    let status = if challenge.failed {
        "failed"
    } else if challenge.passed {
        "passed"
    } else {
        "active"
    };
    ChallengeView {
        challenge_id: challenge.id,
        account_id: challenge.account_id,
        phase: challenge_phase_str(challenge.phase).into(),
        start_balance: challenge.start_balance.to_string(),
        profit_target: challenge.rules.profit_target.to_string(),
        current_equity: equity.to_string(),
        profit_progress: progress.to_string(),
        max_daily_loss: challenge.rules.max_daily_loss.to_string(),
        max_drawdown: challenge.rules.max_total_drawdown.to_string(),
        trading_days: challenge.trading_days,
        status: status.into(),
        violated_rules: challenge
            .violated
            .iter()
            .map(|code| rule_code_str(*code).to_string())
            .collect(),
        reason: challenge.reason.clone(),
    }
}

fn symbol_id_by_name(state: &State, symbol: &str) -> Option<SymbolId> {
    let wanted = symbol.to_ascii_uppercase();
    state
        .symbols
        .values()
        .find(|spec| spec.symbol.eq_ignore_ascii_case(&wanted))
        .map(|spec| spec.symbol_id)
}

fn outcome_order_result(
    state: &State,
    account_id: AccountId,
    order_id: u64,
) -> Result<OrderResult, ApiError> {
    let order = state
        .orders
        .get(&OrderId::new(order_id))
        .ok_or_else(|| ApiError::from_code(ErrorCode::OrderNotFound))?;
    let account = state
        .accounts
        .get(&account_id)
        .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
    Ok(OrderResult {
        order: order_view(state, order),
        account: account_view(account),
    })
}

#[async_trait]
impl Backend for NodeService {
    async fn login(&self, request: &LoginRequest) -> Result<LoginResponse, ApiError> {
        let now = self.clock.now_micros().as_micros();
        if request.email.trim() != self.seed.email || request.password != self.seed.password {
            self.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
            self.audit(AuditAction::LoginFailed, None).await?;
            return Err(ApiError::from_code(ErrorCode::AuthInvalid));
        }
        let stored = self.issue_session(now)?;
        let token = stored.session.token.clone();
        let expires = stored.expires_at_micros;
        self.audit(AuditAction::LoginSucceeded, Some(self.account_id))
            .await?;
        lock_mutex(&self.sessions)?.insert(token.clone(), stored);
        Ok(LoginResponse {
            token,
            expires_at_micros: expires,
            account_id: self.account_id,
            email: self.seed.email.clone(),
        })
    }

    async fn logout(&self, token: &str) -> Result<(), ApiError> {
        let removed = lock_mutex(&self.sessions)?.remove(token).is_some();
        if removed {
            self.audit(AuditAction::Logout, Some(self.account_id))
                .await?;
            Ok(())
        } else {
            Err(ApiError::from_code(ErrorCode::AuthInvalid))
        }
    }

    async fn authenticate(&self, token: &str) -> Result<Session, ApiError> {
        if token.trim().is_empty() {
            return Err(ApiError::from_code(ErrorCode::AuthRequired));
        }
        let now = self.clock.now_micros().as_micros();
        let mut sessions = lock_mutex(&self.sessions)?;
        let Some(stored) = sessions.get(token) else {
            return Err(ApiError::from_code(ErrorCode::AuthInvalid));
        };
        if now > stored.expires_at_micros {
            sessions.remove(token);
            return Err(ApiError::from_code(ErrorCode::AuthExpired));
        }
        Ok(stored.session.clone())
    }

    async fn list_symbols(&self) -> Vec<SymbolView> {
        let now = self.clock.now_micros();
        self.with_state(|state| {
            Ok(state
                .symbols
                .values()
                .map(|spec| symbol_view(spec, now))
                .collect())
        })
        .unwrap_or_default()
    }

    async fn get_account(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<AccountView, ApiError> {
        self.with_state(|state| {
            let account = self.account_for_session(state, session, account_id)?;
            Ok(account_view(account))
        })
    }

    async fn get_positions(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<PositionView>, ApiError> {
        self.with_state(|state| {
            let account = self.account_for_session(state, session, account_id)?;
            Ok(account
                .positions
                .values()
                .map(|pos| position_view(state, pos))
                .collect())
        })
    }

    async fn get_orders(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<OrderView>, ApiError> {
        self.with_state(|state| {
            self.account_for_session(state, session, account_id)?;
            let mut orders: Vec<_> = state
                .orders
                .values()
                .filter(|o| o.account_id == account_id)
                .collect();
            orders.sort_by_key(|o| std::cmp::Reverse(o.id.get()));
            Ok(orders
                .into_iter()
                .take(200)
                .map(|o| order_view(state, o))
                .collect())
        })
    }

    async fn get_quotes(
        &self,
        _session: &Session,
        symbols: Option<&str>,
    ) -> Result<Vec<QuoteView>, ApiError> {
        let now = self.clock.now_micros().as_micros();
        self.tick_quotes(false).await?;
        self.with_state(|state| {
            let wanted: Option<Vec<SymbolId>> = match symbols {
                Some(raw) if !raw.trim().is_empty() => {
                    let mut ids = Vec::new();
                    for part in raw.split(',') {
                        let name = part.trim();
                        if name.is_empty() {
                            continue;
                        }
                        let id = symbol_id_by_name(state, name)
                            .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
                        ids.push(id);
                    }
                    Some(ids)
                }
                _ => None,
            };
            let mut out = Vec::new();
            for (id, spec) in &state.symbols {
                if let Some(list) = &wanted {
                    if !list.contains(id) {
                        continue;
                    }
                }
                if let Some(quote) = state.quotes.get(id) {
                    out.push(quote_view(
                        state,
                        &spec.symbol,
                        quote,
                        self.quote_bases.get(id),
                        now,
                    ));
                }
            }
            Ok(out)
        })
    }

    async fn get_bars(
        &self,
        session: &Session,
        symbols: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<BarView>, ApiError> {
        let limit = limit.unwrap_or(200).clamp(1, 1000);
        self.with_state(|state| {
            let wanted: Option<Vec<SymbolId>> = match symbols {
                Some(raw) if !raw.trim().is_empty() => {
                    let mut ids = Vec::new();
                    for part in raw.split(',') {
                        let name = part.trim();
                        if name.is_empty() {
                            continue;
                        }
                        let id = symbol_id_by_name(state, name)
                            .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
                        ids.push(id);
                    }
                    Some(ids)
                }
                _ => None,
            };
            let mut out = Vec::new();
            for (symbol_id, bars) in &state.bars {
                if let Some(ids) = &wanted {
                    if !ids.contains(symbol_id) {
                        continue;
                    }
                }
                let Some(spec) = state.symbols.get(symbol_id) else {
                    continue;
                };
                let recent: Vec<_> = bars.values().rev().take(limit).collect();
                for bar in recent.into_iter().rev() {
                    out.push(BarView {
                        symbol_id: symbol_id.get(),
                        symbol: spec.symbol.clone(),
                        start_micros: bar.start_micros.as_micros(),
                        open: bar.open.to_string(),
                        high: bar.high.to_string(),
                        low: bar.low.to_string(),
                        close: bar.close.to_string(),
                        volume: bar.volume,
                    });
                }
            }
            let _ = session;
            Ok(out)
        })
    }

    async fn place_order(
        &self,
        session: &Session,
        request: PlaceOrderRequest,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError> {
        if idempotency_key.trim().is_empty() {
            return Err(ApiError::new(
                ErrorCode::InvalidArgument,
                "Idempotency-Key header is required.",
            ));
        }
        let account_id = *session
            .account_ids
            .first()
            .ok_or_else(|| ApiError::from_code(ErrorCode::Forbidden))?;
        let side = parse_side(&request.side)?;
        let order_type = parse_order_type(&request.order_type)?;
        let now = self.clock.now_micros().as_micros();
        let (symbol_id, spec) = self.with_state(|state| {
            let symbol_id = symbol_id_by_name(state, &request.symbol)
                .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
            let spec = state
                .symbols
                .get(&symbol_id)
                .cloned()
                .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
            Ok((symbol_id, spec))
        })?;
        let qty = parse_decimal_amount(&request.qty, spec.qty_scale)?;
        let limit_price = parse_optional_price(request.limit_price.as_deref(), spec.price_scale)?;
        let stop_price = parse_optional_price(request.stop_price.as_deref(), spec.price_scale)?;
        let time_in_force = parse_time_in_force(request.time_in_force.as_deref())?;
        let sl = parse_optional_price(request.sl.as_deref(), spec.price_scale)?;
        let tp = parse_optional_price(request.tp.as_deref(), spec.price_scale)?;
        let mut hasher = Sha256::new();
        hasher.update(idempotency_key.as_bytes());
        let client_order_id = format!("web-{}", hex_string(&hasher.finalize()[..6]));
        let envelope = self.next_command(
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::PlaceOrderV2 {
                client_order_id,
                symbol_id,
                side,
                order_type,
                qty,
                limit_price,
                stop_price,
                sl,
                tp,
                time_in_force,
                expires_at_micros: request.expires_at_micros,
            },
            now,
        );
        let response = self.submit_command(&envelope, now).await?;
        if let Some(code) = response.code {
            return Err(ApiError::from_code(code));
        }
        let order_id = response
            .order_id
            .ok_or_else(|| ApiError::from_code(ErrorCode::Internal))?;
        let response_account = response.account_id.unwrap_or(account_id);
        self.with_state(|state| outcome_order_result(state, response_account, order_id.get()))
    }

    async fn modify_order(
        &self,
        session: &Session,
        order_id: OrderId,
        request: ModifyOrderRequest,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError> {
        if idempotency_key.trim().is_empty() {
            return Err(ApiError::new(
                ErrorCode::InvalidArgument,
                "Idempotency-Key header is required.",
            ));
        }
        let (account_id, spec) = self.with_state(|state| {
            let order = state
                .orders
                .get(&order_id)
                .ok_or_else(|| ApiError::from_code(ErrorCode::OrderNotFound))?;
            self.account_for_session(state, session, order.account_id)?;
            let spec = state
                .symbols
                .get(&order.symbol_id)
                .cloned()
                .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
            Ok((order.account_id, spec))
        })?;
        let qty = match request.qty.as_deref() {
            Some(raw) => Some(parse_decimal_amount(raw, spec.qty_scale)?),
            None => None,
        };
        let limit_price = parse_optional_price(request.limit_price.as_deref(), spec.price_scale)?;
        let stop_price = parse_optional_price(request.stop_price.as_deref(), spec.price_scale)?;
        let time_in_force = match request.time_in_force.as_deref() {
            Some(raw) => Some(parse_time_in_force(Some(raw))?),
            None => None,
        };
        let (sl, clear_sl) = parse_optional_price_update(request.sl.as_deref(), spec.price_scale)?;
        let (tp, clear_tp) = parse_optional_price_update(request.tp.as_deref(), spec.price_scale)?;
        let now = self.clock.now_micros().as_micros();
        let envelope = self.next_command(
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::ModifyOrderV2 {
                order_id,
                qty,
                limit_price,
                stop_price,
                time_in_force,
                expires_at_micros: request.expires_at_micros,
                sl,
                tp,
                clear_sl,
                clear_tp,
            },
            now,
        );
        let response = self.submit_command(&envelope, now).await?;
        if let Some(code) = response.code {
            return Err(ApiError::from_code(code));
        }
        let response_account = response.account_id.unwrap_or(account_id);
        self.with_state(|state| outcome_order_result(state, response_account, order_id.get()))
    }

    async fn cancel_order(
        &self,
        session: &Session,
        order_id: OrderId,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError> {
        if idempotency_key.trim().is_empty() {
            return Err(ApiError::new(
                ErrorCode::InvalidArgument,
                "Idempotency-Key header is required.",
            ));
        }
        let account_id = self.with_state(|state| {
            let order = state
                .orders
                .get(&order_id)
                .ok_or_else(|| ApiError::from_code(ErrorCode::OrderNotFound))?;
            self.account_for_session(state, session, order.account_id)?;
            Ok(order.account_id)
        })?;
        let now = self.clock.now_micros().as_micros();
        let envelope = self.next_command(
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::CancelOrder { order_id },
            now,
        );
        let response = self.submit_command(&envelope, now).await?;
        if let Some(code) = response.code {
            return Err(ApiError::from_code(code));
        }
        let response_account = response.account_id.unwrap_or(account_id);
        self.with_state(|state| outcome_order_result(state, response_account, order_id.get()))
    }

    async fn close_position(
        &self,
        session: &Session,
        account_id: AccountId,
        symbol: &str,
        request: ClosePositionRequest,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError> {
        self.authorize_account(session, account_id)?;
        if idempotency_key.trim().is_empty() {
            return Err(ApiError::new(
                ErrorCode::InvalidArgument,
                "Idempotency-Key header is required.",
            ));
        }
        let now = self.clock.now_micros().as_micros();
        let (symbol_id, spec) = self.with_state(|state| {
            let symbol_id = symbol_id_by_name(state, symbol)
                .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
            let spec = state
                .symbols
                .get(&symbol_id)
                .cloned()
                .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
            Ok((symbol_id, spec))
        })?;
        let qty = match request.qty.as_deref() {
            Some(raw) if !raw.trim().is_empty() => Some(parse_decimal_amount(raw, spec.qty_scale)?),
            _ => None,
        };
        let envelope = self.next_command(
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::ClosePosition { symbol_id, qty },
            now,
        );
        let response = self.submit_command(&envelope, now).await?;
        if let Some(code) = response.code {
            return Err(ApiError::from_code(code));
        }
        let order_id = response
            .order_id
            .ok_or_else(|| ApiError::from_code(ErrorCode::Internal))?;
        let response_account = response.account_id.unwrap_or(account_id);
        self.with_state(|state| outcome_order_result(state, response_account, order_id.get()))
    }

    async fn deposit(
        &self,
        session: &Session,
        account_id: AccountId,
        request: DepositRequest,
        idempotency_key: &str,
    ) -> Result<AccountView, ApiError> {
        if !session.has_scope("admin") {
            return Err(ApiError::from_code(ErrorCode::Forbidden));
        }
        let currency = self.with_state(|state| {
            let account = self.account_for_session(state, session, account_id)?;
            Ok(request
                .currency
                .clone()
                .unwrap_or_else(|| account.currency.clone()))
        })?;
        let amount = parse_money(&request.amount, 2)?;
        let now = self.clock.now_micros().as_micros();
        let envelope = self.next_command(
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::Deposit {
                amount,
                currency,
                reference: request.reference.unwrap_or_else(|| "admin".into()),
            },
            now,
        );
        let response = self.submit_command(&envelope, now).await?;
        if let Some(code) = response.code {
            return Err(ApiError::from_code(code));
        }
        self.with_state(|state| {
            let account = state
                .accounts
                .get(&account_id)
                .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
            Ok(account_view(account))
        })
    }

    async fn withdraw(
        &self,
        session: &Session,
        account_id: AccountId,
        request: WithdrawRequest,
        idempotency_key: &str,
    ) -> Result<AccountView, ApiError> {
        if !session.has_scope("admin") {
            return Err(ApiError::from_code(ErrorCode::Forbidden));
        }
        let currency = self.with_state(|state| {
            let account = self.account_for_session(state, session, account_id)?;
            Ok(request
                .currency
                .clone()
                .unwrap_or_else(|| account.currency.clone()))
        })?;
        let amount = parse_money(&request.amount, 2)?;
        let now = self.clock.now_micros().as_micros();
        let envelope = self.next_command(
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::Withdraw {
                amount,
                currency,
                reference: request.reference.unwrap_or_else(|| "admin".into()),
            },
            now,
        );
        let response = self.submit_command(&envelope, now).await?;
        if let Some(code) = response.code {
            return Err(ApiError::from_code(code));
        }
        self.with_state(|state| {
            let account = state
                .accounts
                .get(&account_id)
                .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
            Ok(account_view(account))
        })
    }

    async fn start_challenge(
        &self,
        session: &Session,
        account_id: AccountId,
        request: StartChallengeRequest,
        idempotency_key: &str,
    ) -> Result<ChallengeView, ApiError> {
        self.authorize_challenge_start(session)?;
        if idempotency_key.trim().is_empty() {
            return Err(ApiError::new(
                ErrorCode::InvalidArgument,
                "Idempotency-Key header is required.",
            ));
        }
        self.with_state(|state| {
            self.account_for_session(state, session, account_id)?;
            Ok(())
        })?;
        let rules = parse_challenge_rules(&request.rules)?;
        let now = self.clock.now_micros().as_micros();
        let envelope = self.next_command(
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::StartChallenge { rules },
            now,
        );
        let response = self.submit_command(&envelope, now).await?;
        if let Some(code) = response.code {
            return Err(ApiError::from_code(code));
        }
        let challenge_id = response
            .challenge_id
            .ok_or_else(|| ApiError::from_code(ErrorCode::Internal))?;
        self.with_state(|state| {
            let challenge = state.challenges.get(&challenge_id).ok_or_else(|| {
                ApiError::new(ErrorCode::InvalidArgument, "Challenge was not found.")
            })?;
            Ok(challenge_view(state, challenge))
        })
    }

    async fn list_challenges(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<ChallengeView>, ApiError> {
        self.with_state(|state| {
            self.account_for_session(state, session, account_id)?;
            Ok(state
                .challenges
                .values()
                .filter(|c| c.account_id == account_id)
                .map(|c| challenge_view(state, c))
                .collect())
        })
    }

    async fn get_challenge(
        &self,
        session: &Session,
        challenge_id: ChallengeId,
    ) -> Result<ChallengeView, ApiError> {
        self.with_state(|state| {
            let challenge = state.challenges.get(&challenge_id).ok_or_else(|| {
                ApiError::new(ErrorCode::InvalidArgument, "Challenge was not found.")
            })?;
            self.account_for_session(state, session, challenge.account_id)?;
            Ok(challenge_view(state, challenge))
        })
    }

    async fn reset_challenge(
        &self,
        session: &Session,
        challenge_id: ChallengeId,
        idempotency_key: &str,
    ) -> Result<ChallengeView, ApiError> {
        if idempotency_key.trim().is_empty() {
            return Err(ApiError::new(
                ErrorCode::InvalidArgument,
                "Idempotency-Key header is required.",
            ));
        }
        let account_id = self.with_state(|state| {
            let challenge = state.challenges.get(&challenge_id).ok_or_else(|| {
                ApiError::new(ErrorCode::InvalidArgument, "Challenge was not found.")
            })?;
            self.account_for_session(state, session, challenge.account_id)?;
            Ok(challenge.account_id)
        })?;
        let now = self.clock.now_micros().as_micros();
        let envelope = self.next_command(
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::ResetChallenge { challenge_id },
            now,
        );
        let response = self.submit_command(&envelope, now).await?;
        if let Some(code) = response.code {
            return Err(ApiError::from_code(code));
        }
        self.with_state(|state| {
            let challenge = state.challenges.get(&challenge_id).ok_or_else(|| {
                ApiError::new(ErrorCode::InvalidArgument, "Challenge was not found.")
            })?;
            Ok(challenge_view(state, challenge))
        })
    }

    async fn get_exposure(&self, session: &Session) -> Result<Vec<ExposureView>, ApiError> {
        self.authorize_desk(session)?;
        let state = self.state_snapshot();
        if let Some(account_id) = session.account_ids.first() {
            self.account_for_session(&state, session, *account_id)?;
        }
        Ok(relia_core::exposure_matrix(&state)
            .into_iter()
            .map(|row| ExposureView {
                symbol_id: row.symbol_id.get(),
                symbol: row.symbol,
                net_qty_minor: row.net_qty_minor,
                long_qty_minor: row.long_qty_minor,
                short_qty_minor: row.short_qty_minor,
                net_notional: row.net_notional.to_string(),
                accounts_open: row.accounts_open,
                pending_orders: row.pending_orders,
                breaker_active: row.breaker_active,
                breaker_reason: row.breaker_reason,
            })
            .collect())
    }

    async fn get_dealer_queue(&self, session: &Session) -> Result<Vec<DealerQueueView>, ApiError> {
        self.authorize_desk(session)?;
        let state = self.state_snapshot();
        if let Some(account_id) = session.account_ids.first() {
            self.account_for_session(&state, session, *account_id)?;
        }
        Ok(relia_core::dealer_queue(&state)
            .into_iter()
            .map(|item| DealerQueueView {
                rank: item.rank,
                order_id: item.order_id.get(),
                account_id: item.account_id.get(),
                symbol_id: item.symbol_id.get(),
                side: match item.side {
                    Side::Buy => "buy".into(),
                    Side::Sell => "sell".into(),
                },
                order_type: match item.order_type {
                    OrderType::Market => "market".into(),
                    OrderType::Limit => "limit".into(),
                    OrderType::Stop => "stop".into(),
                    OrderType::StopLimit => "stop_limit".into(),
                },
                qty: item.qty.to_string(),
                limit_price: item.limit_price.map(|p| p.to_string()),
                stop_price: item.stop_price.map(|p| p.to_string()),
                created_ts_micros: item.created_ts_micros.as_micros(),
            })
            .collect())
    }

    async fn export_personal_data(&self, session: &Session) -> Result<serde_json::Value, ApiError> {
        self.sync_committed_audit().await.map_err(|err| {
            tracing::warn!(error = %err, "audit reconciliation failed");
            ApiError::from_code(ErrorCode::Unavailable)
        })?;
        let account_id = session
            .account_ids
            .first()
            .copied()
            .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
        let state = self.state_snapshot();
        let account = self.account_for_session(&state, session, account_id)?;
        let account_json = account_view(account);
        let positions: Vec<_> = account
            .positions
            .values()
            .map(|position| position_view(&state, position))
            .collect();
        let mut orders: Vec<_> = state
            .orders
            .values()
            .filter(|order| order.account_id == account_id)
            .map(|order| order_view(&state, order))
            .collect();
        orders.sort_by_key(|order| order.order_id);
        let subject = self
            .compliance
            .export_subject(&self.subject_id, Some(account_id))
            .map_err(|err| {
                tracing::warn!(error = %err, "compliance export failed");
                ApiError::from_code(ErrorCode::Internal)
            })?;
        Ok(serde_json::json!({
            "subject": subject,
            "account": account_json,
            "positions": positions,
            "orders": orders,
        }))
    }

    async fn erase_personal_data(&self, session: &Session) -> Result<serde_json::Value, ApiError> {
        if let Some(account_id) = session.account_ids.first() {
            let state = self.state_snapshot();
            self.account_for_session(&state, session, *account_id)?;
        }
        let now = self.clock.now_micros();
        self.compliance
            .erase_subject(&self.subject_id, now)
            .map_err(|err| {
                tracing::warn!(error = %err, "compliance erase failed");
                ApiError::from_code(ErrorCode::Internal)
            })?;
        Ok(serde_json::json!({"erased": true}))
    }

    async fn metrics(&self) -> String {
        self.with_state(|state| {
            refresh_gauges(&self.metrics, state);
            Ok(())
        })
        .ok();
        if let Ok(writes) = self.log_store.meta_write_count() {
            self.metrics.meta_writes.store(writes, Ordering::Relaxed);
        }
        if let Ok(calls) = self.log_store.save_committed_call_count() {
            self.metrics
                .save_committed_calls
                .store(calls, Ordering::Relaxed);
        }
        if let Ok(entries) = self.log_store.entry_count() {
            self.metrics
                .wal_entries
                .store(entries as u64, Ordering::Relaxed);
        }
        {
            let raft_metrics = self.raft.metrics();
            let current = raft_metrics.borrow();
            self.metrics
                .raft_term
                .store(current.current_term, Ordering::Relaxed);
            self.metrics
                .raft_log_index
                .store(current.last_log_index.unwrap_or(0), Ordering::Relaxed);
            self.metrics.raft_purged_index.store(
                current.purged.map(|l| l.index).unwrap_or(0),
                Ordering::Relaxed,
            );
            self.metrics.raft_snapshot_index.store(
                current.snapshot.map(|l| l.index).unwrap_or(0),
                Ordering::Relaxed,
            );
            let leader = current.current_leader.unwrap_or(0);
            self.metrics.raft_leader.store(leader, Ordering::Relaxed);
            let previous = self.metrics.last_observed_leader.load(Ordering::Relaxed);
            if leader != 0 {
                if previous != 0 && previous != leader {
                    self.metrics
                        .raft_leader_changes
                        .fetch_add(1, Ordering::Relaxed);
                }
                self.metrics
                    .last_observed_leader
                    .store(leader, Ordering::Relaxed);
            }
        }
        self.metrics.snapshot_last_index.store(
            self.raft
                .metrics()
                .borrow()
                .snapshot
                .map_or(0, |id| id.index),
            Ordering::Relaxed,
        );
        if let Ok(count) = self.compliance.record_count() {
            self.metrics.audit_entries.store(count, Ordering::Relaxed);
        }
        let state_seq = self
            .state_machine
            .with_state(|state| state.last_seq.get())
            .unwrap_or(0);
        self.metrics.export_lag_seq.store(
            state_seq.saturating_sub(self.export_checkpoint_seq.load(Ordering::Relaxed)),
            Ordering::Relaxed,
        );
        self.metrics.render()
    }

    async fn ready(&self) -> bool {
        let metrics = self.raft.metrics();
        let current = metrics.borrow();
        current.running_state.is_ok()
            && current.current_leader.is_some()
            && self
                .state_machine
                .with_state(|state| state.accounts.contains_key(&self.account_id))
                .unwrap_or(false)
    }

    fn record_http_request(&self, route: &str, status: u16, duration_micros: u64) {
        if let Ok(mut map) = self.metrics.http_requests.lock() {
            *map.entry((route.to_string(), status)).or_insert(0) += 1;
        }
        if let Ok(mut map) = self.metrics.http_request_micros.lock() {
            let entry = map.entry(route.to_string()).or_insert(0);
            *entry = entry.saturating_add(duration_micros);
        }
    }

    fn record_rate_limited(&self) {
        self.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
    }

    fn record_bar_cache(&self, hit: bool) {
        if hit {
            self.metrics.bar_cache_hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics
                .bar_cache_misses
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// WAL path for startup logs.
pub fn wal_path(data_dir: &Path) -> PathBuf {
    data_dir.join("wal.log")
}

#[allow(dead_code)]
fn _price_marker(_: Price) {}

#[allow(dead_code)]
fn _shard_marker() -> ShardId {
    demo_shard()
}

#[allow(dead_code)]
fn _timestamp_marker(_: Timestamp) {}
