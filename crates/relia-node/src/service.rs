//! Node service: single-writer engine over a framed WAL with the API backend.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use relia_api::{
    AccountView, ApiError, Backend, ClosePositionRequest, DepositRequest, LoginRequest,
    LoginResponse, OrderResult, OrderView, PlaceOrderRequest, PositionView, QuoteView, Session,
    SymbolView, WithdrawRequest,
};
use relia_core::{
    apply_command, Clock, Command, CommandEnvelope, CommandResponse, EventEnvelope, EventPayload,
    OrderState, OrderType, Side, State, SymbolSpec, COMMAND_VERSION, STALE_AFTER_MICROS,
};
use relia_store::{RecordType, Wal, WalEntry};
use relia_types::{
    AccountId, ErrorCode, GroupId, Money, Price, Qty, Seq, ShardId, SymbolId, TenantId, Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::NodeError;
use crate::metrics::NodeMetrics;
use crate::seed::{
    demo_initial_deposit, demo_shard, demo_symbols, hex_string, quote_bases, synthetic_quote,
    DemoSeed, QuoteBase,
};

const NODE_RECORD_VERSION: u16 = 1;

/// Node configuration.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub data_dir: PathBuf,
    pub session_ttl_micros: u64,
}

impl NodeConfig {
    /// Default local config under `.relia` with a one hour session TTL.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            session_ttl_micros: 3_600 * 1_000_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct NodeRecord {
    v: u16,
    ts_micros: u64,
    term: u64,
    command: CommandEnvelope,
}

#[derive(Debug)]
pub(crate) struct ServiceInner {
    state: State,
    wal: Wal,
    term: u64,
    last_quote_tick_micros: u64,
    command_counter: u64,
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
    inner: Mutex<ServiceInner>,
    sessions: Mutex<HashMap<String, StoredSession>>,
    metrics: NodeMetrics,
    clock: Arc<dyn Clock + Send + Sync>,
    quote_bases: BTreeMap<SymbolId, QuoteBase>,
    session_ttl_micros: u64,
    token_counter: AtomicU64,
}

impl fmt::Debug for NodeService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeService")
            .field("account_id", &self.account_id)
            .field(
                "data_dir",
                &self.inner.lock().map(|g| g.wal.path().to_path_buf()).ok(),
            )
            .finish()
    }
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, ApiError> {
    mutex
        .lock()
        .map_err(|_| ApiError::new(ErrorCode::Internal, "Service state is unavailable. Retry."))
}

impl NodeService {
    /// Open the node: seed a fresh WAL or replay an existing WAL.
    pub fn open(
        config: NodeConfig,
        seed: DemoSeed,
        clock: Arc<dyn Clock + Send + Sync>,
    ) -> Result<Arc<Self>, NodeError> {
        std::fs::create_dir_all(&config.data_dir)?;
        let mut state = State::new(demo_shard());
        for spec in demo_symbols() {
            state.add_symbol(spec);
        }
        let wal = Wal::open(config.data_dir.join("wal.log"), demo_shard().get())?;
        let mut inner = ServiceInner {
            state,
            wal,
            term: 1,
            last_quote_tick_micros: 0,
            command_counter: 1,
        };
        if inner.wal.is_empty() {
            seed_initial_wal(&mut inner, &seed, clock.now_micros().as_micros())?;
        } else {
            replay_wal(&mut inner)?;
        }
        let account_id = inner
            .state
            .accounts
            .keys()
            .next()
            .copied()
            .ok_or(NodeError::NoAccount)?;
        let metrics = NodeMetrics::default();
        metrics
            .wal_entries
            .store(inner.wal.len() as u64, Ordering::Relaxed);
        metrics
            .last_seq
            .store(inner.state.last_seq.get(), Ordering::Relaxed);
        refresh_gauges(&metrics, &inner.state);
        let quote_bases = quote_bases()
            .into_iter()
            .map(|b| (b.symbol_id, b))
            .collect();
        let service = Arc::new(Self {
            seed,
            account_id,
            inner: Mutex::new(inner),
            sessions: Mutex::new(HashMap::new()),
            metrics,
            clock,
            quote_bases,
            session_ttl_micros: config.session_ttl_micros,
            token_counter: AtomicU64::new(1),
        });
        Ok(service)
    }

    /// Snapshot of current state for tests and replay checks.
    pub fn state_snapshot(&self) -> Result<State, ApiError> {
        Ok(lock_mutex(&self.inner)?.state.clone())
    }

    /// Force or lazily refresh synthetic quotes.
    pub fn tick_quotes(&self, force: bool) -> Result<(), ApiError> {
        let now = self.clock.now_micros().as_micros();
        let mut inner = lock_mutex(&self.inner)?;
        if force
            || inner.last_quote_tick_micros == 0
            || now >= inner.last_quote_tick_micros.saturating_add(1_000_000)
        {
            self.tick_locked(&mut inner, now)?;
        }
        Ok(())
    }

    fn tick_locked(&self, inner: &mut ServiceInner, now_micros: u64) -> Result<(), ApiError> {
        let symbols: Vec<SymbolSpec> = inner.state.symbols.values().cloned().collect();
        for spec in symbols {
            let next_seq = inner
                .state
                .quotes
                .get(&spec.symbol_id)
                .map(|q| q.quote_seq.saturating_add(1))
                .unwrap_or(1);
            let Some(base) = self.quote_bases.get(&spec.symbol_id).copied() else {
                continue;
            };
            let (bid, ask, source_ts) = synthetic_quote(&base, next_seq, now_micros);
            let envelope = self.next_command_locked(
                inner,
                TenantId::new(self.seed.tenant_id),
                None,
                "",
                Command::RecordQuote {
                    symbol_id: spec.symbol_id,
                    bid,
                    ask,
                    quote_seq: next_seq,
                    source_ts_micros: source_ts,
                    accepted: true,
                },
                now_micros,
            );
            self.apply_locked(inner, &envelope, now_micros)?;
            self.metrics.quote_ticks.fetch_add(1, Ordering::Relaxed);
        }
        inner.last_quote_tick_micros = now_micros;
        Ok(())
    }

    fn next_command_locked(
        &self,
        inner: &mut ServiceInner,
        tenant_id: TenantId,
        account_id: Option<AccountId>,
        idempotency_key: &str,
        payload: Command,
        ts_micros: u64,
    ) -> CommandEnvelope {
        let id = inner.command_counter;
        inner.command_counter = inner.command_counter.saturating_add(1);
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

    fn apply_locked(
        &self,
        inner: &mut ServiceInner,
        envelope: &CommandEnvelope,
        ts_micros: u64,
    ) -> Result<relia_core::ApplyOutcome, ApiError> {
        let record = NodeRecord {
            v: NODE_RECORD_VERSION,
            ts_micros,
            term: inner.term,
            command: envelope.clone(),
        };
        let payload = postcard::to_allocvec(&record).map_err(|e| {
            ApiError::new(ErrorCode::Internal, format!("record encode failed: {e}"))
        })?;
        let seq = inner
            .wal
            .entries()
            .last()
            .map(|entry| entry.seq.get().saturating_add(1))
            .unwrap_or(1);
        let wal_entry = WalEntry::new(Seq::new(seq), inner.term, RecordType::Command, payload);
        inner.wal.append(wal_entry).map_err(|err| match err {
            relia_store::StoreError::Io(_) => ApiError::from_code(ErrorCode::LogFull),
            _ => ApiError::from_code(ErrorCode::Internal),
        })?;
        let outcome = apply_command(
            &mut inner.state,
            envelope,
            Timestamp::from_micros(ts_micros),
            inner.term,
        );
        self.record_outcome(inner, &outcome);
        Ok(outcome)
    }

    fn record_outcome(&self, inner: &ServiceInner, outcome: &relia_core::ApplyOutcome) {
        if let Some(code) = outcome.response.code {
            self.metrics
                .commands_rejected
                .fetch_add(1, Ordering::Relaxed);
            self.metrics.record_rejection(code.as_str());
        } else {
            self.metrics.commands_ok.fetch_add(1, Ordering::Relaxed);
        }
        for event in &outcome.events {
            match &event.payload {
                EventPayload::StopOutExecuted { .. } => {
                    self.metrics.stopouts.fetch_add(1, Ordering::Relaxed);
                }
                EventPayload::NbpWriteOff { .. } => {
                    self.metrics.nbp_writeoffs.fetch_add(1, Ordering::Relaxed);
                }
                EventPayload::QuoteRecorded { .. } => {}
                _ => {}
            }
        }
        self.metrics
            .wal_entries
            .store(inner.wal.len() as u64, Ordering::Relaxed);
        self.metrics
            .last_seq
            .store(inner.state.last_seq.get(), Ordering::Relaxed);
        refresh_gauges(&self.metrics, &inner.state);
    }

    fn authorize_account(&self, session: &Session, account_id: AccountId) -> Result<(), ApiError> {
        if !session.account_ids.contains(&account_id) {
            return Err(ApiError::from_code(ErrorCode::Forbidden));
        }
        Ok(())
    }

    fn issue_session(&self, now_micros: u64) -> StoredSession {
        let counter = self.token_counter.fetch_add(1, Ordering::Relaxed);
        let mut hasher = Sha256::new();
        hasher.update(now_micros.to_le_bytes());
        hasher.update(counter.to_le_bytes());
        hasher.update(self.seed.email.as_bytes());
        let token = hex_string(&hasher.finalize()[..24]);
        let expires = now_micros.saturating_add(self.session_ttl_micros);
        let session = Session {
            token: token.clone(),
            email: self.seed.email.clone(),
            tenant_id: TenantId::new(self.seed.tenant_id),
            account_ids: vec![self.account_id],
            scopes: vec!["read".into(), "trade".into(), "admin".into()],
        };
        StoredSession {
            session,
            expires_at_micros: expires,
        }
    }
}

fn refresh_gauges(metrics: &NodeMetrics, state: &State) {
    let positions: usize = state.accounts.values().map(|a| a.positions.len()).sum();
    let orders_open = state
        .orders
        .values()
        .filter(|o| matches!(o.state, OrderState::Accepted | OrderState::PartiallyFilled))
        .count();
    metrics
        .positions_open
        .store(positions as u64, Ordering::Relaxed);
    metrics
        .orders_open
        .store(orders_open as u64, Ordering::Relaxed);
}

fn seed_initial_wal(
    inner: &mut ServiceInner,
    seed: &DemoSeed,
    ts_micros: u64,
) -> Result<(), NodeError> {
    let tenant = TenantId::new(seed.tenant_id);
    let mut counter = 1u64;
    let mut next_id = |inner: &mut ServiceInner| {
        let id = counter;
        counter += 1;
        inner.command_counter = id;
        format!("seed-{id}")
    };
    let open_id = next_id(inner);
    let open = CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: open_id,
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
    let outcome = append_inner(inner, &open, ts_micros)?;
    if outcome.response.code.is_some() {
        return Err(NodeError::CorruptWal(
            "seed account open was rejected".into(),
        ));
    }
    let account_id = outcome.response.account_id.ok_or(NodeError::NoAccount)?;

    let deposit_id = next_id(inner);
    let deposit = CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: deposit_id,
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
    let outcome = append_inner(inner, &deposit, ts_micros)?;
    if outcome.response.code.is_some() {
        return Err(NodeError::CorruptWal("seed deposit was rejected".into()));
    }
    for base in quote_bases() {
        let ts = ts_micros;
        let (bid, ask, source_ts) = synthetic_quote(&base, 1, ts);
        let quote_id = next_id(inner);
        let quote = CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: quote_id,
            idempotency_key: String::new(),
            tenant_id: tenant,
            shard_id: demo_shard(),
            account_id: None,
            issued_at_micros: ts,
            payload: Command::RecordQuote {
                symbol_id: base.symbol_id,
                bid,
                ask,
                quote_seq: 1,
                source_ts_micros: source_ts,
                accepted: true,
            },
        };
        let outcome = append_inner(inner, &quote, ts)?;
        if outcome.response.code.is_some() {
            return Err(NodeError::CorruptWal("seed quote was rejected".into()));
        }
    }
    inner.command_counter = counter;
    Ok(())
}

fn append_inner(
    inner: &mut ServiceInner,
    envelope: &CommandEnvelope,
    ts_micros: u64,
) -> Result<relia_core::ApplyOutcome, NodeError> {
    let record = NodeRecord {
        v: NODE_RECORD_VERSION,
        ts_micros,
        term: inner.term,
        command: envelope.clone(),
    };
    let payload =
        postcard::to_allocvec(&record).map_err(|e| NodeError::Serialization(e.to_string()))?;
    let seq = inner
        .wal
        .entries()
        .last()
        .map(|entry| entry.seq.get().saturating_add(1))
        .unwrap_or(1);
    inner.wal.append(WalEntry::new(
        Seq::new(seq),
        inner.term,
        RecordType::Command,
        payload,
    ))?;
    Ok(apply_command(
        &mut inner.state,
        envelope,
        Timestamp::from_micros(ts_micros),
        inner.term,
    ))
}

fn replay_wal(inner: &mut ServiceInner) -> Result<(), NodeError> {
    let entries: Vec<WalEntry> = inner.wal.entries().to_vec();
    for entry in entries {
        if entry.record_type != RecordType::Command {
            return Err(NodeError::CorruptWal(format!(
                "unexpected record type at seq {}",
                entry.seq
            )));
        }
        let record: NodeRecord = postcard::from_bytes(&entry.payload)
            .map_err(|e| NodeError::CorruptWal(format!("record decode: {e}")))?;
        if record.v != NODE_RECORD_VERSION {
            return Err(NodeError::CorruptWal(format!(
                "unsupported record version {}",
                record.v
            )));
        }
        let _ = apply_command(
            &mut inner.state,
            &record.command,
            Timestamp::from_micros(record.ts_micros),
            record.term,
        );
    }
    let max_seq = inner
        .state
        .quotes
        .values()
        .map(|q| q.quote_seq)
        .max()
        .unwrap_or(0);
    let _ = max_seq;
    inner.command_counter = (inner.state.last_seq.get() + 1).max(1);
    Ok(())
}

fn symbol_view(spec: &SymbolSpec) -> SymbolView {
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
        session_status: if spec.trading_open {
            "open".into()
        } else {
            "closed".into()
        },
        frozen: spec.frozen,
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
    PositionView {
        symbol_id: pos.symbol_id.get(),
        symbol,
        side: side.into(),
        qty: qty_abs.to_string(),
        entry_price: pos.entry_price.to_string(),
        mark_price: pos.last_price.to_string(),
        unrealized_pnl: pos.unrealized_pnl.to_string(),
        required_margin: pos.required_margin.to_string(),
    }
}

fn order_state_str(order: &relia_core::Order) -> &'static str {
    match order.state {
        OrderState::Accepted => "accepted",
        OrderState::PartiallyFilled => "partially_filled",
        OrderState::Filled => "filled",
        OrderState::Rejected => "rejected",
        OrderState::Cancelled => "cancelled",
        OrderState::Expired => "expired",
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
    let realized = order
        .deal_id
        .and_then(|id| state.deals.get(&id))
        .map(|deal| deal.realized_pnl.to_string());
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
        fill_price: order.fill_price.map(|p| p.to_string()),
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
        .values()
        .find(|o| o.id.get() == order_id)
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

impl Backend for NodeService {
    fn login(&self, request: &LoginRequest) -> Result<LoginResponse, ApiError> {
        let now = self.clock.now_micros().as_micros();
        if request.email.trim() != self.seed.email || request.password != self.seed.password {
            self.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
            return Err(ApiError::from_code(ErrorCode::AuthInvalid));
        }
        let stored = self.issue_session(now);
        let token = stored.session.token.clone();
        let expires = stored.expires_at_micros;
        lock_mutex(&self.sessions)?.insert(token.clone(), stored);
        Ok(LoginResponse {
            token,
            expires_at_micros: expires,
            account_id: self.account_id,
            email: self.seed.email.clone(),
        })
    }

    fn logout(&self, token: &str) -> Result<(), ApiError> {
        let mut sessions = lock_mutex(&self.sessions)?;
        if sessions.remove(token).is_some() {
            Ok(())
        } else {
            Err(ApiError::from_code(ErrorCode::AuthInvalid))
        }
    }

    fn authenticate(&self, token: &str) -> Result<Session, ApiError> {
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

    fn list_symbols(&self) -> Vec<SymbolView> {
        let Ok(inner) = lock_mutex(&self.inner) else {
            return Vec::new();
        };
        inner.state.symbols.values().map(symbol_view).collect()
    }

    fn get_account(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<AccountView, ApiError> {
        self.authorize_account(session, account_id)?;
        let inner = lock_mutex(&self.inner)?;
        let account = inner
            .state
            .accounts
            .get(&account_id)
            .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
        if account.tenant_id.get() != session.tenant_id.get() {
            return Err(ApiError::from_code(ErrorCode::TenantMismatch));
        }
        Ok(account_view(account))
    }

    fn get_positions(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<PositionView>, ApiError> {
        self.authorize_account(session, account_id)?;
        let inner = lock_mutex(&self.inner)?;
        let account = inner
            .state
            .accounts
            .get(&account_id)
            .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
        if account.tenant_id.get() != session.tenant_id.get() {
            return Err(ApiError::from_code(ErrorCode::TenantMismatch));
        }
        Ok(account
            .positions
            .values()
            .map(|pos| position_view(&inner.state, pos))
            .collect())
    }

    fn get_orders(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<OrderView>, ApiError> {
        self.authorize_account(session, account_id)?;
        let inner = lock_mutex(&self.inner)?;
        let account = inner
            .state
            .accounts
            .get(&account_id)
            .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
        if account.tenant_id.get() != session.tenant_id.get() {
            return Err(ApiError::from_code(ErrorCode::TenantMismatch));
        }
        let mut orders: Vec<_> = inner
            .state
            .orders
            .values()
            .filter(|o| o.account_id == account_id)
            .collect();
        orders.sort_by_key(|o| std::cmp::Reverse(o.id.get()));
        Ok(orders
            .into_iter()
            .take(200)
            .map(|o| order_view(&inner.state, o))
            .collect())
    }

    fn get_quotes(
        &self,
        _session: &Session,
        symbols: Option<&str>,
    ) -> Result<Vec<QuoteView>, ApiError> {
        let now = self.clock.now_micros().as_micros();
        let mut inner = lock_mutex(&self.inner)?;
        if inner.last_quote_tick_micros == 0
            || now >= inner.last_quote_tick_micros.saturating_add(1_000_000)
        {
            self.tick_locked(&mut inner, now)?;
        }
        let wanted: Option<Vec<SymbolId>> = match symbols {
            Some(raw) if !raw.trim().is_empty() => {
                let mut ids = Vec::new();
                for part in raw.split(',') {
                    let name = part.trim();
                    if name.is_empty() {
                        continue;
                    }
                    let id = symbol_id_by_name(&inner.state, name)
                        .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
                    ids.push(id);
                }
                Some(ids)
            }
            _ => None,
        };
        let mut out = Vec::new();
        for (id, spec) in &inner.state.symbols {
            if let Some(list) = &wanted {
                if !list.contains(id) {
                    continue;
                }
            }
            if let Some(quote) = inner.state.quotes.get(id) {
                out.push(quote_view(
                    &inner.state,
                    &spec.symbol,
                    quote,
                    self.quote_bases.get(id),
                    now,
                ));
            }
        }
        Ok(out)
    }

    fn place_order(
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
        let mut inner = lock_mutex(&self.inner)?;
        let symbol_id = symbol_id_by_name(&inner.state, &request.symbol)
            .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
        let spec = inner
            .state
            .symbols
            .get(&symbol_id)
            .cloned()
            .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
        let qty = parse_decimal_amount(&request.qty, spec.qty_scale)?;
        let mut hasher = Sha256::new();
        hasher.update(idempotency_key.as_bytes());
        let client_order_id = format!("web-{}", hex_string(&hasher.finalize()[..6]));
        let envelope = self.next_command_locked(
            &mut inner,
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::PlaceOrder {
                client_order_id,
                symbol_id,
                side,
                order_type,
                qty,
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
            },
            now,
        );
        let outcome = self.apply_locked(&mut inner, &envelope, now)?;
        if let Some(code) = outcome.response.code {
            return Err(ApiError::from_code(code));
        }
        let order_id = outcome
            .response
            .order_id
            .ok_or_else(|| ApiError::from_code(ErrorCode::Internal))?;
        let response_account = outcome.response.account_id.unwrap_or(account_id);
        outcome_order_result(&inner.state, response_account, order_id.get())
    }

    fn close_position(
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
        let mut inner = lock_mutex(&self.inner)?;
        let symbol_id = symbol_id_by_name(&inner.state, symbol)
            .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
        let spec = inner
            .state
            .symbols
            .get(&symbol_id)
            .cloned()
            .ok_or_else(|| ApiError::from_code(ErrorCode::SymbolUnknown))?;
        let qty = match request.qty.as_deref() {
            Some(raw) if !raw.trim().is_empty() => Some(parse_decimal_amount(raw, spec.qty_scale)?),
            _ => None,
        };
        let envelope = self.next_command_locked(
            &mut inner,
            session.tenant_id,
            Some(account_id),
            idempotency_key,
            Command::ClosePosition { symbol_id, qty },
            now,
        );
        let outcome = self.apply_locked(&mut inner, &envelope, now)?;
        if let Some(code) = outcome.response.code {
            return Err(ApiError::from_code(code));
        }
        let order_id = outcome
            .response
            .order_id
            .ok_or_else(|| ApiError::from_code(ErrorCode::Internal))?;
        let response_account = outcome.response.account_id.unwrap_or(account_id);
        outcome_order_result(&inner.state, response_account, order_id.get())
    }

    fn deposit(
        &self,
        session: &Session,
        account_id: AccountId,
        request: DepositRequest,
        idempotency_key: &str,
    ) -> Result<AccountView, ApiError> {
        if !session.has_scope("admin") {
            return Err(ApiError::from_code(ErrorCode::Forbidden));
        }
        self.authorize_account(session, account_id)?;
        let amount = parse_money(&request.amount, 2)?;
        let now = self.clock.now_micros().as_micros();
        let mut inner = lock_mutex(&self.inner)?;
        let currency = request.currency.clone().unwrap_or_else(|| {
            inner
                .state
                .accounts
                .get(&account_id)
                .map(|a| a.currency.clone())
                .unwrap_or_else(|| "USD".into())
        });
        let envelope = self.next_command_locked(
            &mut inner,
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
        let outcome = self.apply_locked(&mut inner, &envelope, now)?;
        if let Some(code) = outcome.response.code {
            return Err(ApiError::from_code(code));
        }
        let account = inner
            .state
            .accounts
            .get(&account_id)
            .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
        Ok(account_view(account))
    }

    fn withdraw(
        &self,
        session: &Session,
        account_id: AccountId,
        request: WithdrawRequest,
        idempotency_key: &str,
    ) -> Result<AccountView, ApiError> {
        if !session.has_scope("admin") {
            return Err(ApiError::from_code(ErrorCode::Forbidden));
        }
        self.authorize_account(session, account_id)?;
        let amount = parse_money(&request.amount, 2)?;
        let now = self.clock.now_micros().as_micros();
        let mut inner = lock_mutex(&self.inner)?;
        let currency = request.currency.clone().unwrap_or_else(|| {
            inner
                .state
                .accounts
                .get(&account_id)
                .map(|a| a.currency.clone())
                .unwrap_or_else(|| "USD".into())
        });
        let envelope = self.next_command_locked(
            &mut inner,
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
        let outcome = self.apply_locked(&mut inner, &envelope, now)?;
        if let Some(code) = outcome.response.code {
            return Err(ApiError::from_code(code));
        }
        let account = inner
            .state
            .accounts
            .get(&account_id)
            .ok_or_else(|| ApiError::from_code(ErrorCode::AccountNotFound))?;
        Ok(account_view(account))
    }

    fn metrics(&self) -> String {
        if let Ok(inner) = lock_mutex(&self.inner) {
            refresh_gauges(&self.metrics, &inner.state);
        }
        self.metrics.render()
    }

    fn ready(&self) -> bool {
        self.inner.lock().is_ok()
    }
}

/// Expose silent helper for future use of `CommandResponse` in node diagnostics.
#[allow(dead_code)]
fn _response_code(response: &CommandResponse) -> Option<ErrorCode> {
    response.code
}

/// Expose WAL path for startup logs.
pub fn wal_path(data_dir: &Path) -> PathBuf {
    data_dir.join("wal.log")
}

#[allow(dead_code)]
fn _events_marker(_: &[EventEnvelope]) {}

/// Force a price used by tests; never exposed by the HTTP layer.
#[allow(dead_code)]
fn _price_marker(_: Price) {}

/// Force an error code used by tests; never exposed by the HTTP layer.
#[allow(dead_code)]
fn _error_marker(_: ErrorCode) -> AccountId {
    AccountId::new(0)
}

/// Shard id helper for tests.
#[allow(dead_code)]
fn _shard_marker() -> ShardId {
    demo_shard()
}
