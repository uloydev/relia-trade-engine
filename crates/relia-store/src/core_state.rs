//! Deterministic core state machine for the openraft runtime.

use std::fmt;
use std::io::Cursor;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use openraft::storage::RaftStateMachine;
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, OptionalSend, Snapshot,
    SnapshotMeta, StorageError, StoredMembership,
};
use std::collections::BTreeMap;

use relia_core::{
    apply_command, Account, AssetClass, Challenge, Command, CommandEnvelope, CommandResponse, Deal,
    EventEnvelope, ExecutionProfile, IdempotencyRecord, LedgerTransaction, Order, OrderState,
    OrderType, PriceRounding, QuoteState, RiskConfig, Side, SpikeFilterConfig, State, SymbolSpec,
    TimeInForce, TradingCalendar, CORE_SCHEMA_VERSION,
};
use relia_types::{
    AccountId, ChallengeId, DealId, ErrorCode, Money, OrderId, Price, Qty, Seq, ShardId, SymbolId,
    Timestamp,
};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
#[cfg(test)]
use crate::raft::log_id_from_parts;
use crate::raft::{storage_io, ReliaRaftConfig};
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

/// Current batched log payload version.
pub const LOG_BATCH_VERSION: u16 = 2;

/// One command item inside a v2 log batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogBatchItem {
    pub ts_micros: u64,
    pub command: CommandEnvelope,
}

/// Payload stored inside a command WAL frame for a multi-command group commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogBatch {
    pub v: u16,
    pub items: Vec<LogBatchItem>,
}

impl LogBatch {
    /// Construct a version-2 log batch.
    pub fn new(items: Vec<LogBatchItem>) -> Self {
        Self {
            v: LOG_BATCH_VERSION,
            items,
        }
    }

    /// Encode for an openraft normal entry.
    pub fn encode(&self) -> Result<Vec<u8>, StoreError> {
        postcard::to_allocvec(self)
            .map_err(|e| StoreError::Serialization(format!("log batch encode: {e}")))
    }

    /// Decode from an openraft normal entry payload.
    pub fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        let batch: Self = postcard::from_bytes(bytes)
            .map_err(|e| StoreError::Serialization(format!("log batch decode: {e}")))?;
        if batch.v != LOG_BATCH_VERSION {
            return Err(StoreError::Serialization(format!(
                "unsupported log batch version {}",
                batch.v
            )));
        }
        Ok(batch)
    }
}

/// Version-dispatched decoded log payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogPayload {
    V1(Box<LogCommand>),
    V2(LogBatch),
}

impl LogPayload {
    /// Decode either a v1 single-command payload or a v2 batch payload.
    pub fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        let (version, _) = postcard::take_from_bytes::<u16>(bytes)
            .map_err(|e| StoreError::Serialization(format!("log payload decode: {e}")))?;
        match version {
            LOG_COMMAND_VERSION => {
                LogCommand::decode(bytes).map(|record| LogPayload::V1(Box::new(record)))
            }
            LOG_BATCH_VERSION => LogBatch::decode(bytes).map(LogPayload::V2),
            other => Err(StoreError::Serialization(format!(
                "unsupported log payload version {other}"
            ))),
        }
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

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SymbolSpecV1 {
    symbol_id: SymbolId,
    symbol: String,
    display_name: String,
    price_scale: u8,
    tick_size: Price,
    qty_scale: u8,
    min_qty: Qty,
    max_qty: Qty,
    qty_step: Qty,
    contract_size: i64,
    profit_currency: String,
    margin_currency: String,
    trading_open: bool,
    frozen: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrderV1 {
    id: OrderId,
    account_id: AccountId,
    symbol_id: SymbolId,
    client_order_id: String,
    side: Side,
    order_type: OrderType,
    qty: Qty,
    limit_price: Option<Price>,
    stop_price: Option<Price>,
    state: OrderState,
    fill_price: Option<Price>,
    deal_id: Option<DealId>,
    reject_code: Option<ErrorCode>,
    created_ts_micros: Timestamp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DealV1 {
    id: DealId,
    order_id: Option<OrderId>,
    account_id: AccountId,
    symbol_id: SymbolId,
    side: Side,
    qty: Qty,
    price: Price,
    commission: Money,
    realized_pnl: Money,
    ts_micros: Timestamp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct IdempotencyRecordV4 {
    tenant_id: relia_types::TenantId,
    account_id: Option<AccountId>,
    command: Command,
    response: CommandResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SymbolSpecV5 {
    symbol_id: SymbolId,
    symbol: String,
    display_name: String,
    price_scale: u8,
    tick_size: Price,
    qty_scale: u8,
    min_qty: Qty,
    max_qty: Qty,
    qty_step: Qty,
    contract_size: i64,
    profit_currency: String,
    margin_currency: String,
    calendar: TradingCalendar,
    frozen: bool,
    stops_level_ticks: u32,
    freeze_level_ticks: u32,
}

fn upcast_symbol_v5(spec: SymbolSpecV5) -> SymbolSpec {
    SymbolSpec {
        symbol_id: spec.symbol_id,
        symbol: spec.symbol,
        display_name: spec.display_name,
        price_scale: spec.price_scale,
        tick_size: spec.tick_size,
        qty_scale: spec.qty_scale,
        min_qty: spec.min_qty,
        max_qty: spec.max_qty,
        qty_step: spec.qty_step,
        contract_size: spec.contract_size,
        profit_currency: spec.profit_currency,
        margin_currency: spec.margin_currency,
        calendar: spec.calendar,
        frozen: spec.frozen,
        stops_level_ticks: spec.stops_level_ticks,
        freeze_level_ticks: spec.freeze_level_ticks,
        asset_class: AssetClass::Fx,
        spread_markup_bps: 0,
        price_rounding: PriceRounding::HalfEven,
        execution_profile: ExecutionProfile::Market,
        spike_filter: SpikeFilterConfig::default(),
        version: 1,
    }
}

fn upcast_symbols_v5(symbols: BTreeMap<SymbolId, SymbolSpecV5>) -> BTreeMap<SymbolId, SymbolSpec> {
    symbols
        .into_iter()
        .map(|(id, spec)| (id, upcast_symbol_v5(spec)))
        .collect()
}

fn upcast_idempotency(
    old: BTreeMap<String, IdempotencyRecordV4>,
) -> BTreeMap<String, IdempotencyRecord> {
    old.into_iter()
        .map(|(key, record)| {
            (
                key,
                IdempotencyRecord {
                    tenant_id: record.tenant_id,
                    account_id: record.account_id,
                    command_fingerprint: record.command.fingerprint(),
                    response: record.response,
                },
            )
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StateV1 {
    schema_version: u32,
    shard_id: ShardId,
    last_seq: Seq,
    next_account_id: u64,
    next_order_id: u64,
    next_deal_id: u64,
    next_ledger_id: u64,
    next_challenge_id: u64,
    accounts: BTreeMap<AccountId, Account>,
    symbols: BTreeMap<SymbolId, SymbolSpecV1>,
    quotes: BTreeMap<SymbolId, QuoteState>,
    orders: BTreeMap<OrderId, OrderV1>,
    deals: BTreeMap<DealId, DealV1>,
    ledger: Vec<LedgerTransaction>,
    idempotency: BTreeMap<String, IdempotencyRecordV4>,
    challenges: BTreeMap<ChallengeId, Challenge>,
    risk: RiskConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CoreStateDataV1 {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    state: StateV1,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrderV2 {
    id: OrderId,
    account_id: AccountId,
    symbol_id: SymbolId,
    client_order_id: String,
    side: Side,
    order_type: OrderType,
    qty: Qty,
    limit_price: Option<Price>,
    stop_price: Option<Price>,
    state: OrderState,
    fill_price: Option<Price>,
    deal_id: Option<DealId>,
    reject_code: Option<ErrorCode>,
    created_ts_micros: Timestamp,
    time_in_force: TimeInForce,
    expires_at_micros: Option<Timestamp>,
    triggered: bool,
    triggered_ts_micros: Option<Timestamp>,
    updated_ts_micros: Option<Timestamp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StateV2 {
    schema_version: u32,
    shard_id: ShardId,
    last_seq: Seq,
    next_account_id: u64,
    next_order_id: u64,
    next_deal_id: u64,
    next_ledger_id: u64,
    next_challenge_id: u64,
    accounts: BTreeMap<AccountId, Account>,
    symbols: BTreeMap<SymbolId, SymbolSpecV5>,
    quotes: BTreeMap<SymbolId, QuoteState>,
    orders: BTreeMap<OrderId, OrderV2>,
    deals: BTreeMap<DealId, Deal>,
    ledger: Vec<LedgerTransaction>,
    idempotency: BTreeMap<String, IdempotencyRecordV4>,
    challenges: BTreeMap<ChallengeId, Challenge>,
    risk: RiskConfig,
    pending_by_symbol: BTreeMap<SymbolId, std::collections::BTreeSet<OrderId>>,
    expiry_schedule: BTreeMap<Timestamp, std::collections::BTreeSet<OrderId>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CoreStateDataV2 {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    state: StateV2,
}

impl StateV2 {
    fn upcast(self) -> State {
        let orders = self
            .orders
            .into_iter()
            .map(|(id, order)| {
                (
                    id,
                    Order {
                        id: order.id,
                        account_id: order.account_id,
                        symbol_id: order.symbol_id,
                        client_order_id: order.client_order_id,
                        side: order.side,
                        order_type: order.order_type,
                        qty: order.qty,
                        limit_price: order.limit_price,
                        stop_price: order.stop_price,
                        state: order.state,
                        fill_price: order.fill_price,
                        deal_id: order.deal_id,
                        reject_code: order.reject_code,
                        created_ts_micros: order.created_ts_micros,
                        time_in_force: order.time_in_force,
                        expires_at_micros: order.expires_at_micros,
                        triggered: order.triggered,
                        triggered_ts_micros: order.triggered_ts_micros,
                        updated_ts_micros: order.updated_ts_micros,
                        sl: None,
                        tp: None,
                        parent_order_id: None,
                    },
                )
            })
            .collect();
        let mut state = State {
            schema_version: CORE_SCHEMA_VERSION,
            shard_id: self.shard_id,
            last_seq: self.last_seq,
            next_account_id: self.next_account_id,
            next_order_id: self.next_order_id,
            next_deal_id: self.next_deal_id,
            next_ledger_id: self.next_ledger_id,
            next_challenge_id: self.next_challenge_id,
            accounts: self.accounts,
            symbols: upcast_symbols_v5(self.symbols),
            quotes: self.quotes,
            orders,
            deals: self.deals,
            ledger: self.ledger,
            idempotency: upcast_idempotency(self.idempotency),
            challenges: self.challenges,
            risk: self.risk,
            pending_by_symbol: self.pending_by_symbol,
            expiry_schedule: self.expiry_schedule,
            client_orders: BTreeMap::new(),
            position_holders: BTreeMap::new(),
            conversion_rates: BTreeMap::new(),
            groups: BTreeMap::new(),
            broker_overrides: relia_core::OverrideConfig::default(),
            account_overrides: BTreeMap::new(),
            market_states: BTreeMap::new(),
            bars: BTreeMap::new(),
            fx_conversions: BTreeMap::new(),
            trading_halted: None,
            symbol_breakers: BTreeMap::new(),
            exposure_limits: BTreeMap::new(),
            position_modes: BTreeMap::new(),
            group_position_modes: BTreeMap::new(),
            hedge_tickets: BTreeMap::new(),
            hedge_by_account: BTreeMap::new(),
            next_ticket_id: 1,
        };
        state.rebuild_pending_indexes();
        state.rebuild_client_order_index();
        state.rebuild_position_holders();
        state
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StateV3 {
    schema_version: u32,
    shard_id: ShardId,
    last_seq: Seq,
    next_account_id: u64,
    next_order_id: u64,
    next_deal_id: u64,
    next_ledger_id: u64,
    next_challenge_id: u64,
    accounts: BTreeMap<AccountId, Account>,
    symbols: BTreeMap<SymbolId, SymbolSpecV5>,
    quotes: BTreeMap<SymbolId, QuoteState>,
    orders: BTreeMap<OrderId, Order>,
    deals: BTreeMap<DealId, Deal>,
    ledger: Vec<LedgerTransaction>,
    idempotency: BTreeMap<String, IdempotencyRecordV4>,
    challenges: BTreeMap<ChallengeId, Challenge>,
    risk: RiskConfig,
    pending_by_symbol: BTreeMap<SymbolId, std::collections::BTreeSet<OrderId>>,
    expiry_schedule: BTreeMap<Timestamp, std::collections::BTreeSet<OrderId>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CoreStateDataV3 {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    state: StateV3,
}

impl StateV3 {
    fn upcast(self) -> State {
        let mut state = State {
            schema_version: CORE_SCHEMA_VERSION,
            shard_id: self.shard_id,
            last_seq: self.last_seq,
            next_account_id: self.next_account_id,
            next_order_id: self.next_order_id,
            next_deal_id: self.next_deal_id,
            next_ledger_id: self.next_ledger_id,
            next_challenge_id: self.next_challenge_id,
            accounts: self.accounts,
            symbols: upcast_symbols_v5(self.symbols),
            quotes: self.quotes,
            orders: self.orders,
            deals: self.deals,
            ledger: self.ledger,
            idempotency: upcast_idempotency(self.idempotency),
            challenges: self.challenges,
            risk: self.risk,
            pending_by_symbol: self.pending_by_symbol,
            expiry_schedule: self.expiry_schedule,
            client_orders: BTreeMap::new(),
            position_holders: BTreeMap::new(),
            conversion_rates: BTreeMap::new(),
            groups: BTreeMap::new(),
            broker_overrides: relia_core::OverrideConfig::default(),
            account_overrides: BTreeMap::new(),
            market_states: BTreeMap::new(),
            bars: BTreeMap::new(),
            fx_conversions: BTreeMap::new(),
            trading_halted: None,
            symbol_breakers: BTreeMap::new(),
            exposure_limits: BTreeMap::new(),
            position_modes: BTreeMap::new(),
            group_position_modes: BTreeMap::new(),
            hedge_tickets: BTreeMap::new(),
            hedge_by_account: BTreeMap::new(),
            next_ticket_id: 1,
        };
        state.rebuild_pending_indexes();
        state.rebuild_client_order_index();
        state.rebuild_position_holders();
        state
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StateV4 {
    schema_version: u32,
    shard_id: ShardId,
    last_seq: Seq,
    next_account_id: u64,
    next_order_id: u64,
    next_deal_id: u64,
    next_ledger_id: u64,
    next_challenge_id: u64,
    accounts: BTreeMap<AccountId, Account>,
    symbols: BTreeMap<SymbolId, SymbolSpecV5>,
    quotes: BTreeMap<SymbolId, QuoteState>,
    orders: BTreeMap<OrderId, Order>,
    deals: BTreeMap<DealId, Deal>,
    ledger: Vec<LedgerTransaction>,
    idempotency: BTreeMap<String, IdempotencyRecordV4>,
    challenges: BTreeMap<ChallengeId, Challenge>,
    risk: RiskConfig,
    pending_by_symbol: BTreeMap<SymbolId, std::collections::BTreeSet<OrderId>>,
    expiry_schedule: BTreeMap<Timestamp, std::collections::BTreeSet<OrderId>>,
    client_orders: BTreeMap<AccountId, BTreeMap<String, OrderId>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CoreStateDataV4 {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    state: StateV4,
}

impl StateV4 {
    fn upcast(self) -> State {
        let mut state = State {
            schema_version: CORE_SCHEMA_VERSION,
            shard_id: self.shard_id,
            last_seq: self.last_seq,
            next_account_id: self.next_account_id,
            next_order_id: self.next_order_id,
            next_deal_id: self.next_deal_id,
            next_ledger_id: self.next_ledger_id,
            next_challenge_id: self.next_challenge_id,
            accounts: self.accounts,
            symbols: upcast_symbols_v5(self.symbols),
            quotes: self.quotes,
            orders: self.orders,
            deals: self.deals,
            ledger: self.ledger,
            idempotency: upcast_idempotency(self.idempotency),
            challenges: self.challenges,
            risk: self.risk,
            pending_by_symbol: self.pending_by_symbol,
            expiry_schedule: self.expiry_schedule,
            client_orders: self.client_orders,
            position_holders: BTreeMap::new(),
            conversion_rates: BTreeMap::new(),
            groups: BTreeMap::new(),
            broker_overrides: relia_core::OverrideConfig::default(),
            account_overrides: BTreeMap::new(),
            market_states: BTreeMap::new(),
            bars: BTreeMap::new(),
            fx_conversions: BTreeMap::new(),
            trading_halted: None,
            symbol_breakers: BTreeMap::new(),
            exposure_limits: BTreeMap::new(),
            position_modes: BTreeMap::new(),
            group_position_modes: BTreeMap::new(),
            hedge_tickets: BTreeMap::new(),
            hedge_by_account: BTreeMap::new(),
            next_ticket_id: 1,
        };
        state.rebuild_pending_indexes();
        state.rebuild_client_order_index();
        state.rebuild_position_holders();
        state
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StateV5 {
    schema_version: u32,
    shard_id: ShardId,
    last_seq: Seq,
    next_account_id: u64,
    next_order_id: u64,
    next_deal_id: u64,
    next_ledger_id: u64,
    next_challenge_id: u64,
    accounts: BTreeMap<AccountId, Account>,
    symbols: BTreeMap<SymbolId, SymbolSpecV5>,
    quotes: BTreeMap<SymbolId, QuoteState>,
    orders: BTreeMap<OrderId, Order>,
    deals: BTreeMap<DealId, Deal>,
    ledger: Vec<LedgerTransaction>,
    idempotency: BTreeMap<String, IdempotencyRecord>,
    challenges: BTreeMap<ChallengeId, Challenge>,
    risk: RiskConfig,
    pending_by_symbol: BTreeMap<SymbolId, std::collections::BTreeSet<OrderId>>,
    expiry_schedule: BTreeMap<Timestamp, std::collections::BTreeSet<OrderId>>,
    client_orders: BTreeMap<AccountId, BTreeMap<String, OrderId>>,
    position_holders: BTreeMap<SymbolId, std::collections::BTreeSet<AccountId>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CoreStateDataV5 {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    state: StateV5,
}

impl StateV5 {
    fn upcast(self) -> State {
        let mut state = State {
            schema_version: CORE_SCHEMA_VERSION,
            shard_id: self.shard_id,
            last_seq: self.last_seq,
            next_account_id: self.next_account_id,
            next_order_id: self.next_order_id,
            next_deal_id: self.next_deal_id,
            next_ledger_id: self.next_ledger_id,
            next_challenge_id: self.next_challenge_id,
            accounts: self.accounts,
            symbols: upcast_symbols_v5(self.symbols),
            quotes: self.quotes,
            orders: self.orders,
            deals: self.deals,
            ledger: self.ledger,
            idempotency: self.idempotency,
            challenges: self.challenges,
            risk: self.risk,
            pending_by_symbol: self.pending_by_symbol,
            expiry_schedule: self.expiry_schedule,
            client_orders: self.client_orders,
            position_holders: self.position_holders,
            conversion_rates: BTreeMap::new(),
            groups: BTreeMap::new(),
            broker_overrides: relia_core::OverrideConfig::default(),
            account_overrides: BTreeMap::new(),
            market_states: BTreeMap::new(),
            bars: BTreeMap::new(),
            fx_conversions: BTreeMap::new(),
            trading_halted: None,
            symbol_breakers: BTreeMap::new(),
            exposure_limits: BTreeMap::new(),
            position_modes: BTreeMap::new(),
            group_position_modes: BTreeMap::new(),
            hedge_tickets: BTreeMap::new(),
            hedge_by_account: BTreeMap::new(),
            next_ticket_id: 1,
        };
        state.rebuild_pending_indexes();
        state.rebuild_client_order_index();
        state.rebuild_position_holders();
        state
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StateV6 {
    schema_version: u32,
    shard_id: ShardId,
    last_seq: Seq,
    next_account_id: u64,
    next_order_id: u64,
    next_deal_id: u64,
    next_ledger_id: u64,
    next_challenge_id: u64,
    accounts: BTreeMap<AccountId, Account>,
    symbols: BTreeMap<SymbolId, SymbolSpec>,
    quotes: BTreeMap<SymbolId, QuoteState>,
    orders: BTreeMap<OrderId, Order>,
    deals: BTreeMap<DealId, Deal>,
    ledger: Vec<LedgerTransaction>,
    idempotency: BTreeMap<String, IdempotencyRecord>,
    challenges: BTreeMap<ChallengeId, Challenge>,
    risk: RiskConfig,
    pending_by_symbol: BTreeMap<SymbolId, std::collections::BTreeSet<OrderId>>,
    expiry_schedule: BTreeMap<Timestamp, std::collections::BTreeSet<OrderId>>,
    client_orders: BTreeMap<AccountId, BTreeMap<String, OrderId>>,
    position_holders: BTreeMap<SymbolId, std::collections::BTreeSet<AccountId>>,
    conversion_rates: BTreeMap<String, relia_core::ConversionRate>,
    groups: BTreeMap<relia_types::GroupId, relia_core::OverrideConfig>,
    broker_overrides: relia_core::OverrideConfig,
    account_overrides: BTreeMap<AccountId, relia_core::OverrideConfig>,
    market_states: BTreeMap<SymbolId, relia_core::SymbolMarketState>,
    bars: BTreeMap<SymbolId, BTreeMap<Timestamp, relia_core::Bar>>,
    fx_conversions: BTreeMap<[u8; 16], relia_core::ConversionLeg>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CoreStateDataV6 {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    state: StateV6,
}

impl StateV6 {
    fn upcast(self) -> State {
        let mut state = State {
            schema_version: CORE_SCHEMA_VERSION,
            shard_id: self.shard_id,
            last_seq: self.last_seq,
            next_account_id: self.next_account_id,
            next_order_id: self.next_order_id,
            next_deal_id: self.next_deal_id,
            next_ledger_id: self.next_ledger_id,
            next_challenge_id: self.next_challenge_id,
            accounts: self.accounts,
            symbols: self.symbols,
            quotes: self.quotes,
            orders: self.orders,
            deals: self.deals,
            ledger: self.ledger,
            idempotency: self.idempotency,
            challenges: self.challenges,
            risk: self.risk,
            pending_by_symbol: self.pending_by_symbol,
            expiry_schedule: self.expiry_schedule,
            client_orders: self.client_orders,
            position_holders: self.position_holders,
            conversion_rates: self.conversion_rates,
            groups: self.groups,
            broker_overrides: self.broker_overrides,
            account_overrides: self.account_overrides,
            market_states: self.market_states,
            bars: self.bars,
            fx_conversions: self.fx_conversions,
            trading_halted: None,
            symbol_breakers: BTreeMap::new(),
            exposure_limits: BTreeMap::new(),
            position_modes: BTreeMap::new(),
            group_position_modes: BTreeMap::new(),
            hedge_tickets: BTreeMap::new(),
            hedge_by_account: BTreeMap::new(),
            next_ticket_id: 1,
        };
        state.rebuild_pending_indexes();
        state.rebuild_client_order_index();
        state.rebuild_position_holders();
        state.rebuild_hedge_index();
        state
    }
}

impl StateV1 {
    fn upcast(self) -> State {
        let symbols = self
            .symbols
            .into_iter()
            .map(|(id, spec)| {
                let calendar = if spec.trading_open {
                    TradingCalendar::daily_utc_247()
                } else {
                    TradingCalendar::closed_utc()
                };
                (
                    id,
                    SymbolSpec {
                        symbol_id: spec.symbol_id,
                        symbol: spec.symbol,
                        display_name: spec.display_name,
                        price_scale: spec.price_scale,
                        tick_size: spec.tick_size,
                        qty_scale: spec.qty_scale,
                        min_qty: spec.min_qty,
                        max_qty: spec.max_qty,
                        qty_step: spec.qty_step,
                        contract_size: spec.contract_size,
                        profit_currency: spec.profit_currency,
                        margin_currency: spec.margin_currency,
                        calendar,
                        frozen: spec.frozen,
                        stops_level_ticks: 0,
                        freeze_level_ticks: 0,
                        asset_class: AssetClass::Fx,
                        spread_markup_bps: 0,
                        price_rounding: PriceRounding::HalfEven,
                        execution_profile: ExecutionProfile::Market,
                        spike_filter: SpikeFilterConfig::default(),
                        version: 1,
                    },
                )
            })
            .collect();
        let orders = self
            .orders
            .into_iter()
            .map(|(id, order)| {
                (
                    id,
                    Order {
                        id: order.id,
                        account_id: order.account_id,
                        symbol_id: order.symbol_id,
                        client_order_id: order.client_order_id,
                        side: order.side,
                        order_type: order.order_type,
                        qty: order.qty,
                        limit_price: order.limit_price,
                        stop_price: order.stop_price,
                        state: order.state,
                        fill_price: order.fill_price,
                        deal_id: order.deal_id,
                        reject_code: order.reject_code,
                        created_ts_micros: order.created_ts_micros,
                        time_in_force: TimeInForce::Gtc,
                        expires_at_micros: None,
                        triggered: false,
                        triggered_ts_micros: None,
                        updated_ts_micros: None,
                        sl: None,
                        tp: None,
                        parent_order_id: None,
                    },
                )
            })
            .collect();
        let deals = self
            .deals
            .into_iter()
            .map(|(id, deal)| {
                (
                    id,
                    Deal {
                        id: deal.id,
                        order_id: deal.order_id,
                        account_id: deal.account_id,
                        symbol_id: deal.symbol_id,
                        side: deal.side,
                        qty: deal.qty,
                        price: deal.price,
                        commission: deal.commission,
                        realized_pnl: deal.realized_pnl,
                        ts_micros: deal.ts_micros,
                        requested_price: None,
                        slippage: None,
                    },
                )
            })
            .collect();
        let mut state = State {
            schema_version: CORE_SCHEMA_VERSION,
            shard_id: self.shard_id,
            last_seq: self.last_seq,
            next_account_id: self.next_account_id,
            next_order_id: self.next_order_id,
            next_deal_id: self.next_deal_id,
            next_ledger_id: self.next_ledger_id,
            next_challenge_id: self.next_challenge_id,
            accounts: self.accounts,
            symbols,
            quotes: self.quotes,
            orders,
            deals,
            ledger: self.ledger,
            idempotency: upcast_idempotency(self.idempotency),
            challenges: self.challenges,
            risk: self.risk,
            pending_by_symbol: BTreeMap::new(),
            expiry_schedule: BTreeMap::new(),
            client_orders: BTreeMap::new(),
            position_holders: BTreeMap::new(),
            conversion_rates: BTreeMap::new(),
            groups: BTreeMap::new(),
            broker_overrides: relia_core::OverrideConfig::default(),
            account_overrides: BTreeMap::new(),
            market_states: BTreeMap::new(),
            bars: BTreeMap::new(),
            fx_conversions: BTreeMap::new(),
            trading_halted: None,
            symbol_breakers: BTreeMap::new(),
            exposure_limits: BTreeMap::new(),
            position_modes: BTreeMap::new(),
            group_position_modes: BTreeMap::new(),
            hedge_tickets: BTreeMap::new(),
            hedge_by_account: BTreeMap::new(),
            next_ticket_id: 1,
        };
        state.rebuild_pending_indexes();
        state.rebuild_client_order_index();
        state.rebuild_position_holders();
        state
    }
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

fn legacy_state_hash<T: Serialize>(state: &T) -> Result<String, StoreError> {
    let bytes = postcard::to_allocvec(state)
        .map_err(|e| StoreError::Serialization(format!("legacy state encode: {e}")))?;
    Ok(format!("blake3:{}", blake3::hash(&bytes).to_hex()))
}

fn decode_state_data_version(
    body: &[u8],
    schema_version: u32,
) -> Result<(CoreStateData, Option<String>), StoreError> {
    match schema_version {
        1 => {
            let legacy: CoreStateDataV1 = postcard::from_bytes(body).map_err(|e| {
                StoreError::CorruptSnapshot(format!("legacy core state decode: {e}"))
            })?;
            let hash = legacy_state_hash(&legacy.state)?;
            Ok((
                CoreStateData {
                    last_applied: legacy.last_applied,
                    last_membership: legacy.last_membership,
                    state: legacy.state.upcast(),
                },
                Some(hash),
            ))
        }
        2 => {
            let legacy: CoreStateDataV2 = postcard::from_bytes(body)
                .map_err(|e| StoreError::CorruptSnapshot(format!("v2 core state decode: {e}")))?;
            let bytes = postcard::to_allocvec(&legacy.state)
                .map_err(|e| StoreError::Serialization(format!("v2 state encode: {e}")))?;
            let hash = format!("blake3:{}", blake3::hash(&bytes).to_hex());
            Ok((
                CoreStateData {
                    last_applied: legacy.last_applied,
                    last_membership: legacy.last_membership,
                    state: legacy.state.upcast(),
                },
                Some(hash),
            ))
        }
        3 => {
            let legacy: CoreStateDataV3 = postcard::from_bytes(body)
                .map_err(|e| StoreError::CorruptSnapshot(format!("v3 core state decode: {e}")))?;
            let hash = legacy_state_hash(&legacy.state)?;
            Ok((
                CoreStateData {
                    last_applied: legacy.last_applied,
                    last_membership: legacy.last_membership,
                    state: legacy.state.upcast(),
                },
                Some(hash),
            ))
        }
        4 => {
            let legacy: CoreStateDataV4 = postcard::from_bytes(body)
                .map_err(|e| StoreError::CorruptSnapshot(format!("v4 core state decode: {e}")))?;
            let hash = legacy_state_hash(&legacy.state)?;
            Ok((
                CoreStateData {
                    last_applied: legacy.last_applied,
                    last_membership: legacy.last_membership,
                    state: legacy.state.upcast(),
                },
                Some(hash),
            ))
        }
        5 => {
            let legacy: CoreStateDataV5 = postcard::from_bytes(body)
                .map_err(|e| StoreError::CorruptSnapshot(format!("v5 core state decode: {e}")))?;
            let hash = legacy_state_hash(&legacy.state)?;
            Ok((
                CoreStateData {
                    last_applied: legacy.last_applied,
                    last_membership: legacy.last_membership,
                    state: legacy.state.upcast(),
                },
                Some(hash),
            ))
        }
        6 => {
            let legacy: CoreStateDataV6 = postcard::from_bytes(body)
                .map_err(|e| StoreError::CorruptSnapshot(format!("v6 core state decode: {e}")))?;
            let hash = legacy_state_hash(&legacy.state)?;
            Ok((
                CoreStateData {
                    last_applied: legacy.last_applied,
                    last_membership: legacy.last_membership,
                    state: legacy.state.upcast(),
                },
                Some(hash),
            ))
        }
        7 => Ok((decode_state_data(body)?, None)),
        other => Err(StoreError::CorruptSnapshot(format!(
            "unsupported core schema version {other}"
        ))),
    }
}

fn decode_state_data_compat(body: &[u8]) -> Result<CoreStateData, StoreError> {
    if let Ok(data) = decode_state_data(body) {
        return Ok(data);
    }
    if let Ok(legacy_v6) = postcard::from_bytes::<CoreStateDataV6>(body) {
        return Ok(CoreStateData {
            last_applied: legacy_v6.last_applied,
            last_membership: legacy_v6.last_membership,
            state: legacy_v6.state.upcast(),
        });
    }
    if let Ok(legacy_v5) = postcard::from_bytes::<CoreStateDataV5>(body) {
        return Ok(CoreStateData {
            last_applied: legacy_v5.last_applied,
            last_membership: legacy_v5.last_membership,
            state: legacy_v5.state.upcast(),
        });
    }
    if let Ok(legacy_v4) = postcard::from_bytes::<CoreStateDataV4>(body) {
        return Ok(CoreStateData {
            last_applied: legacy_v4.last_applied,
            last_membership: legacy_v4.last_membership,
            state: legacy_v4.state.upcast(),
        });
    }
    if let Ok(legacy_v3) = postcard::from_bytes::<CoreStateDataV3>(body) {
        return Ok(CoreStateData {
            last_applied: legacy_v3.last_applied,
            last_membership: legacy_v3.last_membership,
            state: legacy_v3.state.upcast(),
        });
    }
    if let Ok(legacy_v2) = postcard::from_bytes::<CoreStateDataV2>(body) {
        return Ok(CoreStateData {
            last_applied: legacy_v2.last_applied,
            last_membership: legacy_v2.last_membership,
            state: legacy_v2.state.upcast(),
        });
    }
    let legacy: CoreStateDataV1 = postcard::from_bytes(body).map_err(|_| {
        StoreError::CorruptSnapshot("core state decode failed for all versions".into())
    })?;
    Ok(CoreStateData {
        last_applied: legacy.last_applied,
        last_membership: legacy.last_membership,
        state: legacy.state.upcast(),
    })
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
                let (data, legacy_hash) =
                    decode_state_data_version(&record.body, record.manifest.schema_version)?;
                let hash_matches = state_hash(&data.state)? == record.manifest.state_hash
                    || legacy_hash
                        .map(|hash| hash == record.manifest.state_hash)
                        .unwrap_or(false);
                if !hash_matches {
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
        Ok(Self {
            inner: Arc::new(Mutex::new(CoreInner {
                data,
                snapshots,
                shard_id,
                observer,
            })),
        })
    }

    /// Immutable state snapshot cloned on demand for tests and snapshot paths.
    pub fn snapshot_view(&self) -> Arc<State> {
        match self.inner.lock() {
            Ok(guard) => Arc::new(guard.data.state.clone()),
            Err(poisoned) => Arc::new(poisoned.into_inner().data.state.clone()),
        }
    }

    /// Run a non-async read closure against the live state without cloning it.
    pub fn with_state<R>(&self, f: impl FnOnce(&State) -> R) -> Result<R, StoreError> {
        let inner = lock(&self.inner)?;
        Ok(f(&inner.data.state))
    }

    /// Last applied log id and membership.
    pub fn applied(&self) -> Result<AppliedState, StoreError> {
        let inner = lock(&self.inner)?;
        Ok((inner.data.last_applied, inner.data.last_membership.clone()))
    }

    /// Current on-disk snapshot manifest, if a snapshot exists.
    pub fn snapshot_manifest(&self) -> Result<Option<SnapshotManifest>, StoreError> {
        let inner = lock(&self.inner)?;
        Ok(inner.snapshots.load()?.map(|record| record.manifest))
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
        let observer = inner.observer.clone();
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
                EntryPayload::Normal(data) => match LogPayload::decode(data)
                    .map_err(|e| storage_io(e, ErrorSubject::Apply(log_id), ErrorVerb::Write))?
                {
                    LogPayload::V1(log_command) => {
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
                        if let Some(observer) = &observer {
                            observer.on_apply(
                                &outcome.response,
                                &outcome.events,
                                &inner.data.state,
                                log_id.index,
                            );
                        }
                        encoded
                    }
                    LogPayload::V2(batch) => {
                        if batch.v != LOG_BATCH_VERSION {
                            return Err(storage_io(
                                StoreError::Serialization(format!(
                                    "unsupported log batch version {}",
                                    batch.v
                                )),
                                ErrorSubject::Apply(log_id),
                                ErrorVerb::Write,
                            ));
                        }
                        if batch.items.is_empty() {
                            return Err(storage_io(
                                StoreError::Serialization("empty log batch".into()),
                                ErrorSubject::Apply(log_id),
                                ErrorVerb::Write,
                            ));
                        }
                        let mut batch_responses = Vec::with_capacity(batch.items.len());
                        for item in &batch.items {
                            let outcome = apply_command(
                                &mut inner.data.state,
                                &item.command,
                                Timestamp::from_micros(item.ts_micros),
                                log_id.leader_id.term,
                            );
                            if let Some(observer) = &observer {
                                observer.on_apply(
                                    &outcome.response,
                                    &outcome.events,
                                    &inner.data.state,
                                    log_id.index,
                                );
                            }
                            batch_responses.push(outcome.response);
                        }
                        postcard::to_allocvec(&batch_responses).map_err(|e| {
                            storage_io(
                                StoreError::Serialization(format!("batch response encode: {e}")),
                                ErrorSubject::Apply(log_id),
                                ErrorVerb::Write,
                            )
                        })?
                    }
                },
            };
            inner.data.last_applied = Some(log_id);
            responses.push(response);
        }
        drop(inner);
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
        let data = decode_state_data_compat(&body)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Read))?;
        if data.last_applied != meta.last_log_id || data.last_membership != meta.last_membership {
            return Err(storage_io(
                StoreError::CorruptSnapshot("snapshot body does not match Raft metadata".into()),
                ErrorSubject::Snapshot(None),
                ErrorVerb::Read,
            ));
        }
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
        drop(inner);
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
        let (data, _) = decode_state_data_version(&record.body, record.manifest.schema_version)
            .map_err(|e| storage_io(e, ErrorSubject::Snapshot(None), ErrorVerb::Read))?;
        let meta = SnapshotMeta {
            last_log_id: data.last_applied,
            last_membership: data.last_membership.clone(),
            snapshot_id: format!("snap-{}", record.manifest.last_log_index),
        };
        let body = postcard::to_allocvec(&data).map_err(|e| {
            storage_io(
                StoreError::Serialization(format!("snapshot encode: {e}")),
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
            )
        })?;
        Ok(Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(body)),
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
            calendar: TradingCalendar::daily_utc_247(),
            frozen: false,
            stops_level_ticks: 0,
            freeze_level_ticks: 0,
            asset_class: AssetClass::Fx,
            spread_markup_bps: 0,
            price_rounding: PriceRounding::HalfEven,
            execution_profile: ExecutionProfile::Market,
            spike_filter: SpikeFilterConfig::default(),
            version: 1,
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
    fn downcast_symbol_v5(spec: &SymbolSpec) -> SymbolSpecV5 {
        SymbolSpecV5 {
            symbol_id: spec.symbol_id,
            symbol: spec.symbol.clone(),
            display_name: spec.display_name.clone(),
            price_scale: spec.price_scale,
            tick_size: spec.tick_size,
            qty_scale: spec.qty_scale,
            min_qty: spec.min_qty,
            max_qty: spec.max_qty,
            qty_step: spec.qty_step,
            contract_size: spec.contract_size,
            profit_currency: spec.profit_currency.clone(),
            margin_currency: spec.margin_currency.clone(),
            calendar: spec.calendar.clone(),
            frozen: spec.frozen,
            stops_level_ticks: spec.stops_level_ticks,
            freeze_level_ticks: spec.freeze_level_ticks,
        }
    }

    fn downcast_symbols_v5(state: &State) -> BTreeMap<SymbolId, SymbolSpecV5> {
        state
            .symbols
            .iter()
            .map(|(id, spec)| (*id, downcast_symbol_v5(spec)))
            .collect()
    }

    fn downcast_state_v5(state: &State) -> StateV5 {
        StateV5 {
            schema_version: 5,
            shard_id: state.shard_id,
            last_seq: state.last_seq,
            next_account_id: state.next_account_id,
            next_order_id: state.next_order_id,
            next_deal_id: state.next_deal_id,
            next_ledger_id: state.next_ledger_id,
            next_challenge_id: state.next_challenge_id,
            accounts: state.accounts.clone(),
            symbols: downcast_symbols_v5(state),
            quotes: state.quotes.clone(),
            orders: state.orders.clone(),
            deals: state.deals.clone(),
            ledger: state.ledger.clone(),
            idempotency: state.idempotency.clone(),
            challenges: state.challenges.clone(),
            risk: state.risk.clone(),
            pending_by_symbol: state.pending_by_symbol.clone(),
            expiry_schedule: state.expiry_schedule.clone(),
            client_orders: state.client_orders.clone(),
            position_holders: state.position_holders.clone(),
        }
    }

    fn downcast_state(state: &State, trading_open: bool) -> StateV1 {
        let symbols = state
            .symbols
            .iter()
            .map(|(id, spec)| {
                (
                    *id,
                    SymbolSpecV1 {
                        symbol_id: spec.symbol_id,
                        symbol: spec.symbol.clone(),
                        display_name: spec.display_name.clone(),
                        price_scale: spec.price_scale,
                        tick_size: spec.tick_size,
                        qty_scale: spec.qty_scale,
                        min_qty: spec.min_qty,
                        max_qty: spec.max_qty,
                        qty_step: spec.qty_step,
                        contract_size: spec.contract_size,
                        profit_currency: spec.profit_currency.clone(),
                        margin_currency: spec.margin_currency.clone(),
                        trading_open,
                        frozen: spec.frozen,
                    },
                )
            })
            .collect();
        let orders = state
            .orders
            .iter()
            .map(|(id, order)| {
                (
                    *id,
                    OrderV1 {
                        id: order.id,
                        account_id: order.account_id,
                        symbol_id: order.symbol_id,
                        client_order_id: order.client_order_id.clone(),
                        side: order.side,
                        order_type: order.order_type,
                        qty: order.qty,
                        limit_price: order.limit_price,
                        stop_price: order.stop_price,
                        state: order.state,
                        fill_price: order.fill_price,
                        deal_id: order.deal_id,
                        reject_code: order.reject_code,
                        created_ts_micros: order.created_ts_micros,
                    },
                )
            })
            .collect();
        let deals = state
            .deals
            .iter()
            .map(|(id, deal)| {
                (
                    *id,
                    DealV1 {
                        id: deal.id,
                        order_id: deal.order_id,
                        account_id: deal.account_id,
                        symbol_id: deal.symbol_id,
                        side: deal.side,
                        qty: deal.qty,
                        price: deal.price,
                        commission: deal.commission,
                        realized_pnl: deal.realized_pnl,
                        ts_micros: deal.ts_micros,
                    },
                )
            })
            .collect();
        StateV1 {
            schema_version: 1,
            shard_id: state.shard_id,
            last_seq: state.last_seq,
            next_account_id: state.next_account_id,
            next_order_id: state.next_order_id,
            next_deal_id: state.next_deal_id,
            next_ledger_id: state.next_ledger_id,
            next_challenge_id: state.next_challenge_id,
            accounts: state.accounts.clone(),
            symbols,
            quotes: state.quotes.clone(),
            orders,
            deals,
            ledger: state.ledger.clone(),
            idempotency: BTreeMap::new(),
            challenges: state.challenges.clone(),
            risk: state.risk.clone(),
        }
    }

    fn legacy_state() -> State {
        let mut state = initial_state();
        let open = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            "open-legacy",
            None,
        );
        let opened = apply_command(&mut state, &open, Timestamp::from_micros(1_000), 1);
        let account_id = opened.response.account_id.unwrap();
        let deposit = envelope(
            Command::Deposit {
                amount: Money::parse("10000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "legacy".into(),
            },
            "deposit-legacy",
            Some(account_id),
        );
        apply_command(&mut state, &deposit, Timestamp::from_micros(2_000), 1);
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
        apply_command(&mut state, &quote, Timestamp::from_micros(3_000), 1);
        let order = envelope(
            Command::PlaceOrder {
                client_order_id: "legacy-order".into(),
                symbol_id: SymbolId::new(1001),
                side: Side::Buy,
                order_type: OrderType::Market,
                qty: Qty::parse("1.00", 2).unwrap(),
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
            },
            "order-legacy",
            Some(account_id),
        );
        let placed = apply_command(&mut state, &order, Timestamp::from_micros(4_000), 1);
        assert!(placed.response.is_ok());
        state
    }

    #[tokio::test]
    async fn v1_snapshot_upcasts_to_v2_and_tail_replay_matches() {
        let dir = tempfile::tempdir().unwrap();
        let current = legacy_state();
        let legacy = downcast_state(&current, true);
        let legacy_hash = legacy_state_hash(&legacy).unwrap();
        let last_log_id = Some(log_id_from_parts(4, 1));
        let body = postcard::to_allocvec(&CoreStateDataV1 {
            last_applied: last_log_id,
            last_membership: StoredMembership::default(),
            state: legacy,
        })
        .unwrap();
        let snapshot_store = SnapshotStore::new(dir.path());
        let manifest =
            SnapshotManifest::new(0, 1, current.last_seq.get(), 4, 1, legacy_hash, 0, "none");
        snapshot_store.write(manifest, &body).unwrap();
        let loaded = snapshot_store.load().unwrap().unwrap();
        assert_eq!(loaded.manifest.schema_version, 1);

        let mut sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let restored = sm.snapshot_view();
        assert_eq!(restored.schema_version, 7);
        assert_eq!(restored.accounts.len(), 1);
        let spec = &restored.symbols[&SymbolId::new(1001)];
        assert!(spec.calendar.is_open(Timestamp::from_micros(4_000)));
        assert_eq!(spec.stops_level_ticks, 0);
        assert_eq!(spec.freeze_level_ticks, 0);
        assert_eq!(restored.orders.len(), 1);
        let order = restored.orders.values().next().unwrap();
        assert_eq!(order.time_in_force, TimeInForce::Gtc);
        assert_eq!(order.expires_at_micros, None);
        assert!(!order.triggered);
        assert_eq!(order.sl, None);
        assert_eq!(order.tp, None);
        assert_eq!(order.parent_order_id, None);
        assert_eq!(restored.deals.len(), 1);
        let deal = restored.deals.values().next().unwrap();
        assert_eq!(deal.requested_price, None);
        assert_eq!(deal.slippage, None);
        assert!(restored.pending_by_symbol.is_empty());
        assert!(restored.expiry_schedule.is_empty());
        assert_eq!(sm.applied().unwrap().0.unwrap().index, 4);

        let quote = envelope(
            Command::RecordQuote {
                symbol_id: SymbolId::new(1001),
                bid: Price::parse("1.08500", 5).unwrap(),
                ask: Price::parse("1.08510", 5).unwrap(),
                quote_seq: 2,
                source_ts_micros: 5_000,
                accepted: true,
            },
            "",
            None,
        );
        let tail = normal(5, 1, 5_000, quote.clone());
        sm.apply(vec![tail]).await.unwrap();
        let mut expected = restored.as_ref().clone();
        apply_command(&mut expected, &quote, Timestamp::from_micros(5_000), 1);
        assert_eq!(
            state_hash(&sm.snapshot_view()).unwrap(),
            state_hash(&expected).unwrap()
        );
        assert_eq!(sm.applied().unwrap().0.unwrap().index, 5);
        // A new v2 snapshot after the tail carries schema version 2.
        use openraft::storage::RaftSnapshotBuilder;
        let snapshot = sm.build_snapshot().await.unwrap();
        assert_eq!(snapshot.meta.last_log_id.unwrap().index, 5);
        let loaded = snapshot_store.load().unwrap().unwrap();
        assert_eq!(loaded.manifest.schema_version, 7);
    }

    fn downcast_state_v2(state: &State) -> StateV2 {
        let orders = state
            .orders
            .iter()
            .map(|(id, order)| {
                (
                    *id,
                    OrderV2 {
                        id: order.id,
                        account_id: order.account_id,
                        symbol_id: order.symbol_id,
                        client_order_id: order.client_order_id.clone(),
                        side: order.side,
                        order_type: order.order_type,
                        qty: order.qty,
                        limit_price: order.limit_price,
                        stop_price: order.stop_price,
                        state: order.state,
                        fill_price: order.fill_price,
                        deal_id: order.deal_id,
                        reject_code: order.reject_code,
                        created_ts_micros: order.created_ts_micros,
                        time_in_force: order.time_in_force,
                        expires_at_micros: order.expires_at_micros,
                        triggered: order.triggered,
                        triggered_ts_micros: order.triggered_ts_micros,
                        updated_ts_micros: order.updated_ts_micros,
                    },
                )
            })
            .collect();
        StateV2 {
            schema_version: 2,
            shard_id: state.shard_id,
            last_seq: state.last_seq,
            next_account_id: state.next_account_id,
            next_order_id: state.next_order_id,
            next_deal_id: state.next_deal_id,
            next_ledger_id: state.next_ledger_id,
            next_challenge_id: state.next_challenge_id,
            accounts: state.accounts.clone(),
            symbols: downcast_symbols_v5(state),
            quotes: state.quotes.clone(),
            orders,
            deals: state.deals.clone(),
            ledger: state.ledger.clone(),
            idempotency: BTreeMap::new(),
            challenges: state.challenges.clone(),
            risk: state.risk.clone(),
            pending_by_symbol: state.pending_by_symbol.clone(),
            expiry_schedule: state.expiry_schedule.clone(),
        }
    }

    #[tokio::test]
    async fn v2_snapshot_upcasts_to_v3_and_preserves_pending_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut current = legacy_state();
        let account_id = AccountId::new(1);
        let pending = envelope(
            Command::PlaceOrderV2 {
                client_order_id: "legacy-v2-pending".into(),
                symbol_id: SymbolId::new(1001),
                side: Side::Buy,
                order_type: OrderType::Limit,
                qty: Qty::parse("1.00", 2).unwrap(),
                limit_price: Some(Price::parse("1.05000", 5).unwrap()),
                stop_price: None,
                sl: None,
                tp: None,
                time_in_force: TimeInForce::Gtc,
                expires_at_micros: None,
            },
            "pending-v2",
            Some(account_id),
        );
        let placed = apply_command(&mut current, &pending, Timestamp::from_micros(5_000), 1);
        assert!(placed.response.is_ok(), "{:?}", placed.response);
        let legacy = downcast_state_v2(&current);
        let bytes = postcard::to_allocvec(&legacy).unwrap();
        let legacy_hash = format!("blake3:{}", blake3::hash(&bytes).to_hex());
        let body = postcard::to_allocvec(&CoreStateDataV2 {
            last_applied: Some(log_id_from_parts(5, 1)),
            last_membership: StoredMembership::default(),
            state: legacy,
        })
        .unwrap();
        SnapshotStore::new(dir.path())
            .write(
                SnapshotManifest::new(0, 2, current.last_seq.get(), 5, 1, legacy_hash, 0, "none"),
                &body,
            )
            .unwrap();
        let sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let restored = sm.snapshot_view();
        assert_eq!(restored.schema_version, 7);
        assert_eq!(restored.orders.len(), 2);
        let pending_order = restored
            .orders
            .values()
            .find(|o| o.client_order_id == "legacy-v2-pending")
            .unwrap();
        assert_eq!(pending_order.state, OrderState::Pending);
        assert_eq!(pending_order.sl, None);
        assert_eq!(pending_order.tp, None);
        assert_eq!(pending_order.parent_order_id, None);
        assert!(pending_order.time_in_force == TimeInForce::Gtc);
        assert!(restored
            .pending_by_symbol
            .get(&SymbolId::new(1001))
            .unwrap()
            .contains(&pending_order.id));
        assert_eq!(sm.applied().unwrap().0.unwrap().index, 5);
    }

    #[tokio::test]
    async fn v1_closed_symbol_upcasts_to_closed_calendar() {
        let dir = tempfile::tempdir().unwrap();
        let current = legacy_state();
        let legacy = downcast_state(&current, false);
        let legacy_hash = legacy_state_hash(&legacy).unwrap();
        let body = postcard::to_allocvec(&CoreStateDataV1 {
            last_applied: Some(log_id_from_parts(4, 1)),
            last_membership: StoredMembership::default(),
            state: legacy,
        })
        .unwrap();
        SnapshotStore::new(dir.path())
            .write(
                SnapshotManifest::new(0, 1, current.last_seq.get(), 4, 1, legacy_hash, 0, "none"),
                &body,
            )
            .unwrap();
        let sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let restored = sm.snapshot_view();
        let spec = &restored.symbols[&SymbolId::new(1001)];
        assert!(!spec.calendar.is_open(Timestamp::from_micros(4_000)));
        assert_eq!(
            spec.calendar.next_close(Timestamp::from_micros(4_000)),
            None
        );
    }
    #[tokio::test]
    async fn log_payload_decodes_v1_and_v2_and_rejects_unknown_versions() {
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
        let v1 = LogCommand::new(123, 1, quote.clone());
        let encoded_v1 = v1.encode().unwrap();
        assert_eq!(
            LogPayload::decode(&encoded_v1).unwrap(),
            LogPayload::V1(Box::new(v1))
        );
        let batch = LogBatch::new(vec![
            LogBatchItem {
                ts_micros: 100,
                command: quote.clone(),
            },
            LogBatchItem {
                ts_micros: 200,
                command: quote,
            },
        ]);
        let encoded_v2 = batch.encode().unwrap();
        assert_eq!(
            LogPayload::decode(&encoded_v2).unwrap(),
            LogPayload::V2(batch)
        );
        let bad = LogBatch {
            v: 99,
            items: Vec::new(),
        }
        .encode()
        .unwrap();
        assert!(LogPayload::decode(&bad).is_err());
        assert!(LogPayload::decode(&[]).is_err());
    }

    #[tokio::test]
    async fn batch_apply_preserves_order_idempotency_and_matches_sequential_replay() {
        let dir = tempfile::tempdir().unwrap();
        let mut sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let membership =
            openraft::Membership::new(vec![std::collections::BTreeSet::from([1])], None);
        let account_id = AccountId::new(1);
        let open = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            "batch-open",
            None,
        );
        let deposit_payload = Command::Deposit {
            amount: Money::parse("100.00", 2).unwrap(),
            currency: "USD".into(),
            reference: "batch".into(),
        };
        let first = envelope(deposit_payload.clone(), "batch-dep", Some(account_id));
        let duplicate = envelope(deposit_payload, "batch-dep", Some(account_id));
        let second = envelope(
            Command::Deposit {
                amount: Money::parse("50.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "batch".into(),
            },
            "batch-dep-2",
            Some(account_id),
        );
        let batch = LogBatch::new(vec![
            LogBatchItem {
                ts_micros: 3_000,
                command: first.clone(),
            },
            LogBatchItem {
                ts_micros: 4_000,
                command: duplicate.clone(),
            },
            LogBatchItem {
                ts_micros: 5_000,
                command: second.clone(),
            },
        ]);
        let responses = sm
            .apply(vec![
                entry(0, 0, EntryPayload::Membership(membership)),
                normal(1, 1, 2_000, open.clone()),
                entry(2, 1, EntryPayload::Normal(batch.encode().unwrap())),
            ])
            .await
            .unwrap();
        let batch_responses: Vec<CommandResponse> = postcard::from_bytes(&responses[2]).unwrap();
        assert_eq!(batch_responses.len(), 3);
        assert!(batch_responses[0].is_ok());
        assert!(batch_responses[1].is_ok());
        assert!(batch_responses[1].idempotent_replay);
        assert_eq!(batch_responses[0].balance, batch_responses[1].balance);
        assert!(batch_responses[2].is_ok());

        let mut expected = initial_state();
        apply_command(&mut expected, &open, Timestamp::from_micros(2_000), 1);
        apply_command(&mut expected, &first, Timestamp::from_micros(3_000), 1);
        apply_command(&mut expected, &duplicate, Timestamp::from_micros(4_000), 1);
        apply_command(&mut expected, &second, Timestamp::from_micros(5_000), 1);
        assert_eq!(
            state_hash(&sm.snapshot_view()).unwrap(),
            state_hash(&expected).unwrap()
        );
        assert_eq!(
            sm.snapshot_view().accounts[&account_id].balance.to_string(),
            "150.00"
        );
    }

    fn downcast_state_v3(state: &State) -> StateV3 {
        StateV3 {
            schema_version: 3,
            shard_id: state.shard_id,
            last_seq: state.last_seq,
            next_account_id: state.next_account_id,
            next_order_id: state.next_order_id,
            next_deal_id: state.next_deal_id,
            next_ledger_id: state.next_ledger_id,
            next_challenge_id: state.next_challenge_id,
            accounts: state.accounts.clone(),
            symbols: downcast_symbols_v5(state),
            quotes: state.quotes.clone(),
            orders: state.orders.clone(),
            deals: state.deals.clone(),
            ledger: state.ledger.clone(),
            idempotency: BTreeMap::new(),
            challenges: state.challenges.clone(),
            risk: state.risk.clone(),
            pending_by_symbol: state.pending_by_symbol.clone(),
            expiry_schedule: state.expiry_schedule.clone(),
        }
    }

    #[tokio::test]
    async fn v3_snapshot_upcasts_to_v5_and_rebuilds_client_order_index() {
        let dir = tempfile::tempdir().unwrap();
        let current = legacy_state();
        let legacy = downcast_state_v3(&current);
        let legacy_hash = legacy_state_hash(&legacy).unwrap();
        let body = postcard::to_allocvec(&CoreStateDataV3 {
            last_applied: Some(log_id_from_parts(4, 1)),
            last_membership: StoredMembership::default(),
            state: legacy,
        })
        .unwrap();
        SnapshotStore::new(dir.path())
            .write(
                SnapshotManifest::new(0, 3, current.last_seq.get(), 4, 1, legacy_hash, 0, "none"),
                &body,
            )
            .unwrap();
        let sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let restored = sm.snapshot_view();
        assert_eq!(restored.schema_version, 7);
        let order = restored.orders.values().next().unwrap();
        assert_eq!(
            restored
                .client_orders
                .get(&order.account_id)
                .and_then(|orders| orders.get(&order.client_order_id)),
            Some(&order.id)
        );
        assert_eq!(sm.applied().unwrap().0.unwrap().index, 4);
    }
    #[tokio::test]
    async fn v4_snapshot_upcasts_to_v5_with_idempotency_fingerprint_and_position_index() {
        let dir = tempfile::tempdir().unwrap();
        let current = legacy_state();
        let deposit_command = Command::Deposit {
            amount: Money::parse("10000.00", 2).unwrap(),
            currency: "USD".into(),
            reference: "legacy".into(),
        };
        let mut idempotency = BTreeMap::new();
        idempotency.insert(
            "v4-key".to_string(),
            IdempotencyRecordV4 {
                tenant_id: relia_types::TenantId::new(1),
                account_id: Some(AccountId::new(1)),
                command: deposit_command.clone(),
                response: CommandResponse::accepted(),
            },
        );
        let legacy = StateV4 {
            schema_version: 4,
            shard_id: current.shard_id,
            last_seq: current.last_seq,
            next_account_id: current.next_account_id,
            next_order_id: current.next_order_id,
            next_deal_id: current.next_deal_id,
            next_ledger_id: current.next_ledger_id,
            next_challenge_id: current.next_challenge_id,
            accounts: current.accounts.clone(),
            symbols: downcast_symbols_v5(&current),
            quotes: current.quotes.clone(),
            orders: current.orders.clone(),
            deals: current.deals.clone(),
            ledger: current.ledger.clone(),
            idempotency,
            challenges: current.challenges.clone(),
            risk: current.risk.clone(),
            pending_by_symbol: current.pending_by_symbol.clone(),
            expiry_schedule: current.expiry_schedule.clone(),
            client_orders: current.client_orders.clone(),
        };
        let legacy_hash = legacy_state_hash(&legacy).unwrap();
        let body = postcard::to_allocvec(&CoreStateDataV4 {
            last_applied: Some(log_id_from_parts(5, 1)),
            last_membership: StoredMembership::default(),
            state: legacy,
        })
        .unwrap();
        SnapshotStore::new(dir.path())
            .write(
                SnapshotManifest::new(0, 4, current.last_seq.get(), 5, 1, legacy_hash, 0, "none"),
                &body,
            )
            .unwrap();
        let sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let restored = sm.snapshot_view();
        assert_eq!(restored.schema_version, 7);
        assert_eq!(
            restored.idempotency["v4-key"].command_fingerprint,
            deposit_command.fingerprint()
        );
        assert!(restored
            .position_holders
            .get(&SymbolId::new(1001))
            .unwrap()
            .contains(&AccountId::new(1)));
        assert_eq!(
            restored
                .client_orders
                .get(&AccountId::new(1))
                .and_then(|orders| orders.get("legacy-order")),
            Some(&OrderId::new(1))
        );
    }
    #[tokio::test]
    async fn v5_snapshot_upcasts_to_v6_with_phase_c_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let current = legacy_state();
        let legacy = downcast_state_v5(&current);
        let legacy_hash = legacy_state_hash(&legacy).unwrap();
        let body = postcard::to_allocvec(&CoreStateDataV5 {
            last_applied: Some(log_id_from_parts(6, 1)),
            last_membership: StoredMembership::default(),
            state: legacy,
        })
        .unwrap();
        SnapshotStore::new(dir.path())
            .write(
                SnapshotManifest::new(0, 5, current.last_seq.get(), 6, 1, legacy_hash, 0, "none"),
                &body,
            )
            .unwrap();
        let sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let restored = sm.snapshot_view();
        assert_eq!(restored.schema_version, 7);
        assert_eq!(restored.orders.len(), current.orders.len());
        assert_eq!(restored.accounts.len(), current.accounts.len());
        assert!(restored.conversion_rates.is_empty());
        assert!(restored.market_states.is_empty());
        assert!(restored.bars.is_empty());
        let spec = restored.symbols.get(&SymbolId::new(1001)).unwrap();
        assert_eq!(spec.version, 1);
        assert_eq!(spec.spike_filter.max_jump_ticks, 0);
        assert_eq!(spec.price_rounding, PriceRounding::HalfEven);
        assert_eq!(sm.applied().unwrap().0.unwrap().index, 6);
    }
}
