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
use tokio::sync::{watch, Mutex as AsyncMutex};

use crate::diagnostics::{Stage, Timer};
use crate::error::StoreError;
use crate::meta::StagedWrite;
#[cfg(test)]
use crate::raft::log_id_from_parts;
use crate::raft::{storage_io, wal_to_entry, ReliaRaftConfig, WalLogStore};
#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
use crate::segmented::{InstallIntent, SnapshotStamp};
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
    struct HashWriter(blake3::Hasher);
    impl std::io::Write for HashWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = HashWriter(blake3::Hasher::new());
    postcard::to_io(state, &mut writer)
        .map_err(|e| StoreError::Serialization(format!("state encode: {e}")))?;
    Ok(format!("blake3:{}", writer.0.finalize().to_hex()))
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
    observer: Option<Arc<dyn ApplyObserver>>,
}

pub(crate) type DurableSnapshot = Result<Option<LogId<u64>>, ()>;

#[derive(Clone)]
enum ReplayLog {
    Wal(WalLogStore),
    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    Segmented(crate::SegmentedLogStore),
}

struct Publication {
    generation: u64,
    current: Option<(SnapshotMeta<u64, BasicNode>, SnapshotManifest)>,
}

struct Snapshots {
    store: SnapshotStore,
    writers: Arc<AsyncMutex<()>>,
    readers: Arc<AsyncMutex<()>>,
    published: Mutex<Publication>,
    durable: watch::Sender<DurableSnapshot>,
    #[cfg(test)]
    before_publish: Mutex<Option<PublishHook>>,
}

#[cfg(test)]
type PublishHook = Box<dyn FnOnce() -> Result<(), StoreError> + Send>;

#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
struct SnapshotPanicGuard<'a>(&'a watch::Sender<DurableSnapshot>);

#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
impl Drop for SnapshotPanicGuard<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let _ = self.0.send_replace(Err(()));
        }
    }
}

/// openraft state machine over the deterministic [`State`].
#[derive(Clone)]
pub struct CoreStateMachine {
    inner: Arc<Mutex<CoreInner>>,
    snapshots: Arc<Snapshots>,
    shard_id: u32,
    replay: Option<(ReplayLog, Arc<State>)>,
    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    raft_lifetime: Option<watch::Sender<()>>,
}

impl fmt::Debug for CoreStateMachine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoreStateMachine")
            .field("shard_id", &self.shard_id)
            .finish()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, StoreError> {
    let _wait = Timer::scope(Stage::StateLockWait, None, 1);
    mutex
        .lock()
        .map_err(|_| StoreError::Io(std::io::Error::other("core state mutex poisoned")))
}

fn snapshot_io(error: StoreError, verb: ErrorVerb) -> StorageError<u64> {
    storage_io(error, ErrorSubject::Snapshot(None), verb)
}

fn snapshot_unavailable() -> StoreError {
    StoreError::Io(std::io::Error::other(
        "snapshot publication failed; reopen storage",
    ))
}

fn snapshot_meta(data: &CoreStateData) -> SnapshotMeta<u64, BasicNode> {
    let index = data.last_applied.map_or(0, |id| id.index);
    SnapshotMeta {
        last_log_id: data.last_applied,
        last_membership: data.last_membership.clone(),
        snapshot_id: format!("snap-{index}"),
    }
}

fn encode_snapshot(data: &CoreStateData) -> Result<Vec<u8>, StoreError> {
    postcard::to_allocvec(data)
        .map_err(|err| StoreError::Serialization(format!("snapshot encode: {err}")))
}

fn encode_snapshot_with_hash(data: &CoreStateData) -> Result<(Vec<u8>, String), StoreError> {
    let codec = |err: postcard::Error| StoreError::Serialization(format!("snapshot encode: {err}"));
    let mut body = Vec::new();
    postcard::to_io(&data.last_applied, &mut body).map_err(codec)?;
    postcard::to_io(&data.last_membership, &mut body).map_err(codec)?;
    let state_start = body.len();
    postcard::to_io(&data.state, &mut body).map_err(codec)?;
    let hash = format!("blake3:{}", blake3::hash(&body[state_start..]).to_hex());
    Ok((body, hash))
}

pub(crate) fn covers_snapshot(last: Option<LogId<u64>>, requested: LogId<u64>) -> bool {
    last.is_some_and(|id| id.index > requested.index || id == requested)
}

#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
fn validate_fixture_cut(data: &CoreStateData) -> Result<(), StoreError> {
    let membership = &data.last_membership;
    if data.state.schema_version != CORE_SCHEMA_VERSION
        || match *membership.log_id() {
            None => membership != &StoredMembership::default(),
            Some(m) => !data.last_applied.is_some_and(|a| {
                a == m
                    || (a.index > m.index
                        && (a.leader_id == m.leader_id || a.leader_id.term > m.leader_id.term))
            }),
        }
    {
        return Err(StoreError::CorruptSnapshot(
            "invalid fixture state schema or membership cutoff".into(),
        ));
    }
    Ok(())
}

#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
fn check_fixture_snapshot_size(manifest: &SnapshotManifest, body: &[u8]) -> Result<(), StoreError> {
    // stage fills the checksum after this check. Budget its largest postcard encoding.
    let mut manifest = manifest.clone();
    manifest.body_checksum = u32::MAX;
    let size = postcard::experimental::serialized_size(&(&manifest, body))
        .map_err(|e| StoreError::Serialization(e.to_string()))?;
    if size as u64 > crate::SegmentedLogStore::MAX_SNAPSHOT_FILE {
        return Err(StoreError::CorruptSnapshot(
            "fixture snapshot file exceeds 256 MiB".into(),
        ));
    }
    Ok(())
}

#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
fn check_install_history(live: &CoreStateData, incoming: &CoreStateData) -> Result<(), StoreError> {
    let new = incoming
        .last_applied
        .ok_or_else(|| StoreError::CorruptSnapshot("empty remote snapshot cutoff".into()))?;
    if let Some(prev) = live.last_applied {
        let compatible = if new == prev {
            live.state == incoming.state && live.last_membership == incoming.last_membership
        } else {
            new.index > prev.index
                && (new.leader_id == prev.leader_id || new.leader_id.term > prev.leader_id.term)
                && incoming.state.last_seq >= live.state.last_seq
                && (incoming.last_membership == live.last_membership
                    || incoming.last_membership.log_id().is_some_and(|m| {
                        m.index > prev.index
                            && (m.leader_id == prev.leader_id
                                || m.leader_id.term > prev.leader_id.term)
                    }))
        };
        if !compatible {
            return Err(StoreError::CorruptSnapshot(
                "remote snapshot conflicts with applied state or membership".into(),
            ));
        }
    }
    Ok(())
}

impl Snapshots {
    fn publication(&self) -> Result<MutexGuard<'_, Publication>, StoreError> {
        let publication = self.published.lock().map_err(|_| snapshot_unavailable())?;
        if self.durable.borrow().is_err() {
            return Err(snapshot_unavailable());
        }
        Ok(publication)
    }

    fn publish(
        &self,
        generation: u64,
        meta: SnapshotMeta<u64, BasicNode>,
        manifest: SnapshotManifest,
        staged: StagedWrite,
    ) -> Result<(), StoreError> {
        #[cfg(test)]
        {
            let hook = self.before_publish.lock().unwrap().take();
            if let Some(hook) = hook {
                hook()?;
            }
        }
        let mut published = self.publication()?;
        if published.generation != generation {
            return Err(StoreError::CorruptSnapshot(
                "snapshot writer lost its generation".into(),
            ));
        }
        if let Err(err) = staged.publish() {
            // Rename may already have succeeded. Never pair the new file with old metadata.
            let _ = self.durable.send_replace(Err(()));
            return Err(err);
        }
        let last = meta.last_log_id;
        published.generation += 1;
        published.current = Some((meta, manifest));
        let _ = self.durable.send_replace(Ok(last));
        Ok(())
    }

    fn read(&self) -> Result<Option<Snapshot<ReliaRaftConfig>>, StoreError> {
        let (file, meta, manifest) = {
            let published = self.publication()?;
            let Some((meta, manifest)) = &published.current else {
                return Ok(None);
            };
            let file = self
                .store
                .open_current()?
                .ok_or_else(snapshot_unavailable)?;
            (file, meta.clone(), manifest.clone())
        };
        // The open file still points to this generation after a later rename.
        let record = SnapshotStore::read_record(file)?;
        if record.manifest != manifest {
            return Err(StoreError::CorruptSnapshot(
                "snapshot manifest changed".into(),
            ));
        }
        let body = if manifest.schema_version == CORE_SCHEMA_VERSION {
            record.body
        } else {
            let (data, _) = decode_state_data_version(&record.body, manifest.schema_version)?;
            encode_snapshot(&data)?
        };
        Ok(Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(body)),
        }))
    }

    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    fn fixture_base(
        &self,
        shard: u32,
    ) -> Result<(u64, Option<(SnapshotStamp, CoreStateData)>), StoreError> {
        let publication = self.publication()?;
        let base = match (&publication.current, self.store.load()?) {
            (None, None) => None,
            (Some((meta, manifest)), Some(record)) if record.manifest == *manifest => {
                let (data, legacy_hash) =
                    decode_state_data_version(&record.body, manifest.schema_version)?;
                validate_fixture_cut(&data)?;
                let at = data.last_applied;
                let hash = match legacy_hash {
                    Some(hash) => hash,
                    None => state_hash(&data.state)?,
                };
                if meta.last_log_id != at
                    || meta.last_membership != data.last_membership
                    || data.state.shard_id.get() != shard
                    || manifest.shard_id != shard
                    || hash != manifest.state_hash
                    || manifest.last_applied_seq != data.state.last_seq.get()
                    || manifest.last_log_index != at.map_or(0, |id| id.index)
                    || manifest.last_log_term != at.map_or(0, |id| id.leader_id.term)
                    || !manifest.quote_seqs.iter().map(|(s, q)| (*s, *q)).eq(data
                        .state
                        .quotes
                        .iter()
                        .map(|(s, q)| (s.get(), q.quote_seq)))
                {
                    return Err(StoreError::CorruptSnapshot(
                        "fixture snapshot body conflicts with manifest or Raft metadata".into(),
                    ));
                }
                Some((SnapshotStamp::new(at, &record.body), data))
            }
            _ => {
                return Err(StoreError::CorruptSnapshot(
                    "fixture snapshot file changed".into(),
                ))
            }
        };
        if *self.durable.borrow() != Ok(base.as_ref().and_then(|(stamp, _)| stamp.cut)) {
            return Err(snapshot_unavailable());
        }
        Ok((publication.generation, base))
    }
}

#[cfg(test)]
fn snapshot_manifest(shard_id: u32, data: &CoreStateData) -> Result<SnapshotManifest, StoreError> {
    let hash = state_hash(&data.state)?;
    snapshot_manifest_with_hash(shard_id, data, hash)
}

fn snapshot_manifest_with_hash(
    shard_id: u32,
    data: &CoreStateData,
    state_hash: String,
) -> Result<SnapshotManifest, StoreError> {
    let last_index = data.last_applied.map(|l| l.index).unwrap_or(0);
    let last_term = data.last_applied.map(|l| l.leader_id.term).unwrap_or(0);
    let mut manifest = SnapshotManifest::new(
        shard_id,
        data.state.schema_version,
        data.state.last_seq.get(),
        last_index,
        last_term,
        state_hash,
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
type EncodedCut = (Vec<u8>, SnapshotMeta<u64, BasicNode>, SnapshotManifest);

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
        let (data, current) = match snapshots.load()? {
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
                let meta = snapshot_meta(&data);
                (data, Some((meta, record.manifest)))
            }
            None => (
                CoreStateData {
                    last_applied: None,
                    last_membership: StoredMembership::default(),
                    state: initial_state,
                },
                None,
            ),
        };
        let durable = watch::Sender::new(Ok(data.last_applied));
        Ok(Self {
            inner: Arc::new(Mutex::new(CoreInner { data, observer })),
            snapshots: Arc::new(Snapshots {
                store: snapshots,
                writers: Arc::new(AsyncMutex::new(())),
                readers: Arc::new(AsyncMutex::new(())),
                published: Mutex::new(Publication {
                    generation: 0,
                    current,
                }),
                durable,
                #[cfg(test)]
                before_publish: Mutex::new(None),
            }),
            shard_id,
            replay: None,
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            raft_lifetime: None,
        })
    }

    /// Build snapshots from the durable cut and committed WAL rather than cloning live state.
    pub fn with_snapshot_replay(mut self, log: WalLogStore, initial_state: State) -> Self {
        self.replay = Some((ReplayLog::Wal(log), Arc::new(initial_state)));
        self
    }

    /// Build fixture snapshots by replaying a pinned, synced journal prefix without observers.
    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    pub fn with_segmented_snapshot_replay(
        mut self,
        log: crate::SegmentedLogStore,
        initial_state: State,
    ) -> Result<Self, StoreError> {
        log.check_snapshot_fence(&self.durable_snapshot())?;
        {
            let inner = lock(&self.inner)?;
            let published = self.snapshots.publication()?;
            if initial_state.shard_id.get() != self.shard_id
                || (published.current.is_none()
                    && (inner.data.last_applied.is_some() || inner.data.state != initial_state))
            {
                return Err(StoreError::CorruptSnapshot(
                    "fixture replay genesis does not match initial state".into(),
                ));
            }
        }
        self.replay = Some((ReplayLog::Segmented(log), Arc::new(initial_state)));
        Ok(self)
    }

    /// Pass this clone to Raft. Receiver closure means its apply and snapshot-writer clones dropped.
    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    pub fn fixture_raft_handle(&self) -> (Self, watch::Receiver<()>) {
        let (sender, drained) = watch::channel(());
        let mut machine = self.clone();
        machine.raft_lifetime = Some(sender);
        (machine, drained)
    }

    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    pub(crate) fn fixture_snapshot(
        &self,
        root: &Path,
        shard: u32,
    ) -> Result<watch::Receiver<DurableSnapshot>, StoreError> {
        let store = &self.snapshots.store;
        let dir = store.path().parent().ok_or_else(snapshot_unavailable)?;
        if self.shard_id != shard || dir.canonicalize()? != root.canonicalize()? {
            return Err(StoreError::CorruptSnapshot(
                "snapshot fence belongs to a different fixture".into(),
            ));
        }
        // The caller has now locked the root. Do not bind stale state read before the lock.
        let inner = lock(&self.inner)?;
        let data = &inner.data;
        let (_, base) = self.snapshots.fixture_base(shard)?;
        let consistent = match base {
            None => data.last_applied.is_none(),
            Some((_, disk)) => {
                disk.last_applied == data.last_applied
                    && disk.last_membership == data.last_membership
                    && disk.state == data.state
            }
        };
        if !consistent || data.state.shard_id.get() != shard {
            return Err(StoreError::CorruptSnapshot(
                "fixture snapshot no longer matches its shard, state, or manifest".into(),
            ));
        }
        Ok(self.durable_snapshot())
    }

    pub(crate) fn durable_snapshot(&self) -> watch::Receiver<DurableSnapshot> {
        self.snapshots.durable.subscribe()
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
        Ok(self
            .snapshots
            .publication()?
            .current
            .as_ref()
            .map(|(_, manifest)| manifest.clone()))
    }

    async fn snapshot_write<T: Send + 'static>(
        &self,
        work: impl FnOnce(Self) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let slot = self.snapshots.writers.clone().lock_owned().await;
        let machine = self.clone();
        let result = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            // A cancelled async waiter cannot observe this blocking worker's JoinError.
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            let _unwind = SnapshotPanicGuard(&machine.snapshots.durable);
            let result = work(machine.clone());
            if result.is_err() {
                let _ = machine.snapshots.durable.send_replace(Err(()));
            }
            result
        })
        .await;
        match result {
            Ok(result) => result,
            Err(err) => {
                let _ = self.snapshots.durable.send_replace(Err(()));
                Err(StoreError::Io(std::io::Error::other(err)))
            }
        }
    }

    fn encode_cut(&self, data: &CoreStateData) -> Result<EncodedCut, StoreError> {
        let encode = Timer::start();
        let (body, hash) = encode_snapshot_with_hash(data)?;
        let meta = snapshot_meta(data);
        let manifest = snapshot_manifest_with_hash(self.shard_id, data, hash)?;
        encode.finish(Stage::SnapshotEncode, meta.last_log_id, 1);
        Ok((body, meta, manifest))
    }

    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    fn install_fixture_cut(
        &self,
        log: &crate::SegmentedLogStore,
        meta: &SnapshotMeta<u64, BasicNode>,
        bytes: Vec<u8>,
    ) -> Result<(), StoreError> {
        const MAX_BODY: usize = crate::SegmentedLogStore::MAX_SNAPSHOT_FILE as usize;
        if bytes.len() > MAX_BODY {
            return Err(StoreError::CorruptSnapshot(
                "fixture snapshot exceeds 256 MiB".into(),
            ));
        }
        let (data, native) = match decode_state_data(&bytes) {
            Ok(data) => (data, true),
            Err(_) => (decode_state_data_compat(&bytes)?, false),
        };
        validate_fixture_cut(&data)?;
        if data.last_applied != meta.last_log_id
            || data.last_membership != meta.last_membership
            || data.state.shard_id.get() != self.shard_id
        {
            return Err(StoreError::CorruptSnapshot(
                "remote snapshot metadata or shard mismatch".into(),
            ));
        }
        log.check_snapshot_fence(&self.durable_snapshot())?;
        let root = self
            .snapshots
            .store
            .path()
            .parent()
            .ok_or_else(snapshot_unavailable)?
            .to_owned();
        let encoded_size = postcard::experimental::serialized_size(&data)
            .map_err(|e| StoreError::Serialization(e.to_string()))?;
        if encoded_size > MAX_BODY {
            return Err(StoreError::CorruptSnapshot(
                "upcast fixture snapshot exceeds 256 MiB".into(),
            ));
        }
        let (body, meta, manifest) = self.encode_cut(&data)?;
        if native && bytes != body {
            return Err(StoreError::CorruptSnapshot(
                "noncanonical remote snapshot body".into(),
            ));
        }
        drop(bytes);
        let new = SnapshotStamp::new(meta.last_log_id, &body);
        let (generation, base) = self.snapshots.fixture_base(self.shard_id)?;
        check_install_history(&lock(&self.inner)?.data, &data)?;
        let old = base.map(|(stamp, _)| stamp);
        if old == Some(new) {
            return Ok(());
        }
        if old.is_some_and(|s| s.cut == new.cut) {
            return Err(StoreError::CorruptSnapshot(
                "different snapshot bytes at same cut".into(),
            ));
        }
        // Fail before staging when the final file (including its manifest and checksum)
        // could not be reopened within the fixture recovery budget.
        check_fixture_snapshot_size(&manifest, &body)?;
        let (manifest, staged) = self.snapshots.store.stage(manifest, &body)?;
        drop(body);
        let intent = InstallIntent { old, new };
        let machine = self.clone();
        // snapshot_write retains the publication slot until this blocking call returns, even on async cancellation.
        log.install_fixture_snapshot(intent, move || {
            if crate::segmented::disk_stamp(&root, old.and_then(|s| s.cut))? != old {
                return Err(StoreError::CorruptSnapshot(
                    "old snapshot changed after install prepare".into(),
                ));
            }
            let mut inner = lock(&machine.inner)?;
            check_install_history(&inner.data, &data)?;
            machine
                .snapshots
                .publish(generation, meta, manifest, staged)?;
            let previous = std::mem::replace(&mut inner.data, data);
            drop(inner);
            drop(previous);
            Ok(())
        })
    }

    fn reconstruct_cut(
        &self,
        log: &ReplayLog,
        initial: &State,
    ) -> Result<CoreStateData, StoreError> {
        let (at, membership, seq, quotes) = {
            let inner = lock(&self.inner)?;
            let hold = Timer::start();
            let cut = (
                inner.data.last_applied,
                inner.data.last_membership.clone(),
                inner.data.state.last_seq,
                inner
                    .data
                    .state
                    .quotes
                    .iter()
                    .map(|(id, quote)| (id.get(), quote.quote_seq))
                    .collect::<BTreeMap<_, _>>(),
            );
            let hold = hold.stop();
            drop(inner);
            hold.record(Stage::SnapshotLockHold, cut.0, 1);
            cut
        };
        let capture = Timer::start();
        let base = self
            .snapshots
            .publication()?
            .current
            .as_ref()
            .map(|(meta, _)| meta.last_log_id);
        let data = match self.snapshots.read()? {
            Some(snapshot) => decode_state_data(&snapshot.snapshot.into_inner())?,
            None => CoreStateData {
                last_applied: None,
                last_membership: StoredMembership::default(),
                state: initial.clone(),
            },
        };
        let mut replay = CoreInner {
            data,
            observer: None,
        };
        if let Some(last) = at.filter(|_| base != Some(at)) {
            let first = match base.flatten() {
                None => 0,
                Some(id) if id.index < last.index => id.index + 1,
                Some(_) => {
                    return Err(StoreError::CorruptSnapshot(
                        "snapshot base conflicts with applied cutoff".into(),
                    ))
                }
            };
            let mut apply = |entry| {
                Self::apply_entries(&mut replay, [entry], true)
                    .map(|_| ())
                    .map_err(|err| StoreError::CorruptLog(format!("snapshot replay: {err}")))
            };
            match log {
                ReplayLog::Wal(log) => {
                    for entry in log.pin_snapshot_tail(first, last)?.read()? {
                        apply(wal_to_entry(entry)?)?;
                    }
                }
                #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
                ReplayLog::Segmented(log) => {
                    for entry in log.snapshot_entries(base.flatten(), first, last)? {
                        apply(entry)?;
                    }
                }
            }
        }
        let data = replay.data;
        if data.last_applied != at
            || data.last_membership != membership
            || data.state.last_seq != seq
            || data.state.shard_id.get() != self.shard_id
            || !data
                .state
                .quotes
                .iter()
                .map(|(id, quote)| (id.get(), quote.quote_seq))
                .eq(quotes)
        {
            return Err(StoreError::CorruptSnapshot(
                "replayed snapshot does not match applied cutoff".into(),
            ));
        }
        capture.finish(Stage::SnapshotCapture, at, 1);
        Ok(data)
    }

    #[allow(clippy::result_large_err)] // Keep the Raft failure context without boxing on apply.
    fn apply_entries(
        inner: &mut CoreInner,
        entries: impl IntoIterator<Item = Entry<ReliaRaftConfig>>,
        replay: bool,
    ) -> Result<Vec<Vec<u8>>, StorageError<u64>> {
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
            let apply = Timer::start();
            let mut response_encoding = None;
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
                        let encoded = if replay {
                            Vec::new()
                        } else {
                            let encode = Timer::start();
                            let encoded =
                                postcard::to_allocvec(&outcome.response).map_err(|e| {
                                    storage_io(
                                        StoreError::Serialization(format!("response encode: {e}")),
                                        ErrorSubject::Apply(log_id),
                                        ErrorVerb::Write,
                                    )
                                })?;
                            response_encoding = Some((encode.stop(), 1));
                            encoded
                        };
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
                        let mut batch_responses =
                            Vec::with_capacity(if replay { 0 } else { batch.items.len() });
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
                            if !replay {
                                batch_responses.push(outcome.response);
                            }
                        }
                        if replay {
                            inner.data.last_applied = Some(log_id);
                            continue;
                        }
                        let encode = Timer::start();
                        let encoded = postcard::to_allocvec(&batch_responses).map_err(|e| {
                            storage_io(
                                StoreError::Serialization(format!("batch response encode: {e}")),
                                ErrorSubject::Apply(log_id),
                                ErrorVerb::Write,
                            )
                        })?;
                        response_encoding = Some((encode.stop(), batch.items.len()));
                        encoded
                    }
                },
            };
            inner.data.last_applied = Some(log_id);
            if !replay {
                responses.push(response);
            }
            if let Some((encode, items)) = response_encoding {
                apply.finish(Stage::SmApply, Some(log_id), items);
                encode.record(Stage::ResponseEncode, Some(log_id), items);
            }
        }
        Ok(responses)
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
        Self::apply_entries(&mut inner, entries, false)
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
        let meta = meta.clone();
        self.snapshot_write(move |machine| {
            let snapshots = &machine.snapshots;
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            if let Some((ReplayLog::Segmented(log), _)) = &machine.replay {
                return machine.install_fixture_cut(log, &meta, snapshot.into_inner());
            }
            let data = decode_state_data_compat(&snapshot.into_inner())?;
            if data.last_applied != meta.last_log_id
                || data.last_membership != meta.last_membership
                || data.state.shard_id.get() != machine.shard_id
            {
                return Err(StoreError::CorruptSnapshot(
                    "snapshot body does not match Raft metadata or shard".into(),
                ));
            }
            let generation = {
                let published = snapshots.publication()?;
                if published.current.as_ref().is_some_and(|(current, _)| {
                    current.last_log_id == meta.last_log_id
                        || meta
                            .last_log_id
                            .is_some_and(|id| covers_snapshot(current.last_log_id, id))
                }) {
                    return Ok(());
                }
                published.generation
            };
            let (body, meta, manifest) = machine.encode_cut(&data)?;
            let write = Timer::start();
            let (manifest, staged) = snapshots.store.stage(manifest, &body)?;
            write.finish(Stage::SnapshotWrite, meta.last_log_id, 1);
            // Install takes state then publication; no path holds publication and waits for state.
            let mut inner = lock(&machine.inner)?;
            let hold = Timer::start();
            if inner.data.last_applied.is_some_and(|live| {
                data.last_applied.is_none_or(|cut| {
                    live.index > cut.index || (live.index == cut.index && live != cut)
                })
            }) {
                return Err(StoreError::CorruptSnapshot(
                    "install would replace newer applied state".into(),
                ));
            }
            let publish = Timer::start();
            let last = meta.last_log_id;
            snapshots.publish(generation, meta, manifest, staged)?;
            let old = std::mem::replace(&mut inner.data, data);
            let hold = hold.stop();
            drop(inner);
            publish.finish(Stage::SnapshotPublish, last, 1);
            hold.record(Stage::SnapshotLockHold, last, 1);
            drop(old);
            Ok(())
        })
        .await
        .map_err(|err| snapshot_io(err, ErrorVerb::Write))
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<ReliaRaftConfig>>, StorageError<u64>> {
        let slot = self.snapshots.readers.clone().lock_owned().await;
        let snapshots = self.snapshots.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            snapshots.read()
        })
        .await
        .map_err(|err| snapshot_io(StoreError::Io(std::io::Error::other(err)), ErrorVerb::Read))?
        .map_err(|err| snapshot_io(err, ErrorVerb::Read))
    }
}

impl openraft::storage::RaftSnapshotBuilder<ReliaRaftConfig> for CoreStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<ReliaRaftConfig>, StorageError<u64>> {
        let requested = self
            .snapshots
            .publication()
            .map_err(|err| snapshot_io(err, ErrorVerb::Read))?
            .generation;
        self.snapshot_write(move |machine| {
            let snapshots = &machine.snapshots;
            let (generation, current) = {
                let published = snapshots.publication()?;
                (
                    published.generation,
                    published.current.as_ref().map(|(meta, _)| meta.last_log_id),
                )
            };
            // A queued build can reuse a publication that completed after it was requested.
            if generation != requested {
                return snapshots.read()?.ok_or_else(snapshot_unavailable);
            }
            let data = if let Some((log, initial)) = &machine.replay {
                if current == Some(machine.applied()?.0) {
                    return snapshots.read()?.ok_or_else(snapshot_unavailable);
                }
                machine.reconstruct_cut(log, initial)?
            } else {
                let inner = lock(&machine.inner)?;
                let hold = Timer::start();
                let at = inner.data.last_applied;
                if current == Some(at) {
                    drop(inner);
                    return snapshots.read()?.ok_or_else(snapshot_unavailable);
                }
                let capture = Timer::start();
                let data = inner.data.clone();
                let capture = capture.stop();
                let hold = hold.stop();
                drop(inner);
                capture.record(Stage::SnapshotCapture, at, 1);
                hold.record(Stage::SnapshotLockHold, at, 1);
                data
            };
            let (body, meta, manifest) = machine.encode_cut(&data)?;
            drop(data);
            #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
            if matches!(machine.replay, Some((ReplayLog::Segmented(_), _))) {
                check_fixture_snapshot_size(&manifest, &body)?;
            }
            let write = Timer::start();
            let (manifest, staged) = snapshots.store.stage(manifest, &body)?;
            write.finish(Stage::SnapshotWrite, meta.last_log_id, 1);
            let publish = Timer::start();
            snapshots.publish(generation, meta.clone(), manifest, staged)?;
            publish.finish(Stage::SnapshotPublish, meta.last_log_id, 1);
            Ok(Snapshot {
                meta,
                snapshot: Box::new(Cursor::new(body)),
            })
        })
        .await
        .map_err(|err| snapshot_io(err, ErrorVerb::Write))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::storage::RaftSnapshotBuilder;
    use relia_core::{Command, SymbolSpec, COMMAND_VERSION};
    use relia_types::{GroupId, Money, Price, Qty, ShardId, SymbolId, TenantId};
    use std::future::Future;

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

    fn pause_publication(
        sm: &CoreStateMachine,
        result: Result<(), StoreError>,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (arrived, wait) = tokio::sync::oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        *sm.snapshots.before_publish.lock().unwrap() = Some(Box::new(move || {
            arrived.send(()).unwrap();
            resume
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            result
        }));
        (wait, release)
    }

    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    #[tokio::test]
    async fn fixture_install_rejects_rewrites_of_applied_state_or_membership() {
        use crate::{SegmentedLogStore, SegmentedMode};
        let cut = log_id_from_parts(2, 4);
        let baseline = CoreStateData {
            last_applied: Some(cut),
            last_membership: StoredMembership::new(
                Some(cut),
                openraft::Membership::new(vec![[1, 2].into()], None),
            ),
            state: initial_state(),
        };
        let mut equal_cut = baseline.clone();
        equal_cut.state.next_order_id += 1;
        let mut old = baseline.clone();
        old.last_applied = Some(log_id_from_parts(1, 4));
        old.last_membership = StoredMembership::default();
        let mut rewritten_membership = baseline.clone();
        rewritten_membership.last_applied = Some(log_id_from_parts(3, 4));
        rewritten_membership.last_membership = StoredMembership::new(
            Some(cut),
            openraft::Membership::new(vec![[2, 3].into()], None),
        );
        for incoming in [equal_cut, old, rewritten_membership] {
            let dir = tempfile::tempdir().unwrap();
            let sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
            let log = SegmentedLogStore::open_fixture(dir.path(), 0, &sm, SegmentedMode::Piggyback)
                .unwrap();
            let mut sm = sm
                .with_segmented_snapshot_replay(log.clone(), initial_state())
                .unwrap();
            sm.install_snapshot(
                &snapshot_meta(&baseline),
                Box::new(Cursor::new(encode_snapshot(&baseline).unwrap())),
            )
            .await
            .unwrap();
            let store = SnapshotStore::new(dir.path());
            let before = store.load().unwrap();
            assert!(sm
                .install_snapshot(
                    &snapshot_meta(&incoming),
                    Box::new(Cursor::new(encode_snapshot(&incoming).unwrap()))
                )
                .await
                .is_err());
            assert_eq!(store.load().unwrap(), before);
            assert_eq!(
                sm.applied().unwrap(),
                (Some(cut), baseline.last_membership.clone())
            );
            assert_eq!(*sm.snapshot_view(), baseline.state);
            assert!(sm.snapshot_manifest().is_err());
            log.shutdown_unclean().await.unwrap();
            assert_eq!(
                SegmentedLogStore::inspect_fixture(dir.path(), 0, Some(cut))
                    .unwrap()
                    .committed,
                Some(cut)
            );
        }
    }

    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    #[tokio::test]
    async fn fixture_install_survives_waiter_cancellation_before_rename() {
        use crate::{SegmentedLogStore, SegmentedMode};
        use openraft::storage::RaftLogStorage;
        let dir = tempfile::tempdir().unwrap();
        let sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let mut log =
            SegmentedLogStore::open_fixture(dir.path(), 0, &sm, SegmentedMode::Strict).unwrap();
        let mut sm = sm
            .with_segmented_snapshot_replay(log.clone(), initial_state())
            .unwrap();
        let cut = log_id_from_parts(9, 4);
        let data = CoreStateData {
            last_applied: Some(cut),
            last_membership: StoredMembership::default(),
            state: initial_state(),
        };
        let (wait, release) = pause_publication(&sm, Ok(()));
        let (mut installer, mut drained) = sm.fixture_raft_handle();
        let task = tokio::spawn(async move {
            installer
                .install_snapshot(
                    &snapshot_meta(&data),
                    Box::new(Cursor::new(encode_snapshot(&data).unwrap())),
                )
                .await
        });
        wait.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(!dir.path().join("snapshot.bin").exists());
        assert!(log.get_log_state().await.is_err());
        assert!(!drained.has_changed().unwrap());
        release.send(()).unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(10), drained.changed())
                .await
                .unwrap()
                .is_err()
        );
        let snap = sm.build_snapshot().await.unwrap();
        assert_eq!(snap.meta.last_log_id, Some(cut));
        log.purge(cut).await.unwrap();
        log.shutdown(Some(cut)).await.unwrap();
        assert!(
            SegmentedLogStore::inspect_fixture(dir.path(), 0, Some(cut))
                .unwrap()
                .clean
        );
    }

    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    #[tokio::test]
    async fn fixture_drain_includes_cancelled_builds_blocking_worker() {
        let dir = tempfile::tempdir().unwrap();
        let sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let (mut raft, mut drained) = sm.fixture_raft_handle();
        let mut builder = raft.get_snapshot_builder().await;
        drop(raft);
        let (arrived, wait) = tokio::sync::oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        *sm.snapshots.before_publish.lock().unwrap() = Some(Box::new(move || {
            arrived.send(()).unwrap();
            resume
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            panic!("injected detached snapshot panic");
        }));
        let task = tokio::spawn(async move { builder.build_snapshot().await });
        wait.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(!drained.has_changed().unwrap()); // Still open, despite cancelled async waiter.
        release.send(()).unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), drained.changed())
                .await
                .unwrap()
                .is_err()
        );
        assert!(sm.snapshot_manifest().is_err());
        assert!(!dir.path().join("snapshot.bin").exists());
    }

    #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
    #[tokio::test]
    async fn fixture_open_rejects_snapshot_changed_before_lock_or_mismatching_body() {
        use crate::{SegmentedLogStore, SegmentedMode};
        let dir = tempfile::tempdir().unwrap();
        let mut sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let log =
            SegmentedLogStore::open_fixture(dir.path(), 0, &sm, SegmentedMode::Strict).unwrap();
        log.shutdown_unclean().await.unwrap();
        let stale = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        sm.apply([entry(0, 0, EntryPayload::Blank)]).await.unwrap();
        sm.build_snapshot().await.unwrap();
        assert!(matches!(
            SegmentedLogStore::open_fixture(dir.path(), 0, &stale, SegmentedMode::Strict),
            Err(StoreError::CorruptSnapshot(_))
        ));

        let store = SnapshotStore::new(dir.path());
        let mut record = store.load().unwrap().unwrap();
        record.manifest.last_log_index += 1;
        store.write(record.manifest, &record.body).unwrap();
        let loaded = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        assert!(matches!(
            SegmentedLogStore::open_fixture(dir.path(), 0, &loaded, SegmentedMode::Strict),
            Err(StoreError::CorruptSnapshot(_))
        ));
    }

    #[tokio::test]
    async fn build_cuts_state_once_and_coalesces_a_queued_build() {
        let dir = tempfile::tempdir().unwrap();
        let mut sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        sm.apply([entry(0, 0, EntryPayload::Blank)]).await.unwrap();
        let old = sm.build_snapshot().await.unwrap();
        let membership = openraft::Membership::new(vec![[1, 2, 3].into()], None);
        sm.apply([entry(1, 1, EntryPayload::Membership(membership))])
            .await
            .unwrap();
        let (wait, release) = pause_publication(&sm, Ok(()));
        let mut builder = sm.clone();
        let build = tokio::spawn(async move { builder.build_snapshot().await.unwrap() });
        wait.await.unwrap();
        sm.apply([entry(2, 2, EntryPayload::Blank)]).await.unwrap();
        assert_eq!(sm.applied().unwrap().0, Some(log_id_from_parts(2, 2)));
        let reading = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(reading.meta, old.meta);
        assert_eq!(reading.snapshot.into_inner(), old.snapshot.into_inner());

        let mut other = sm.clone();
        let mut queued = std::pin::pin!(other.build_snapshot());
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(
                queued.as_mut().poll(cx).is_pending()
            ))
            .await
        );
        release.send(()).unwrap();
        let first = build.await.unwrap();
        let second = queued.await.unwrap();
        assert_eq!(first.meta, second.meta);
        assert_eq!(first.meta.last_log_id, Some(log_id_from_parts(1, 1)));
        assert_eq!(
            first.meta.last_membership.voter_ids().collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(first.snapshot.into_inner(), second.snapshot.into_inner());
        assert_eq!(sm.snapshot_manifest().unwrap().unwrap().last_log_index, 1);
    }

    #[tokio::test]
    async fn purge_waits_for_install_and_fails_without_persisting_if_install_fails() {
        use crate::{MetaStore, WalLogStore};
        use openraft::storage::RaftLogStorage;

        for fail in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let mut sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
            let mut log = WalLogStore::open_for_core(dir.path(), 0, &sm).unwrap();
            sm.apply([entry(0, 0, EntryPayload::Blank)]).await.unwrap();
            let old = sm.build_snapshot().await.unwrap();
            let id = LogId::new(openraft::CommittedLeaderId::new(2, 3), 10);
            let data = CoreStateData {
                last_applied: Some(id),
                last_membership: StoredMembership::new(
                    Some(id),
                    openraft::Membership::new(vec![[1, 2, 3].into()], None),
                ),
                state: initial_state(),
            };
            let result = if fail {
                Err(std::io::Error::from(std::io::ErrorKind::StorageFull).into())
            } else {
                Ok(())
            };
            let (wait, release) = pause_publication(&sm, result);
            let meta = snapshot_meta(&data);
            let body = Box::new(Cursor::new(encode_snapshot(&data).unwrap()));
            let mut installer = sm.clone();
            let install =
                tokio::spawn(async move { installer.install_snapshot(&meta, body).await });
            wait.await.unwrap();
            let mut purge = std::pin::pin!(log.purge(id));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(
                    purge.as_mut().poll(cx).is_pending()
                ))
                .await
            );
            let metadata = MetaStore::new(dir.path().join("wal.meta"));
            assert_eq!(metadata.load().unwrap().last_purged(), None);
            let file = SnapshotStore::new(dir.path());
            assert_eq!(
                file.load().unwrap().unwrap().body,
                old.snapshot.into_inner()
            );
            release.send(()).unwrap();
            assert_eq!(install.await.unwrap().is_err(), fail);
            assert_eq!(purge.await.is_err(), fail);

            let reopened = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
            let expected = if fail {
                Some(log_id_from_parts(0, 0))
            } else {
                Some(id)
            };
            assert_eq!(reopened.applied().unwrap().0, expected);
            assert_eq!(
                metadata.load().unwrap().last_purged(),
                (!fail).then_some((10, 2))
            );
            if !fail {
                assert_eq!(reopened.applied().unwrap().1, data.last_membership);
                let mut builder = sm.clone();
                assert_eq!(
                    builder.build_snapshot().await.unwrap().meta.last_log_id,
                    Some(id)
                );
            }
        }
    }

    #[tokio::test]
    async fn replay_snapshot_and_restart_exclude_physically_present_uncommitted_command() {
        use openraft::storage::{RaftLogStorage, RaftLogStorageExt, StorageHelper};

        let dir = tempfile::tempdir().unwrap();
        let mut sm = CoreStateMachine::open(dir.path(), 0, initial_state(), None).unwrap();
        let mut log = WalLogStore::open_for_core(dir.path(), 0, &sm).unwrap();
        sm = sm.with_snapshot_replay(log.clone(), initial_state());
        let membership = openraft::Membership::new(vec![[1, 2, 3].into()], None);
        let base = entry(0, 0, EntryPayload::Membership(membership));
        let command = |key| {
            envelope(
                Command::OpenAccount {
                    currency: "USD".into(),
                    leverage: 100,
                    group_id: GroupId::new(1),
                },
                key,
                None,
            )
        };
        let v1 = normal(1, 1, 10, command("single"));
        let mut v2 = entry(
            2,
            2,
            EntryPayload::Normal(
                LogBatch::new(vec![LogBatchItem {
                    ts_micros: 11,
                    command: command("batch"),
                }])
                .encode()
                .unwrap(),
            ),
        );
        v2.log_id = LogId::new(openraft::CommittedLeaderId::new(2, 3), 2);
        let blank = entry(3, 3, EntryPayload::Blank);
        let uncommitted = normal(4, 3, 12, command("never-applied"));
        let commit = blank.log_id;
        log.blocking_append([
            base.clone(),
            v1.clone(),
            v2.clone(),
            blank.clone(),
            uncommitted,
        ])
        .await
        .unwrap();
        log.save_committed(Some(commit)).await.unwrap();
        sm.apply([base.clone()]).await.unwrap();
        let older = sm.build_snapshot().await.unwrap();
        log.purge(base.log_id).await.unwrap();
        let replay = log.pin_snapshot_tail(1, v2.log_id).unwrap();
        sm.apply([v1, v2, blank]).await.unwrap();
        let newer = sm.build_snapshot().await.unwrap();
        let (last, membership) = sm.applied().unwrap();
        let hash = sm.with_state(state_hash).unwrap().unwrap();
        assert_eq!(newer.meta.last_log_id, Some(commit));
        assert_eq!(newer.meta.last_membership, membership);
        assert_eq!(
            decode_state_data(newer.snapshot.get_ref())
                .unwrap()
                .state
                .accounts
                .len(),
            2
        );

        for snapshot in [&older, &newer] {
            let restart = tempfile::tempdir().unwrap();
            for name in ["wal.log", "wal.meta"] {
                std::fs::copy(dir.path().join(name), restart.path().join(name)).unwrap();
            }
            let body = snapshot.snapshot.get_ref();
            let data = decode_state_data(body).unwrap();
            SnapshotStore::new(restart.path())
                .write(snapshot_manifest(0, &data).unwrap(), body)
                .unwrap();
            let mut recovered =
                CoreStateMachine::open(restart.path(), 0, initial_state(), None).unwrap();
            let mut log = WalLogStore::open_for_core(restart.path(), 0, &recovered).unwrap();
            StorageHelper::new(&mut log, &mut recovered)
                .get_initial_state()
                .await
                .unwrap();
            assert_eq!(recovered.applied().unwrap(), (last, membership.clone()));
            assert_eq!(recovered.with_state(state_hash).unwrap().unwrap(), hash);
            assert_eq!(log.read_range(4, 5).unwrap().len(), 1);
        }
        log.purge(commit).await.unwrap();
        assert_eq!(
            replay.read().unwrap().len(),
            2,
            "purge must not invalidate the pinned inode"
        );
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
