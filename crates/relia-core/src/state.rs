//! Deterministic state types for the engine core.

use std::collections::{BTreeMap, BTreeSet};

use relia_types::{
    AccountId, ChallengeId, DealId, ErrorCode, GroupId, Money, OrderId, Price, Qty, Seq, ShardId,
    SymbolId, TenantId, TicketId, Timestamp, TxnId,
};
use serde::{Deserialize, Serialize};

use crate::calendar::TradingCalendar;
use crate::command::CommandResponse;

/// Schema version of the serialized state.
pub const CORE_SCHEMA_VERSION: u32 = 7;
/// Account currency scale in the MVP (USD cents).
pub const MONEY_SCALE: u8 = 2;
/// Quotes older than this are stale and block new orders.
pub const STALE_AFTER_MICROS: u64 = 3_000_000;
/// Conversion rates older than this use the last good rate (stale warning path).
pub const FX_STALE_AFTER_MICROS: u64 = 30_000_000;
/// Closed OHLCV bar interval in microseconds.
pub const BAR_INTERVAL_MICROS: u64 = 60_000_000;
/// Margin call at 100% margin level.
pub const DEFAULT_MARGIN_CALL_BPS: i64 = 10_000;
/// Stop-out at 50% margin level.
pub const DEFAULT_STOP_OUT_BPS: i64 = 5_000;

/// Order side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    /// Sign of a position opened on this side: +1 buy, -1 sell.
    pub const fn sign(self) -> i64 {
        match self {
            Self::Buy => 1,
            Self::Sell => -1,
        }
    }

    /// Opposite side.
    pub const fn opposite(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }
}

/// Order type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Market,
    Limit,
    Stop,
    StopLimit,
}

/// Contract asset class from the symbol registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AssetClass {
    #[default]
    Fx,
    Index,
    Commodity,
    Crypto,
    Future,
}

/// Rounding mode for explicit price/markup boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PriceRounding {
    #[default]
    HalfEven,
    HalfUp,
    Down,
}

/// Execution profile in the symbol contract specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionProfile {
    Instant,
    Request,
    #[default]
    Market,
    Exchange,
}

/// Per-symbol spike-filter configuration. `max_jump_ticks == 0` disables filtering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpikeFilterConfig {
    pub max_jump_ticks: u32,
    pub jump_window_micros: u64,
    pub min_confirm: u32,
    pub freeze_after: u32,
}

impl Default for SpikeFilterConfig {
    fn default() -> Self {
        Self {
            max_jump_ticks: 0,
            jump_window_micros: 1_000_000,
            min_confirm: 2,
            freeze_after: 5,
        }
    }
}

impl SpikeFilterConfig {
    /// Reference configuration matching `docs/25-configuration.md` defaults.
    pub fn standard() -> Self {
        Self {
            max_jump_ticks: 50,
            jump_window_micros: 1_000_000,
            min_confirm: 2,
            freeze_after: 5,
        }
    }
}

/// Override layer for broker/group/account calendar, expiry, markup, and rounding.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverrideConfig {
    pub spread_markup_bps: Option<u32>,
    pub price_rounding: Option<PriceRounding>,
    pub calendar: Option<TradingCalendar>,
    pub gtc_max_age_days: Option<u32>,
}

/// Sequenced conversion rate: 1 unit of base currency equals `rate` units of quote currency.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversionRate {
    pub base_currency: String,
    pub quote_currency: String,
    pub rate: Price,
    pub rate_seq: u64,
    pub source_ts_micros: Timestamp,
    pub last_update_micros: Timestamp,
}

/// Auditable FX conversion leg attached to a balanced account-currency ledger transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversionLeg {
    pub txn_id: TxnId,
    pub account_id: AccountId,
    pub from_currency: String,
    pub to_currency: String,
    pub from_amount: Money,
    pub to_amount: Money,
    pub rate: Price,
}

/// Position accounting mode for an account or group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PositionMode {
    /// Netting: one net position per (account, symbol).
    #[default]
    Netting,
    /// Hedging: independent tickets per (account, symbol).
    Hedging,
}

/// Scope for position-mode configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionModeScope {
    Account(AccountId),
    Group(GroupId),
}

/// Audited trading breaker state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BreakerState {
    pub reason: String,
    pub set_at_micros: Timestamp,
}

/// Independent hedging ticket with its own entry, valuation, and protection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HedgeTicket {
    pub id: TicketId,
    pub account_id: AccountId,
    pub symbol_id: SymbolId,
    pub position: Position,
    pub opened_ts_micros: Timestamp,
    pub sl: Option<Price>,
    pub tp: Option<Price>,
}

/// One-minute OHLCV bar built deterministically from accepted quotes. Volume is tick count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bar {
    pub symbol_id: SymbolId,
    pub start_micros: Timestamp,
    pub open: Price,
    pub high: Price,
    pub low: Price,
    pub close: Price,
    pub volume: u64,
}

/// Deterministic per-symbol market-data filter and current bar state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SymbolMarketState {
    pub held_quote: Option<QuoteState>,
    pub held_confirmations: u32,
    pub consecutive_rejects: u32,
    pub quarantined: bool,
    pub rejected_ticks: u64,
    pub current_bar: Option<Bar>,
}

/// Time in force for pending and immediate orders.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    /// Rest until filled or cancelled; optional per-symbol maximum age.
    #[default]
    Gtc,
    /// Expire at the next session close.
    Day,
    /// Expire at an explicit timestamp.
    Gtd,
}

/// Order lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderState {
    Accepted,
    PartiallyFilled,
    Filled,
    Rejected,
    Cancelled,
    Expired,
    Pending,
    /// Resting protective SL/TP order created after an entry fill.
    Active,
}

/// Account lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
    Active,
    MarginCall,
    StopOut,
    Suspended,
    Closed,
}

/// Logical ledger sub-accounts from `docs/06`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LedgerAccount {
    ClientCash,
    ClientCredit,
    PositionPnl,
    Commission,
    Swap,
    Adjustment,
    NbpWriteoff,
    IbRebate,
    External,
}

/// Signed posting amount: positive is debit, negative is credit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Posting {
    pub account: LedgerAccount,
    pub amount: Money,
}

/// One balanced ledger transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerTransaction {
    pub txn_id: TxnId,
    pub account_id: AccountId,
    pub ts_micros: Timestamp,
    pub postings: Vec<Posting>,
}

/// Contract specification of a tradable symbol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SymbolSpec {
    pub symbol_id: SymbolId,
    pub symbol: String,
    pub display_name: String,
    pub price_scale: u8,
    pub tick_size: Price,
    pub qty_scale: u8,
    pub min_qty: Qty,
    pub max_qty: Qty,
    pub qty_step: Qty,
    pub contract_size: i64,
    pub profit_currency: String,
    pub margin_currency: String,
    pub calendar: TradingCalendar,
    pub frozen: bool,
    pub stops_level_ticks: u32,
    pub freeze_level_ticks: u32,
    pub asset_class: AssetClass,
    pub spread_markup_bps: u32,
    pub price_rounding: PriceRounding,
    pub execution_profile: ExecutionProfile,
    pub spike_filter: SpikeFilterConfig,
    pub version: u32,
}

/// Last accepted quote for a symbol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuoteState {
    pub symbol_id: SymbolId,
    pub bid: Price,
    pub ask: Price,
    pub quote_seq: u64,
    pub source_ts_micros: Timestamp,
    pub last_update_micros: Timestamp,
}

/// Open netting position for `(account, symbol)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    pub account_id: AccountId,
    pub symbol_id: SymbolId,
    /// Signed quantity: positive long, negative short.
    pub qty: Qty,
    pub entry_price: Price,
    pub last_price: Price,
    pub unrealized_pnl: Money,
    pub required_margin: Money,
}

/// Stored order record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Order {
    pub id: OrderId,
    pub account_id: AccountId,
    pub symbol_id: SymbolId,
    pub client_order_id: String,
    pub side: Side,
    pub order_type: OrderType,
    pub qty: Qty,
    pub limit_price: Option<Price>,
    pub stop_price: Option<Price>,
    pub state: OrderState,
    pub fill_price: Option<Price>,
    pub deal_id: Option<DealId>,
    pub reject_code: Option<ErrorCode>,
    pub created_ts_micros: Timestamp,
    pub time_in_force: TimeInForce,
    pub expires_at_micros: Option<Timestamp>,
    pub triggered: bool,
    pub triggered_ts_micros: Option<Timestamp>,
    pub updated_ts_micros: Option<Timestamp>,
    /// Attached stop-loss price on the entry order (never set on protective orders).
    pub sl: Option<Price>,
    /// Attached take-profit price on the entry order (never set on protective orders).
    pub tp: Option<Price>,
    /// Entry order that generated this protective SL/TP order; also identifies its OCO pair.
    pub parent_order_id: Option<OrderId>,
}

/// Executed deal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Deal {
    pub id: DealId,
    pub order_id: Option<OrderId>,
    pub account_id: AccountId,
    pub symbol_id: SymbolId,
    pub side: Side,
    pub qty: Qty,
    pub price: Price,
    pub commission: Money,
    pub realized_pnl: Money,
    pub ts_micros: Timestamp,
    pub requested_price: Option<Price>,
    pub slippage: Option<Price>,
}

/// Engine account with cached aggregates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    pub id: AccountId,
    pub tenant_id: TenantId,
    pub group_id: GroupId,
    pub currency: String,
    pub leverage: u32,
    pub status: AccountStatus,
    pub balance: Money,
    pub credit: Money,
    pub floating_pnl: Money,
    pub used_margin: Money,
    pub equity: Money,
    pub free_margin: Money,
    /// `None` when used margin is zero (infinite margin level).
    pub margin_level_bps: Option<i64>,
    pub positions: BTreeMap<SymbolId, Position>,
}

/// Risk configuration for the shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskConfig {
    pub margin_call_bps: i64,
    pub stop_out_bps: i64,
    pub stop_out_target_bps: i64,
    pub nbp_enabled: bool,
    pub max_leverage: u32,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            margin_call_bps: DEFAULT_MARGIN_CALL_BPS,
            stop_out_bps: DEFAULT_STOP_OUT_BPS,
            stop_out_target_bps: 10_000,
            nbp_enabled: true,
            max_leverage: 1000,
        }
    }
}

/// Challenge phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChallengePhase {
    Phase1,
    Phase2,
    Funded,
}

/// Prop-firm rule identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuleCode {
    ProfitTarget,
    MaxDailyLoss,
    MaxTotalDrawdown,
    MinTradingDays,
    Consistency,
}

/// Challenge rule snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChallengeRules {
    pub profit_target: Money,
    pub max_daily_loss: Money,
    pub max_total_drawdown: Money,
    pub min_trading_days: u32,
    pub max_consistency_bps: Option<i64>,
}

/// Prop-firm challenge state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Challenge {
    pub id: ChallengeId,
    pub account_id: AccountId,
    pub phase: ChallengePhase,
    pub rules: ChallengeRules,
    pub started_ts_micros: Timestamp,
    pub start_balance: Money,
    pub peak_equity: Money,
    pub day_start_equity: Money,
    pub current_day: u64,
    pub trading_days: u32,
    pub best_day_profit: Money,
    pub violated: Vec<RuleCode>,
    pub passed: bool,
    pub failed: bool,
    pub reason: Option<String>,
}

/// Idempotency record: same key and payload returns the original response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyRecord {
    pub tenant_id: TenantId,
    pub account_id: Option<AccountId>,
    pub command_fingerprint: [u8; 32],
    pub response: CommandResponse,
}

/// Full deterministic engine state for one shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub schema_version: u32,
    pub shard_id: ShardId,
    pub last_seq: Seq,
    pub next_account_id: u64,
    pub next_order_id: u64,
    pub next_deal_id: u64,
    pub next_ledger_id: u64,
    pub next_challenge_id: u64,
    pub accounts: BTreeMap<AccountId, Account>,
    pub symbols: BTreeMap<SymbolId, SymbolSpec>,
    pub quotes: BTreeMap<SymbolId, QuoteState>,
    pub orders: BTreeMap<OrderId, Order>,
    pub deals: BTreeMap<DealId, Deal>,
    pub ledger: Vec<LedgerTransaction>,
    pub idempotency: BTreeMap<String, IdempotencyRecord>,
    pub challenges: BTreeMap<ChallengeId, Challenge>,
    pub risk: RiskConfig,
    pub pending_by_symbol: BTreeMap<SymbolId, BTreeSet<OrderId>>,
    pub expiry_schedule: BTreeMap<Timestamp, BTreeSet<OrderId>>,
    /// Duplicate-client-order-id index keyed by account.
    pub client_orders: BTreeMap<AccountId, BTreeMap<String, OrderId>>,
    /// Accounts with an open position per symbol.
    pub position_holders: BTreeMap<SymbolId, BTreeSet<AccountId>>,
    /// Conversion rates keyed by `\"BASE/QUOTE\"`.
    pub conversion_rates: BTreeMap<String, ConversionRate>,
    /// Group-level override layers.
    pub groups: BTreeMap<GroupId, OverrideConfig>,
    /// Broker-level override layer.
    pub broker_overrides: OverrideConfig,
    /// Account-level override layers.
    pub account_overrides: BTreeMap<AccountId, OverrideConfig>,
    /// Spike filter and bar aggregation state per symbol.
    pub market_states: BTreeMap<SymbolId, SymbolMarketState>,
    /// Closed one-minute OHLCV bars per symbol keyed by bucket start.
    pub bars: BTreeMap<SymbolId, BTreeMap<Timestamp, Bar>>,
    /// Auditable FX conversion legs keyed by transaction id.
    pub fx_conversions: BTreeMap<[u8; 16], ConversionLeg>,
    /// Global trading breaker.
    pub trading_halted: Option<BreakerState>,
    /// Per-symbol trading breakers (manual or exposure-limit).
    pub symbol_breakers: BTreeMap<SymbolId, BreakerState>,
    /// Per-symbol absolute net exposure limits in quantity minor units.
    pub exposure_limits: BTreeMap<SymbolId, i64>,
    /// Account-level position accounting mode overrides.
    pub position_modes: BTreeMap<AccountId, PositionMode>,
    /// Group-level position accounting mode defaults.
    pub group_position_modes: BTreeMap<GroupId, PositionMode>,
    /// Independent hedging tickets.
    pub hedge_tickets: BTreeMap<TicketId, HedgeTicket>,
    /// Account to ticket id index.
    pub hedge_by_account: BTreeMap<AccountId, BTreeSet<TicketId>>,
    /// Next hedging ticket id counter.
    pub next_ticket_id: u64,
}

impl State {
    /// Empty state for one shard.
    pub fn new(shard_id: ShardId) -> Self {
        Self {
            schema_version: CORE_SCHEMA_VERSION,
            shard_id,
            last_seq: Seq::ZERO,
            next_account_id: 1,
            next_order_id: 1,
            next_deal_id: 1,
            next_ledger_id: 1,
            next_challenge_id: 1,
            accounts: BTreeMap::new(),
            symbols: BTreeMap::new(),
            quotes: BTreeMap::new(),
            orders: BTreeMap::new(),
            deals: BTreeMap::new(),
            ledger: Vec::new(),
            idempotency: BTreeMap::new(),
            challenges: BTreeMap::new(),
            risk: RiskConfig::default(),
            pending_by_symbol: BTreeMap::new(),
            expiry_schedule: BTreeMap::new(),
            client_orders: BTreeMap::new(),
            position_holders: BTreeMap::new(),
            conversion_rates: BTreeMap::new(),
            groups: BTreeMap::new(),
            broker_overrides: OverrideConfig::default(),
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
        }
    }

    /// Rebuild the account-to-hedge-ticket index from tickets.
    pub fn rebuild_hedge_index(&mut self) {
        self.hedge_by_account.clear();
        for ticket in self.hedge_tickets.values() {
            self.hedge_by_account
                .entry(ticket.account_id)
                .or_default()
                .insert(ticket.id);
        }
    }

    /// Effective position mode for an account (account override, then group default).
    pub fn effective_position_mode(&self, account_id: AccountId) -> PositionMode {
        if let Some(mode) = self.position_modes.get(&account_id) {
            return *mode;
        }
        if let Some(group_id) = self.accounts.get(&account_id).map(|acc| acc.group_id) {
            if let Some(mode) = self.group_position_modes.get(&group_id) {
                return *mode;
            }
        }
        PositionMode::Netting
    }

    /// Rebuild the per-symbol open-position holder index from accounts and tickets.
    pub fn rebuild_position_holders(&mut self) {
        self.position_holders.clear();
        for (account_id, account) in &self.accounts {
            for (symbol_id, position) in &account.positions {
                if !position.qty.is_zero() {
                    self.position_holders
                        .entry(*symbol_id)
                        .or_default()
                        .insert(*account_id);
                }
            }
        }
        for ticket in self.hedge_tickets.values() {
            if !ticket.position.qty.is_zero() {
                self.position_holders
                    .entry(ticket.symbol_id)
                    .or_default()
                    .insert(ticket.account_id);
            }
        }
    }

    /// Rebuild the duplicate-client-order-id index from the orders map.
    pub fn rebuild_client_order_index(&mut self) {
        self.client_orders.clear();
        for order in self.orders.values() {
            self.client_orders
                .entry(order.account_id)
                .or_default()
                .insert(order.client_order_id.clone(), order.id);
        }
    }

    /// Rebuild pending and expiry indexes from the orders map.
    pub fn rebuild_pending_indexes(&mut self) {
        self.pending_by_symbol.clear();
        self.expiry_schedule.clear();
        for order in self.orders.values() {
            if matches!(order.state, OrderState::Pending | OrderState::Active) {
                self.pending_by_symbol
                    .entry(order.symbol_id)
                    .or_default()
                    .insert(order.id);
                if let Some(expires) = order.expires_at_micros {
                    self.expiry_schedule
                        .entry(expires)
                        .or_default()
                        .insert(order.id);
                }
            }
        }
    }

    /// Register a symbol specification (seed or registry replay). Returns false if duplicate id.
    pub fn add_symbol(&mut self, spec: SymbolSpec) -> bool {
        if self.symbols.contains_key(&spec.symbol_id) {
            return false;
        }
        self.symbols.insert(spec.symbol_id, spec);
        true
    }

    /// Refresh cached account aggregates from its netting positions and hedging tickets.
    pub fn recompute_account(&mut self, account_id: AccountId) {
        let Some(acc) = self.accounts.get_mut(&account_id) else {
            return;
        };
        let hedging = self
            .hedge_by_account
            .get(&account_id)
            .into_iter()
            .flatten()
            .filter_map(|id| self.hedge_tickets.get(id))
            .map(|ticket| &ticket.position);
        if let Some((floating, used)) = position_totals(acc.positions.values().chain(hedging)) {
            acc.floating_pnl = floating;
            acc.used_margin = used;
            let equity = acc
                .balance
                .checked_add(acc.credit)
                .ok()
                .and_then(|v| v.checked_add(floating).ok())
                .unwrap_or(acc.balance);
            acc.equity = equity;
            acc.free_margin = equity.checked_sub(used).unwrap_or(equity);
            acc.margin_level_bps = margin_level_bps(equity, used);
        }
    }
}

pub(crate) fn position_totals<'a>(
    positions: impl Iterator<Item = &'a Position>,
) -> Option<(Money, Money)> {
    let (mut floating, mut used) = (0i128, 0i128);
    for position in positions {
        if position.unrealized_pnl.scale() != MONEY_SCALE
            || position.required_margin.scale() != MONEY_SCALE
        {
            return None;
        }
        floating += i128::from(position.unrealized_pnl.minor());
        used += i128::from(position.required_margin.minor());
    }
    Some((
        Money::try_new(floating.try_into().ok()?, MONEY_SCALE).ok()?,
        Money::try_new(used.try_into().ok()?, MONEY_SCALE).ok()?,
    ))
}

/// Margin level in basis points, or `None` when used margin is zero.
pub fn margin_level_bps(equity: Money, used_margin: Money) -> Option<i64> {
    if used_margin.is_zero() {
        return None;
    }
    let numerator = i128::from(equity.minor()) * 10_000;
    let denominator = i128::from(used_margin.minor());
    if denominator <= 0 {
        return Some(0);
    }
    let value = numerator / denominator;
    i64::try_from(value).ok()
}
