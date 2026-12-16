//! Versioned event envelope and event payloads.

use relia_types::{
    AccountId, ChallengeId, DealId, ErrorCode, GroupId, Money, OrderId, Price, Qty, Seq, ShardId,
    SymbolId, TenantId, TicketId, Timestamp, TxnId,
};
use serde::{Deserialize, Serialize};

use crate::state::{
    AccountStatus, ChallengePhase, ChallengeRules, OrderType, RuleCode, Side, TimeInForce,
};

/// Current event envelope version.
pub const EVENT_VERSION: u16 = 1;

/// Derived event envelope. `seq` is assigned in apply; `ts_micros` is recorded input time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub v: u16,
    pub seq: Seq,
    pub shard_id: ShardId,
    pub term: u64,
    pub ts_micros: Timestamp,
    pub causation_id: String,
    pub payload: EventPayload,
}

/// Domain event payloads from `docs/26`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventPayload {
    AccountOpened {
        account_id: AccountId,
        tenant_id: TenantId,
        group_id: GroupId,
        currency: String,
        leverage: u32,
        balance: Money,
    },
    AccountStatusChanged {
        account_id: AccountId,
        status: AccountStatus,
        reason: String,
    },
    LeverageChanged {
        account_id: AccountId,
        old_leverage: u32,
        new_leverage: u32,
    },
    Deposited {
        txn_id: TxnId,
        account_id: AccountId,
        currency: String,
        amount: Money,
        balance_after: Money,
        reference: String,
    },
    Withdrawn {
        txn_id: TxnId,
        account_id: AccountId,
        currency: String,
        amount: Money,
        balance_after: Money,
        reference: String,
    },
    Adjusted {
        txn_id: TxnId,
        account_id: AccountId,
        amount: Money,
        reason: String,
        balance_after: Money,
    },
    CommissionCharged {
        txn_id: TxnId,
        account_id: AccountId,
        amount: Money,
        currency: String,
        deal_id: DealId,
    },
    NbpWriteOff {
        txn_id: TxnId,
        account_id: AccountId,
        amount: Money,
        equity_after: Money,
    },
    OrderAccepted {
        order_id: OrderId,
        account_id: AccountId,
        symbol_id: SymbolId,
        client_order_id: String,
        side: Side,
        order_type: OrderType,
        qty: Qty,
        limit_price: Option<Price>,
        stop_price: Option<Price>,
    },
    OrderRejected {
        client_order_id: String,
        account_id: Option<AccountId>,
        symbol_id: Option<SymbolId>,
        reason_code: ErrorCode,
    },
    OrderFilled {
        order_id: OrderId,
        deal_id: DealId,
        account_id: AccountId,
        symbol_id: SymbolId,
        side: Side,
        qty: Qty,
        price: Price,
        commission: Money,
        realized_pnl: Money,
    },
    OrderCancelled {
        order_id: OrderId,
        reason: String,
    },
    OrderExpired {
        order_id: OrderId,
        reason: String,
    },
    PositionOpened {
        account_id: AccountId,
        symbol_id: SymbolId,
        qty: Qty,
        entry_price: Price,
        deal_id: DealId,
    },
    PositionIncreased {
        account_id: AccountId,
        symbol_id: SymbolId,
        qty: Qty,
        new_qty: Qty,
        new_entry_price: Price,
    },
    PositionReduced {
        account_id: AccountId,
        symbol_id: SymbolId,
        qty: Qty,
        new_qty: Qty,
        realized_pnl: Money,
    },
    PositionClosed {
        account_id: AccountId,
        symbol_id: SymbolId,
        qty: Qty,
        realized_pnl: Money,
    },
    PositionFlipped {
        account_id: AccountId,
        symbol_id: SymbolId,
        closed_qty: Qty,
        new_qty: Qty,
        new_entry_price: Price,
        realized_pnl: Money,
    },
    MarginCallTriggered {
        account_id: AccountId,
        equity: Money,
        used_margin: Money,
        margin_level_bps: i64,
    },
    StopOutExecuted {
        account_id: AccountId,
        closed_symbols: Vec<SymbolId>,
        realized_pnl: Money,
        margin_level_after_bps: Option<i64>,
    },
    QuoteRecorded {
        symbol_id: SymbolId,
        quote_seq: u64,
        bid: Price,
        ask: Price,
        source_ts_micros: Timestamp,
        accepted: bool,
    },
    SymbolStale {
        symbol_id: SymbolId,
        last_quote_age_ms: u64,
    },
    SymbolTradingHalted {
        symbol_id: SymbolId,
        reason: String,
    },
    SymbolTradingResumed {
        symbol_id: SymbolId,
    },
    CommandRejected {
        command_id: String,
        account_id: Option<AccountId>,
        code: ErrorCode,
    },
    ChallengeStarted {
        challenge_id: ChallengeId,
        account_id: AccountId,
        phase: ChallengePhase,
        rules: ChallengeRules,
    },
    RuleViolated {
        challenge_id: ChallengeId,
        rule_code: RuleCode,
        observed: Money,
        limit: Money,
    },
    PhaseAdvanced {
        challenge_id: ChallengeId,
        from_phase: ChallengePhase,
        to_phase: ChallengePhase,
    },
    ChallengePassed {
        challenge_id: ChallengeId,
        reason: String,
    },
    ChallengeFailed {
        challenge_id: ChallengeId,
        reason: String,
    },
    ChallengeReset {
        challenge_id: ChallengeId,
        new_phase: ChallengePhase,
    },
    OrderModified {
        order_id: OrderId,
        qty: Qty,
        limit_price: Option<Price>,
        stop_price: Option<Price>,
        time_in_force: TimeInForce,
        expires_at_micros: Option<u64>,
        triggered: bool,
    },
    ConversionRateRecorded {
        base_currency: String,
        quote_currency: String,
        rate: Price,
        rate_seq: u64,
        source_ts_micros: Timestamp,
        accepted: bool,
    },
    ConversionRateStale {
        base_currency: String,
        quote_currency: String,
        age_ms: u64,
    },
    ConversionApplied {
        txn_id: TxnId,
        account_id: AccountId,
        from_currency: String,
        to_currency: String,
        from_amount: Money,
        to_amount: Money,
        rate: Price,
    },
    SymbolConfigured {
        symbol_id: SymbolId,
        symbol: String,
        version: u32,
        reason: String,
    },
    GroupConfigured {
        group_id: GroupId,
        reason: String,
    },
    BrokerConfigured {
        reason: String,
    },
    AccountOverridesConfigured {
        account_id: AccountId,
        reason: String,
    },
    TickRejected {
        symbol_id: SymbolId,
        quote_seq: u64,
        reason: String,
    },
    BarClosed {
        symbol_id: SymbolId,
        start_micros: Timestamp,
        open: Price,
        high: Price,
        low: Price,
        close: Price,
        volume: u64,
    },
    TradingBreakerChanged {
        symbol_id: Option<SymbolId>,
        active: bool,
        reason: String,
    },
    ExposureLimitChanged {
        symbol_id: SymbolId,
        max_net_qty_minor: Option<i64>,
        reason: String,
    },
    ExposureLimitBreached {
        symbol_id: SymbolId,
        net_qty_minor: i64,
        limit_minor: i64,
    },
    PositionModeConfigured {
        scope: crate::state::PositionModeScope,
        mode: crate::state::PositionMode,
        reason: String,
    },
    TicketOpened {
        ticket_id: TicketId,
        account_id: AccountId,
        symbol_id: SymbolId,
        qty: Qty,
        entry_price: Price,
        sl: Option<Price>,
        tp: Option<Price>,
    },
    TicketClosed {
        ticket_id: TicketId,
        deal_id: DealId,
        account_id: AccountId,
        symbol_id: SymbolId,
        qty: Qty,
        realized_pnl: Money,
        reason: String,
    },
    TicketsClosedBy {
        ticket_a: TicketId,
        ticket_b: TicketId,
        account_id: AccountId,
        symbol_id: SymbolId,
        realized_pnl: Money,
    },
    TicketProtectionModified {
        ticket_id: TicketId,
        sl: Option<Price>,
        tp: Option<Price>,
    },
}
