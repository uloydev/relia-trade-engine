//! Versioned command envelope and command catalog.

use relia_types::{
    AccountId, ChallengeId, ErrorCode, GroupId, Money, OrderId, Price, Qty, ShardId, SymbolId,
    TenantId, TicketId,
};
use serde::{Deserialize, Serialize};

use crate::state::{
    ChallengeRules, OrderType, OverrideConfig, PositionMode, PositionModeScope, Side, SymbolSpec,
    TimeInForce,
};

/// Current command envelope version.
pub const COMMAND_VERSION: u16 = 1;

/// Command envelope written to the Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandEnvelope {
    pub v: u16,
    pub command_id: String,
    pub idempotency_key: String,
    pub tenant_id: TenantId,
    pub shard_id: ShardId,
    pub account_id: Option<AccountId>,
    pub issued_at_micros: u64,
    pub payload: Command,
}

/// Deterministic client intent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    OpenAccount {
        currency: String,
        leverage: u32,
        group_id: relia_types::GroupId,
    },
    Deposit {
        amount: Money,
        currency: String,
        reference: String,
    },
    Withdraw {
        amount: Money,
        currency: String,
        reference: String,
    },
    AdjustBalance {
        amount: Money,
        reason: String,
    },
    SetLeverage {
        leverage: u32,
    },
    PlaceOrder {
        client_order_id: String,
        symbol_id: SymbolId,
        side: Side,
        order_type: OrderType,
        qty: Qty,
        limit_price: Option<Price>,
        stop_price: Option<Price>,
        sl: Option<Price>,
        tp: Option<Price>,
    },
    CancelOrder {
        order_id: OrderId,
    },
    ClosePosition {
        symbol_id: SymbolId,
        qty: Option<Qty>,
    },
    FreezeSymbol {
        symbol_id: SymbolId,
        frozen: bool,
        reason: String,
    },
    StartChallenge {
        rules: ChallengeRules,
    },
    ResetChallenge {
        challenge_id: ChallengeId,
    },
    /// Recorded market-data input from the per-symbol quote stream.
    RecordQuote {
        symbol_id: SymbolId,
        bid: Price,
        ask: Price,
        quote_seq: u64,
        source_ts_micros: u64,
        accepted: bool,
    },
    /// Versioned placement command with pending order types, TIF, and expiry.
    PlaceOrderV2 {
        client_order_id: String,
        symbol_id: SymbolId,
        side: Side,
        order_type: OrderType,
        qty: Qty,
        limit_price: Option<Price>,
        stop_price: Option<Price>,
        sl: Option<Price>,
        tp: Option<Price>,
        time_in_force: TimeInForce,
        expires_at_micros: Option<u64>,
    },
    /// Modify a pending order.
    ModifyOrder {
        order_id: OrderId,
        qty: Option<Qty>,
        limit_price: Option<Price>,
        stop_price: Option<Price>,
        time_in_force: Option<TimeInForce>,
        expires_at_micros: Option<u64>,
    },
    /// Modify a pending order including attached SL/TP protection.
    ModifyOrderV2 {
        order_id: OrderId,
        qty: Option<Qty>,
        limit_price: Option<Price>,
        stop_price: Option<Price>,
        time_in_force: Option<TimeInForce>,
        expires_at_micros: Option<u64>,
        sl: Option<Price>,
        tp: Option<Price>,
        clear_sl: bool,
        clear_tp: bool,
    },
    /// Recorded conversion-rate stream input.
    RecordConversionRate {
        base_currency: String,
        quote_currency: String,
        rate: Price,
        rate_seq: u64,
        source_ts_micros: u64,
        accepted: bool,
    },
    /// Register or update a symbol contract specification.
    ConfigureSymbol {
        spec: SymbolSpec,
        reason: String,
    },
    /// Configure group-level overrides.
    ConfigureGroup {
        group_id: GroupId,
        config: OverrideConfig,
        reason: String,
    },
    /// Configure broker-level overrides.
    ConfigureBroker {
        config: OverrideConfig,
        reason: String,
    },
    /// Configure account-level overrides.
    ConfigureAccountOverrides {
        account_id: AccountId,
        config: OverrideConfig,
        reason: String,
    },
    /// Pause or resume entries globally or per symbol. Exits remain available.
    SetTradingBreaker {
        symbol_id: Option<SymbolId>,
        active: bool,
        reason: String,
    },
    /// Configure the absolute net exposure limit for a symbol.
    SetExposureLimit {
        symbol_id: SymbolId,
        max_net_qty_minor: Option<i64>,
        reason: String,
    },
    /// Set an account override or shard-wide group default. Effective mode changes require
    /// affected accounts to have no open positions, tickets, or pending orders.
    ConfigurePositionMode {
        scope: PositionModeScope,
        mode: PositionMode,
        reason: String,
    },
    /// Close all or part of one hedging ticket at market.
    CloseTicket {
        ticket_id: TicketId,
        qty: Option<Qty>,
    },
    /// Offset equal quantity of opposite tickets on one account and symbol, without spread.
    CloseBy {
        ticket_a: TicketId,
        ticket_b: TicketId,
    },
    /// Modify a hedging ticket's attached SL/TP.
    ModifyTicket {
        ticket_id: TicketId,
        sl: Option<Price>,
        tp: Option<Price>,
        clear_sl: bool,
        clear_tp: bool,
    },
}

impl Command {
    /// Deterministic semantic fingerprint used for idempotency conflict detection.
    pub fn fingerprint(&self) -> [u8; 32] {
        match postcard::to_allocvec(self) {
            Ok(bytes) => *blake3::hash(&bytes).as_bytes(),
            Err(_) => *blake3::hash(b"relia-command-serialize-error").as_bytes(),
        }
    }

    /// Command type name from `docs/26`.
    pub const fn type_name(&self) -> &'static str {
        match self {
            Self::OpenAccount { .. } => "OpenAccount",
            Self::Deposit { .. } => "Deposit",
            Self::Withdraw { .. } => "Withdraw",
            Self::AdjustBalance { .. } => "AdjustBalance",
            Self::SetLeverage { .. } => "SetLeverage",
            Self::PlaceOrder { .. } => "PlaceOrder",
            Self::CancelOrder { .. } => "CancelOrder",
            Self::ClosePosition { .. } => "ClosePosition",
            Self::FreezeSymbol { .. } => "FreezeSymbol",
            Self::StartChallenge { .. } => "StartChallenge",
            Self::ResetChallenge { .. } => "ResetChallenge",
            Self::RecordQuote { .. } => "RecordQuote",
            Self::PlaceOrderV2 { .. } => "PlaceOrderV2",
            Self::ModifyOrder { .. } => "ModifyOrder",
            Self::ModifyOrderV2 { .. } => "ModifyOrderV2",
            Self::RecordConversionRate { .. } => "RecordConversionRate",
            Self::ConfigureSymbol { .. } => "ConfigureSymbol",
            Self::ConfigureGroup { .. } => "ConfigureGroup",
            Self::ConfigureBroker { .. } => "ConfigureBroker",
            Self::ConfigureAccountOverrides { .. } => "ConfigureAccountOverrides",
            Self::SetTradingBreaker { .. } => "SetTradingBreaker",
            Self::SetExposureLimit { .. } => "SetExposureLimit",
            Self::ConfigurePositionMode { .. } => "ConfigurePositionMode",
            Self::CloseTicket { .. } => "CloseTicket",
            Self::CloseBy { .. } => "CloseBy",
            Self::ModifyTicket { .. } => "ModifyTicket",
        }
    }
}

/// Deterministic response to a command.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandResponse {
    pub code: Option<ErrorCode>,
    pub account_id: Option<AccountId>,
    pub order_id: Option<OrderId>,
    pub deal_id: Option<relia_types::DealId>,
    pub fill_price: Option<Price>,
    pub filled_qty: Option<Qty>,
    pub realized_pnl: Option<Money>,
    pub balance: Option<Money>,
    pub equity: Option<Money>,
    pub margin_level_bps: Option<i64>,
    pub challenge_id: Option<ChallengeId>,
    pub idempotent_replay: bool,
}

impl CommandResponse {
    /// Accepted response with all optional fields empty.
    pub fn accepted() -> Self {
        Self::default()
    }

    /// Rejected response carrying a stable code.
    pub fn rejected(code: ErrorCode) -> Self {
        Self {
            code: Some(code),
            ..Self::default()
        }
    }

    /// Whether the command was accepted.
    pub fn is_ok(&self) -> bool {
        self.code.is_none()
    }
}
