//! Wire DTOs (fixed-point values are decimal strings; never floats).

use relia_types::{AccountId, ChallengeId, TenantId};
use serde::{Deserialize, Serialize};

/// Authenticated session passed to backend methods.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    pub token: String,
    pub email: String,
    pub tenant_id: TenantId,
    pub account_ids: Vec<AccountId>,
    pub scopes: Vec<String>,
}

impl Session {
    /// Whether the session carries the named scope.
    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|s| s == scope)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct LoginRequest {
    pub email: String,
    pub password: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoginResponse {
    pub token: String,
    pub expires_at_micros: u64,
    pub account_id: AccountId,
    pub email: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogoutResponse {
    pub ok: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SymbolView {
    pub symbol_id: u32,
    pub symbol: String,
    pub display_name: String,
    pub price_scale: u8,
    pub tick_size: String,
    pub qty_scale: u8,
    pub min_qty: String,
    pub max_qty: String,
    pub qty_step: String,
    pub contract_size: i64,
    pub session_status: String,
    pub next_session_close_micros: Option<u64>,
    pub stops_level_ticks: u32,
    pub freeze_level_ticks: u32,
    pub frozen: bool,
    pub asset_class: String,
    pub profit_currency: String,
    pub margin_currency: String,
    pub spread_markup_bps: u32,
    pub price_rounding: String,
    pub execution_profile: String,
    pub version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QuoteView {
    pub symbol_id: u32,
    pub symbol: String,
    pub bid: String,
    pub ask: String,
    pub spread: String,
    pub quote_seq: u64,
    pub source_ts_micros: u64,
    pub last_update_micros: u64,
    pub stale: bool,
    pub change_bps: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExposureView {
    pub symbol_id: u32,
    pub symbol: String,
    pub net_qty_minor: i64,
    pub long_qty_minor: i64,
    pub short_qty_minor: i64,
    pub net_notional: String,
    pub accounts_open: u32,
    pub pending_orders: u32,
    pub breaker_active: bool,
    pub breaker_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DealerQueueView {
    pub rank: u32,
    pub order_id: u64,
    pub account_id: u64,
    pub symbol_id: u32,
    pub side: String,
    pub order_type: String,
    pub qty: String,
    pub limit_price: Option<String>,
    pub stop_price: Option<String>,
    pub created_ts_micros: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BarView {
    pub symbol_id: u32,
    pub symbol: String,
    pub start_micros: u64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AccountView {
    pub account_id: AccountId,
    pub currency: String,
    pub leverage: u32,
    pub status: String,
    pub balance: String,
    pub credit: String,
    pub equity: String,
    pub floating_pnl: String,
    pub used_margin: String,
    pub free_margin: String,
    pub margin_level_bps: Option<i64>,
    pub positions_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PositionView {
    pub symbol_id: u32,
    pub symbol: String,
    pub side: String,
    pub qty: String,
    pub entry_price: String,
    pub mark_price: String,
    pub unrealized_pnl: String,
    pub required_margin: String,
    pub stop_loss: Option<String>,
    pub take_profit: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderView {
    pub order_id: u64,
    pub client_order_id: String,
    pub symbol_id: u32,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub qty: String,
    pub state: String,
    pub limit_price: Option<String>,
    pub stop_price: Option<String>,
    pub time_in_force: String,
    pub expires_at_micros: Option<u64>,
    pub triggered: bool,
    pub triggered_ts_micros: Option<u64>,
    pub updated_ts_micros: Option<u64>,
    pub fill_price: Option<String>,
    pub slippage: Option<String>,
    pub sl: Option<String>,
    pub tp: Option<String>,
    pub parent_order_id: Option<u64>,
    pub deal_id: Option<u64>,
    pub reject_code: Option<String>,
    pub realized_pnl: Option<String>,
    pub created_ts_micros: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderResult {
    pub order: OrderView,
    pub account: AccountView,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct PlaceOrderRequest {
    pub symbol: String,
    pub side: String,
    pub qty: String,
    #[serde(default = "default_order_type")]
    pub order_type: String,
    #[serde(default)]
    pub limit_price: Option<String>,
    #[serde(default)]
    pub stop_price: Option<String>,
    #[serde(default)]
    pub time_in_force: Option<String>,
    #[serde(default)]
    pub expires_at_micros: Option<u64>,
    #[serde(default, alias = "stop_loss")]
    pub sl: Option<String>,
    #[serde(default, alias = "take_profit")]
    pub tp: Option<String>,
}

fn default_order_type() -> String {
    "market".into()
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, Eq)]
pub struct ModifyOrderRequest {
    #[serde(default)]
    pub qty: Option<String>,
    #[serde(default)]
    pub limit_price: Option<String>,
    #[serde(default)]
    pub stop_price: Option<String>,
    #[serde(default)]
    pub time_in_force: Option<String>,
    #[serde(default)]
    pub expires_at_micros: Option<u64>,
    #[serde(default, alias = "stop_loss")]
    pub sl: Option<String>,
    #[serde(default, alias = "take_profit")]
    pub tp: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, Eq)]
pub struct ClosePositionRequest {
    pub qty: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct DepositRequest {
    pub amount: String,
    #[serde(default)]
    pub currency: Option<String>,
    #[serde(default)]
    pub reference: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct WithdrawRequest {
    pub amount: String,
    #[serde(default)]
    pub currency: Option<String>,
    #[serde(default)]
    pub reference: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HealthResponse {
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReadyResponse {
    pub ready: bool,
}

/// Prop-firm challenge rule input. Money fields are decimal strings.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ChallengeRulesRequest {
    pub profit_target: String,
    pub max_daily_loss: String,
    pub max_total_drawdown: String,
    pub min_trading_days: u32,
    #[serde(default)]
    pub max_consistency_bps: Option<i64>,
}

/// Body for starting a challenge on an account.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct StartChallengeRequest {
    pub rules: ChallengeRulesRequest,
}

/// Challenge summary returned by the HTTP API.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChallengeView {
    pub challenge_id: ChallengeId,
    pub account_id: AccountId,
    pub phase: String,
    pub start_balance: String,
    pub profit_target: String,
    pub current_equity: String,
    pub profit_progress: String,
    pub max_daily_loss: String,
    pub max_drawdown: String,
    pub trading_days: u32,
    pub status: String,
    pub violated_rules: Vec<String>,
    pub reason: Option<String>,
}

/// Validate a decimal string at a fixed scale without floats.
pub fn validate_decimal(value: &str, scale: u8) -> bool {
    relia_types::Qty::parse(value.trim(), scale).is_ok()
}
