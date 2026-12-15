//! Stable error codes, retryability, and low-level type errors.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Stable client-facing error codes from `docs/27-error-taxonomy.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    InvalidArgument,
    UnsupportedOrderType,
    VolumeBelowMin,
    VolumeAboveMax,
    VolumeStep,
    SymbolUnknown,
    AccountNotFound,
    OrderNotFound,
    PositionNotFound,
    MarketClosed,
    SymbolStale,
    SymbolFrozen,
    AccountInactive,
    OrderNotCancellable,
    DuplicateOrderId,
    IdempotencyConflict,
    PriceDeviation,
    NoMoney,
    NoRate,
    RateLimited,
    AuthRequired,
    AuthInvalid,
    AuthExpired,
    Forbidden,
    TenantMismatch,
    AccountLocked,
    Internal,
    NotLeader,
    Unavailable,
    Timeout,
    LogFull,
    CorruptLog,
    SnapshotFailed,
    StateDivergence,
    PluginFault,
    ShardUnavailable,
    SubscriptionLimit,
    DuplicateCommand,
    QuoteGap,
    ReconcileMismatch,
    OrderTooClose,
    OrderFrozen,
}

/// Whether a client may retry a failed request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Retryable {
    No,
    Yes,
}

impl ErrorCode {
    /// The wire code, never renumbered or reused.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::UnsupportedOrderType => "UNSUPPORTED_ORDER_TYPE",
            Self::VolumeBelowMin => "VOLUME_BELOW_MIN",
            Self::VolumeAboveMax => "VOLUME_ABOVE_MAX",
            Self::VolumeStep => "VOLUME_STEP",
            Self::SymbolUnknown => "SYMBOL_UNKNOWN",
            Self::AccountNotFound => "ACCOUNT_NOT_FOUND",
            Self::OrderNotFound => "ORDER_NOT_FOUND",
            Self::PositionNotFound => "POSITION_NOT_FOUND",
            Self::MarketClosed => "MARKET_CLOSED",
            Self::SymbolStale => "SYMBOL_STALE",
            Self::SymbolFrozen => "SYMBOL_FROZEN",
            Self::AccountInactive => "ACCOUNT_INACTIVE",
            Self::OrderNotCancellable => "ORDER_NOT_CANCELLABLE",
            Self::DuplicateOrderId => "DUPLICATE_ORDER_ID",
            Self::IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
            Self::PriceDeviation => "PRICE_DEVIATION",
            Self::NoMoney => "NO_MONEY",
            Self::NoRate => "NO_RATE",
            Self::RateLimited => "RATE_LIMITED",
            Self::AuthRequired => "AUTH_REQUIRED",
            Self::AuthInvalid => "AUTH_INVALID",
            Self::AuthExpired => "AUTH_EXPIRED",
            Self::Forbidden => "FORBIDDEN",
            Self::TenantMismatch => "TENANT_MISMATCH",
            Self::AccountLocked => "ACCOUNT_LOCKED",
            Self::Internal => "INTERNAL",
            Self::NotLeader => "NOT_LEADER",
            Self::Unavailable => "UNAVAILABLE",
            Self::Timeout => "TIMEOUT",
            Self::LogFull => "LOG_FULL",
            Self::CorruptLog => "CORRUPT_LOG",
            Self::SnapshotFailed => "SNAPSHOT_FAILED",
            Self::StateDivergence => "STATE_DIVERGENCE",
            Self::PluginFault => "PLUGIN_FAULT",
            Self::ShardUnavailable => "SHARD_UNAVAILABLE",
            Self::SubscriptionLimit => "SUBSCRIPTION_LIMIT",
            Self::DuplicateCommand => "DUPLICATE_COMMAND",
            Self::QuoteGap => "QUOTE_GAP",
            Self::ReconcileMismatch => "RECONCILE_MISMATCH",
            Self::OrderTooClose => "ORDER_TOO_CLOSE",
            Self::OrderFrozen => "ORDER_FROZEN",
        }
    }

    /// HTTP status is a function of the code, not of the handler.
    pub const fn http_status(self) -> u16 {
        match self {
            Self::InvalidArgument
            | Self::UnsupportedOrderType
            | Self::VolumeBelowMin
            | Self::VolumeAboveMax
            | Self::VolumeStep => 400,
            Self::NoMoney => 402,
            Self::AuthRequired | Self::AuthInvalid | Self::AuthExpired => 401,
            Self::Forbidden | Self::TenantMismatch | Self::AccountLocked => 403,
            Self::RateLimited => 429,
            Self::SymbolUnknown
            | Self::AccountNotFound
            | Self::OrderNotFound
            | Self::PositionNotFound => 404,
            Self::MarketClosed
            | Self::SymbolStale
            | Self::SymbolFrozen
            | Self::AccountInactive
            | Self::OrderNotCancellable
            | Self::DuplicateOrderId
            | Self::IdempotencyConflict
            | Self::PriceDeviation
            | Self::OrderTooClose
            | Self::OrderFrozen => 409,
            Self::Internal
            | Self::CorruptLog
            | Self::SnapshotFailed
            | Self::StateDivergence
            | Self::PluginFault => 500,
            Self::NoRate
            | Self::NotLeader
            | Self::Unavailable
            | Self::LogFull
            | Self::ShardUnavailable => 503,
            Self::Timeout => 504,
            Self::SubscriptionLimit
            | Self::DuplicateCommand
            | Self::QuoteGap
            | Self::ReconcileMismatch => 500,
        }
    }

    /// Retryability is a property of the code, not guessed by clients.
    pub const fn retryable(self) -> Retryable {
        match self {
            Self::NoRate
            | Self::RateLimited
            | Self::AuthExpired
            | Self::Internal
            | Self::NotLeader
            | Self::Unavailable
            | Self::Timeout
            | Self::LogFull
            | Self::SnapshotFailed
            | Self::ShardUnavailable => Retryable::Yes,
            _ => Retryable::No,
        }
    }

    /// Whether the code is internal-only and must never be returned to clients.
    pub const fn is_internal_only(self) -> bool {
        matches!(
            self,
            Self::SubscriptionLimit
                | Self::DuplicateCommand
                | Self::QuoteGap
                | Self::ReconcileMismatch
        )
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Low-level arithmetic and parsing failures for fixed-point types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TypeError {
    #[error("fixed-point overflow")]
    Overflow,
    #[error("division by zero")]
    DivisionByZero,
    #[error("scale mismatch: left {left}, right {right}")]
    ScaleMismatch { left: u8, right: u8 },
    #[error("invalid scale {0}; maximum is 18")]
    InvalidScale(u8),
    #[error("invalid decimal number")]
    InvalidNumber,
}
