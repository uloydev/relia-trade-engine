//! API error envelope and stable messages.

use axum::http::StatusCode;
use axum::Json;
use relia_types::{ErrorCode, Retryable};
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};

static REQUEST_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Error envelope returned for every failed request.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ErrorEnvelope {
    pub code: String,
    pub message: String,
    pub request_id: String,
    pub retryable: bool,
}

/// Adapter error: stable code plus client-safe message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub code: ErrorCode,
    pub message: String,
}

impl ApiError {
    /// Build an error with an explicit client-safe message.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// Build an error with the default message for `code`.
    pub fn from_code(code: ErrorCode) -> Self {
        Self::new(code, message_for_code(code))
    }

    /// HTTP status derived from the code.
    pub fn status(&self) -> StatusCode {
        StatusCode::from_u16(self.code.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }

    /// Envelope with a fresh request id.
    pub fn envelope(&self) -> ErrorEnvelope {
        let id = REQUEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        ErrorEnvelope {
            code: self.code.as_str().to_string(),
            message: self.message.clone(),
            request_id: format!("req-{id}"),
            retryable: self.code.retryable() == Retryable::Yes,
        }
    }
}

/// Client-safe message for a stable error code.
pub fn message_for_code(code: ErrorCode) -> &'static str {
    match code {
        ErrorCode::InvalidArgument => "Check the request and try again.",
        ErrorCode::UnsupportedOrderType => "Order type is not supported.",
        ErrorCode::VolumeBelowMin => "Quantity is below the minimum for this symbol.",
        ErrorCode::VolumeAboveMax => "Quantity is above the maximum for this symbol.",
        ErrorCode::VolumeStep => "Quantity must follow the symbol step.",
        ErrorCode::SymbolUnknown => "Symbol is not available.",
        ErrorCode::AccountNotFound => "Account was not found.",
        ErrorCode::OrderNotFound => "Order was not found.",
        ErrorCode::PositionNotFound => "Position is no longer open.",
        ErrorCode::MarketClosed => "Market is closed for this symbol.",
        ErrorCode::SymbolStale => "Quotes are stale. Trading is paused.",
        ErrorCode::SymbolFrozen => "Trading is halted for this symbol.",
        ErrorCode::AccountInactive => "Account is not active.",
        ErrorCode::OrderNotCancellable => "Order cannot be cancelled.",
        ErrorCode::DuplicateOrderId => "This order was already submitted.",
        ErrorCode::IdempotencyConflict => "This idempotency key was used with a different request.",
        ErrorCode::PriceDeviation => "Price moved beyond the allowed deviation.",
        ErrorCode::NoMoney => "Not enough free margin for this order.",
        ErrorCode::NoRate => "Conversion rate is unavailable.",
        ErrorCode::RateLimited => "Too many requests. Retry shortly.",
        ErrorCode::AuthRequired => "Sign in is required.",
        ErrorCode::AuthInvalid => "Login or password is incorrect.",
        ErrorCode::AuthExpired => "Session expired. Sign in again.",
        ErrorCode::Forbidden => "Not allowed for this account.",
        ErrorCode::TenantMismatch => "Account is outside this tenant.",
        ErrorCode::AccountLocked => "Account is locked.",
        ErrorCode::Internal => "Something went wrong. Try again.",
        ErrorCode::NotLeader => "Service is not ready. Retry shortly.",
        ErrorCode::Unavailable => "Service is unavailable. Retry shortly.",
        ErrorCode::Timeout => "Request timed out. Retry.",
        ErrorCode::LogFull => "Storage is full. Retry shortly.",
        ErrorCode::CorruptLog => "Storage is unreadable.",
        ErrorCode::SnapshotFailed => "Snapshot failed. Retry shortly.",
        ErrorCode::StateDivergence => "State check failed.",
        ErrorCode::PluginFault => "Plugin failed.",
        ErrorCode::ShardUnavailable => "Shard is unavailable.",
        ErrorCode::SubscriptionLimit => "Subscription limit reached.",
        ErrorCode::DuplicateCommand => "Command was already applied.",
        ErrorCode::QuoteGap => "Quote stream gap.",
        ErrorCode::ReconcileMismatch => "Reconciliation mismatch.",
        ErrorCode::OrderTooClose => "Price is too close to the current market.",
        ErrorCode::OrderFrozen => "Order is within the freeze level and cannot be changed.",
    }
}

/// Convert an API error into an HTTP response.
pub fn into_response(err: ApiError) -> (StatusCode, Json<ErrorEnvelope>) {
    (err.status(), Json(err.envelope()))
}
