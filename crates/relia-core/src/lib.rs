//! Relia deterministic event-sourced engine core (no I/O).
//!
//! The core is pure: no clock, RNG, network, environment, filesystem, or process access.
//! Time arrives through the injected [`engine::Clock`] or recorded event fields.

pub mod apply;
pub mod calendar;
pub mod command;
pub mod engine;
pub mod event;
pub mod risk;
pub mod state;
pub mod upcast;

pub use apply::{apply_command, ApplyOutcome};
pub use calendar::{
    CalendarError, LocalSessionWindow, LocalTime, TradingCalendar, Weekday, WeeklySessionWindow,
};
pub use command::{Command, CommandEnvelope, CommandResponse, COMMAND_VERSION};
pub use engine::{Clock, Engine, EventSink, FixedClock, VecSink};
pub use event::{EventEnvelope, EventPayload, EVENT_VERSION};
pub use risk::{unrealized_pnl, FixedLeverage, MarginModel};
pub use state::{
    margin_level_bps, Account, AccountStatus, Challenge, ChallengePhase, ChallengeRules, Deal,
    IdempotencyRecord, LedgerAccount, LedgerTransaction, Order, OrderState, OrderType, Position,
    Posting, QuoteState, RiskConfig, RuleCode, Side, State, SymbolSpec, TimeInForce,
    CORE_SCHEMA_VERSION, MONEY_SCALE, STALE_AFTER_MICROS,
};
pub use upcast::{upcast_v0_to_v1, upcast_v1, EventEnvelopeV0, LegacyAccountOpenedV0, UpcastError};

#[cfg(test)]
mod tests;
