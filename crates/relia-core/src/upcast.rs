//! Version upcasters for historical envelopes.

use relia_types::{AccountId, GroupId, Money, Seq, ShardId, TenantId, Timestamp};
use serde::{Deserialize, Serialize};

use crate::event::{EventEnvelope, EventPayload, EVENT_VERSION};
use crate::state::MONEY_SCALE;

/// Legacy v0 account-opened payload (before `group_id` and `balance` were added).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyAccountOpenedV0 {
    pub account_id: AccountId,
    pub tenant_id: TenantId,
    pub currency: String,
    pub leverage: u32,
}

/// Legacy v0 event envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventEnvelopeV0 {
    pub seq: u64,
    pub ts_micros: u64,
    pub shard_id: u32,
    pub payload: LegacyAccountOpenedV0,
}

/// Error raised when a historical record cannot be upcast.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UpcastError {
    #[error("unsupported event version {0}")]
    UnsupportedVersion(u16),
}

/// Upcast a legacy v0 account-opened event to the current v1 envelope.
pub fn upcast_v0_to_v1(
    old: EventEnvelopeV0,
    term: u64,
    causation_id: impl Into<String>,
) -> EventEnvelope {
    let zero = Money::zero(MONEY_SCALE)
        .unwrap_or_else(|_| Money::try_new(0, 2).unwrap_or_else(|_| unreachable!()));
    EventEnvelope {
        v: EVENT_VERSION,
        seq: Seq::new(old.seq),
        shard_id: ShardId::new(old.shard_id),
        term,
        ts_micros: Timestamp::from_micros(old.ts_micros),
        causation_id: causation_id.into(),
        payload: EventPayload::AccountOpened {
            account_id: old.payload.account_id,
            tenant_id: old.payload.tenant_id,
            group_id: GroupId::new(0),
            currency: old.payload.currency,
            leverage: old.payload.leverage,
            balance: zero,
        },
    }
}

/// Validate an explicit version tag before upcasting.
pub fn upcast_v1(envelope: EventEnvelope) -> Result<EventEnvelope, UpcastError> {
    if envelope.v == EVENT_VERSION {
        Ok(envelope)
    } else {
        Err(UpcastError::UnsupportedVersion(envelope.v))
    }
}
