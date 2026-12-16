//! Engine identifiers, sequence numbers, timestamps, and deterministic txn ids.

use serde::{Deserialize, Serialize};
use std::fmt;

use crate::error::TypeError;

macro_rules! id_type {
    ($(#[$meta:meta])* $name:ident, $inner:ty) => {
        $(#[$meta])*
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name($inner);

        impl $name {
            /// Construct from the raw engine value.
            pub const fn new(value: $inner) -> Self {
                Self(value)
            }

            /// Raw engine value.
            pub const fn get(self) -> $inner {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}", self.0)
            }
        }
    };
}

id_type!(
    /// Engine tenant id. The control plane maps a global UUID to this compact value.
    TenantId,
    u32
);
id_type!(
    /// Client group id from the control plane.
    GroupId,
    u64
);
id_type!(
    /// Engine challenge id allocated by the per-shard counter.
    ChallengeId,
    u64
);
id_type!(
    /// Shard id. The MVP has one shard, `ShardId(0)`.
    ShardId,
    u32
);
id_type!(
    /// Engine account id allocated by the per-shard counter.
    AccountId,
    u64
);
id_type!(
    /// Engine order id allocated by the per-shard counter.
    OrderId,
    u64
);
id_type!(
    /// Engine deal id allocated by the per-shard counter.
    DealId,
    u64
);
id_type!(
    /// Hedging ticket id allocated by the per-shard counter.
    TicketId,
    u64
);
id_type!(
    /// Engine ledger entry id allocated by the per-shard counter.
    LedgerId,
    u64
);
id_type!(
    /// Symbol id assigned by the control-plane registry.
    SymbolId,
    u32
);

/// Gap-free ordering key for events in a shard.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Seq(u64);

impl Seq {
    /// The first sequence number written to an empty log.
    pub const ZERO: Self = Self(0);

    /// Construct a sequence number from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Raw sequence number.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The next sequence number, or overflow if the shard reached `u64::MAX`.
    pub fn next(self) -> Result<Self, TypeError> {
        self.0.checked_add(1).map(Self).ok_or(TypeError::Overflow)
    }
}

impl fmt::Display for Seq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Recorded wall-clock timestamp in microseconds since the Unix epoch.
///
/// The core never reads the wall clock; time arrives from the injected clock or recorded events.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Timestamp(u64);

impl Timestamp {
    /// Unix epoch.
    pub const EPOCH: Self = Self(0);

    /// Construct from microseconds since the Unix epoch.
    pub const fn from_micros(micros: u64) -> Self {
        Self(micros)
    }

    /// Microseconds since the Unix epoch.
    pub const fn as_micros(self) -> u64 {
        self.0
    }

    /// Checked addition of a microsecond delta.
    pub fn checked_add_micros(self, delta: u64) -> Result<Self, TypeError> {
        self.0
            .checked_add(delta)
            .map(Self)
            .ok_or(TypeError::Overflow)
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Deterministic transaction id derived from `(shard_id, seq)`.
///
/// UUIDv8 layout with a fixed Relia namespace. The value is a pure function of its inputs: no
/// clock, no randomness, no allocation at construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TxnId([u8; 16]);

impl TxnId {
    const NAMESPACE: [u8; 4] = *b"RELI";

    /// Build the deterministic UUIDv8 from shard and sequence.
    pub fn from_shard_seq(shard_id: ShardId, seq: Seq) -> Self {
        let mut bytes = [0u8; 16];
        bytes[0..4].copy_from_slice(&Self::NAMESPACE);
        bytes[4..8].copy_from_slice(&shard_id.get().to_be_bytes());
        bytes[8..16].copy_from_slice(&seq.get().to_be_bytes());
        // Version 8 in the high nibble of byte 6.
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        // RFC 4122 variant in the top two bits of byte 8.
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        Self(bytes)
    }

    /// Raw UUID bytes.
    pub const fn as_bytes(self) -> [u8; 16] {
        self.0
    }
}

impl fmt::Display for TxnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let b = &self.0;
        write!(
            f,
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13],
            b[14], b[15]
        )
    }
}
