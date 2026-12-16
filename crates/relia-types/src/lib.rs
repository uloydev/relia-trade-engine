//! Relia shared types: fixed-point money, identifiers, time, and error types.
//!
//! No internal crate dependencies. No I/O. No floating point in money paths.

mod error;
mod ids;
mod money;

pub use error::{ErrorCode, Retryable, TypeError};
pub use ids::{
    AccountId, ChallengeId, DealId, GroupId, LedgerId, OrderId, Seq, ShardId, SymbolId, TenantId,
    TicketId, Timestamp, TxnId,
};
pub use money::{Money, Price, Qty, Rounding, MAX_SCALE};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seq_and_timestamp_are_checked() {
        assert_eq!(Seq::ZERO.next().unwrap(), Seq::new(1));
        assert_eq!(Seq::new(u64::MAX).next(), Err(TypeError::Overflow));
        let t = Timestamp::from_micros(1_000_000);
        assert_eq!(t.as_micros(), 1_000_000);
        assert_eq!(t.checked_add_micros(5).unwrap().as_micros(), 1_000_005);
        assert_eq!(
            Timestamp::from_micros(u64::MAX).checked_add_micros(1),
            Err(TypeError::Overflow)
        );
    }

    #[test]
    fn txn_id_is_pure_and_uuid_v8() {
        let a = TxnId::from_shard_seq(ShardId::new(0), Seq::new(9001));
        let b = TxnId::from_shard_seq(ShardId::new(0), Seq::new(9001));
        let c = TxnId::from_shard_seq(ShardId::new(0), Seq::new(9002));
        assert_eq!(a, b);
        assert_ne!(a, c);
        let bytes = a.as_bytes();
        assert_eq!(&bytes[0..4], b"RELI");
        assert_eq!(bytes[6] & 0xf0, 0x80);
        assert_eq!(bytes[8] & 0xc0, 0x80);
        let text = a.to_string();
        assert_eq!(text.len(), 36);
        assert_eq!(&text[14..15], "8");
        assert!(matches!(text.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
    }

    #[test]
    fn error_codes_map_to_http_and_retryability() {
        assert_eq!(ErrorCode::NoMoney.as_str(), "NO_MONEY");
        assert_eq!(ErrorCode::NoMoney.http_status(), 402);
        assert_eq!(ErrorCode::NoMoney.retryable(), Retryable::No);
        assert_eq!(ErrorCode::RateLimited.http_status(), 429);
        assert_eq!(ErrorCode::RateLimited.retryable(), Retryable::Yes);
        assert_eq!(ErrorCode::AuthInvalid.http_status(), 401);
        assert_eq!(ErrorCode::Internal.http_status(), 500);
        assert!(ErrorCode::DuplicateCommand.is_internal_only());
    }
}
