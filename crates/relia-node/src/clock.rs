//! Wall clock injected into the node (never used by relia-core).

use std::time::{SystemTime, UNIX_EPOCH};

use relia_core::Clock;
use relia_types::Timestamp;

/// System wall clock in microseconds since Unix epoch.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_micros(&self) -> Timestamp {
        let micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_micros())
            .unwrap_or(0);
        Timestamp::from_micros(u64::try_from(micros).unwrap_or(u64::MAX))
    }
}
