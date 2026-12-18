//! Opt-in, rate-limited interval traces for durable acknowledgement diagnostics.
//! Enable with `RELIA_ACK_DIAGNOSTICS=1` before startup; these samples are not a histogram.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Instant;

use openraft::LogId;

#[cfg(feature = "fresh-trace")]
pub mod fresh;

/// Closed vocabulary shared by the node and storage adapters.
#[derive(Debug, Clone, Copy)]
pub enum Stage {
    QueueReserve,
    QueueWait,
    ClientWrite,
    ResponseBuild,
    RaftConnect,
    RaftAppendRpc,
    StorageLockWait,
    StateLockWait,
    WalEncode,
    WalWrite,
    WalSync,
    CommittedMetaPersist,
    MetaSlotSync,
    SmApply,
    ResponseEncode,
    SnapshotLockHold,
    SnapshotCapture,
    SnapshotEncode,
    SnapshotWrite,
    SnapshotPublish,
    Purge,
    QuoteTick,
    AuditFlush,
    Export,
    MetricsScrape,
}

impl Stage {
    fn name(self) -> &'static str {
        match self {
            Self::QueueReserve => "queue_reserve",
            Self::QueueWait => "queue_wait",
            Self::ClientWrite => "client_write",
            Self::ResponseBuild => "response_build",
            Self::RaftConnect => "raft_connect",
            Self::RaftAppendRpc => "raft_append_rpc",
            Self::StorageLockWait => "storage_lock_wait",
            Self::StateLockWait => "state_lock_wait",
            Self::WalEncode => "wal_encode",
            Self::WalWrite => "wal_write",
            Self::WalSync => "wal_sync",
            Self::CommittedMetaPersist => "committed_meta_persist",
            Self::MetaSlotSync => "meta_slot_sync",
            Self::SmApply => "sm_apply",
            Self::ResponseEncode => "response_encode",
            Self::SnapshotLockHold => "snapshot_lock_hold",
            Self::SnapshotCapture => "snapshot_capture",
            Self::SnapshotEncode => "snapshot_encode",
            Self::SnapshotWrite => "snapshot_write",
            Self::SnapshotPublish => "snapshot_publish",
            Self::Purge => "purge",
            Self::QuoteTick => "quote_tick",
            Self::AuditFlush => "audit_flush",
            Self::Export => "export",
            Self::MetricsScrape => "metrics_scrape",
        }
    }

    fn maintenance(self) -> bool {
        matches!(
            self,
            Self::SnapshotLockHold
                | Self::SnapshotCapture
                | Self::SnapshotEncode
                | Self::SnapshotWrite
                | Self::SnapshotPublish
                | Self::Purge
                | Self::QuoteTick
                | Self::AuditFlush
                | Self::Export
                | Self::MetricsScrape
        )
    }
}

const SLOW_MICROS: u64 = 5_000;
const PERIOD_MICROS: u64 = 1_000_000;
const STAGES: usize = Stage::MetricsScrape as usize + 1;
static NEXT: [[AtomicU64; 2]; STAGES] = [const { [const { AtomicU64::new(0) }; 2] }; STAGES];
static ORIGIN: OnceLock<Instant> = OnceLock::new();
static SAMPLED: OnceLock<bool> = OnceLock::new();

fn sampled() -> bool {
    *SAMPLED.get_or_init(|| std::env::var("RELIA_ACK_DIAGNOSTICS").as_deref() == Ok("1"))
}

fn now_micros() -> Option<u64> {
    #[cfg(feature = "fresh-trace")]
    let active = fresh::active();
    #[cfg(not(feature = "fresh-trace"))]
    let active = false;
    (active || sampled()).then(|| ORIGIN.get_or_init(Instant::now).elapsed().as_micros() as u64)
}

fn admit(next: &AtomicU64, now: u64) -> bool {
    let prev = next.load(Ordering::Relaxed);
    prev <= now
        && next
            .compare_exchange(
                prev,
                now.saturating_add(PERIOD_MICROS),
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
}

fn eligible(stage: Stage, id: Option<LogId<u64>>, slow: bool) -> bool {
    slow || stage.maintenance() || id.is_none_or(|log| log.index % 64 == 0)
}

/// Process-relative monotonic timestamp. Disabled timers take no clock readings.
#[derive(Debug, Clone, Copy)]
pub struct Timer(Option<u64>);

impl Timer {
    /// Mark the start of an interval, before its Raft log ID is necessarily known.
    pub fn start() -> Self {
        Self(now_micros())
    }

    /// Stop the clock without reporting, e.g. to release a lock or await a log ID first.
    pub fn stop(self) -> Interval {
        Interval(self.0.zip(now_micros()))
    }

    /// Record a completed interval with an optional correlation ID and batch cardinality.
    pub fn finish(self, stage: Stage, id: Option<LogId<u64>>, items: usize) {
        self.stop().record(stage, id, items);
    }

    /// Record on drop, including early returns and cancelled futures.
    #[must_use]
    pub fn scope(stage: Stage, id: Option<LogId<u64>>, items: usize) -> Scope {
        Scope {
            start: Self::start(),
            stage,
            id,
            items,
        }
    }
}

/// Captured endpoints share the process's clock origin, independent of report order.
#[derive(Debug, Clone, Copy)]
pub struct Interval(Option<(u64, u64)>);

impl Interval {
    /// Emit at most one ordinary and one slow sample per stage per second per process.
    pub fn record(self, stage: Stage, id: Option<LogId<u64>>, items: usize) {
        let Some((start_micros, end_micros)) = self.0 else {
            return;
        };
        #[cfg(feature = "fresh-trace")]
        if let Some(id) = id {
            fresh::stage(stage, id, (start_micros, end_micros), items);
        }
        if !sampled() {
            return;
        }
        let elapsed_micros = end_micros.saturating_sub(start_micros);
        let slow = elapsed_micros >= SLOW_MICROS;
        if !eligible(stage, id, slow)
            || !admit(
                &NEXT[stage as usize][usize::from(slow)],
                now_micros().unwrap_or(end_micros),
            )
        {
            return;
        }
        tracing::info!(target: "relia_ack", stage = stage.name(), start_micros, elapsed_micros, slow, items,
            log_index = id.map(|log| log.index), log_term = id.map(|log| log.leader_id.term),
            log_leader = id.map(|log| log.leader_id.node_id), "ack_stage");
    }
}

/// Reports the enclosed interval even if the operation did not succeed.
#[derive(Debug)]
pub struct Scope {
    start: Timer,
    stage: Stage,
    id: Option<LogId<u64>>,
    items: usize,
}

impl Drop for Scope {
    fn drop(&mut self) {
        self.start.finish(self.stage, self.id, self.items);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::log_id_from_parts;

    #[test]
    fn samples_same_log_across_stages_and_keeps_maintenance_and_outliers() {
        for stage in [Stage::ClientWrite, Stage::WalSync, Stage::SmApply] {
            assert!(eligible(stage, Some(log_id_from_parts(64, 2)), false));
            assert!(!eligible(stage, Some(log_id_from_parts(65, 2)), false));
            assert!(eligible(stage, Some(log_id_from_parts(65, 2)), true));
        }
        assert!(eligible(
            Stage::SnapshotWrite,
            Some(log_id_from_parts(65, 2)),
            false
        ));
        assert!(eligible(Stage::QueueReserve, None, false));
    }

    #[test]
    fn enforces_spacing_even_for_simultaneous_or_older_reports() {
        let next = AtomicU64::new(0);
        assert!(admit(&next, 1));
        for now in [1, 0, PERIOD_MICROS] {
            assert!(!admit(&next, now));
        }
        assert!(admit(&next, PERIOD_MICROS + 1));
    }
}
