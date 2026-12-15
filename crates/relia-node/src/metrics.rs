//! Lightweight Prometheus metrics for the MVP node.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use relia_core::{CommandResponse, EventEnvelope, EventPayload, OrderState, State};
use relia_store::ApplyObserver;

/// Node counters and gauges.
#[derive(Debug, Default)]
pub struct NodeMetrics {
    pub commands_ok: AtomicU64,
    pub commands_rejected: AtomicU64,
    pub quote_ticks: AtomicU64,
    pub auth_failures: AtomicU64,
    pub stopouts: AtomicU64,
    pub nbp_writeoffs: AtomicU64,
    pub wal_entries: AtomicU64,
    pub last_seq: AtomicU64,
    pub raft_last_applied: AtomicU64,
    pub positions_open: AtomicU64,
    pub orders_open: AtomicU64,
    rejections: Mutex<BTreeMap<String, u64>>,
}

impl NodeMetrics {
    /// Record a rejection code.
    pub fn record_rejection(&self, code: &str) {
        if let Ok(mut map) = self.rejections.lock() {
            *map.entry(code.to_string()).or_insert(0) += 1;
        }
    }

    /// Render Prometheus text format.
    pub fn render(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "# TYPE engine_commands_total counter");
        let _ = writeln!(
            out,
            "engine_commands_total{{result=\"ok\"}} {}",
            self.commands_ok.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "engine_commands_total{{result=\"rejected\"}} {}",
            self.commands_rejected.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_rejections_total counter");
        if let Ok(map) = self.rejections.lock() {
            for (code, count) in map.iter() {
                let _ = writeln!(out, "engine_rejections_total{{reason=\"{code}\"}} {count}");
            }
        }
        let _ = writeln!(out, "# TYPE engine_stopouts_total counter");
        let _ = writeln!(
            out,
            "engine_stopouts_total {}",
            self.stopouts.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_positions_open gauge");
        let _ = writeln!(
            out,
            "engine_positions_open {}",
            self.positions_open.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_orders_open gauge");
        let _ = writeln!(
            out,
            "engine_orders_open {}",
            self.orders_open.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE wal_entries gauge");
        let _ = writeln!(
            out,
            "wal_entries {}",
            self.wal_entries.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE raft_last_applied gauge");
        let _ = writeln!(
            out,
            "raft_last_applied {}",
            self.raft_last_applied.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE ticks_ingested_total counter");
        let _ = writeln!(
            out,
            "ticks_ingested_total {}",
            self.quote_ticks.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE auth_failures_total counter");
        let _ = writeln!(
            out,
            "auth_failures_total {}",
            self.auth_failures.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE nbp_writeoffs_total counter");
        let _ = writeln!(
            out,
            "nbp_writeoffs_total {}",
            self.nbp_writeoffs.load(Ordering::Relaxed)
        );
        out
    }
}

impl ApplyObserver for NodeMetrics {
    fn on_apply(
        &self,
        response: &CommandResponse,
        events: &[EventEnvelope],
        state: &State,
        log_index: u64,
    ) {
        if let Some(code) = response.code {
            self.commands_rejected.fetch_add(1, Ordering::Relaxed);
            self.record_rejection(code.as_str());
        } else {
            self.commands_ok.fetch_add(1, Ordering::Relaxed);
        }
        for event in events {
            match &event.payload {
                EventPayload::StopOutExecuted { .. } => {
                    self.stopouts.fetch_add(1, Ordering::Relaxed);
                }
                EventPayload::NbpWriteOff { .. } => {
                    self.nbp_writeoffs.fetch_add(1, Ordering::Relaxed);
                }
                _ => {}
            }
        }
        self.last_seq.store(state.last_seq.get(), Ordering::Relaxed);
        self.raft_last_applied.store(log_index, Ordering::Relaxed);
        refresh_gauges(self, state);
    }
}

pub(crate) fn refresh_gauges(metrics: &NodeMetrics, state: &State) {
    let positions: usize = state.accounts.values().map(|a| a.positions.len()).sum();
    let orders_open = state
        .orders
        .values()
        .filter(|o| matches!(o.state, OrderState::Accepted | OrderState::PartiallyFilled))
        .count();
    metrics
        .positions_open
        .store(positions as u64, Ordering::Relaxed);
    metrics
        .orders_open
        .store(orders_open as u64, Ordering::Relaxed);
}
