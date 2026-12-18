//! Lightweight Prometheus metrics for the MVP node.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use relia_core::{CommandResponse, EventEnvelope, EventPayload, Order, OrderState, State};
use relia_store::ApplyObserver;
use relia_types::OrderId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrderClass {
    Open,
    Pending,
    Protective,
}

#[derive(Debug, Default)]
struct GaugeState {
    classes: BTreeMap<OrderId, OrderClass>,
    positions_open: u64,
    orders_open: u64,
    pending_orders: u64,
    protective_orders: u64,
    symbols_quarantined: u64,
}

fn classify_order(order: &Order) -> Option<OrderClass> {
    match order.state {
        OrderState::Accepted | OrderState::PartiallyFilled => Some(OrderClass::Open),
        OrderState::Pending => Some(OrderClass::Pending),
        OrderState::Active if order.parent_order_id.is_some() => Some(OrderClass::Protective),
        _ => None,
    }
}

/// Node counters and gauges.
#[derive(Debug, Default)]
pub struct NodeMetrics {
    pub commands_ok: AtomicU64,
    pub commands_rejected: AtomicU64,
    pub quote_ticks: AtomicU64,
    pub auth_failures: AtomicU64,
    pub stopouts: AtomicU64,
    #[cfg(test)]
    pub(crate) margin_calls: AtomicU64,
    pub nbp_writeoffs: AtomicU64,
    pub wal_entries: AtomicU64,
    pub last_seq: AtomicU64,
    pub raft_last_applied: AtomicU64,
    pub positions_open: AtomicU64,
    pub orders_open: AtomicU64,
    pub pending_orders: AtomicU64,
    pub orders_triggered: AtomicU64,
    pub orders_expired: AtomicU64,
    pub orders_modified: AtomicU64,
    pub orders_cancelled: AtomicU64,
    pub protective_orders: AtomicU64,
    pub oco_cancelled: AtomicU64,
    pub raft_batch_flushes: AtomicU64,
    pub raft_batch_commands: AtomicU64,
    pub command_queue_depth: AtomicU64,
    pub meta_writes: AtomicU64,
    pub save_committed_calls: AtomicU64,
    pub ticks_rejected: AtomicU64,
    pub bars_closed: AtomicU64,
    pub symbols_quarantined: AtomicU64,
    pub snapshots_total: AtomicU64,
    pub snapshot_seconds_micros: AtomicU64,
    pub snapshot_last_index: AtomicU64,
    pub startup_wal_entries: AtomicU64,
    pub startup_snapshot_index: AtomicU64,
    pub raft_term: AtomicU64,
    pub raft_log_index: AtomicU64,
    pub raft_purged_index: AtomicU64,
    pub raft_snapshot_index: AtomicU64,
    pub raft_leader: AtomicU64,
    pub raft_leader_changes: AtomicU64,
    pub rate_limited: AtomicU64,
    pub bar_cache_hits: AtomicU64,
    pub bar_cache_misses: AtomicU64,
    pub audit_entries: AtomicU64,
    pub export_lag_seq: AtomicU64,
    pub(crate) http_requests: Mutex<BTreeMap<(String, u16), u64>>,
    pub(crate) http_request_micros: Mutex<BTreeMap<String, u64>>,
    pub(crate) last_observed_leader: AtomicU64,
    gauges: Mutex<GaugeState>,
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
        let _ = writeln!(out, "# TYPE engine_pending_orders gauge");
        let _ = writeln!(
            out,
            "engine_pending_orders {}",
            self.pending_orders.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_orders_triggered_total counter");
        let _ = writeln!(
            out,
            "engine_orders_triggered_total {}",
            self.orders_triggered.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_orders_expired_total counter");
        let _ = writeln!(
            out,
            "engine_orders_expired_total {}",
            self.orders_expired.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_orders_modified_total counter");
        let _ = writeln!(
            out,
            "engine_orders_modified_total {}",
            self.orders_modified.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_orders_cancelled_total counter");
        let _ = writeln!(
            out,
            "engine_orders_cancelled_total {}",
            self.orders_cancelled.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_protective_orders gauge");
        let _ = writeln!(
            out,
            "engine_protective_orders {}",
            self.protective_orders.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE engine_oco_cancelled_total counter");
        let _ = writeln!(
            out,
            "engine_oco_cancelled_total {}",
            self.oco_cancelled.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE raft_batch_flushes_total counter");
        let _ = writeln!(
            out,
            "raft_batch_flushes_total {}",
            self.raft_batch_flushes.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE raft_batch_commands_total counter");
        let _ = writeln!(
            out,
            "raft_batch_commands_total {}",
            self.raft_batch_commands.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE command_queue_depth gauge");
        let _ = writeln!(
            out,
            "command_queue_depth {}",
            self.command_queue_depth.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE meta_writes_total counter");
        let _ = writeln!(
            out,
            "meta_writes_total {}",
            self.meta_writes.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE save_committed_calls_total counter");
        let _ = writeln!(
            out,
            "save_committed_calls_total {}",
            self.save_committed_calls.load(Ordering::Relaxed)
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
        let _ = writeln!(out, "# TYPE ticks_rejected_total counter");
        let _ = writeln!(
            out,
            "ticks_rejected_total {}",
            self.ticks_rejected.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE bars_closed_total counter");
        let _ = writeln!(
            out,
            "bars_closed_total {}",
            self.bars_closed.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE symbols_quarantined gauge");
        let _ = writeln!(
            out,
            "symbols_quarantined {}",
            self.symbols_quarantined.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE snapshots_total counter");
        let _ = writeln!(
            out,
            "snapshots_total {}",
            self.snapshots_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE snapshot_seconds_micros gauge");
        let _ = writeln!(
            out,
            "snapshot_seconds_micros {}",
            self.snapshot_seconds_micros.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE snapshot_last_index gauge");
        let _ = writeln!(
            out,
            "snapshot_last_index {}",
            self.snapshot_last_index.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE startup_wal_entries gauge");
        let _ = writeln!(
            out,
            "startup_wal_entries {}",
            self.startup_wal_entries.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE startup_snapshot_index gauge");
        let _ = writeln!(
            out,
            "startup_snapshot_index {}",
            self.startup_snapshot_index.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE raft_term gauge");
        let _ = writeln!(out, "raft_term {}", self.raft_term.load(Ordering::Relaxed));
        let _ = writeln!(out, "# TYPE raft_log_index gauge");
        let _ = writeln!(
            out,
            "raft_log_index {}",
            self.raft_log_index.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE raft_purged_index gauge");
        let _ = writeln!(
            out,
            "raft_purged_index {}",
            self.raft_purged_index.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE raft_snapshot_index gauge");
        let _ = writeln!(
            out,
            "raft_snapshot_index {}",
            self.raft_snapshot_index.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE raft_leader gauge");
        let _ = writeln!(
            out,
            "raft_leader {}",
            self.raft_leader.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE raft_leader_changes_total counter");
        let _ = writeln!(
            out,
            "raft_leader_changes_total {}",
            self.raft_leader_changes.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE rate_limited_total counter");
        let _ = writeln!(
            out,
            "rate_limited_total {}",
            self.rate_limited.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE bar_cache_hits_total counter");
        let _ = writeln!(
            out,
            "bar_cache_hits_total {}",
            self.bar_cache_hits.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE bar_cache_misses_total counter");
        let _ = writeln!(
            out,
            "bar_cache_misses_total {}",
            self.bar_cache_misses.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE http_requests_total counter");
        if let Ok(map) = self.http_requests.lock() {
            for ((route, status), count) in map.iter() {
                let _ = writeln!(
                    out,
                    "http_requests_total{{route=\"{route}\",status=\"{status}\"}} {count}"
                );
            }
        }
        let _ = writeln!(out, "# TYPE http_request_seconds_sum counter");
        if let Ok(map) = self.http_request_micros.lock() {
            for (route, micros) in map.iter() {
                let secs = micros / 1_000_000;
                let frac = micros % 1_000_000;
                let _ = writeln!(
                    out,
                    "http_request_seconds_sum{{route=\"{route}\"}} {secs}.{frac:06}"
                );
            }
        }
        let _ = writeln!(out, "# TYPE audit_entries gauge");
        let _ = writeln!(
            out,
            "audit_entries {}",
            self.audit_entries.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE export_lag_seq gauge");
        let _ = writeln!(
            out,
            "export_lag_seq {}",
            self.export_lag_seq.load(Ordering::Relaxed)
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
        let mut position_delta: i64 = 0;
        let mut order_ids: Vec<OrderId> = Vec::new();
        for event in events {
            match &event.payload {
                #[cfg(test)]
                EventPayload::MarginCallTriggered { .. } => {
                    self.margin_calls.fetch_add(1, Ordering::Relaxed);
                }
                EventPayload::StopOutExecuted { .. } => {
                    self.stopouts.fetch_add(1, Ordering::Relaxed);
                }
                EventPayload::NbpWriteOff { .. } => {
                    self.nbp_writeoffs.fetch_add(1, Ordering::Relaxed);
                }
                EventPayload::OrderExpired { order_id, .. }
                | EventPayload::OrderModified { order_id, .. }
                | EventPayload::OrderCancelled { order_id, .. }
                | EventPayload::OrderAccepted { order_id, .. }
                | EventPayload::OrderFilled { order_id, .. } => {
                    if !order_ids.contains(order_id) {
                        order_ids.push(*order_id);
                    }
                    match &event.payload {
                        EventPayload::OrderExpired { .. } => {
                            self.orders_expired.fetch_add(1, Ordering::Relaxed);
                        }
                        EventPayload::OrderModified { .. } => {
                            self.orders_modified.fetch_add(1, Ordering::Relaxed);
                        }
                        EventPayload::OrderCancelled { reason, .. } => {
                            self.orders_cancelled.fetch_add(1, Ordering::Relaxed);
                            if reason == "oco_sibling" {
                                self.oco_cancelled.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        EventPayload::OrderFilled { order_id, .. }
                            if state
                                .orders
                                .get(order_id)
                                .map(|order| order.triggered)
                                .unwrap_or(false) =>
                        {
                            self.orders_triggered.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {}
                    }
                }
                EventPayload::TickRejected { .. } => {
                    self.ticks_rejected.fetch_add(1, Ordering::Relaxed);
                }
                EventPayload::BarClosed { .. } => {
                    self.bars_closed.fetch_add(1, Ordering::Relaxed);
                }
                EventPayload::PositionOpened { .. } => position_delta += 1,
                EventPayload::PositionClosed { .. } => position_delta -= 1,
                _ => {}
            }
        }
        if let Some(order_id) = response.order_id {
            if !order_ids.contains(&order_id) {
                order_ids.push(order_id);
            }
        }
        if let Ok(mut gauges) = self.gauges.lock() {
            gauges.positions_open = (gauges.positions_open as i64 + position_delta).max(0) as u64;
            for order_id in order_ids {
                if let Some(old) = gauges.classes.remove(&order_id) {
                    match old {
                        OrderClass::Open => {
                            gauges.orders_open = gauges.orders_open.saturating_sub(1);
                        }
                        OrderClass::Pending => {
                            gauges.pending_orders = gauges.pending_orders.saturating_sub(1);
                        }
                        OrderClass::Protective => {
                            gauges.protective_orders = gauges.protective_orders.saturating_sub(1);
                        }
                    }
                }
                if let Some(new) = state.orders.get(&order_id).and_then(classify_order) {
                    match new {
                        OrderClass::Open => gauges.orders_open += 1,
                        OrderClass::Pending => gauges.pending_orders += 1,
                        OrderClass::Protective => gauges.protective_orders += 1,
                    }
                    gauges.classes.insert(order_id, new);
                }
            }
            gauges.symbols_quarantined = state
                .market_states
                .values()
                .filter(|market| market.quarantined)
                .count() as u64;
            self.positions_open
                .store(gauges.positions_open, Ordering::Relaxed);
            self.orders_open
                .store(gauges.orders_open, Ordering::Relaxed);
            self.pending_orders
                .store(gauges.pending_orders, Ordering::Relaxed);
            self.protective_orders
                .store(gauges.protective_orders, Ordering::Relaxed);
            self.symbols_quarantined
                .store(gauges.symbols_quarantined, Ordering::Relaxed);
        }
        self.last_seq.store(state.last_seq.get(), Ordering::Relaxed);
        self.raft_last_applied.store(log_index, Ordering::Relaxed);
    }
}

impl NodeMetrics {
    /// Rebuild gauge caches after opening or restoring a snapshot, outside the trade path.
    pub(crate) fn init_gauges(&self, state: &State) {
        let mut gauges = self.gauges.lock().unwrap_or_else(|p| p.into_inner());
        gauges.classes.clear();
        gauges.positions_open = state
            .accounts
            .values()
            .map(|a| a.positions.len() as u64)
            .sum();
        gauges.orders_open = 0;
        gauges.pending_orders = 0;
        gauges.protective_orders = 0;
        for (order_id, order) in &state.orders {
            if let Some(class) = classify_order(order) {
                match class {
                    OrderClass::Open => gauges.orders_open += 1,
                    OrderClass::Pending => gauges.pending_orders += 1,
                    OrderClass::Protective => gauges.protective_orders += 1,
                }
                gauges.classes.insert(*order_id, class);
            }
        }
        gauges.symbols_quarantined = state
            .market_states
            .values()
            .filter(|market| market.quarantined)
            .count() as u64;
        self.positions_open
            .store(gauges.positions_open, Ordering::Relaxed);
        self.orders_open
            .store(gauges.orders_open, Ordering::Relaxed);
        self.pending_orders
            .store(gauges.pending_orders, Ordering::Relaxed);
        self.protective_orders
            .store(gauges.protective_orders, Ordering::Relaxed);
        self.symbols_quarantined
            .store(gauges.symbols_quarantined, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seed::{demo_symbols, quote_bases, synthetic_quote};
    use relia_core::{
        apply_command, Command, CommandEnvelope, OrderType, Side, State, TimeInForce,
        COMMAND_VERSION, MONEY_SCALE,
    };
    use relia_types::{
        AccountId, GroupId, Money, Price, Qty, ShardId, SymbolId, TenantId, Timestamp,
    };

    #[test]
    fn on_apply_updates_gauges_incrementally_and_init_rebuilds() {
        let ts = 1_000_000_000u64;
        let mut state = State::new(ShardId::new(0));
        for spec in demo_symbols() {
            assert!(state.add_symbol(spec));
        }
        let envelope = |id: &str, key: &str, account_id: Option<AccountId>, payload: Command| {
            CommandEnvelope {
                v: COMMAND_VERSION,
                command_id: id.into(),
                idempotency_key: key.into(),
                tenant_id: TenantId::new(1),
                shard_id: ShardId::new(0),
                account_id,
                issued_at_micros: ts,
                payload,
            }
        };
        let open = envelope(
            "m-open",
            "m:open",
            None,
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
        );
        let opened = apply_command(&mut state, &open, Timestamp::from_micros(ts), 1);
        let account_id = opened.response.account_id.unwrap();
        let deposit = envelope(
            "m-deposit",
            "m:deposit",
            Some(account_id),
            Command::Deposit {
                amount: Money::parse("10000.00", MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "test".into(),
            },
        );
        apply_command(&mut state, &deposit, Timestamp::from_micros(ts), 1);
        let base = quote_bases()
            .into_iter()
            .find(|base| base.symbol_id == SymbolId::new(1001))
            .unwrap();
        let (bid, ask, source_ts) = synthetic_quote(&base, 1, ts);
        let quote = envelope(
            "m-quote",
            "",
            None,
            Command::RecordQuote {
                symbol_id: SymbolId::new(1001),
                bid,
                ask,
                quote_seq: 1,
                source_ts_micros: source_ts,
                accepted: true,
            },
        );
        apply_command(&mut state, &quote, Timestamp::from_micros(ts), 1);
        let limit = Price::try_new(bid.minor() - 1, 5).unwrap();
        let pending = envelope(
            "m-order",
            "m:order",
            Some(account_id),
            Command::PlaceOrderV2 {
                client_order_id: "m-pending".into(),
                symbol_id: SymbolId::new(1001),
                side: Side::Buy,
                order_type: OrderType::Limit,
                qty: Qty::parse("0.01", 2).unwrap(),
                limit_price: Some(limit),
                stop_price: None,
                sl: None,
                tp: None,
                time_in_force: TimeInForce::Gtc,
                expires_at_micros: None,
            },
        );
        let outcome = apply_command(&mut state, &pending, Timestamp::from_micros(ts), 1);
        assert!(outcome.response.is_ok());

        let metrics = NodeMetrics::default();
        metrics.on_apply(&outcome.response, &outcome.events, &state, 1);
        assert_eq!(metrics.pending_orders.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.orders_open.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.positions_open.load(Ordering::Relaxed), 0);
        let rebuilt = NodeMetrics::default();
        rebuilt.init_gauges(&state);
        assert_eq!(rebuilt.pending_orders.load(Ordering::Relaxed), 1);
        assert_eq!(rebuilt.positions_open.load(Ordering::Relaxed), 0);
    }
}
