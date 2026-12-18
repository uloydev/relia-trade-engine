use super::super::{NodeService, QueuedMessage, WriteReply, WriteRequest, WriterMessage};
use super::Input;
use crate::metrics::NodeMetrics;
use relia_api::ApiError;
use relia_core::{Command, CommandEnvelope, CommandResponse, OrderType};
use relia_store::diagnostics::{Stage, Timer};
use relia_types::{AccountId, Qty};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

const DRAIN_ALLOWANCE: Duration = Duration::from_secs(10);
const RETAIN_PROGRESS_WINDOWS: usize = 1_024;

#[derive(Debug)]
enum Expected {
    Quote,
    Resting(AccountId),
    Fill(AccountId, Option<Qty>),
}

impl Expected {
    fn for_input(envelope: &CommandEnvelope) -> Self {
        let account = || envelope.account_id.expect("account-scoped bench command");
        match &envelope.payload {
            Command::RecordQuote { accepted: true, .. } => Self::Quote,
            Command::PlaceOrderV2 {
                order_type: OrderType::Limit,
                ..
            } => Self::Resting(account()),
            Command::PlaceOrderV2 {
                order_type: OrderType::Market,
                qty,
                ..
            } => Self::Fill(account(), Some(*qty)),
            Command::ClosePosition { qty, .. } => Self::Fill(account(), *qty),
            other => panic!("unsupported bench input: {}", other.type_name()),
        }
    }

    fn matches(&self, r: &CommandResponse) -> bool {
        if !r.is_ok() || r.idempotent_replay {
            return false;
        }
        let account_order = |account| {
            r.account_id == Some(account)
                && r.order_id.is_some()
                && r.balance.is_some()
                && r.equity.is_some()
        };
        match self {
            Self::Quote => r == &CommandResponse::accepted(),
            Self::Resting(account) => {
                account_order(*account)
                    && r.deal_id.is_none()
                    && r.fill_price.is_none()
                    && r.filled_qty.is_none()
            }
            Self::Fill(account, qty) => {
                account_order(*account)
                    && r.deal_id.is_some()
                    && r.fill_price.is_some()
                    && r.realized_pnl.is_some()
                    && r.filled_qty.is_some_and(|q| {
                        q.minor() > 0 && qty.is_none_or(|requested| q == requested)
                    })
            }
        }
    }
}

struct Pending {
    scheduled: Instant,
    issued: Instant,
    outcome: bool,
    expected: Expected,
    rx: oneshot::Receiver<Result<WriteReply, ApiError>>,
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).expect("bench duration fits u64 micros")
}

#[derive(Default)]
struct ReplyObservations {
    first: Option<Instant>,
    last: Option<Instant>,
    max_gap: Option<Duration>,
}

impl ReplyObservations {
    fn record(&mut self, observed: Instant) {
        self.first.get_or_insert(observed);
        if let Some(previous) = self.last.replace(observed) {
            self.max_gap = Some(self.max_gap.unwrap_or_default().max(observed - previous));
        }
    }
}

// One bin per microsecond below 65,536 us, then 256 bins per power of two.
struct Histogram {
    bins: Vec<u64>,
    n: u64,
    max: u64,
}

impl Histogram {
    fn new() -> Self {
        Self {
            bins: vec![0; 65_536 + 48 * 256],
            n: 0,
            max: 0,
        }
    }

    fn record(&mut self, us: u64) {
        let i = if us < 65_536 {
            us as usize
        } else {
            let power = us.ilog2();
            65_536 + (power - 16) as usize * 256 + ((us >> (power - 8)) as usize - 256)
        };
        self.bins[i] += 1;
        self.n += 1;
        self.max = self.max.max(us);
    }

    fn summary(&self) -> Value {
        if self.n == 0 {
            return Value::Null;
        }
        let rank = |permille: u128| {
            let mut remaining = (self.n as u128 * permille).div_ceil(1_000) as u64;
            for (i, &count) in self.bins.iter().enumerate() {
                if count >= remaining {
                    if i < 65_536 {
                        return i as u64;
                    }
                    let j = i - 65_536;
                    let shift = 8 + j / 256;
                    let upper = ((256 + j as u64 % 256) << shift) | ((1 << shift) - 1);
                    return upper.min(self.max);
                }
                remaining -= count;
            }
            unreachable!("histogram count mismatch")
        };
        json!({"p50":rank(500), "p95":rank(950), "p99":rank(990), "p999":rank(999), "max":self.max})
    }
}

pub(super) async fn run(
    service: &NodeService,
    inputs: impl ExactSizeIterator<Item = Input> + Send + 'static,
    rate: u32,
) -> Value {
    drive(
        service.writer_tx.clone(),
        service.metrics.clone(),
        inputs,
        rate,
        DRAIN_ALLOWANCE,
    )
    .await
}

async fn drive(
    writer: mpsc::Sender<QueuedMessage>,
    metrics: Arc<NodeMetrics>,
    inputs: impl ExactSizeIterator<Item = Input> + Send + 'static,
    rate: u32,
    drain_allowance: Duration,
) -> Value {
    let count = inputs.len();
    assert!(count > 0, "bench requires inputs");
    assert!(
        (1..=1_000_000_000).contains(&rate),
        "invalid input rate {rate}"
    );
    let offset = move |slot: usize| Duration::from_secs(slot as u64) / rate;
    let capacity = writer.max_capacity();
    let (samples, mut replies) = mpsc::channel::<Pending>(capacity);
    let mut lag = Histogram::new();
    let mut issued_latency = Histogram::new();
    let mut scheduled_latency = Histogram::new();
    let issued_count = Arc::new(AtomicU64::new(0));
    let ack_count = AtomicU64::new(0);
    let stop: Arc<OnceLock<Value>> = Arc::default();
    let load = |v: &AtomicU64| v.load(Ordering::Relaxed);
    let applied_before = load(&metrics.commands_ok) + load(&metrics.commands_rejected);
    let flushed_before = load(&metrics.raft_batch_commands);
    let start = Instant::now();
    let deadline = start + offset(count) + drain_allowance;
    let fail = move |stop: &OnceLock<Value>, kind: &str, slot: usize, detail: String| {
        stop.get_or_init(|| {
            let elapsed = start.elapsed();
            json!({"kind":kind,"slot":slot,"elapsed_micros":micros(elapsed),"detail":detail,
                "scheduled_at_stop":scheduled_by(elapsed,rate,count)})
        });
    };

    // Tokio timers have millisecond granularity, the entire input interval at 1,000/s.
    let producer_stop = stop.clone();
    let producer_issued = issued_count.clone();
    let producer_metrics = metrics.clone();
    let producer = tokio::task::spawn_blocking(move || {
        let mut peak_depth = 0;
        let mut late_slots = 0;
        let mut drops = 0;
        let mut last_issue = None;
        for (index, input) in inputs.enumerate() {
            let slot = index + 1;
            let scheduled = start + offset(slot);
            std::thread::sleep(scheduled.saturating_duration_since(Instant::now()));
            if producer_stop.get().is_some() {
                break;
            }
            if Instant::now() >= deadline {
                fail(&producer_stop, "producer_deadline", slot, String::new());
                break;
            }
            let expected = Expected::for_input(&input.envelope);
            let sample = match samples.try_reserve() {
                Ok(permit) => permit,
                Err(e) => {
                    fail(
                        &producer_stop,
                        "sampler_admission",
                        slot,
                        format!("{e}; writer remaining slots={}", writer.capacity()),
                    );
                    drops += 1;
                    break;
                }
            };
            let permit = {
                let _scope = Timer::scope(Stage::QueueReserve, None, 1);
                match writer.try_reserve() {
                    Ok(permit) => permit,
                    Err(e) => {
                        fail(&producer_stop, "writer_admission", slot, e.to_string());
                        drops += 1;
                        break;
                    }
                }
            };
            let (tx, rx) = oneshot::channel();
            let request = WriteRequest {
                ts_micros: input.envelope.issued_at_micros,
                envelope: input.envelope,
                response: tx,
            };
            let message = WriterMessage::Command(Box::new(request));
            // Sole benchmark producer. Every increase of the gauge is seen here, even between samples.
            let depth = producer_metrics
                .command_queue_depth
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            peak_depth = peak_depth.max(depth);
            let issued = Instant::now();
            producer_issued.store(slot as u64, Ordering::Relaxed);
            permit.send(QueuedMessage {
                message,
                queued: Timer::start(),
            });
            sample.send(Pending {
                scheduled,
                issued,
                outcome: input.outcome,
                expected,
                rx,
            });
            let delay = issued - scheduled;
            lag.record(micros(delay));
            late_slots += usize::from(delay >= offset(1));
            last_issue = Some(issued);
        }
        (peak_depth, drops, lag, late_slots, last_issue)
    });

    let mut last_log_index = 0;
    let mut observations = ReplyObservations::default();
    let mut terminal = 0usize;
    let mut reply_after_deadline = false;
    let mut errors = 0;
    let mut rejects = 0;
    let drain = async {
        while let Some(p) = replies.recv().await {
            let slot = terminal + 1;
            let reply = p.rx.await;
            let observed = Instant::now();
            if observed > deadline {
                reply_after_deadline = true;
                fail(&stop, "reply_deadline", slot, String::new());
                break;
            }
            terminal += 1;
            let reply = match reply {
                Ok(reply) => reply,
                Err(e) => {
                    errors += 1;
                    fail(&stop, "lost_reply", slot, e.to_string());
                    continue;
                }
            };
            observations.record(observed);
            let (response, log_id) = match reply {
                Ok(result) => result,
                Err(e) => {
                    errors += 1;
                    fail(&stop, "writer_error", slot, format!("{e:?}"));
                    continue;
                }
            };
            if !response.is_ok() {
                rejects += 1;
                fail(&stop, "rejected", slot, format!("{:?}", response.code));
                continue;
            }
            if log_id.index == 0 || log_id.index < last_log_index {
                errors += 1;
                fail(
                    &stop,
                    "non_fifo_log_id",
                    slot,
                    format!("{log_id} after index {last_log_index}"),
                );
                continue;
            }
            if !p.expected.matches(&response) {
                errors += 1;
                fail(
                    &stop,
                    "unexpected_response",
                    slot,
                    format!("expected {:?}, got {response:?}", p.expected),
                );
                continue;
            }
            last_log_index = log_id.index;
            ack_count.fetch_add(1, Ordering::Relaxed);
            if p.outcome {
                issued_latency.record(micros(observed - p.issued));
                scheduled_latency.record(micros(observed - p.scheduled));
            }
        }
    };
    // Actual sampling windows (not nominal tick times): a delayed sampler must not invent history.
    let mut progress = VecDeque::new();
    let mut earlier_windows = 0;
    let mut previous = [0; 4];
    let mut previous_elapsed = Duration::ZERO;
    let mut sample = || {
        let ack = load(&ack_count);
        let applied =
            load(&metrics.commands_ok) + load(&metrics.commands_rejected) - applied_before;
        let issued = load(&issued_count);
        let elapsed = start.elapsed();
        let scheduled = scheduled_by(elapsed, rate, count);
        let current = [scheduled, issued, ack, applied];
        let [s, i, a, p] = std::array::from_fn(|n| current[n] - previous[n]);
        let row = json!({"elapsed_us":micros(elapsed), "window_micros":micros(elapsed - previous_elapsed),
            "scheduled":s,"issued":i,"acknowledged":a,"applied":p,"outstanding":issued-ack,
            "flushed_inputs_total":load(&metrics.raft_batch_commands)-flushed_before,"queue_depth":load(&metrics.command_queue_depth)});
        println!("driver_progress={row}");
        if progress.len() == RETAIN_PROGRESS_WINDOWS {
            progress.pop_front();
            earlier_windows += 1;
        }
        progress.push_back(row);
        previous = current;
        previous_elapsed = elapsed;
        current
    };
    let drained = {
        let timeout = tokio::time::timeout_at(deadline.into(), drain);
        tokio::pin!(timeout);
        let sec = Duration::from_secs(1);
        let mut interval = tokio::time::interval_at((start + sec).into(), sec);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                r = &mut timeout => break r,
                _ = interval.tick() => { sample(); }
            }
        }
    };
    if drained.is_err() {
        fail(&stop, "drain_deadline", terminal + 1, String::new());
    }
    replies.close();
    let producer = producer.await;
    let [scheduled_due, issued, ack, applied] = sample();
    let (peak_depth, drops, lag, late_slots, last_issue) = match producer {
        Ok((peak, drops, lag, late, last)) => {
            (Some(peak), Some(drops), lag.summary(), Some(late), last)
        }
        Err(e) => {
            fail(&stop, "producer_task", issued as usize + 1, e.to_string());
            (None, None, Value::Null, None, None)
        }
    };
    if ack != count as u64 || applied != count as u64 || scheduled_latency.n == 0 {
        fail(&stop, "incomplete_counts", terminal + 1, format!("planned={count}, issued={issued}, acknowledged={ack}, applied={applied}, outcomes={}",scheduled_latency.n));
    }
    let complete = stop.get().is_none();
    let span = observations.last.map(|t| t - start);
    json!({
        "complete": complete,
        "stop_cause": stop.get().cloned().unwrap_or_else(|| json!({"kind":"completed"})),
        "drain_exit": if drained.is_err() || reply_after_deadline {"deadline"} else {"all_issued_receivers_resolved"},
        "target_inputs_per_sec": rate,
        "inputs_planned":count, "inputs_scheduled":scheduled_due, "inputs_issued":issued,
        "inputs_acknowledged":ack, "inputs_completed":ack, "inputs_applied":applied,
        "inputs_outstanding":issued-ack, "pending_replies":issued-terminal as u64,
        "inputs_not_issued": count as u64-issued,
        "errors":errors, "drops":drops, "rejects":rejects,
        "input_progress_samples": progress, "earlier_windows_streamed_only":earlier_windows,
        "progress_semantics":"actual window deltas; scheduled=slots due, acknowledged=validated successful replies, applied=apply-observer successes+rejects, outstanding=issued minus acknowledged at window end",
        "peak_writer_queue_depth":peak_depth, "writer_channel_capacity":capacity,
        "schedule_span_micros": micros(offset(count)),
        "completion_span_micros": span.map(micros),
        "drain_micros": observations.last.zip(last_issue).and_then(|(r,i)| r.checked_duration_since(i)).map(micros),
        "deadline_micros": micros(deadline - start),
        "avg_completed_inputs_per_sec":span.filter(|_| complete).map(|s| ack as f64 / s.as_secs_f64()),
        "inputs_late_by_at_least_one_slot": late_slots,
        "scheduling_lag_micros": lag,
        "outcome_replies": issued_latency.n,
        "time_to_first_reply_observation_micros":observations.first.map(|t| micros(t-start)),
        "max_consecutive_reply_observation_gap_micros":observations.max_gap.map(micros),
        "elapsed_since_last_observation_at_final_sample_micros":span.map(|t|micros(previous_elapsed.saturating_sub(t))),
        "timing_scope":if complete {"complete_input_stream"} else {"partial_observations_only"},
        "percentiles":"nearest-rank microseconds; exact below 65536 us, otherwise upper bound (256 bins/octave); max exact",
        "clock":"driver schedule and enqueue to FIFO observation of post-apply writer reply; not HTTP or public commit latency",
        "outcome_issued_to_applied_reply_micros": issued_latency.summary(),
        "outcome_scheduled_to_applied_reply_micros": scheduled_latency.summary(),
    })
}

fn scheduled_by(elapsed: Duration, rate: u32, count: usize) -> u64 {
    // offset(slot) truncates to nanoseconds. Invert that same schedule at the sample boundary.
    (((elapsed.as_nanos() + 1) * u128::from(rate) - 1) / 1_000_000_000).min(count as u128) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use relia_types::{Price, ShardId, SymbolId, TenantId};

    fn quotes() -> Vec<Input> {
        (1..=3)
            .map(|seq| Input {
                envelope: CommandEnvelope {
                    v: relia_core::COMMAND_VERSION,
                    command_id: format!("quote-{seq}"),
                    idempotency_key: String::new(),
                    tenant_id: TenantId::new(1),
                    shard_id: ShardId::new(1),
                    account_id: None,
                    issued_at_micros: seq,
                    payload: Command::RecordQuote {
                        symbol_id: SymbolId::new(1),
                        bid: Price::try_new(100, 2).unwrap(),
                        ask: Price::try_new(101, 2).unwrap(),
                        quote_seq: seq,
                        source_ts_micros: seq,
                        accepted: true,
                    },
                },
                outcome: seq == 2,
            })
            .collect()
    }

    #[tokio::test]
    async fn admits_fifo_before_first_reply_and_counts_only_tagged_samples() {
        let (writer, mut queue) = mpsc::channel::<QueuedMessage>(3);
        let metrics = Arc::<NodeMetrics>::default();
        let fake_writer = async {
            let mut responses = Vec::new();
            for seq in 1..=3 {
                let WriterMessage::Command(request) = queue.recv().await.unwrap().message else {
                    panic!("driver grouped inputs");
                };
                assert_eq!(request.ts_micros, seq);
                responses.push(request.response);
            }
            let log = openraft::LogId::new(openraft::CommittedLeaderId::new(1, 1), 2);
            metrics.commands_ok.fetch_add(3, Ordering::Relaxed);
            metrics.command_queue_depth.fetch_sub(3, Ordering::Relaxed);
            for response in responses {
                response
                    .send(Ok((CommandResponse::accepted(), log)))
                    .unwrap();
            }
        };
        let (stats, ()) = tokio::join!(
            drive(
                writer,
                metrics.clone(),
                quotes().into_iter(),
                1_000,
                DRAIN_ALLOWANCE
            ),
            fake_writer
        );
        assert_eq!(stats["complete"], true);
        assert_eq!(stats["peak_writer_queue_depth"], 3);
        assert!(stats["max_consecutive_reply_observation_gap_micros"].is_number());
        assert_eq!(stats["inputs_outstanding"], 0);
        let progress = stats["input_progress_samples"].as_array().unwrap();
        for key in ["scheduled", "issued", "acknowledged", "applied"] {
            assert_eq!(
                progress
                    .iter()
                    .map(|p| p[key].as_u64().unwrap())
                    .sum::<u64>(),
                3,
                "{key}"
            );
        }
        assert_eq!(progress.last().unwrap()["outstanding"], 0);
        assert_eq!(stats["inputs_completed"], 3);
        assert_eq!(stats["outcome_replies"], 1);
        assert_eq!(stats["schedule_span_micros"], 3_000);
        assert!(stats["completion_span_micros"].as_u64().unwrap() >= 3_000);
        assert!(stats["avg_completed_inputs_per_sec"].as_f64().unwrap() <= 1_000.0);
        assert!(
            stats["outcome_scheduled_to_applied_reply_micros"]["p99"]
                .as_u64()
                .unwrap()
                >= stats["outcome_issued_to_applied_reply_micros"]["p99"]
                    .as_u64()
                    .unwrap()
        );
    }

    #[tokio::test]
    async fn saturated_writer_invalidates_run_before_sending_dependent_inputs() {
        let (writer, _queue) = mpsc::channel(1);
        let _full = writer.clone().try_reserve_owned().unwrap();
        let metrics = Arc::<NodeMetrics>::default();
        let stats = drive(
            writer,
            metrics.clone(),
            quotes().into_iter(),
            1_000,
            DRAIN_ALLOWANCE,
        )
        .await;
        assert_eq!(stats["complete"], false);
        assert_eq!(stats["stop_cause"]["kind"], "writer_admission");
        assert_eq!(stats["stop_cause"]["slot"], 1);
        assert_eq!(stats["inputs_issued"], 0);
        assert_eq!(stats["drops"], 1);
        assert!(stats["avg_completed_inputs_per_sec"].is_null());
        assert!(stats["outcome_scheduled_to_applied_reply_micros"].is_null());
        assert_eq!(metrics.command_queue_depth.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn lost_reply_retains_acknowledged_prefix_without_full_run_rate() {
        let (writer, mut queue) = mpsc::channel::<QueuedMessage>(3);
        let metrics = Arc::<NodeMetrics>::default();
        let fake_writer = async {
            let log = openraft::LogId::new(openraft::CommittedLeaderId::new(1, 1), 2);
            for seq in 1..=3 {
                let WriterMessage::Command(request) = queue.recv().await.unwrap().message else {
                    unreachable!()
                };
                metrics.commands_ok.fetch_add(1, Ordering::Relaxed);
                if seq < 3 {
                    request
                        .response
                        .send(Ok((CommandResponse::accepted(), log)))
                        .unwrap();
                }
            }
        };
        let (stats, ()) = tokio::join!(
            drive(
                writer,
                metrics.clone(),
                quotes().into_iter(),
                1_000,
                DRAIN_ALLOWANCE
            ),
            fake_writer
        );
        assert_eq!(stats["stop_cause"]["kind"], "lost_reply");
        assert_eq!(stats["stop_cause"]["slot"], 3);
        assert_eq!(stats["inputs_acknowledged"], 2);
        assert_eq!(stats["inputs_applied"], 3);
        assert_eq!(stats["inputs_outstanding"], 1);
        assert_eq!(stats["pending_replies"], 0);
        assert_eq!(stats["errors"], 1);
        assert!(stats["outcome_scheduled_to_applied_reply_micros"]["p999"].is_number());
        assert!(stats["avg_completed_inputs_per_sec"].is_null());
    }

    #[test]
    fn nearest_rank_and_exact_max_include_outliers() {
        let mut h = Histogram::new();
        assert!(h.summary().is_null());
        for _ in 0..990 {
            h.record(2);
        }
        for _ in 0..8 {
            h.record(65_535);
        }
        h.record(65_536);
        h.record(u64::MAX);
        let result = h.summary();
        assert_eq!(result["p99"], 2);
        assert_eq!(result["p999"], 65_791);
        assert_eq!(result["max"], u64::MAX);
    }

    #[test]
    fn observation_gap_excludes_initial_wait_and_is_not_request_latency() {
        let start = Instant::now();
        let mut observations = ReplyObservations::default();
        observations.record(start + Duration::from_millis(100));
        assert_eq!(observations.max_gap, None);
        observations.record(start + Duration::from_millis(107));
        observations.record(start + Duration::from_millis(110));
        assert_eq!(
            observations.first.unwrap() - start,
            Duration::from_millis(100)
        );
        assert_eq!(observations.max_gap, Some(Duration::from_millis(7)));
    }

    #[tokio::test]
    async fn stalled_writer_reports_unobserved_work_without_waiting_forever() {
        let (writer, _queue) = mpsc::channel(3);
        let stats = drive(
            writer,
            Arc::default(),
            quotes().into_iter(),
            1_000,
            Duration::from_millis(100),
        )
        .await;
        assert_eq!(stats["stop_cause"]["kind"], "drain_deadline");
        assert_eq!(stats["stop_cause"]["slot"], 1);
        assert_eq!(stats["inputs_outstanding"], 3);
        assert_eq!(stats["pending_replies"], 3);
        assert!(stats["max_consecutive_reply_observation_gap_micros"].is_null());
        assert!(stats["avg_completed_inputs_per_sec"].is_null());
    }

    #[test]
    fn scheduled_count_inverts_truncated_slot_times_and_caps_at_plan() {
        assert_eq!(scheduled_by(Duration::from_nanos(333_333_332), 3, 2), 0);
        assert_eq!(scheduled_by(Duration::from_nanos(333_333_333), 3, 2), 1);
        assert_eq!(scheduled_by(Duration::from_secs(10), 3, 2), 2);
    }
}
