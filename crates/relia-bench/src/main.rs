//! Synthetic responder by default; disposable voter traffic requires explicit `real-local`.

mod client;
mod real;
mod real_workload;
mod report;

use client::{Attempt, BenchClient};
use report::Slot;
use rustix::time::{clock_gettime, ClockId};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio::task::{Id, JoinError, JoinSet};

const RATE: u64 = 10_000;
const PERIOD_NS: u64 = 1_000_000_000 / RATE;
const LIMIT: u16 = 512;
const MAX_COUNT: u32 = 200_000;
const USAGE: &str = "usage: relia-bench <http://127.0.0.1:port> <run-id> <count> <new-output-dir>";

struct Config {
    base: String,
    run_id: String,
    count: u32,
    out: PathBuf,
}

impl Config {
    fn parse(args: &[String]) -> Result<Self, &'static str> {
        let [base, run_id, count, out] = args else {
            return Err(USAGE);
        };
        if !base.strip_prefix("http://127.0.0.1:").is_some_and(|p| {
            p.bytes().all(|c| c.is_ascii_digit()) && p.parse::<u16>().is_ok_and(|n| n != 0)
        }) {
            return Err("expected literal http://127.0.0.1:port");
        }
        if run_id.is_empty()
            || run_id.len() > 64
            || !run_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c))
        {
            return Err("run ID must contain 1..64 ASCII letters, digits, hyphens or underscores");
        }
        let count = count
            .parse::<u32>()
            .ok()
            .filter(|n| (1..=MAX_COUNT).contains(n))
            .ok_or("count must be in 1..=200000")?;
        Ok(Self {
            base: base.clone(),
            run_id: run_id.clone(),
            count,
            out: out.into(),
        })
    }
}

fn planned_slot(slot: u32) -> Slot {
    Slot {
        slot,
        scheduled_ns: u64::from(slot) * PERIOD_NS,
        outcome: "unissued",
        admission_ns: None,
        start_ns: None,
        issue_ns: None,
        complete_ns: None,
        terminal_ns: None,
        lane: None,
        idempotency_key: None,
        http_status: None,
        order_id: None,
        deal_id: None,
        order_sha256: None,
        side: None,
        error: None,
    }
}

fn elapsed_ns(t0: Instant, event: Instant) -> u64 {
    event.duration_since(t0).as_nanos() as u64
}

// The pacer runs on the block_on caller, never on either HTTP worker. Sleep coarsely,
// then spin through the last 80 us. Late deadlines stay anchored to the original t0.
fn wait_until(deadline: Instant) {
    const FINE: Duration = Duration::from_micros(80);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        if remaining > FINE {
            std::thread::sleep(remaining - FINE);
        } else {
            std::hint::spin_loop();
        }
    }
}

struct Done {
    start: Instant,
    terminal: Instant,
    attempt: Attempt,
}

struct Lease {
    slot: usize,
    lane: u16,
    _permit: OwnedSemaphorePermit,
}

struct Flight {
    permits: Arc<Semaphore>,
    lanes: Vec<u16>,
    leases: HashMap<Id, Lease>,
    tasks: JoinSet<Done>,
    peak: usize,
    stop: Option<&'static str>,
}

impl Flight {
    fn new(cap: u16) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(usize::from(cap))),
            lanes: (1..=cap).rev().collect(),
            leases: HashMap::with_capacity(usize::from(cap)),
            tasks: JoinSet::new(),
            peak: 0,
            stop: None,
        }
    }

    fn try_lease(&mut self, slot: usize) -> Result<Option<Lease>, &'static str> {
        let permit = match self.permits.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => return Ok(None),
            Err(TryAcquireError::Closed) => return Err("semaphore_closed"),
        };
        let lane = self.lanes.pop().ok_or("missing_free_lane")?;
        Ok(Some(Lease {
            slot,
            lane,
            _permit: permit,
        }))
    }

    fn collect(&mut self, result: Result<(Id, Done), JoinError>, slots: &mut [Slot], t0: Instant) {
        let id = match &result {
            Ok((id, _)) => *id,
            Err(err) => err.id(),
        };
        let Some(lease) = self.leases.remove(&id) else {
            self.stop.get_or_insert("untracked_task");
            return;
        };
        self.lanes.push(lease.lane);
        let row = &mut slots[lease.slot];
        let Ok((_, done)) = result else {
            row.outcome = "task_error";
            row.error = Some("task_panicked_or_cancelled");
            self.stop.get_or_insert("task_error");
            return;
        };
        let attempt = done.attempt;
        row.start_ns = Some(elapsed_ns(t0, done.start));
        row.issue_ns = Some(elapsed_ns(t0, attempt.issued_at));
        row.complete_ns = attempt.body_at.map(|t| elapsed_ns(t0, t));
        row.terminal_ns = Some(elapsed_ns(t0, done.terminal));
        row.http_status = attempt.status;
        match attempt.result {
            Ok(ack) => {
                row.outcome = "ok";
                row.order_id = Some(ack.order_id);
                row.deal_id = Some(ack.deal_id);
                row.side = Some(ack.side);
                row.order_sha256 = Some(ack.order_sha256);
                if row.idempotency_key.as_ref() != Some(&ack.key) {
                    row.outcome = "invalid_response";
                    row.error = Some("key_mismatch");
                }
            }
            Err(reason) => {
                row.outcome = if reason == "not_submitted" {
                    row.issue_ns = None;
                    "unissued"
                } else if row.complete_ns.is_none() {
                    "transport_error"
                } else if row.http_status == Some(200) {
                    "invalid_response"
                } else {
                    "http_error"
                };
                row.error = Some(reason);
            }
        }
        if let Some(reason) = row.error {
            self.stop.get_or_insert(reason);
        }
    }

    async fn pace(&mut self, client: &BenchClient, run_id: &str, slots: &mut [Slot], t0: Instant) {
        for i in 0..slots.len() {
            wait_until(t0 + Duration::from_nanos(slots[i].scheduled_ns));
            while let Some(result) = self.tasks.try_join_next_with_id() {
                self.collect(result, slots, t0);
            }
            if self.stop.is_some() {
                break;
            }
            let row = &mut slots[i];
            let lease = match self.try_lease(i) {
                Ok(Some(lease)) => lease,
                Ok(None) => {
                    row.outcome = "dropped";
                    row.terminal_ns = Some(elapsed_ns(t0, Instant::now()));
                    continue;
                }
                Err(reason) => {
                    self.stop = Some(reason);
                    break;
                }
            };
            let lane = usize::from(lease.lane);
            let slot = u64::from(row.slot);
            row.admission_ns = Some(elapsed_ns(t0, Instant::now()));
            row.idempotency_key = Some(client::order_key(run_id, lane, slot));
            row.lane = Some(lease.lane);
            let client = client.clone();
            let id = self
                .tasks
                .spawn(async move {
                    let start = Instant::now();
                    let attempt = client.place(lane, slot).await;
                    Done {
                        start,
                        terminal: Instant::now(),
                        attempt,
                    }
                })
                .id();
            // Holding the permit through collection bounds BOTH live requests and undrained tasks.
            self.leases.insert(id, lease);
            self.peak = self.peak.max(self.leases.len());
        }
        while let Some(result) = self.tasks.join_next_with_id().await {
            self.collect(result, slots, t0);
        }
    }
}

fn clock_ns(id: ClockId) -> u64 {
    let ts = clock_gettime(id);
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

fn affinities() -> io::Result<BTreeMap<String, String>> {
    std::fs::read_dir("/proc/self/task")?
        .map(|entry| {
            let entry = entry?;
            let status = std::fs::read_to_string(entry.path().join("status"))?;
            let cpus = status
                .lines()
                .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| io::Error::other("missing Cpus_allowed_list"))?;
            Ok((
                entry.file_name().to_string_lossy().into_owned(),
                cpus.to_owned(),
            ))
        })
        .collect()
}

async fn measure(
    config: &Config,
    slots: &mut [Slot],
    meta: &mut Value,
) -> Result<(), &'static str> {
    // Public fixture accepts any nonempty login. No real credentials are read or stored.
    let (client, warmup) = BenchClient::prepare(
        &config.base,
        &config.run_id,
        "bench@example.invalid",
        &config.run_id,
    )
    .await?;
    meta["warmup"] = json!(warmup);
    let threads_start = affinities().map_err(|_| "cannot_read_start_affinity")?;
    let pid = std::process::id().to_string();
    let mut flight = Flight::new(LIMIT);
    let cpu_start = clock_ns(ClockId::ProcessCPUTime);
    let t0_unix_ns = clock_ns(ClockId::Realtime);
    let t0_monotonic_ns = clock_ns(ClockId::Monotonic);
    let t0 = Instant::now();
    client.start_timing(t0)?;
    flight.pace(&client, &config.run_id, slots, t0).await;
    let timed_wall_ns = elapsed_ns(t0, Instant::now());
    let cpu_ns = clock_ns(ClockId::ProcessCPUTime) - cpu_start;
    let drain_unix_ns = clock_ns(ClockId::Realtime);
    let connections = client.connections();
    let threads_end = affinities().ok();
    meta["cpu"] = json!({"process_cpu_ns":cpu_ns, "timed_wall_ns":timed_wall_ns,
        "percent_one_cpu": 100.0 * cpu_ns as f64 / timed_wall_ns.max(1) as f64,
        "affinity_start":threads_start.get(&pid), "affinity_end":threads_end.as_ref().and_then(|m| m.get(&pid)),
        "threads_start":threads_start, "threads_end":threads_end});
    meta["t0_unix_ns"] = json!(t0_unix_ns);
    meta["t0_monotonic_ns"] = json!(t0_monotonic_ns);
    meta["drain_unix_ns"] = json!(drain_unix_ns);
    meta["connections"] = json!(connections);
    meta["peak_held_permits"] = json!(flight.peak);
    if let Some(reason) = flight.stop {
        return Err(reason);
    }
    if connections.failures != 0 {
        return Err("timed_connect_failure");
    }
    if threads_end.is_none() {
        return Err("cannot_read_end_affinity");
    }
    Ok(())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::args().nth(1).as_deref() == Some("real-local") {
        return real::run(&std::env::args().skip(2).collect::<Vec<_>>()).await;
    }
    let cfg = Config::parse(&std::env::args().skip(1).collect::<Vec<_>>())?;
    std::fs::create_dir(&cfg.out)?;
    let mut rows: Vec<_> = (0..cfg.count).map(planned_slot).collect();
    let mut meta = json!({"rate_per_second":RATE, "in_flight_cap":LIMIT, "worker_threads":2,
        "stop_reason":null});
    let result = measure(&cfg, &mut rows, &mut meta).await;
    meta["stop_reason"] = json!(result.err());
    let summary = report::write_report(&cfg.out, &cfg.run_id, rows.len(), &rows, &meta)?;
    result?;
    if summary["client_rows_ok"] != true {
        return Err("slot validation failed; see summary.json".into());
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("relia-bench: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_bounded_schedule() {
        assert_eq!(planned_slot(0).scheduled_ns, 0);
        assert_eq!(planned_slot(1).scheduled_ns, 100_000);
        let last = planned_slot(MAX_COUNT - 1);
        assert_eq!(last.scheduled_ns, 19_999_900_000);
        assert!(last.issue_ns.is_none() && last.complete_ns.is_none());
        assert_eq!(last.outcome, "unissued");
    }

    #[test]
    fn only_literal_loopback_port_and_bounded_run() {
        let args = |url: &str, id: &str, n: &str| [url, id, n, "out"].map(String::from);
        assert!(Config::parse(&args("http://127.0.0.1:8900", "test-A_1", "200000")).is_ok());
        for url in [
            "http://localhost:80",
            "https://127.0.0.1:80",
            "http://127.0.0.1:80/x",
            "http://127.0.0.1:0",
            "http://127.0.0.1:90@target",
        ] {
            assert!(Config::parse(&args(url, "run", "1")).is_err());
        }
        for (run, count) in [("bad/id", "1"), ("", "1"), ("run", "200001"), ("run", "0")] {
            assert!(Config::parse(&args("http://127.0.0.1:8900", run, count)).is_err());
        }
    }

    #[tokio::test]
    async fn failed_task_reports_only_observed_phases() {
        let t0 = Instant::now();
        for (reason, body_ns, status, outcome, issue_ns) in [
            ("not_submitted", None, None, "unissued", None),
            (
                "incomplete_or_oversize_body",
                None,
                Some(200),
                "transport_error",
                Some(12),
            ),
            ("http_error", Some(24), Some(409), "http_error", Some(12)),
            (
                "invalid_fill_id",
                Some(24),
                Some(200),
                "invalid_response",
                Some(12),
            ),
        ] {
            let mut flight = Flight::new(1);
            let mut rows = [planned_slot(0)];
            let lease = flight.try_lease(0).unwrap().unwrap();
            let result = Done {
                start: t0 + Duration::from_nanos(5),
                terminal: t0 + Duration::from_nanos(42),
                attempt: Attempt {
                    issued_at: t0 + Duration::from_nanos(12),
                    body_at: body_ns.map(|n| t0 + Duration::from_nanos(n)),
                    status,
                    result: Err(reason),
                },
            };
            let id = flight.tasks.spawn(async move { result }).id();
            flight.leases.insert(id, lease);
            let joined = flight.tasks.join_next_with_id().await.unwrap();
            flight.collect(joined, &mut rows, t0);
            assert_eq!(rows[0].start_ns, Some(5));
            assert_eq!(rows[0].issue_ns, issue_ns);
            assert_eq!(rows[0].complete_ns, body_ns);
            assert_eq!(rows[0].terminal_ns, Some(42));
            assert_eq!(rows[0].outcome, outcome);
            assert_eq!(flight.stop, Some(reason));
        }
    }

    #[tokio::test]
    async fn lane_and_permit_held_until_collection_and_panic_is_not_a_reply() {
        let mut flight = Flight::new(2);
        let mut slots: Vec<_> = (0..3).map(planned_slot).collect();
        let lease = flight.try_lease(0).unwrap().unwrap();
        let first = lease.lane;
        let id = flight.tasks.spawn(async { panic!("test-only") }).id();
        flight.leases.insert(id, lease);
        let second = flight.try_lease(1).unwrap().unwrap();
        assert_ne!(first, second.lane);
        assert!(flight.try_lease(2).unwrap().is_none());
        let res = flight.tasks.join_next_with_id().await.unwrap();
        assert!(flight.try_lease(2).unwrap().is_none());
        flight.collect(res, &mut slots, Instant::now());
        assert_eq!(flight.stop, Some("task_error"));
        assert_eq!(slots[0].outcome, "task_error");
        assert_eq!(slots[0].complete_ns, None);
        assert_eq!(slots[0].terminal_ns, None);
        assert_eq!(flight.try_lease(2).unwrap().unwrap().lane, first);
    }
}
