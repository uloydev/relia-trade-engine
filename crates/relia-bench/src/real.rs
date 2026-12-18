//! Local disposable-voter driver. One logical operation per offered slot, not one lifecycle per slot.
//! `relia-bench real-local mixed|markets RATE COUNT RUN_ID NEW_OUT_DIR URL [URL URL]`.
//! Use a unique public run ID, new directory, explicit disposable password (`LOADGEN_PASSWORD`),
//! and one or three distinct HTTP loopback literals (initial leader first). No order warmup.
//! Output after drain: `slot-ledger.jsonl`, `histograms.json`, then checksum-bearing `summary.json`.
//! Scheduled time is an absolute offset from `metadata.t0_monotonic_ns`; issue is Hyper submit,
//! not a socket write. `first_reply_ns` is the first complete body, even a NOT_LEADER reply;
//! `complete_ns` is the final attempt's complete body, null on no final reply. An HTTP status
//! alone is not an ACK. `ok` requires semantic validation. Local reads are not linearizable.
//! The ledger records transport ambiguity, not proof of commit. Reconcile writes on stopped copies.

use crate::client::real::{voter, Observation, Voters, MAX_ATTEMPTS, SLOT_BUDGET};
use crate::real_workload::{Lane, Setup};
use crate::report::{histogram, write_json};
use crate::{affinities, clock_ns, elapsed_ns, wait_until, LIMIT, MAX_COUNT};
use bytes::Bytes;
use rustix::time::ClockId;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::{Id, JoinError, JoinSet};

const USAGE: &str = "usage: relia-bench real-local mixed|markets RATE COUNT RUN_ID NEW_OUT_DIR http://127.0.0.1:PORT [LOOPBACK_VOTER_2 LOOPBACK_VOTER_3] (set LOADGEN_PASSWORD)";
const ENDPOINTS: [&str; 10] = [
    "fresh_market",
    "fresh_protected_market",
    "fresh_limit",
    "replay",
    "modify",
    "cancel",
    "local_quotes",
    "local_account",
    "local_positions",
    "linearizable_read",
];

struct Config {
    markets: bool,
    rate: u32,
    count: u32,
    run: String,
    out: PathBuf,
    voters: Vec<SocketAddr>,
}

impl Config {
    fn parse(args: &[String]) -> Result<Self, &'static str> {
        let [profile, rate, count, run, out, bases @ ..] = args else {
            return Err(USAGE);
        };
        let markets = match profile.as_str() {
            "markets" => true,
            "mixed" => false,
            _ => return Err(USAGE),
        };
        let rate = rate
            .parse()
            .ok()
            .filter(|n| (1..=10_000).contains(n))
            .ok_or(USAGE)?;
        let count = count
            .parse()
            .ok()
            .filter(|n| (1..=MAX_COUNT).contains(n))
            .ok_or(USAGE)?;
        if !(1..=64).contains(&run.len())
            || !run
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            || !matches!(bases.len(), 1 | 3)
            || out.is_empty()
        {
            return Err(USAGE);
        }
        let voters = bases
            .iter()
            .map(|base| voter(base))
            .collect::<Result<Vec<_>, _>>()?;
        if voters.iter().collect::<HashSet<_>>().len() != voters.len() {
            return Err("duplicate_voter");
        }
        Ok(Self {
            markets,
            rate,
            count,
            run: run.to_owned(),
            out: out.into(),
            voters,
        })
    }
}

#[derive(Default)]
struct Row {
    slot: u32,
    scheduled_ns: u64,
    admission_ns: Option<u64>,
    start_ns: Option<u64>,
    terminal_ns: Option<u64>,
    lane: Option<u16>,
    endpoint: Option<&'static str>,
    method: Option<hyper::Method>,
    path: Option<String>,
    body: Bytes,
    request_id: Option<String>,
    key: Option<String>,
    placement_key: Option<String>,
    side: Option<&'static str>,
    attempts: Vec<Observation>,
    outcome: &'static str,
    error: Option<&'static str>,
    order_id: Option<u64>,
    deal_id: Option<u64>,
    order_sha256: Option<String>,
    observed_order_id: Option<u64>,
    observed_deal_id: Option<u64>,
}

impl Row {
    fn planned(slot: u32, rate: u32) -> Self {
        Self {
            slot,
            scheduled_ns: u64::from(slot) * 1_000_000_000 / u64::from(rate),
            outcome: "unissued",
            ..Self::default()
        }
    }
    fn issue(&self) -> Option<u64> {
        self.attempts.first().map(|a| a.issue_ns)
    }
    fn complete(&self) -> Option<u64> {
        self.attempts.last().and_then(|a| a.reply_ns)
    }
    fn ambiguity(&self) -> &'static str {
        if self.outcome == "task_error" {
            return "unknown_task_state";
        }
        if self.attempts.is_empty() {
            return "not_submitted";
        }
        if self.method == Some(hyper::Method::GET) {
            return "read_only";
        }
        let uncertain = self.attempts.iter().any(|a| {
            !matches!(
                a.result,
                "connect_failure" | "auth_rejected" | "not_leader" | "full_reply"
            ) && !a.http_status.is_some_and(|s| (400..500).contains(&s))
        });
        if self.outcome == "ok" {
            if uncertain {
                "resolved_same_key"
            } else if self.endpoint == Some("replay") {
                "validated_replay"
            } else {
                "validated_ack"
            }
        } else if uncertain
            || self.observed_order_id.is_some()
            || self
                .attempts
                .last()
                .is_some_and(|a| a.http_status == Some(200))
        {
            "unresolved_possible_commit"
        } else {
            "no_ack_rejected_or_not_sent"
        }
    }
}

struct Job {
    voters: Voters,
    setup: Setup,
    markets: bool,
    run: String,
    t0: Instant,
}

impl Job {
    async fn issue(
        &self,
        row: &mut Row,
        lane: &mut Lane,
        lane_id: u16,
    ) -> Result<(), &'static str> {
        row.start_ns = Some(elapsed_ns(self.t0, Instant::now()));
        let op = lane.next(&self.setup, self.markets, &self.run, lane_id, row.slot)?;
        if !op.payload.is_null() {
            row.body = Bytes::from(serde_json::to_vec(&op.payload).map_err(|_| "invalid_payload")?);
        }
        let deadline = self.t0 + Duration::from_nanos(row.scheduled_ns) + SLOT_BUDGET;
        let reply = self
            .voters
            .execute(&op, &row.body, self.t0, deadline, &mut row.attempts)
            .await;
        let result = reply.and_then(|v| {
            row.observed_order_id = v["order"]["order_id"].as_u64();
            row.observed_deal_id = v["order"]["deal_id"].as_u64();
            lane.accept(&self.setup, &op, &v)
        });
        row.request_id = Some(op.request_id);
        row.key = op.key;
        row.placement_key = op.placement_key;
        row.method = Some(op.method);
        row.path = Some(op.path);
        row.endpoint = Some(op.endpoint);
        row.side = op.side;
        if let Some(ack) = result? {
            row.order_id = Some(ack.order_id);
            row.deal_id = ack.deal_id;
            row.order_sha256 = Some(ack.order_sha256);
        }
        Ok(())
    }
}

type Done = (Row, Lane);
fn collect(
    result: Result<(Id, Done), JoinError>,
    leases: &mut HashMap<Id, (usize, u16)>,
    free: &mut Vec<(u16, Lane)>,
    rows: &mut [Row],
) {
    match result {
        Ok((id, (row, lane))) => {
            let (i, n) = leases
                .remove(&id)
                .expect("one tracked lease per joined task");
            free.push((n, lane));
            rows[i] = row;
        }
        Err(err) => {
            let (i, n) = leases
                .remove(&err.id())
                .expect("one tracked lease per failed task");
            rows[i].outcome = "task_error";
            rows[i].error = Some("missing_attempt_evidence");
            free.push((n, Lane::default()));
        }
    }
}

async fn measure(cfg: &Config, rows: &mut [Row], meta: &mut Value) -> Result<(), &'static str> {
    let email = std::env::var("LOADGEN_EMAIL").unwrap_or_else(|_| "trader@relia.local".to_owned());
    let password = std::env::var("LOADGEN_PASSWORD").map_err(|_| "missing_LOADGEN_PASSWORD")?;
    let (voters, setup) = Voters::prepare(&cfg.voters, &cfg.run, &email, &password).await?;
    let mut tasks = JoinSet::new();
    let mut leases = HashMap::with_capacity(usize::from(LIMIT));
    let mut free: Vec<_> = (1..=LIMIT).rev().map(|n| (n, Lane::default())).collect();
    let affinity = affinities().map_err(|_| "cannot_read_start_affinity")?;
    let cpu = clock_ns(ClockId::ProcessCPUTime);
    let unix_ns = clock_ns(ClockId::Realtime);
    let mono_ns = clock_ns(ClockId::Monotonic);
    let t0 = Instant::now();
    voters.start(t0)?;
    let job = Arc::new(Job {
        voters,
        setup,
        markets: cfg.markets,
        run: cfg.run.clone(),
        t0,
    });
    let mut peak = 0usize;
    for i in 0..rows.len() {
        wait_until(t0 + Duration::from_nanos(rows[i].scheduled_ns));
        while let Some(r) = tasks.try_join_next_with_id() {
            collect(r, &mut leases, &mut free, rows);
        }
        let Some((n, mut lane)) = free.pop() else {
            rows[i].outcome = "dropped";
            rows[i].terminal_ns = Some(elapsed_ns(t0, Instant::now()));
            continue;
        };
        let mut row = Row::planned(i as u32, cfg.rate);
        row.admission_ns = Some(elapsed_ns(t0, Instant::now()));
        row.lane = Some(n);
        rows[i].admission_ns = row.admission_ns;
        rows[i].lane = row.lane;
        let job = job.clone();
        let id = tasks
            .spawn(async move {
                match job.issue(&mut row, &mut lane, n).await {
                    Ok(()) => row.outcome = "ok",
                    Err(e) => {
                        row.error = Some(e);
                        row.outcome = match row.attempts.last() {
                            None => "unissued",
                            Some(a) if a.reply_ns.is_none() => "transport_error",
                            Some(a) if a.http_status == Some(200) => "invalid_response",
                            _ => "http_error",
                        };
                    }
                }
                row.terminal_ns = Some(elapsed_ns(t0, Instant::now()));
                (row, lane)
            })
            .id();
        leases.insert(id, (i, n));
        peak = peak.max(leases.len());
    }
    while let Some(r) = tasks.join_next_with_id().await {
        collect(r, &mut leases, &mut free, rows);
    }
    let wall = elapsed_ns(t0, Instant::now());
    let cpu_ns = clock_ns(ClockId::ProcessCPUTime) - cpu;
    meta["drain_unix_ns"] = json!(clock_ns(ClockId::Realtime));
    meta["t0_monotonic_ns"] = json!(mono_ns);
    meta["t0_unix_ns"] = json!(unix_ns);
    meta["connections"] = json!(job.voters.connections());
    meta["peak_held_permits"] = json!(peak);
    meta["cpu"] = json!({"process_cpu_ns":cpu_ns,"timed_wall_ns":wall,"percent_one_cpu":100.0*cpu_ns as f64/wall.max(1) as f64,
        "threads_start":affinity,"threads_end":affinities().map_err(|_|"cannot_read_end_affinity")?});
    Ok(())
}

#[derive(Default)]
struct Population {
    service: Vec<u64>,
    corrected: Vec<u64>,
}
impl Population {
    fn add(&mut self, row: &Row) {
        if let (Some(i), Some(c)) = (row.issue(), row.complete()) {
            self.service.push(c - i);
            self.corrected.push(c - row.scheduled_ns);
        }
    }
    fn hist(self, supported: bool) -> io::Result<(Value, Value)> {
        fn make(mut ns: Vec<u64>) -> io::Result<(Value, Value)> {
            ns.sort_unstable();
            let p999 = ns.len().checked_sub(1).map(|i| ns[i - ns.len() / 1000]);
            let (mut stats, mut artifact) = histogram(ns)?;
            stats["p999_ns"] = json!(p999);
            artifact["exact"] = stats.clone();
            Ok((stats, artifact))
        }
        let (ss, sh) = make(self.service)?;
        let (cs, ch) = make(self.corrected)?;
        Ok((
            json!({"supported":supported,"raw_service":ss,"scheduled_to_full_response":cs}),
            json!({"supported":supported,"raw_service":sh,"scheduled_to_full_response":ch}),
        ))
    }
}

fn report(cfg: &Config, rows: &mut [Row], meta: Value) -> io::Result<Value> {
    let voters: Vec<_> = cfg.voters.iter().map(|a| format!("http://{a}")).collect();
    let mut outcomes = BTreeMap::new();
    let mut errors_by_code = BTreeMap::new();
    let mut groups: BTreeMap<_, Population> = ENDPOINTS
        .into_iter()
        .chain(["all", "fresh_order", "writes", "local_reads"])
        .map(|e| (e, Population::default()))
        .collect();
    let (mut issued, mut returned, mut ok, mut dropped, mut requests) = (0, 0, 0, 0, 0);
    let mut orders = HashSet::new();
    let mut deals = HashSet::new();
    let mut last_body = None;
    let mut last_terminal = None;
    let mut writer = BufWriter::new(File::create_new(cfg.out.join("slot-ledger.jsonl"))?);
    let mut hash = Sha256::new();
    let mut buf = Vec::new();
    let mut late = Vec::new();
    for (i, r) in rows.iter_mut().enumerate() {
        if r.slot as usize != i
            || r.scheduled_ns != Row::planned(i as u32, cfg.rate).scheduled_ns
            || r.attempts.len() > MAX_ATTEMPTS
        {
            return Err(io::Error::other("invalid slot schedule or attempt count"));
        }
        if r.outcome == "ok" && r.endpoint.is_some_and(|e| e.starts_with("fresh_")) {
            let unique_order = r.order_id.is_some_and(|id| orders.insert(id));
            let unique_deal = r.deal_id.is_none_or(|id| deals.insert(id));
            if !unique_order || !unique_deal {
                r.outcome = "invalid_response";
                r.error = Some("duplicate_fresh_identity");
            }
        }
        if let Some(t) = r.issue() {
            issued += 1;
            late.push(t - r.scheduled_ns);
        }
        requests += r.attempts.len();
        if let Some(c) = r.complete() {
            returned += 1;
            last_body = Some(last_body.map_or(c, |b: u64| b.max(c)));
        }
        if let Some(t) = r.terminal_ns {
            last_terminal = Some(last_terminal.map_or(t, |b: u64| b.max(t)));
        }
        *outcomes.entry(r.outcome).or_insert(0usize) += 1;
        if let Some(err) = r.error {
            *errors_by_code.entry(err).or_insert(0usize) += 1;
        }
        if r.outcome == "ok" {
            ok += 1;
            let ep = r
                .endpoint
                .ok_or_else(|| io::Error::other("successful row missing endpoint"))?;
            groups
                .get_mut(ep)
                .ok_or_else(|| io::Error::other("unknown endpoint"))?
                .add(r);
            groups.get_mut("all").unwrap().add(r);
            groups
                .get_mut(if ep.starts_with("local_") {
                    "local_reads"
                } else {
                    "writes"
                })
                .unwrap()
                .add(r);
            if ep.starts_with("fresh_") {
                groups.get_mut("fresh_order").unwrap().add(r);
            }
        }
        dropped += usize::from(r.outcome == "dropped");
        let mut attempts = Vec::new();
        for (j, a) in r.attempts.iter().enumerate() {
            let mut v = json!(a);
            v["voter"] = json!(voters[a.voter_index]);
            v["attempt"] = json!(j + 1);
            attempts.push(v);
        }
        let payload: Value = if r.body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&r.body)?
        };
        let value = json!({"run_id":cfg.run,"slot":r.slot,"lane":r.lane,"endpoint":r.endpoint,"method":r.method.as_ref().map(|m|m.as_str()),
            "path":r.path,"payload":payload,"side":r.side,"request_id":r.request_id,"idempotency_key":r.key,"placement_key":r.placement_key,
            "scheduled_ns":r.scheduled_ns,"admission_ns":r.admission_ns,"start_ns":r.start_ns,"issue_ns":r.issue(),
            "first_reply_ns":r.attempts.iter().find_map(|a|a.reply_ns),"complete_ns":r.complete(),"terminal_ns":r.terminal_ns,
            "http_status":r.attempts.last().and_then(|a|a.http_status),"attempts":attempts,"outcome":r.outcome,"error":r.error,
            "order_id":r.order_id,"deal_id":r.deal_id,"order_sha256":r.order_sha256,"observed_order_id":r.observed_order_id,
            "observed_deal_id":r.observed_deal_id,"ambiguity":r.ambiguity()});
        buf.clear();
        serde_json::to_writer(&mut buf, &value)?;
        buf.push(b'\n');
        writer.write_all(&buf)?;
        hash.update(&buf);
    }
    writer.flush()?;
    writer.get_ref().sync_all()?;
    let mut stats = json!({});
    let mut hists = json!({});
    for (e, p) in groups {
        let (s, h) = p.hist(e != "linearizable_read")?;
        stats[e] = s;
        hists[e] = h;
    }
    let population="validated logical operations only; first Hyper submission or scheduled instant to final full HTTP body before validation; includes bounded retries and backoff";
    write_json(
        &cfg.out,
        "histograms.json",
        &json!({"schema_version":1,"mode":"real-local","run_id":cfg.run,"unit":"ns","population":population,
        "range_columns":["low_inclusive_ns","high_inclusive_ns","count"],"endpoints":hists}),
    )?;
    let mixed_coverage = cfg.markets
        || ENDPOINTS[..9].iter().all(|e| {
            stats[*e]["raw_service"]["count"]
                .as_u64()
                .is_some_and(|n| n > 0)
        });
    let summary = json!({"schema_version":1,"mode":"real-local","profile":if cfg.markets {"markets"}else{"mixed"},"run_id":cfg.run,
        "planned":cfg.count,"issued":issued,"http_attempts":requests,"returned":returned,"validated":ok,"dropped":dropped,
        "errors":rows.len()-ok-dropped,"outcomes":outcomes,"errors_by_code":errors_by_code,"last_full_reply_ns":last_body,"elapsed_ns":last_terminal,
        "achieved_rps":last_terminal.filter(|t|*t!=0).map(|t|ok as f64*1e9/t as f64),"rate_basis":"validated operations / schedule origin through last terminal observation (includes drain)",
        "client_rows_ok":ok==rows.len() && meta["stop_reason"].is_null(),"mixed_coverage":mixed_coverage,"endpoints":stats,"histogram_population":population,
        "dispatch_lateness":histogram(late)?.0,"ledger_sha256":format!("{:x}",hash.finalize()),"metadata":meta});
    write_json(&cfg.out, "summary.json", &summary)?;
    File::open(&cfg.out)?.sync_all()?;
    Ok(summary)
}

pub(crate) async fn run(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Config::parse(args)?;
    std::fs::create_dir(&cfg.out)?;
    let mut rows: Vec<_> = (0..cfg.count).map(|n| Row::planned(n, cfg.rate)).collect();
    let mut meta = json!({"rate_per_second":cfg.rate,"in_flight_cap":LIMIT,"worker_threads":2,"max_attempts":MAX_ATTEMPTS,
        "voters":cfg.voters.iter().map(|a|format!("http://{a}")).collect::<Vec<_>>(),"slot_deadline_ms":SLOT_BUDGET.as_millis()});
    let result = measure(&cfg, &mut rows, &mut meta).await;
    meta["stop_reason"] = json!(result.err());
    let s = report(&cfg, &mut rows, meta)?;
    result?;
    if s["client_rows_ok"] != true
        || (!cfg.markets && cfg.count >= 1000 && s["mixed_coverage"] != true)
    {
        return Err("incomplete real-local measurement; see summary.json".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn real_cli_checks_every_origin_before_any_request() {
        let args = [
            "mixed",
            "200",
            "15000",
            "test",
            "new",
            "http://127.0.0.1:1314",
            "http://127.0.0.1:1315",
            "http://[::1]:1316",
        ]
        .map(str::to_owned);
        assert!(Config::parse(&args).is_ok());
        for (index, bad) in [
            (1, "10001"),
            (2, "200001"),
            (3, "run/id"),
            (6, "http://localhost:1315"),
            (6, "http://127.0.0.1:1314"),
            (7, "http://10.0.0.1:1316"),
            (7, "http://127.0.0.1:1316/path"),
        ] {
            let mut v = args.clone();
            v[index] = bad.into();
            assert!(Config::parse(&v).is_err());
        }
        assert!(Config::parse(&args[..7]).is_err());
        assert_eq!(Row::planned(14_999, 200).scheduled_ns, 74_995_000_000);
    }

    #[test]
    fn report_separates_retries_drops_and_unsupported_from_acks() {
        let out = std::env::temp_dir().join(format!("relia-real-report-{}", std::process::id()));
        std::fs::create_dir(&out).unwrap();
        let cfg = Config {
            markets: true,
            rate: 10000,
            count: 3,
            run: "test".into(),
            voters: vec!["127.0.0.1:1314".parse().unwrap()],
            out: out.clone(),
        };
        let obs = |issue, reply, status, result| Observation {
            voter_index: 0,
            issue_ns: issue,
            reply_ns: reply,
            headers_ns: None,
            http_status: status,
            result,
            terminal_ns: reply.unwrap_or(issue + 10),
            api_code: None,
        };
        let mut rows = [
            Row {
                endpoint: Some("fresh_market"),
                method: Some(hyper::Method::POST),
                key: Some("n-test-0".into()),
                placement_key: Some("n-test-0".into()),
                request_id: Some("n-test-0".into()),
                attempts: vec![
                    obs(10, None, None, "reset"),
                    obs(30, Some(60), Some(503), "not_leader"),
                    obs(70, Some(100), Some(200), "full_reply"),
                ],
                terminal_ns: Some(110),
                outcome: "ok",
                order_id: Some(1),
                deal_id: Some(2),
                ..Row::planned(0, 10000)
            },
            Row {
                outcome: "dropped",
                terminal_ns: Some(100_010),
                ..Row::planned(1, 10000)
            },
            Row {
                outcome: "transport_error",
                method: Some(hyper::Method::POST),
                terminal_ns: Some(200_111),
                attempts: vec![obs(200_100, None, None, "reset")],
                ..Row::planned(2, 10000)
            },
        ];
        let s = report(&cfg, &mut rows, json!({})).unwrap();
        let h: Value =
            serde_json::from_reader(File::open(out.join("histograms.json")).unwrap()).unwrap();
        let ledger = std::fs::read(out.join("slot-ledger.jsonl")).unwrap();
        std::fs::remove_dir_all(out).unwrap();
        let entries: Vec<Value> = std::str::from_utf8(&ledger)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(
            (
                s["validated"].as_u64(),
                s["dropped"].as_u64(),
                s["errors"].as_u64()
            ),
            (Some(1), Some(1), Some(1))
        );
        assert_eq!(s["ledger_sha256"], format!("{:x}", Sha256::digest(ledger)));
        assert_eq!(s["http_attempts"], 4);
        assert_eq!(entries[0]["ambiguity"], "resolved_same_key");
        assert_eq!(entries[0]["first_reply_ns"], 60);
        assert_eq!(entries[0]["complete_ns"], 100);
        assert_eq!(entries[1]["ambiguity"], "not_submitted");
        assert_eq!(entries[2]["ambiguity"], "unresolved_possible_commit");
        let e = &h["endpoints"];
        assert_eq!(e["fresh_market"]["raw_service"]["exact"]["p99_ns"], 90);
        assert_eq!(
            e["fresh_market"]["scheduled_to_full_response"]["exact"]["p99_ns"],
            100
        );
        assert_eq!(e["local_quotes"]["supported"], true);
        assert_eq!(e["linearizable_read"]["supported"], false);
        assert_eq!(e["linearizable_read"]["raw_service"]["exact"]["count"], 0);
    }
}
