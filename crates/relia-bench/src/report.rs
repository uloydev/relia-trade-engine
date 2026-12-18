//! Post-drain artifacts. All slot times are integer nanoseconds from the pacer's schedule origin.

use hdrhistogram::Histogram;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;

const MAX_SLOTS: usize = 200_000;
const WINDOW_NS: u64 = 250_000_000;

#[derive(Debug, Serialize)]
pub(crate) struct Slot {
    pub slot: u32,
    pub scheduled_ns: u64,
    pub admission_ns: Option<u64>,
    pub start_ns: Option<u64>,
    pub issue_ns: Option<u64>,
    pub complete_ns: Option<u64>,
    pub terminal_ns: Option<u64>,
    pub lane: Option<u16>,
    pub idempotency_key: Option<String>,
    pub side: Option<&'static str>,
    pub outcome: &'static str,
    pub error: Option<&'static str>,
    pub http_status: Option<u16>,
    pub order_id: Option<u64>,
    pub deal_id: Option<u64>,
    pub order_sha256: Option<String>,
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

impl Slot {
    fn check(&self, run_id: &str, index: usize) -> io::Result<()> {
        if self.slot as usize != index || self.scheduled_ns != self.slot as u64 * 100_000 {
            return Err(invalid("missing, repeated, or unscheduled slot"));
        }
        let mut previous = self.scheduled_ns;
        for t in [
            self.admission_ns,
            self.start_ns,
            self.issue_ns,
            self.complete_ns,
            self.terminal_ns,
        ]
        .into_iter()
        .flatten()
        {
            if t < previous {
                return Err(invalid("slot phases out of order"));
            }
            previous = t;
        }
        let key_ok = match (self.lane, &self.idempotency_key) {
            (None, None) => self.issue_ns.is_none(),
            (Some(lane @ 1..=1024), Some(key)) => {
                *key == format!("k6-{run_id}-{lane}-{}", self.slot)
            }
            _ => false,
        };
        if !key_ok {
            return Err(invalid("slot lane or original idempotency key mismatch"));
        }
        if self.side.is_some_and(|s| s != "buy" && s != "sell")
            || self.order_sha256.as_ref().is_some_and(|s| {
                s.len() != 64 || !s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
        {
            return Err(invalid("invalid order identity"));
        }
        let issued = self.issue_ns.is_some();
        let complete = self.complete_ns.is_some();
        let terminal = self.terminal_ns.is_some();
        let state_ok = match self.outcome {
            "ok" => {
                self.error.is_none()
                    && self.admission_ns.is_some()
                    && self.start_ns.is_some()
                    && issued
                    && complete
                    && terminal
                    && self.http_status == Some(200)
                    && self.order_id.is_some_and(|id| id != 0)
                    && self.deal_id.is_some_and(|id| id != 0)
                    && self.order_sha256.is_some()
                    && self.side == Some(if self.slot % 2 == 0 { "buy" } else { "sell" })
            }
            "http_error" => {
                issued && complete && terminal && self.http_status.is_some_and(|s| s != 200)
            }
            "invalid_response" => issued && complete && terminal && self.http_status == Some(200),
            "transport_error" => issued && !complete && terminal,
            "dropped" => !issued && !complete && terminal && self.lane.is_none(),
            "unissued" => !issued && !complete && self.http_status.is_none(),
            // A cancelled/panicked task need not have reported any of its timestamps.
            "task_error" => !complete,
            _ => false,
        };
        if !state_ok {
            return Err(invalid("outcome lacks matching slot evidence"));
        }
        Ok(())
    }
}

fn exact_stats(samples: &mut [u64]) -> Value {
    samples.sort_unstable();
    let n = samples.len();
    // HDR equivalent-value ranges can straddle a strict gate. Gate on raw nearest ranks instead.
    json!({
        "count": n,
        "p50_ns": n.checked_sub(1).map(|i| samples[i / 2]),
        "p99_ns": n.checked_sub(1).map(|i| samples[i - n / 100]),
        "max_ns": samples.last(),
    })
}

pub(crate) fn histogram(mut samples: Vec<u64>) -> io::Result<(Value, Value)> {
    let stats = exact_stats(&mut samples);
    let high = samples.last().copied().unwrap_or(0).max(2);
    let mut hdr = Histogram::<u64>::new_with_bounds(1, high, 3).map_err(io::Error::other)?;
    for ns in samples {
        hdr.record(ns).map_err(io::Error::other)?;
    }
    let ranges: Vec<_> = hdr
        .iter_recorded()
        .map(|entry| {
            let v = entry.value_iterated_to();
            [
                hdr.lowest_equivalent(v),
                hdr.highest_equivalent(v),
                entry.count_at_value(),
            ]
        })
        .collect();
    let artifact = json!({"exact":stats, "significant_digits":3, "lowest_discernible_ns":1,
                          "highest_trackable_ns":hdr.high(), "ranges":ranges});
    Ok((stats, artifact))
}

pub(crate) fn write_json(out: &Path, name: &str, value: &Value) -> io::Result<()> {
    let mut writer = BufWriter::new(File::create_new(out.join(name))?);
    serde_json::to_writer(&mut writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    writer.get_ref().sync_all()
}

#[derive(Serialize)]
struct LedgerRow<'a> {
    #[serde(flatten)]
    row: &'a Slot,
    request_id: Option<String>,
    duplicate_order_id: bool,
    duplicate_deal_id: bool,
}

/// Caller supplies a new directory and public, constructed measurement metadata, never headers,
/// environment, or response bodies. Call only after all timed tasks have drained.
pub(crate) fn write_report(
    out: &Path,
    run_id: &str,
    planned: usize,
    slots: &[Slot],
    metadata: &Value,
) -> io::Result<Value> {
    if !(1..=MAX_SLOTS).contains(&planned) || slots.len() != planned {
        return Err(invalid("expected one row per planned slot (1..=200000)"));
    }
    if !(1..=64).contains(&run_id.len())
        || !run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        || !metadata.is_object()
    {
        return Err(invalid("invalid run label or measurement metadata"));
    }
    for (i, slot) in slots.iter().enumerate() {
        slot.check(run_id, i)?;
    }

    let mut orders = HashSet::with_capacity(planned);
    let mut deals = HashSet::with_capacity(planned);
    let mut raw_service = Vec::with_capacity(planned);
    let mut scheduled = Vec::with_capacity(planned);
    let mut dispatch_lateness = Vec::with_capacity(planned);
    let mut windows = BTreeMap::<u64, [usize; 4]>::new();
    let mut outcomes = BTreeMap::<&str, usize>::new();
    let (mut issued, mut dropped, mut validated) = (0, 0, 0);
    let (mut duplicate_orders, mut duplicate_deals) = (0, 0);
    let mut last_body_ns = None;

    let mut ledger = BufWriter::new(File::create_new(out.join("slot-ledger.jsonl"))?);
    let mut sha256 = Sha256::new();
    let mut line = Vec::new();
    for s in slots {
        windows.entry(s.scheduled_ns / WINDOW_NS).or_default()[0] += 1;
        *outcomes.entry(s.outcome).or_default() += 1;
        if let Some(t) = s.issue_ns {
            windows.entry(t / WINDOW_NS).or_default()[1] += 1;
            dispatch_lateness.push(t - s.scheduled_ns);
            issued += 1;
            if let Some(body) = s.complete_ns {
                windows.entry(body / WINDOW_NS).or_default()[3] += 1;
                raw_service.push(body - t);
                scheduled.push(body - s.scheduled_ns);
                last_body_ns = last_body_ns.max(Some(body));
            }
        }
        if s.outcome == "dropped" {
            let t = s
                .terminal_ns
                .ok_or_else(|| invalid("missing drop observation"))?;
            windows.entry(t / WINDOW_NS).or_default()[2] += 1;
            dropped += 1;
        }
        let duplicate_order_id = s.order_id.is_some_and(|id| !orders.insert(id));
        let duplicate_deal_id = s.deal_id.is_some_and(|id| !deals.insert(id));
        duplicate_orders += usize::from(duplicate_order_id);
        duplicate_deals += usize::from(duplicate_deal_id);
        validated += usize::from(s.outcome == "ok" && !duplicate_order_id && !duplicate_deal_id);

        line.clear();
        let entry = LedgerRow {
            row: s,
            request_id: s.issue_ns.map(|_| format!("{run_id}-{}", s.slot)),
            duplicate_order_id,
            duplicate_deal_id,
        };
        serde_json::to_writer(&mut line, &entry)?;
        line.push(b'\n');
        ledger.write_all(&line)?;
        sha256.update(&line);
    }
    ledger.flush()?;
    ledger.get_ref().sync_all()?;

    let returned = scheduled.len();
    let (raw_stats, raw_hist) = histogram(raw_service)?;
    let (sched_stats, sched_hist) = histogram(scheduled)?;
    let histograms = json!({
        "schema_version": 1, "run_id": run_id, "unit":"ns", "population":"all_full_http_bodies",
        "p99_method":"nearest rank of exact integer ns samples",
        "range_columns":["low_inclusive_ns","high_inclusive_ns","count"],
        "raw_service":raw_hist, "scheduled_to_full_response":sched_hist,
    });
    write_json(out, "histograms.json", &histograms)?;
    let windows = json!({
        "schema_version":1, "run_id":run_id, "origin":"schedule_start", "width_ns":WINDOW_NS,
        "index":"floor(phase_ns / width_ns); absent buckets have zero counts",
        "columns":["planned","issued","dropped","returned"], "buckets":windows,
    });
    write_json(out, "slot-windows.json", &windows)?;
    let errors = planned - dropped - validated;
    let summary = json!({
        "schema_version":1, "run_id":run_id, "planned":planned, "issued":issued, "dropped":dropped,
        "returned":returned, "validated":validated, "errors":errors, "outcomes":outcomes,
        "duplicate_order_ids":duplicate_orders, "duplicate_deal_ids":duplicate_deals,
        "client_rows_ok":validated == planned && last_body_ns.is_some_and(|t| t > 0),
        "elapsed_ns":last_body_ns,
        "achieved_rps":last_body_ns.filter(|t| *t != 0).map(|t| returned as f64 * 1e9 / t as f64),
        "raw_service":raw_stats, "scheduled_to_full_response":sched_stats,
        "dispatch_lateness":exact_stats(&mut dispatch_lateness),
        "ledger_sha256":format!("{:x}",sha256.finalize()),
        "order_sha256_input":"UTF-8 compact JSON OrderView, sorted object keys",
        "metadata":metadata,
    });
    // A summary is a completion marker. Never publish it before every referenced file is flushed.
    write_json(out, "summary.json", &summary)?;
    File::open(out)?.sync_all()?;
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static ID: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "relia-report-test-{}-{}",
                std::process::id(),
                ID.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn json(&self, name: &str) -> Value {
            serde_json::from_reader(File::open(self.0.join(name)).unwrap()).unwrap()
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn slot(i: u32) -> Slot {
        Slot {
            slot: i,
            scheduled_ns: u64::from(i) * 100_000,
            lane: None,
            idempotency_key: None,
            side: None,
            order_id: None,
            deal_id: None,
            order_sha256: None,
            admission_ns: None,
            start_ns: None,
            issue_ns: None,
            complete_ns: None,
            terminal_ns: None,
            http_status: None,
            outcome: "unissued",
            error: None,
        }
    }

    fn ack(i: u32, issue: u64, body: u64) -> Slot {
        Slot {
            lane: Some(1),
            idempotency_key: Some(format!("k6-test-1-{i}")),
            side: Some(if i % 2 == 0 { "buy" } else { "sell" }),
            order_id: Some(u64::from(i) + 1),
            deal_id: Some(u64::MAX - u64::from(i)),
            order_sha256: Some("ab".repeat(32)),
            admission_ns: Some(issue),
            start_ns: Some(issue),
            issue_ns: Some(issue),
            complete_ns: Some(body),
            terminal_ns: Some(body + 10),
            http_status: Some(200),
            outcome: "ok",
            ..slot(i)
        }
    }

    #[test]
    fn histogram_retains_range_counts_but_gates_on_exact_samples() {
        let mut ns = vec![0; 98];
        ns.extend([23_000_001, 35_000_001]);
        let (stats, hdr) = histogram(ns).unwrap();
        assert_eq!(stats["p99_ns"], 23_000_001);
        assert_eq!(stats["max_ns"], 35_000_001);
        let bins = hdr["ranges"].as_array().unwrap();
        assert_eq!(bins.len(), 3);
        assert_eq!(bins[0], json!([0, 0, 98]));
        for (bin, exact) in bins[1..].iter().zip([23_000_001, 35_000_001]) {
            assert!(bin[0].as_u64().unwrap() <= exact && exact <= bin[1].as_u64().unwrap());
            assert_eq!(bin[2], 1);
        }
    }

    #[test]
    fn windows_and_rate_use_observed_phases_including_drain() {
        let dir = Scratch::new();
        let loss = Slot {
            outcome: "dropped",
            terminal_ns: Some(750_000_000),
            ..slot(1)
        };
        let denied = Slot {
            outcome: "http_error",
            http_status: Some(403),
            order_id: None,
            deal_id: None,
            order_sha256: None,
            ..ack(2, 250_000_001, 260_000_001)
        };
        let rows = [ack(0, 250_000_000, 500_000_000), loss, denied];
        let s = write_report(&dir.0, "test", 3, &rows, &json!({})).unwrap();
        assert_eq!(s, dir.json("summary.json"));
        assert_eq!(s["issued"], 2);
        assert_eq!(s["returned"], 2);
        assert_eq!(s["validated"], 1);
        assert_eq!(s["dropped"], 1);
        assert_eq!(s["errors"], 1);
        assert_eq!(s["client_rows_ok"], false);
        assert_eq!(s["elapsed_ns"], 500_000_000);
        assert_eq!(s["achieved_rps"], 4.0);
        assert_eq!(s["raw_service"]["max_ns"], 250_000_000);
        assert_eq!(s["dispatch_lateness"]["max_ns"], 250_000_000);
        assert_eq!(s["scheduled_to_full_response"]["max_ns"], 500_000_000);
        let hist = dir.json("histograms.json");
        for name in ["raw_service", "scheduled_to_full_response"] {
            assert_eq!(s[name], hist[name]["exact"]);
            assert_eq!(hist[name]["exact"]["count"], 2);
        }
        assert_eq!(
            dir.json("slot-windows.json")["buckets"],
            json!({"0":[3,0,0,0],"1":[0,2,0,1],"2":[0,0,0,1],"3":[0,0,1,0]})
        );
        let lines = fs::read_to_string(dir.0.join("slot-ledger.jsonl")).unwrap();
        assert_eq!(s["ledger_sha256"], format!("{:x}", Sha256::digest(&lines)));
        let ledger: Vec<Value> = lines
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(ledger.len(), 3);
        assert_eq!(ledger[0]["idempotency_key"], "k6-test-1-0");
        assert_eq!(ledger[0]["deal_id"].as_u64(), Some(u64::MAX));
        assert_eq!(ledger[0]["request_id"], "test-0");
        assert!(ledger[1]["idempotency_key"].is_null());
        assert!(ledger[1]["request_id"].is_null());
        assert_eq!(ledger[2]["http_status"], 403);
    }

    #[test]
    fn duplicate_ids_rejected_independently_and_no_overwrite() {
        let dir = Scratch::new();
        let rows = [
            ack(0, 100, 10000),
            Slot {
                order_id: Some(1),
                ..ack(1, 100_000, 150_000)
            },
            Slot {
                deal_id: Some(u64::MAX),
                ..ack(2, 200_000, 250_000)
            },
        ];
        let s = write_report(&dir.0, "test", 3, &rows, &json!({})).unwrap();
        assert_eq!(s["client_rows_ok"], false);
        assert_eq!(s["validated"], 1);
        assert_eq!(s["errors"], 2);
        assert_eq!(s["duplicate_order_ids"], 1);
        assert_eq!(s["duplicate_deal_ids"], 1);
        assert!(write_report(&dir.0, "test", 3, &rows, &json!({})).is_err());
        assert_eq!(dir.json("summary.json"), s);
    }

    #[test]
    fn no_full_body_means_no_return_latency_or_rate() {
        let dir = Scratch::new();
        let failed = Slot {
            lane: Some(1),
            idempotency_key: Some("k6-test-1-1".into()),
            issue_ns: Some(110_000),
            http_status: Some(200),
            terminal_ns: Some(130_000),
            outcome: "transport_error",
            error: Some("body_incomplete"),
            ..slot(1)
        };
        let s = write_report(&dir.0, "test", 2, &[slot(0), failed], &json!({})).unwrap();
        assert_eq!(s["issued"], 1);
        assert_eq!(s["returned"], 0);
        assert_eq!(s["errors"], 2);
        assert_eq!(s["client_rows_ok"], false);
        assert!(s["elapsed_ns"].is_null() && s["achieved_rps"].is_null());
        assert!(s["raw_service"]["p99_ns"].is_null());
        assert!(s["scheduled_to_full_response"]["max_ns"].is_null());
    }

    #[test]
    fn reject_missing_or_inconsistent_evidence_before_publication() {
        let dir = Scratch::new();
        for (planned, rows) in [
            (0, vec![]),
            (MAX_SLOTS + 1, vec![]),
            (2, vec![slot(0)]),
            (2, vec![slot(0), slot(0)]),
            (1, vec![ack(0, 500, 499)]),
            (
                1,
                vec![Slot {
                    order_id: None,
                    ..ack(0, 100, 500)
                }],
            ),
        ] {
            assert!(write_report(&dir.0, "test", planned, &rows, &json!({})).is_err());
            assert!(!dir.0.join("summary.json").exists());
        }
        let s = write_report(&dir.0, "test", 1, &[ack(0, 100, 500)], &json!({})).unwrap();
        assert_eq!(s["client_rows_ok"], true);
    }
}
