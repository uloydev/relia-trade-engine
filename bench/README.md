# Performance harness

`scripts/perf-smoke.sh` builds the release `perf_suite` example and prints one JSON report with
fixed-bucket histograms and p50/p99/p999/max timings for:

- `orders_apply`: 1000 market orders applied in memory.
- `pending_trigger`: 4000 pending limit orders seeded on one symbol; 200 quotes each trigger a
  subset in FIFO order.
- `valuation`: 10k open positions revalued by one symbol quote tick per sample.
- `replay`: 10k recorded commands replayed into a fresh state.
- `wal_append_fsync_batch`: 100 batches of 10 WAL records with strict fsync.
- `raft_single_commit`: 100 single-voter openraft deposit commits.

```sh
./scripts/perf-smoke.sh > perf-report.json
python3 scripts/perf-compare.py perf-report.json
```

The report contains `"hardware": "dev"` on an unpinned host. Dev results are smoke samples, not
release baselines. The compare script enforces a generous absolute smoke ceiling (default 5 s p99)
and only applies the 10% p99 regression gate for suites that have
`bench/baselines/<suite>.json`; missing baselines are skipped. Override the threshold with
`--threshold 0.10`, the ceiling with `--ceiling-us`, or the directory with `--baseline-dir`.

To update a release baseline: run on the pinned host recorded in `bench/HARDWARE.md`, save the
suite object (or full report) as `bench/baselines/<suite>.json`, record the git SHA and hardware
with the change, and review the diff. Never update baselines from a `dev` host or a public CI
runner. The SLO budgets are in `docs/23-performance-architecture.md`.

Core apply stages (validation, matching/position, ledger/risk, risk/stop-out) are not separately
instrumented yet; `wal_append_fsync_batch` and `raft_single_commit` isolate WAL fsync and commit
costs. Add per-stage timers only when they stay off the hot path or are compiled out by default.
