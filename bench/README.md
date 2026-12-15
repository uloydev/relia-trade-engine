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

`scripts/perf-smoke.sh` pins the measured `perf_suite` process to `PERF_CPUS` (default two
physical P-cores: `0,2`) and caps RAM at `PERF_MEM_MB` (default `4096` MiB) with swap disabled.
It uses Docker by default (`PERF_RUNNER=auto|docker|host`, `ubuntu:24.04`) with cgroup v2
`--cpuset-cpus`, `--memory`/`--memory-swap`, `--network=none`, and a host temp directory bind
mounted at `/tmp`; host fallback uses `taskset` and `ulimit -v`. The report records `hardware`,
`profile`, `cpus`, `memory_limit_mb`, `runner`, and `git_sha`. `PERF_HARDWARE` defaults to `dev`;
the stored baseline host label is `i5-12450h-2c-4g` (see `bench/HARDWARE.md`).

The compare script enforces a generous absolute smoke ceiling (default 5 s p99) and applies the
10% p99 regression gate only when the report hardware, runner, and memory limit match the
baseline file. Missing baselines or mismatched hardware/runner metadata skip the regression gate. Shared-host baselines
use `--p99-margin 1.5` headroom for run-to-run noise. Override the threshold with
`--threshold 0.10`, the ceiling with `--ceiling-us`, or the directory with `--baseline-dir`.

To record or refresh baselines on the baseline host:

```sh
PERF_HARDWARE=i5-12450h-2c-4g PERF_CPUS=0,2 PERF_MEM_MB=4096 PERF_RUNNER=docker \
  ./scripts/perf-smoke.sh > /tmp/perf-baseline.json
python3 scripts/perf-compare.py /tmp/perf-baseline.json --write-baseline --p99-margin 1.5
python3 scripts/perf-compare.py /tmp/perf-baseline.json --threshold 0.10
```

Never update baselines from a different hardware label or a public CI runner. The SLO budgets
are in `docs/23-performance-architecture.md`.

Core apply stages (validation, matching/position, ledger/risk, risk/stop-out) are not separately
instrumented yet; `wal_append_fsync_batch` and `raft_single_commit` isolate WAL fsync and commit
costs. Add per-stage timers only when they stay off the hot path or are compiled out by default.

HTTP end-to-end load and stress tests use k6 against a Docker-limited node; see
`loadtests/README.md` and `scripts/loadtest-smoke.sh` / `scripts/stress-smoke.sh`.
