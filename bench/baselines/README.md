# Perf baselines

Baseline files are stored as `<suite>.json` from a recorded run on the host in
`bench/HARDWARE.md` (`i5-12450h-2c-4g`: Docker `ubuntu:24.04`, cgroup v2 `--cpuset-cpus=0,2`
for 2 physical P-cores, `--memory=4096m --memory-swap=4096m`, `--network=none`). Each file
includes the suite percentiles, histogram, `hardware`, `profile`, `cpus`, `memory_limit_mb`,
`runner`, and `git_sha`.

`scripts/perf-compare.py` enforces the absolute smoke ceiling on every report and applies the 10%
p99 regression gate only when the report hardware, runner, and memory limit match the baseline
file. Reports from other hosts or runners (for example public CI `dev`) skip the regression gate
on mismatch.

Recorded p99 baselines (2026-12-15, git `720aece`):

Recorded p99 baselines (2026-12-15, Docker on git `720aece`; baseline p99 is 1.5x the worst observed p99 across 5 shared-host Docker runs for noise headroom):

| Suite | p50 µs | p99 µs | p999 µs | max µs |
| --- | ---: | ---: | ---: | ---: |
| `orders_apply` | 10 | 29 | 29 | 61 |
| `pending_trigger` | 680 | 1478 | 1478 | 1478 |
| `valuation` | 5133 | 8282 | 8282 | 8282 |
| `replay` | 81 | 447 | 447 | 447 |
| `wal_append_fsync_batch` | 756 | 2187 | 2187 | 2187 |
| `raft_single_commit` | 2737 | 5846 | 5846 | 5846 |

Refresh procedure on the baseline host:

```sh
PERF_HARDWARE=i5-12450h-2c-4g PERF_CPUS=0,2 PERF_MEM_MB=4096 PERF_RUNNER=docker \
  ./scripts/perf-smoke.sh > /tmp/perf-baseline.json
python3 scripts/perf-compare.py /tmp/perf-baseline.json --write-baseline --p99-margin 1.5
python3 scripts/perf-compare.py /tmp/perf-baseline.json --threshold 0.10
```

Never update baselines from a different hardware label or a public CI runner.
