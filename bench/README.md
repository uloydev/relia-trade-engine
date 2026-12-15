# Performance smoke harness

`scripts/perf-smoke.sh` runs the core market-order apply path in release mode and prints p50,
p99, and p999 in microseconds:

```sh
./scripts/perf-smoke.sh
# {"suite":"orders","count":1000,"p50_us":4,"p99_us":10,"p999_us":15,"max_us":17}
```

The numbers above are a dev-host smoke sample, not a release baseline. Release baselines and
pinned hardware are tracked in `bench/HARDWARE.md`; the SLO budgets are in `docs/23`.
