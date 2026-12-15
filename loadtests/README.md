# HTTP Load and Stress Tests

`loadtests/main.js` is a k6 scenario against the real Relia node HTTP API. It uses open-model
k6 arrival-rate executors so client concurrency does not hide queueing delay.

## Workload

Setup logs in as the demo trader and loads `/v1/symbols`. The mixed workload rotates all seeded
symbols and default 60% order operations, 20% quote reads, 10% account reads, 10% position reads:

- market orders, alternating buy/sell side per symbol/iteration
- market orders with attached SL/TP protection, exercising OCO protective lifecycle
- pending limit-order lifecycle: place far-from-market limit, modify price every other iteration,
  cancel
- duplicate market order retry with the same `Idempotency-Key` (idempotent replay path)
- quotes polling, account summary, positions reads

`LOADGEN_WORKLOAD=orders` runs only alternating market orders.

## Modes

- `load`: `constant-arrival-rate`, default 200 req/s for 10s, thresholds on checks,
  `order_ack_latency p(99) < 5s`, and zero dropped iterations. Each iteration makes exactly one
  HTTP request, so arrival rate equals HTTP requests/s.
- `vus`: `constant-vus` staircase used by `scripts/stress-smoke.sh` (default
  `1,8,32,128` VUs, 3s each). It samples container CPU/RAM, includes `stages`, `summary`,
  `resources`, and `health_ok`, and fails only if the node is unhealthy after the run. Closed-loop
  VU stages show the saturation knee (throughput plateau and latency growth) without client-side
  arrival drops; use the open-model `load` mode for steady-rate SLO checks.

## Resource limits

The node runs in Docker with the baseline resource envelope from `bench/HARDWARE.md`: 2 physical
P-cores (`PERF_CPUS=0,2`), 4096 MiB RAM with swap disabled, and no swap. The k6 client runs on
the host network with `CLIENT_CPUS` default `4,5`, outside the server cpuset. The k6 image is
`grafana/k6:latest` unless `K6_IMAGE` is overridden. Reports include `hardware`, `runner`,
`cpus`, `memory_limit_mb`, `git_sha`, and k6 image metadata.

```sh
./scripts/loadtest-smoke.sh > load-report.json
./scripts/stress-smoke.sh > stress-report.json
```

Environment overrides:
- `LOADGEN_WORKLOAD=mixed|orders`, `LOADGEN_ORDER_SHARE=60`
- load: `LOADGEN_RATE=200`, `LOADGEN_DURATION=10s`, `LOADGEN_PRE_VUS=200`, `LOADGEN_MAX_VUS=400`
- stress: `LOADGEN_STRESS_VUS=1,8,32,128`, `LOADGEN_STAGE_SECONDS=3`
- `PERF_HARDWARE=dev` (set `i5-12450h-2c-4g` for baseline-labeled runs)

## Sample smoke result (shared laptop, 2 P-cores, 4 GiB)

- Load @ 200 req/s: 2001 requests, 0 errors, 0 dropped, order ack p99 9.6 ms, modify p99
  7.9 ms, cancel p99 8.7 ms.
- Stress VU staircase (2s stages): 1 VU 262 req/s / p99 6 ms; 8 VUs 322 req/s / p99 52 ms;
  32 VUs 299 req/s / p99 208 ms; 128 VUs 243 req/s / p99 993 ms; 0 dropped iterations, 0 errors,
  node healthy; memory peak 63 MiB, CPU peak 46%.

These are HTTP end-to-end tests with one demo account (the API has no account-creation endpoint
yet). In-process engine/raft/WAL microbenchmarks remain in
`crates/relia-node/examples/perf_suite.rs` and `scripts/perf-smoke.sh`.
