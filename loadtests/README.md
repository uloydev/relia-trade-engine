# HTTP Load and Stress Tests

`loadtests/main.js` is a k6 scenario against the real Relia node HTTP API. It uses open-model
k6 arrival-rate executors so client concurrency does not hide queueing delay.

## Workload

Setup logs in as the demo trader and loads symbols and quotes. The mixed workload rotates the
seeded symbols. The selector weights are 60% orders, 20% quotes, 10% accounts, 10% positions.
Pending retries, modifies and cancels take the next iteration on that VU, so use the operation
counts for the actual mix:

- market orders, alternating buy/sell side per symbol/iteration
- market orders with attached SL/TP protection, exercising OCO protective lifecycle
- pending limit-order lifecycle: place far-from-market limit, modify, cancel on successive iterations
- duplicate market order retry with the same `Idempotency-Key` (idempotent replay path)
- quotes polling, account summary, positions reads

`LOADGEN_WORKLOAD=orders` runs only alternating market orders.

## Modes

- `load`: `constant-arrival-rate`, one HTTP request per iteration. With the default
  `LOADTEST_PROFILE=smoke`, run 200 req/s for 10s; require >99% successful checks, historical
  `order_ack_latency p(99) < 5000 ms`, and zero dropped iterations.
- `vus`: `constant-vus` staircase used by `scripts/stress-smoke.sh` (default
  `1,8,32,128` VUs, 3s each). It samples container CPU/RAM, includes `stages`, `summary`,
  `resources`, and `health_ok`, and fails only if the node is unhealthy after the run. Closed-loop
  VU stages show the saturation knee (throughput plateau and latency growth) without client-side
  arrival drops; use the open-model `load` mode for steady-rate SLO checks.

## Controlled responder (client qualification only)

`k6_responder` is a disposable Axum example, not a `relia-node` route. It uses the six demo
symbols, fixed quotes, static account/empty position views and synthetic order/deal IDs. It
serves normal login and workload requests, including protected markets, same-key market retries
and limit place/modify/cancel. It does **not** match, authenticate users, change balances,
replicate or persist orders. Use disposable email/password pairs only. No request logging,
credential store, per-request history, or output files.

```sh
cargo build --release --locked -p relia-node --example k6_responder
export LOADTEST_RUN_ID="client-$(date +%s)-$$"  # public unique label; pass to both processes
RESPONDER_DELAY_MS=20 target/release/examples/k6_responder
```

Use the single URL printed on stdout as `BASE_URL` for `loadtests/main.js` with
`LOADTEST_PROFILE=production-client`. `RESPONDER_PORT` defaults to `0` (OS-assigned); the host
is always `127.0.0.1`. Each process serves one measured run ID. Untagged setup/warm-up may
precede it; do not overlap jobs. Matching `X-Relia-Run` selects measured API requests; another
label is rejected. Delay is an asynchronous hold before returning tagged responses, not storage
or network latency: `RESPONDER_DELAY_MS=0..250` (default 0). Two Tokio workers, at most 1,024
serving HTTP/1.1 sockets plus one accepted socket waiting for a slot, 4 KiB JSON bodies, and
a 15-minute process deadline. Only the latest placement per k6 VU (IDs 1..1024) is retained for
immediate replay/modify/cancel; older same-run placement keys are rejected, not silently reminted.
Stop with Ctrl-C or terminate the process after collecting stats.

`GET /_control/stats` returns aggregate JSON and does not count itself. Read it before the job
and after all VUs finish. `observed_requests` counts tagged HTTP ingress, `completed_responses`
counts handler returns (not socket flushes), `error_responses` counts non-2xx returns.
`operations` splits ingress by place/modify/cancel/quotes/account/positions/other.
`fresh_orders` and `duplicate_orders` split accepted placement POSTs. `measured_connections`
counts TCP connections carrying at least one tagged request; `reused_requests` counts later
tagged requests on those same connections. `accepted_connections_total` includes setup, stats
and idle sockets. `in_flight`/`peak_in_flight` cover ingress through handler return;
`first_arrival_us`/`last_arrival_us` use the server's monotonic clock, null before traffic.

Reconcile server ingress and returns against k6 issued and returned counts, scheduled slots,
errors, drops and drain time. A configured rate or a server receipt count alone is not evidence
of 10,000 issued requests/s. No responder result measures engine throughput or durable fills.

`LOADTEST_PROFILE=qualification-status-only` is an opt-in transport diagnostic for `orders`
on a fresh loopback responder with a matching `LOADTEST_RUN_ID`. It keeps control, login,
symbol and setup quote JSON, discards workload bodies, and checks HTTP 200 only. It never
counts a semantic fresh acknowledgement or qualifies `production-client`, even with no drops.
For either client profile `LOADTEST_QUALIFICATION_CONNECTING=1` reports iteration duration and
counts positive connecting samples whose call was issued at least 200 ms after scenario start
(pre-call wall clock, millisecond resolution). No per-request trace needed.

## Dedicated measurements

`LOADTEST_PROFILE=dedicated` requires 200 scheduled requests/s, `mixed`, 60% configured order
share, and at least 5 measured minutes (duration in whole seconds or minutes). All read and order
maintenance operations must occur. Redirects, missing setup symbols, and missing or stale setup
quotes cannot silently replace the workload. The runner warms the server in a separate k6 process;
the measured JSON covers one run. See [bench/HARDWARE.md](../bench/HARDWARE.md#durable-http-order-acknowledgment)
for disposable external node setup, pinning, run metadata, and the five-pair procedure.

| Report field | What it counts |
| --- | --- |
| `order_ack_ms` | Every placement POST, including failed placements and same-key retries. Historical comparison only. |
| `fresh_order_ack_ms`, `fresh_order_samples` | Successful first-use placement keys. Includes the first POST of a planned retry, not its replay. Gate: >=20,000 samples, p50 <=1.2 ms, p99 <=5 ms. Report p99.9 and max without gating them. |
| `operations.order.retry_requests`, `idempotent_replays`, `retry_latency_ms` | Same-key retry attempts, successful retries and duration of all retry attempts, respectively, in `operations.order`. |
| `order_modify_ms`, `order_cancel_ms` | Durations of PATCH and DELETE, never fresh placement samples. |
| `expected_requests`, `requests`, `completed_iterations` | Scheduled arrivals, returned workload requests and completed iterations. Setup HTTP is excluded. Both returned and completed counts must reach the schedule. |
| `unfinished_requests`, `errors`, `dropped_iterations` | Counted separately; all must be zero on dedicated runs. An exception or interrupted request cannot turn partial work into a pass. |
| `http_req_blocked_ms`, `http_req_connecting_ms`, `http_req_tls_handshaking_ms` | k6 connection timings over all HTTP calls, including setup. These are outside `res.timings.duration` (send + wait + receive); do not add their percentiles. |

Check the k6 exit code as well as the JSON. Exit 99 means a threshold failed. Tests use the pinned
k6 image with fixture HTTP responses and no network: `python3 loadtests/tests/test_measurement.py -v`.
They check classification, millisecond boundaries, missing work and setup errors, not server speed.

### Step loads and repeatability

Keep the dedicated 200 req/s gate unchanged. On operator-supplied disposable hardware, measure
1,000 and 5,000 req/s as separate `step` runs. Both profiles require the same external inventory,
strict setup, >=30 s warm-up, >=5 min measured traffic, zero errors or drops, and tick progression
between boundary scrapes. `step` does **not** apply the 200 req/s latency SLO.

Restore the identical stopped fixture **before each run**. At each rate run five pairs, alternating
which binary runs first. Keep VU counts, resources, tick/snapshot/audit settings, and scrape cadence
fixed across each pair. Record exit status, binary and fixture SHA-256, client/server CPU, disk wait,
and raw output including failures. With the external setup in `bench/HARDWARE.md`, one higher-rate half is:

```sh
LOADTEST_PROFILE=step LOADGEN_RATE=1000 ./scripts/loadtest-smoke.sh > "$RUN_ID.json" 2> "$RUN_ID.log"
```

`actual_mix` counts order calls (including retries/modifies/cancels) versus quote/account/position
GETs, not Raft writes versus reads. All three GET endpoints read local applied state without a
ReadIndex or lease barrier; a quote GET can also refresh a quote on the leader. Check both the
per-operation counts and `ticks_ingested_total` delta. A 60% order selector is not a 60% share
of actual requests because pending operations take later iterations.

After each rate, run `python3 scripts/summarize-http-pairs.py --rate RATE --pair BASE1 CAND1 ...`
with one `--pair` per repetition. It reports individual percentiles, range, sample standard deviation
of run p99s and paired differences. No pooling. Three pairs suffice for exploration, not acceptance;
retain all five for the gate. A missing JSON from a failed attempt is a missing measurement, not a
reason to drop that pair. Check process exit statuses and resource traces separately: the summary
does not certify the gate or prove hardware isolation.

### Which client does this test represent?

| Test | Behavior covered | Do not infer |
| --- | --- | --- |
| `web/tests/smoke.spec.ts` (Chromium) | Real web trader logs in, polls symbols, quotes, account, positions, orders and challenges, and refreshes views after trades. Lost-response test commits a market order, hides its reply, waits for reconnection, and resubmits from the ticket with the original key. | Browser latency or fleet capacity from a single session. |
| `production-client` k6 profile | HTTP/JSON clients with persistent connections and a fixed pool of 256, 384 or 512 VUs. `mixed` exercises reads, orders, same-key retries and pending order updates. `orders` isolates fresh placements. One blocking request per iteration, no hidden retry queue. | Browser think time, six parallel polling requests, actual operator traffic distribution, or distinct accounts from the number of VUs. |
| `quorum_diagnostic.py healthy` and `failover` | Cold connection per placement, bounded admission and a real process fault in failover mode. | Normal connection reuse or a production failure domain. |

Use disposable credentials and stopped test fixtures only. A session is not an account. The local
quorum fixture has one funded demo account. Multi-account tests require independently provisioned
accounts with distinct IDs. No bypass of login, authorization or durability. Real ingress TLS,
HTTP version, routing, session lifetime, rate limits, account/symbol skew, tick rate, history size
and retry distribution need matching deployment configuration or sanitized traffic measurements.
Without those inputs call this a client profile, not a replay of production traffic.

### Run the persistent client locally

On the documented 4-P-core host, build release binaries, run the sender control, then run the same
workload on a fresh three-voter cluster. The control and quorum share one checkout lock: run them
serially with no competing load. Use a new output directory each time.

```sh
cargo build --release --locked -p relia-node --bin relia-node --example k6_responder
RUN=$(mktemp -d /tmp/kilo/relia-client.XXXXXX)
python3 -B scripts/qualify-production-client.py --out "$RUN/control" \
  --workload mixed --rate 200 --seconds 5 --inflight 256 --delay-ms 20
systemd-run --user --collect --quiet --wait --pipe --same-dir --unit="relia-quorum-$(date +%s)" \
  -p Delegate=memory -p MemoryMax=7168M -p MemorySwapMax=0 -p RuntimeMaxSec=120 \
  python3 -B scripts/quorum_diagnostic.py production-client --capped --rate 200 --seconds 5 \
  --workload mixed --pre-vus 256 --max-vus 256 --rtt-ms 1 --out "$RUN/quorum"
```

For order ingress, qualify `--workload orders --rate 10000 --seconds 3` before testing Raft at
that rate. On this laptop, optional `--extra-client-cores` assigns Docker k6 logical CPUs 6-11,
quota 6 and `GOMAXPROCS=6` instead of CPUs 6-7 and quota 2. This also uses the four E-cores
normally available for housekeeping. Keep the same flag and VU count on the control and quorum
runs. Voter CPU and RAM budgets do not change. Qualification requires matching client/server operation counts, zero
drops or errors, observed socket reuse, and a server first-to-last arrival span within 2% of the
scheduled span. Setup calls do not count. Qualification at a lower rate does not qualify a higher
one. The local k6 container has its own 1 GiB hard cap in addition to the 7 GiB delegated voter
and proxy service. Keep 2 GiB available above those caps. On unsuccessful runs retain the output
and nonzero exit code; a successful-reply percentile cannot stand in for an incomplete workload.

For count discrepancies, repeat the **responder** control with `--windows`. `slot-windows.json`
compares the ideal half-open arrival schedule (first slot at scenario start) with k6 call starts,
responder arrivals, handler returns, client returns and executor-reported drops. Buckets use shared
Unix-clock quarter seconds; negative offsets identify a partial first window, and drain can extend
beyond the planned end. Planned arrivals are calculated, not observed dispatches. `issued + drops
- planned` in one window can include late dispatch from an earlier window. Only the sum over the
entire schedule and drain compares the totals. Compare a separate probes-off control before
interpreting rates: recording event times can change the schedule it measures.

### Native sender qualification

`relia-bench` has a fixed-count, open-loop schedule (100 microseconds per slot). Use the loopback
20 ms synthetic responder only. This path validates market-order identities; do not substitute
a fast health check or count an HTTP status as a durable fill. `native-sender-gate.py` starts and
stops a fresh responder for each run, raises the child file descriptor limit in its process tree,
and pins the responder to CPUs 0,1 and sender to CPUs 6,7. Each pair shares a P-core on this host.

```sh
cargo build --locked --release -p relia-node --example k6_responder
cargo build --locked --release -p relia-bench
RUN=$(mktemp -d /tmp/kilo/native-qual.XXXXXX)
python3 -B scripts/native-sender-gate.py --stage C "$RUN/stage-c"
python3 -B scripts/native-sender-gate.py --stage D "$RUN/stage-d"
```

Stage C: inspect the 30,000-slot ledger, 250 ms windows, response identity checks, pool warmup
and passive socket samples before scaling up. Stage D: three 200,000-slot runs, with a 10 s
cooldown between runs. `time.txt` covers the whole sender process, including warmup and writing
artifacts. Qualification uses scheduled slot zero through final full response, not process lifetime.
`run.json` compares client results with independent responder counters. All seven checks must
pass in every Stage D run; archived failed runs are not replaced or averaged into a pass.

## Resource limits

Docker smoke uses the baseline resource envelope from `bench/HARDWARE.md`: server cpuset `0,2`
and 4096 MiB RAM without swap. The k6 client uses the host network; set `CLIENT_CPUS` to pin
it (optional for smoke, required for dedicated). The runner pins Grafana k6 v2.4.0 by image
digest and records the image, CPU settings, server SHA and hardware metadata in each report.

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
