# Benchmark Hardware Baseline

Every latency/throughput number in docs or releases must name the hardware below and the exact
build profile. Update this file when the benchmark host changes; keep history in git.

## Baseline host

| Item | Value |
| --- | --- |
| Hardware label | `i5-12450h-2c-4g` |
| Host id | `pt-sod-IdeaPad-Slim-3-14IAH8` |
| CPU | 12th Gen Intel(R) Core(TM) i5-12450H, 8 cores / 12 threads (4 P-cores with SMT, 4 E-cores), 1 socket, max 4400 MHz |
| Topology | 1 NUMA node, 12 MiB L3, 7 MiB L2 |
| RAM | 15.3 GiB total (`MemTotal: 16056840 kB`), swap enabled |
| Measured RAM cap | Docker cgroup v2 `--memory=4096m --memory-swap=4096m` (no swap, `PERF_MEM_MB=4096`) |
| WAL disk | `/dev/nvme0n1p5`, ext4 root filesystem; not a dedicated WAL device |
| Snapshot disk | same root ext4 filesystem as WAL |
| NIC | dev laptop host, not pinned |
| Kernel | Linux 7.0.0-44-generic Ubuntu 24.04, PREEMPT_DYNAMIC |
| Isolation | no isolcpus/nohz_full/IRQ affinity; governor `powersave`; measured process runs in Docker (`ubuntu:24.04`) with `--cpuset-cpus=0,2` (2 physical P-cores), `--memory=4096m --memory-swap=4096m`, `--network=none`, host user uid/gid, host temp dir bind-mounted at `/tmp`; shared laptop background load is not isolated |
| Hugepages | system default |
| Rust | rustc 1.100.1, pinned by `rust-toolchain.toml` |
| Profile | `--release` (lto=fat, codegen-units=1) |
| Container | Docker 29.10.1, cgroup v2, `ubuntu:24.04`, host binary mounted read-only |

This is a shared laptop baseline constrained to 2 physical cores and 4 GiB RAM, not a dedicated
isolated release node. Treat stored baselines as regression references for this exact label;
runs on other hardware labels skip the regression gate and only enforce the absolute smoke
ceiling.

## Rule

No benchmark result is accepted without: host id, git SHA, build profile, workload, percentiles
(p50/p99/p999/max), throughput, and duration. Coordinated-omission correction is mandatory for
latency harnesses.

## Suites

| Suite | Workload | Primary metric |
| --- | --- | --- |
| `orders_apply` | 1000 market orders applied in memory | apply p99 |
| `pending_trigger` | 4000 pending limit orders seeded; 200 quotes trigger subsets in FIFO order | quote apply p99 |
| `valuation` | 10k open positions, one symbol quote tick per sample | valuation tick p99 |
| `replay` | 10k recorded commands replayed | replay command p99 |
| `wal_append_fsync_batch` | 100 batches of 10 WAL records with strict fsync | batch fsync p99 |
| `raft_single_commit` | 100 single-voter openraft deposit commits | commit p99 |
| `ticks` | 50k–500k synthetic quotes/s, 100 symbols | ingest p99, drops |
| `orders` | burst 10k market orders | ack p99, apply p99 |
| `stopout` | mass margin breach | liquidation completion time |
| `raft-3` | 3 voters same DC | commit p99, failover RTO |

## Durable HTTP order acknowledgment

`scripts/loadtest-smoke.sh` defaults to `LOADTEST_PROFILE=smoke PERF_RUNNER=docker`.
It starts and cleans up its own node. Set `TMPDIR` to an existing directory on local disk
for the node and `scripts/perf-smoke.sh` controls; the runners reject tmpfs and ramfs.
Use a local Linux Docker daemon: bind mounts, host networking and CPU IDs are daemon-local.
The historical Docker `order_ack_ms` includes retries and failures. It is not a baseline for
fresh successful placements. Do not change the stored smoke envelopes for this experiment.

### Prepare a disposable native node

1. Reserve dedicated Linux hardware. Save host ID, `uname -a`, `lscpu -e=CPU,CORE,SOCKET,NODE`,
   NUMA layout, SMT/IRQ placement, governor, turbo, memory/swap limits, hugepage settings,
   and client host/NIC/transport. On one host, reserve **different physical cores** for the
   node and k6 (SMT siblings are not separate cores). On two hosts, record both inventories and
   set `PERF_CLIENT_PLACEMENT=separate-host`; CPU numbers then belong to separate namespaces.
2. Build each server revision **before** collecting measurements, using a clean checkout and
   `cargo build --release --locked -p relia-node --bin relia-node`. Record `git rev-parse HEAD`,
   `rustc -Vv`, any build flags, and `sha256sum target/release/relia-node`. Use one fixed k6
   harness revision for both binaries; `PERF_GIT_SHA` is the **server** SHA, not the client SHA.
3. Provision an empty directory on the benchmark device, or restore a stopped disposable
   fixture into a fresh directory on that same device. Do not use production data or point at a
   live trader. Inspect `findmnt -T "$RELIA_DATA_DIR" -o SOURCE,FSTYPE,OPTIONS` and `lsblk` on
   the **server**. Record device model, power-loss protection, filesystem/mount options, and
   whether WAL, snapshots and audit share it. Use disk, not tmpfs/ramfs, and keep strict flushes.
   HTTP cannot check the server mount; `PERF_STORAGE` is operator-supplied provenance.
4. Start the native release binary with a real CPU and memory limit. Example for cgroup v2 with
   a delegated systemd user manager, from the server checkout, with an existing disk mount
   `BENCH_MOUNT`, chosen `PERF_CPUS`, `PERF_MEM_MB` and disposable `LOAD_PASSWORD`:

   ```bash
   export RELIA_DATA_DIR="$(mktemp -d "${BENCH_MOUNT:?}/relia-node.XXXXXX")"
   findmnt -T "$RELIA_DATA_DIR" -o SOURCE,FSTYPE,OPTIONS
   case "$(stat -f -c %T "$RELIA_DATA_DIR")" in tmpfs|ramfs|rootfs) exit 1;; esac
   export RELIA_BIND=127.0.0.1:18080 RELIA_DEMO_EMAIL=trader@relia.local
   export RELIA_DEMO_PASSWORD="${LOAD_PASSWORD:?}" RUST_LOG=warn
   export RELIA_ACK_DIAGNOSTICS=0 RELIA_SQL_EXPORT=0
   systemd-run --user --scope -p "MemoryMax=${PERF_MEM_MB:?}M" -p MemorySwapMax=0 \
     taskset -c "${PERF_CPUS:?}" "$PWD/target/release/relia-node"
   ```

   Use a private reachable bind address and protected transport for a remote client. Verify
   actual affinities with `taskset -apc "$NODE_PID"` and effective cgroup limits before testing.
   Start with a single voter, ordinary quote ticks, audit, snapshot and compaction settings.
   Leave normal log level and scrape cadence unchanged across runs. For a deployment with
   `RELIA_SQL_EXPORT=1`, do a separate matched comparison with export on. Keep stage probes off
   for acceptance; probes-on runs are for diagnosis. Never publish seed files, credentials or
   the full process environment with a report.

### Measure a pair

From the client checkout, supply real run metadata. All external runs require explicit
`BASE_URL` and `LOADTEST_DISPOSABLE=1`; the runner will send **mutating order requests**. It
checks `/readyz` but does not build, start, stop or clean up the external node. Match
`LOAD_EMAIL` and `LOAD_PASSWORD` to its demo seed. For a short connectivity check, use
`PERF_RUNNER=external LOADTEST_PROFILE=smoke` on a separate disposable copy, not the fixture
reserved for the pair.

```bash
export BASE_URL=http://127.0.0.1:18080 LOADTEST_DISPOSABLE=1
export PERF_RUNNER=external LOADTEST_PROFILE=dedicated PERF_TOPOLOGY=single-voter
export PERF_HARDWARE="${SERVER_HOST_LABEL:?}" PERF_GIT_SHA="${SERVER_BUILD_SHA:?}"
export PERF_CPUS="${SERVER_CPU_LIST:?}" CLIENT_CPUS="${K6_CPU_LIST:?}"
export PERF_MEM_MB="${SERVER_LIMIT_MIB:?}" PERF_CPU_SETTINGS="${CPU_SETTINGS_NOTE:?}"
export PERF_STORAGE="${DEVICE_AND_FILESYSTEM_NOTE:?}" PERF_STATE="${RESTORED_FIXTURE_ID:?}"
export LOADGEN_WARMUP_DURATION=30s LOADGEN_DURATION=5m
./scripts/loadtest-smoke.sh > "${RUN_ID:?}.json" 2> "${RUN_ID}.log"
```

The runner pins the k6 container to `CLIENT_CPUS`. Warm-up and measurement use the same
constant-arrival workload (200 scheduled req/s, `mixed`, order share 60). A separate k6 process
warms the server for at least 30 seconds. Its summary goes to the log, not the measured JSON.
The measured process logs in again and reuses its own HTTP connections; its first connections
are new. `res.timings.duration` covers sending, waiting and receiving, **not** client blocking,
TCP connect or TLS setup. Inspect those trends separately. Use longer `LOADGEN_DURATION`
(whole seconds or minutes) for a larger sample; do not raise the rate or order share to fill it.

- Run five independent baseline/candidate pairs. Alternate which binary goes first. Before
  **each half**, stop the old node and restore the same fixture or seed a fresh directory, then
  warm and measure. Do not hand the second binary the state left by the first. Match the disk,
  workload, credentials, VU budget, starting balance/history, background jobs and resource limits.
  Store the pair ID, order of runs, server and harness SHAs, start/end times, process exit code,
  JSON, warm-up log, and monitoring output for every attempt, including failures.
- Include a grown fixture. Build it **once** with the mixed workload against a disposable copy;
  shut down cleanly and archive the entire data directory. Record fixture checksum, applied index,
  order/account history size and starting balances. Restore it for both binaries. The runner logs
  `snapshots_total`, `raft_snapshot_index`, `raft_purged_index` and `raft_last_applied` around
  measurement. Verify snapshot and purge both advanced within the measured workload (use timestamped
  scrapes at identical cadence to distinguish setup from measured arrivals). If they did not,
  extend both runs on matching fixtures. Do not shorten maintenance intervals to force a pass.
- On both hosts, record CPU/run-queue/steal per assigned core (`mpstat -P ALL 1`), RSS,
  throttling, swap and I/O (`pidstat -dur 1`, `iostat -xz 1`); include client NIC errors/drops
  and k6 `vus_peak` vs configured VUs. Use spare monitoring cores. Flag client saturation,
  dropped iterations, server restarts, or fewer completed requests than scheduled. A shorter
  queue of completed requests is not a latency improvement. Reject undersupplied runs.
- Report per-run fresh sample count, p50/p99/p99.9/max, throughput, retry/modify/cancel counts,
  errors, drops and worst candidate p99. All five probes-off candidate runs must individually
  satisfy p50 <= 1.2 ms and p99 <= 5 ms, with at least five measured minutes, 20,000 fresh
  successes, zero errors and zero drops per run. If short on samples, rerun both halves longer.
  Report p99.9 with count, not as a gate; do not average percentiles or publish only the best run.

Use `perf_suite` WAL append, metadata sync, apply and single-commit controls on the same disk
in separate runs. They do not measure HTTP acknowledgment. Measure three voters separately on
real same-DC hosts using the external smoke profile with matched duration, warm-up, pinning and
reported topology; do not apply the single-voter gate or infer HA latency from a local drill.
Without paired dedicated measurements, the latency target remains unverified.

### Shared-host attribution, 2026-12-17 (not acceptance)

Same laptop, kernel, Rust release profile and NVMe/ext4 root device as above. One voter,
loopback HTTP, node CPUs `0,2`, k6 v2.4.0 CPUs `4,5` (one different physical core with SMT).
Native runs had no server memory cap; Docker smoke used the historical 4 GiB/no-swap cap.
WAL, metadata, snapshots and audit shared the filesystem. Normal ticks, audit, snapshot and
purge enabled; optional SQL export off. No separate warm-up or CPU isolation. These short
smokes used 200 scheduled mixed requests/s and 200 preallocated / 400 maximum VUs.

| Server, starting state | Seconds | Requests/s | Fresh samples | p50 ms | p99 ms | p99.9 ms | Max ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `31eda12`, native, new seed | 75 | 199.98 | 7,540 | 2.031 | 4.781 | 12.523 | 29.603 |
| Instrumented binary, native, new seed, probes on | 75 | 199.98 | 7,540 | 1.937 | 3.311 | 6.713 | 8.761 |
| Same binary, native, new seed, probes off | 75 | 199.95 | 7,541 | 1.847 | 3.059 | 6.568 | 13.979 |
| Same binary, native, grown fixture, probes off | 60 | 199.93 | 6,041 | 2.078 | 3.473 | 7.073 | 13.547 |
| Same binary, native, grown fixture, probes on | 60 | 199.98 | 6,041 | 1.992 | 3.378 | 7.908 | 27.259 |
| Same binary, Docker smoke, new seed, probes off | 10 | 199.53 | 1,041 | 1.927 | 3.620 | 13.099 | 14.294 |

All six runs had zero errors and drops. The 75s runs each included 740 retry attempts, 1,480
modifies and 1,460 cancels; both grown runs had 590, 1,180 and 1,160 respectively. The latter
used copies of the same stopped directory after 7,541 fresh placements. Snapshot/purge indexes
advanced from 9,999/9,899 to 19,999/19,899 (off) and 20,000/19,900 (on). The highest fresh
p99 among probes-off instrumented smokes was 3.620 ms; **none met the 1.2 ms median target**.
Load and operation counts remained comparable with probes on. Maxima varied; these pairs do
not establish overhead, tail ranking, or a speedup.

The 3.059 ms observation was p99 of 7,541 successful fresh placements, not p99 of all 15,001
requests. That run made 11,221 order calls (7,541 fresh, 740 retries, 1,480 modifies, 1,460 cancels)
and 3,780 GETs (3,000 quotes, 316 accounts, 464 positions). GETs read local applied state without
a Raft read barrier; quote GETs can also trigger a recorded tick. Both 4.781 and 3.059 ms are
single-run observations; there is no measured between-run variance for those two builds here.
The 5 ms target applies to the dedicated single-voter HTTP gate, not a budget from which to
subtract or add a hypothetical network p99. A three-voter majority needs two durable votes,
not both followers. Measure replication, including batching, disk tails and failover.

Server binary SHA-256: `2a0eab6d9501a880895c06634ad12352e4c687b0a2540f8392880a2cca13e421`
at `31eda127324d7f288555c1abaf8629cb4b28a74f`;
`8e1df95ff3dac23fd46a2723816bc67261fbe33d1f2ae2e503a0506992006646` for that revision plus
the diagnostic worktree changes. Restored fixture snapshot SHA-256:
`28403b1cc632b8e2dca1a382855de1cdac8d9fb2cc6ef4695a94ba0ea21e4e5d`.

- At term 1, leader 1, index 448, one-command `client_write` took 1,409 us. Within that write,
  `wal_sync` took 579 us, `committed_meta_persist` 761 us (including 740 us slot sync),
  and `sm_apply` 14 us. Response construction after the write took 3 us. This identifies two
  flush costs on the **same write**, not the cause of an HTTP percentile.
- At grown snapshot index 14,999, capture took 9.66 ms and durable write 10.90 ms. A state
  mutex acquisition waited 18.56 ms over that interval. At index 20,000 the overlapping wait
  was 17.39 ms. The wait probe does not identify the HTTP operation; there were two such
  maintenance windows in 60 seconds, not evidence that moving publication would fix median
  or p99. Benchmark that separately before changing snapshot locking or publication order.
- Probes-off `perf_suite` controls on Docker (`i5-12450h-2c-4g`, same disk), p50/p99 in us:
  WAL batch of ten (100 batches) 769/1,026, metadata write (100) 768/1,171, in-memory order
  apply (1,000) 4/9, single-voter deposit commit (100) 1,418/1,823. Comparison passed against
  unchanged historical envelopes. On the baseline binary the unrelated `pending_trigger` p99
  exceeded its envelope once (1,680 us vs 1,626 us allowed); it measured 752 us on the worktree
  run. Do not attribute that difference to probes or refresh the envelope.

Next decision needs five dedicated pairs on a measured low-tail, power-loss-protected device.
No evidence here supports weakening either sync, changing quorum, or inferring commitment from
WAL length. Same-DC three-voter latency and power-loss behavior were not measured.

## Quote-driven execution at 1,000 inputs/s

Six independent netting scenarios use the single-voter node writer, durable Raft log and core
apply path. This is **not** 1,000 HTTP requests, fills, or full scenarios per second. Each cycle
uses a separate pre-funded USD account and one EURUSD position at most. Recorded bid/ask inputs
replace the synthetic ticker; no public quote-injection endpoint. Timed inputs include entry,
trigger or decision, quote reset, and any manual cleanup. Funding and final checks are untimed.
Audit reconciliation and snapshot-policy checks run during measurement. No SQL export or HTTP.

```sh
cargo test --locked -p relia-node --lib service::execution_bench::six_execution_paths_survive_durable_apply_and_restart -- --exact
TMPDIR=/path/on/benchmark/disk RELIA_ACK_DIAGNOSTICS=0 taskset -c 0,2 \
  cargo test --release --locked -p relia-node --lib service::execution_bench::durable_execution_1000_inputs_per_second -- --ignored --exact --nocapture
```

The ordinary CI fixture checks intermediate fills, net positions, cash, margin, ledger postings
and protective order states after each input, then compares the state hash after restart. The
paced run checks every applied reply and every account's final state outside the timed path.
A lost input, saturation drop, duplicate reply marked as replay, or incorrect outcome fails the
run. The `execution_report=` JSON includes throughput through drain, writer admission lag, and
latencies from both scheduled arrival and actual enqueue until observation of the applied reply.

2026-12-17: same shared i5-12450H host and ext4 NVMe above, native Rust 1.100.1 `--release`
test binary (`31eda12` + benchmark worktree), generator and node on CPUs `0,2`, no cgroup cap,
strict sync, probes off. Each row is one 6-10 s window, 2,000 cycles. Times below are in ms,
from the scheduled **triggering input** to its applied reply, not time resting before a fill.

| Outcome | Inputs | Verified outcomes/s | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Resting limit fill | 8,000 | 249.92 | 2.144 | 3.017 | 3.873 | 11.353 |
| Full take-profit | 6,000 | 333.25 | 2.179 | 3.136 | 4.207 | 12.714 |
| Full stop-loss | 6,000 | 333.18 | 2.306 | 3.456 | 5.214 | 8.249 |
| Partial close | 10,000 | 199.91 | 2.402 | 3.776 | 5.160 | 13.348 |
| Margin call (alert, not liquidation) | 8,000 | 249.92 | 2.271 | 3.363 | 4.590 | 10.417 |
| Average down | 10,000 | 199.95 | 2.353 | 4.179 | 6.633 | 12.003 |

All 48,000 inputs completed (999.54-999.75/s including drain), with zero rejects, drops or
forced liquidations. The producer issued 179 inputs at least 1 ms late; scheduled latency
includes this delay. Partial close retained protection on two remaining lots. Buying one lot
at `1.08433` and two at `1.08403` gave three at `1.08413`. The margin fixture emitted 2,000
alerts at 97.60% margin level before manual cleanup. These runs test top-of-book broker
execution, not exchange-depth matching, simultaneous trigger fan-out or production latency.

### Market fills with closed order history (2026-12-17)

Single native voter, same shared i5-12450H, CPUs `0,2` shared with generator, no cgroup RAM cap,
ext4 local NVMe, Rust 1.100.1 `--release`, probes off unless noted. Compared two builds from
`31eda12` plus the same benchmark worktree, differing in protection selection. Executable SHA-256:
`1cbc1139f8f84af9dfa7f4ed57887aeb99bbdcddf5afbca074651127063db8fc` (original),
`e65d7d77c30dcdedebc0ddcb8b91145b85446d80e6bdb56018a9ba3f8a4090d2` (hybrid).
Setup placed and cancelled real GTC limits, verified flat exposure, took a snapshot and waited
for purge. Timed workload alternated 0.01-lot market buys and sells on one pre-funded account
against a fixed EURUSD quote. One input = one distinct durable fill. No HTTP, quote ticker,
periodic audit worker, or SQL export. Automatic Raft snapshots and strict sync remained on.
Verified every fill, spread loss, ledger posting, idempotency result and committed pointer.
Latency runs from scheduled arrival through observed applied reply; throughput includes drain.

| Closed history | Offered fills/s | Count per run | Original p99 ms (each run) | Hybrid p99 ms (each run) |
| ---: | ---: | ---: | --- | --- |
| 1,000 | 1,000 | 4,000 | 3.18, 4.65, 4.23 | 3.36, 4.27, 3.20 |
| 100,000 | 200 | 2,000 | 16.97, 8.75 | 3.07, 3.28 |
| 100,000 | 1,000 | 4,000 | All three failed admission at inputs 1,565 / 1,450 / 1,482 | 6.97, 4.44, 3.28; all verified |

Pair order reversed on the second run. Valid pairs had identical starting and ending engine
state hashes. Small-history ranges overlap; no speedup claimed there. Against 4,000 *live*
limits the index-only prototype regressed (2.302 ms quote-trigger p99). The retained hybrid
uses sequential iteration when the symbol's live set exceeds a quarter of all orders. Dense
control p99 was 0.871/0.817/1.137 ms versus 0.758/0.925/1.348 ms original (200 quotes/run).
Neither snapshots, WAL encoding, fsync, nor writer batching changed.

| Offered fills/s, 100k history | Verified fills | Achieved fills/s | p50 / p99 / max ms | Mean fills/batch |
| ---: | ---: | ---: | ---: | ---: |
| 2,000 | 8,000 | 1,998.6 | 2.12 / 3.46 / 7.95 | 2.71 |
| 5,000 | 20,000 | 4,997.9 | 2.13 / 3.97 / 9.73 | 6.88 |
| 10,000 | 40,000 | 9,993.2 | 4.10 / 6.66 / 11.52 | 26.76 |

**10k was a burst, not sustained capacity.** Each passing ramp lasted four seconds and had zero
drops or rejects. With 200,000 inputs scheduled over 20 seconds, the bounded reply sampler
refused input 74,842. Peak sampled writer queue depth was 992 of 1,024. No throughput or p99
reported for incomplete runs. A separate probes-on repeat stopped at input 74,288: at Raft
index 8,140, snapshot encoding/hash took 154.74 ms and snapshot write 70.08 ms under the state
lock; a concurrent state-lock acquisition waited 223.50 ms. Investigate snapshot publication
independently before increasing queue size or drawing a cluster-sizing conclusion.

```sh
TMPDIR=/path/on/benchmark/disk RELIA_MARKET_HISTORY=100000 RELIA_MARKET_RATE=10000 \
  RELIA_MARKET_COUNT=40000 RELIA_ACK_DIAGNOSTICS=0 taskset -c 0,2 cargo test --release --locked \
  -p relia-node --lib service::execution_bench::market::durable_market_fills -- --ignored --exact --nocapture
```

### Snapshot replay experiment (2026-12-17)

Same single voter, CPUs 0 and 2, ext4 on `/dev/nvme0n1p5`, strict WAL, 100,000 closed limits,
one funded account. Setup snapshot at index 3,140, purge through 3,040. Start state hash:
`blake3:c983f0d87df0820dbcfac5c440ff041b19675a5d01a350029fc8cd8294847fd5`.
No HTTP, concurrent quote feed, periodic audit worker, metrics scraping, or SQL export.

| Variant, probes off | Offered fills/s | Admission or verified fills | Fills/s incl. drain | p50 / p95 / p99 / max (ms) | Peak sampled queue | Peak RSS (KiB) |
| --- | ---: | --- | ---: | --- | ---: | ---: |
| Pre-fix | 10,000 | Refused input 71,250/200,000 | Not valid | Not valid | 999 | 456,668 |
| Owned capture | 10,000 | Refused input 148,746/200,000 | Not valid | Not valid | 1,011 | 975,116 |
| WAL replay prototype | 10,000 | 200,000 | 9,996.91346646306 | 2.206 / 3.184 / 6.033 / 55.978 | 267 | 1,018,664 |
| WAL replay prototype | 10,100 | 202,000 | 10,096.9594071974 | 2.272 / 3.185 / 3.933 / 25.258 | 182 | 1,218,808 |
| WAL replay with startup fence and audit reconciliation | 10,000 | 200,000 | 9,997.37714911516 | 2.323 / 3.368 / 5.367 / 31.005 | 229 | 1,238,876 |
| WAL replay with startup fence and audit reconciliation | 10,100 | 202,000 | 10,096.9817168281 | 2.188 / 3.074 / 4.519 / 19.370 | 131 | 1,179,168 |

Replay runs had zero rejected, missing, duplicate, or dropped inputs. The final run finished at
applied index 17,315 with snapshot 13,140, purge 13,040, zero queue at drain, and 202,000 deals
reconciled to audit after measurement. Sampled queue at 1 s and 19 s was 10 and 0. Existing
control does not report p99.9 or separate per-second scheduled and issued counts. The identical
200,000-input repeat reached full drain and reconciled all 200,000 audit deals; its rate including
drain was still below 10,000/s at exactly 10,000/s offered.

Probes-on repeats: owned capture held the state lock for 86.044 ms at index 8,140 and 113.935 ms
at index 13,140 (admission stopped at input 146,981). Replay held it for 1 and 2 microseconds
respectively. At 13,140, replay reconstruction took 537.270 ms off-lock, encode/hash 168.591 ms,
stage write/sync 65.224 ms, publication 1.954 ms, and purge 3.728 ms. Both normal replay cycles
published and purged, about 7.5 seconds apart. Replay trades lock time for CPU and a second state
copy; its full-state memory and snapshot size on a 3,030,000-fill run remain unverified.

Artifacts: `/tmp/kilo/relia-phase-d-snapshot/`, source `31eda127324d7f288555c1abaf8629cb4b28a74f`
plus the archived worktree. SHA-256: `Cargo.lock` `0dd61f9cef9c68e00e3ebd61fcc1741f3dfb4182cf5daefdf5abcfe89ce0160e`,
`tracked.patch` `46329de14bcc15afe32ddbb408186b84a98cc7340091fcc7985597f707d2e5aa`,
`untracked.tar` `c634c3c58a4f12d81c2beb4d1ca4ac3e695a8b2c35dff544e20bff1be6e41b87`.
Binary SHA-256 (Rust 1.100.1, `cargo test --release --locked -p relia-node --lib --no-run`):
`pre-fix` `e65d7d77c30dcdedebc0ddcb8b91145b85446d80e6bdb56018a9ba3f8a4090d2`,
`owned-capture` `de187eb94f1a72fcf7898c836e78d74f34ba8d4a33266e3b69447ebd27410a1f`,
`replay` `1b83a4f6029fea8063f17a6db29518c153d6b9437b78623ed78f3cd58b45a595`,
`final-replay` `89fe1e95449c02b30d8eac196bbf2fff3b28ea50712636cb289010525e89ef73`.

```sh
dir=/tmp/kilo/relia-phase-d-snapshot
env TMPDIR="$dir" RELIA_MARKET_KEEP_DATA=1 RELIA_MARKET_HISTORY=100000 \
  RELIA_MARKET_RATE=10100 RELIA_MARKET_COUNT=202000 RELIA_ACK_DIAGNOSTICS=0 \
  /usr/bin/time -v taskset -c 0,2 "$dir/final-replay" \
  service::execution_bench::market::durable_market_fills --ignored --exact --nocapture
```

### Phase D release decision

**Local three-process diagnostic (2026-12-17; not acceptance).** Shared NVMe/ext4 on the i5-12450H,
native `cargo build --release --locked -p relia-node --bin relia-node`, executable SHA-256
`84d39ccc320040200b029987ddbe98fb95d987bca8a1c98319c84e017cf4de14`. Voters on logical CPUs
`0,1`, `2,3`, `4,5`; Python client and peer proxies on `6,7`. Each CPU pair shares one physical core.
2 GiB cgroup cap per voter, 1 GiB for the generator, zero swap for all four. Fresh disposable cluster
per run, strict durability, single funded account, alternating EURUSD market orders, one new HTTP
connection per order, 32 client requests in flight maximum. Configured 1 ms added peer-frame RTT;
measured idle echo medians across the healthy runs were 2.43 to 2.73 ms, not a 1 ms network.

Failover at 100 offered/s for 9 s: node 1 killed while replicating an outstanding order to node 2.
Node 3 served a fresh applied reply **1.396 s** after SIGKILL. Of 900 slots, 138 were not issued
while the client had no leader route, 761 returned fills, and one lost its reply. Before retry, the
new leader already had all 762 fills. Original-key retries added no duplicate. Both survivors
verified 762 audited deals. No memory-high or OOM events. All nodes stopped after measurement.

| Offered orders/s, 3 s | Fills verified per voter | Client slots dropped | Observed fills/s incl. drain | Successful schedule-to-reply p50 / p99 / p99.9 / max (ms) |
| ---: | ---: | ---: | ---: | --- |
| 100 | 300 | 0 | 100.13 | 6.19 / 10.09 / 12.91 / 12.91 |
| 200 | 600 | 0 | 199.64 | 13.79 / 19.31 / 24.19 / 24.19 |
| 500 | 1,500 | 0 | 497.03 | 15.62 / 21.81 / 24.71 / 25.03 |
| 1,000 | 3,000 | 0 | 995.84 | 17.22 / 24.38 / 25.75 / 26.44 |
| 2,000 | 4,581 of 6,000 | 1,419 | 1,517.79 (incomplete) | 17.99 / 24.76 / 28.65 / 30.42 |

One observation per rate, no error bars. Rate spans first scheduled arrival to last completion;
at low rates this can be slightly shorter than the three-second window. All issued orders filled
and audited on all three voters. At 2,000/s, generator hit its in-flight cap, not a server rejection.
Latency excludes unissued slots; no full-workload p99 for that step. Peak voter cgroup charge
169.82 MiB; zero `memory.high`, `max` or OOM events. Stopped before 5,000/s. This run does not
measure sustained saturation, commit-only latency, quote storms, or distinct-disk failure.

**Client in-flight sweep, 2,000 fresh orders/s.** Same binary, CPU pairs, cgroup caps, peer delay,
and workload as above. Three runs per setting, each on a fresh three-voter cluster; 6,000 slots
over three seconds per run. Setting order: `8,16,32,48,64`, reverse, then `32,8,64,16,48`.
Only the client limit changed (its thread-pool ceiling also scales with that parameter).

| In flight | Verified fills/s incl. drain, min to max | Unissued slots, runs 1 / 2 / 3 | Successful HTTP p99, min to max (ms) |
| ---: | ---: | --- | ---: |
| 8 | 462.49 to 480.60 | 4,607 / 4,552 / 4,567 | 18.95 to 21.98 |
| 16 | 849.27 to 881.33 | 3,439 / 3,415 / 3,341 | 20.52 to 21.20 |
| 32 | 1,485.31 to 1,519.97 | 1,412 / 1,521 / 1,441 | 24.31 to 25.10 |
| 48 | 1,880.53 to 1,898.91 | 310 / 266 / 322 | 28.16 to 28.59 |
| 64 | 1,984.27 to 1,991.06 | 0 / 2 / 1 | 30.29 to 30.58 |

Every issued order filled and audited on all three voters. All skipped slots were client-capacity
drops; only one of 15 runs passed the full zero-drop check. No cgroup memory-high or OOM events.
At 64 the client nearly delivered the offered schedule, but not reliably with zero drops. These
short single-host runs do not establish production capacity. Raw reports, per-slot rows and
reproduction script: `/tmp/kilo/quorum-inflight-7hLTse/`.

**10,000 scheduled HTTP market orders/s, 64 in flight.** Same release binary, shared-host
three-voter topology, 1 ms configured peer-frame delay, RAM caps and single funded account as the
sweep. Three seconds per fresh cluster, 30,000 scheduled slots per run. Only the capped healthy
diagnostic's schedule ceiling changed. No server or durability tuning.

| Run | Issued and audit-verified per voter | Skipped before submission | Verified fills/s incl. drain | Successful schedule-to-reply p50 / p99 / p99.9 / max (ms) |
| --- | ---: | ---: | ---: | --- |
| 1 | 7,503 | 22,497 | 2,484.30 | 26.41 / 36.37 / 40.18 / 42.42 |
| 2 | 7,642 | 22,358 | 2,533.19 | 25.82 / 37.32 / 45.79 / 52.03 |
| 3 | 7,560 | 22,440 | 2,502.02 | 26.41 / 35.87 / 40.55 / 41.59 |

All three zero-drop checks failed. Every skip was `drop_capacity` at the client, not a server
rejection. All issued orders filled and reconciled on each voter; no memory-high or OOM events.
The cluster did not receive 10,000 orders/s, so these runs cannot establish its capacity at that
ingress rate. Raw reports and per-slot rows: `/tmp/kilo/quorum-10k-T23p4j/{r1,r2,r3}/`.

**Persistent HTTP client (2026-12-17).** See [client profiles and commands](../loadtests/README.md#which-client-does-this-test-represent).
Same local voter binary and disks, 1 ms configured added peer RTT. Measured workload used k6 on
logical CPUs 6,7 (one P-core), fixed `GOMAXPROCS=2`, 1 GiB hard limit, no swap. These k6 HTTP
durations exclude generator dispatch lateness and connection acquisition, unlike the cold-client
schedule-to-reply measurements. Do not compare their p99s as a speedup.

At 200 mixed requests/s for five seconds, 256-VU sender control received 1,001 tagged requests on
256 TCP connections (745 reused), with a synthetic 20 ms response delay. Real three-voter run
completed 1,001 requests (713 order calls, 288 GETs), zero errors or drops, 37 successful same-key
replays. Fresh placement HTTP p99 was 16.762 ms (554 samples, includes pending placements).
All voters agreed on 457 audited fill identities. Local fixture is one account, direct HTTP/1.1,
synthetic live quotes, no production TLS/edge. One short run, not a capacity or latency gate.

At 10,000 fresh orders/s for three seconds, delayed responder received 17,915 requests at 256 VUs
and 17,263 at 384 VUs, out of 30,000 scheduled per run. Measured reused requests were 17,659 and
16,879 respectively. Both controls failed the zero-drop requirement. No high-rate persistent
quorum result: the generator/responder setup did not qualify. Keep cold-client results separate.
Raw artifacts `/tmp/kilo/relia-client-3pRNZl/`: `control-mixed-2`, `quorum-mixed`, `control-10k-256`,
`control-10k-384`. Initial `control-mixed` stopped on a dotted kernel statistic name during report
collection; excluded. Each control's original `arrival_span` check used issued count. For partial
schedules that check now uses planned count; both high-rate runs still fail on missing arrivals.

**Expanded Docker sender (same host).** Same 10,000 fresh requests/s for 3 s and 20 ms responder
delay. k6 on logical CPUs 6-11 (one SMT P-core and four E-cores), `GOMAXPROCS=6`, verified CPU
quota 6, 1 GiB hard RAM limit, no swap. One fresh process per setting. No voter received traffic.

| VUs | Requests received (30,000 planned) | Completed/s incl. drain | Successful HTTP p99 | k6 reported dropped iterations |
| ---: | ---: | ---: | ---: | ---: |
| 256 | 27,506 | 9,101.92 | 35.54 ms | 2,496 |
| 384 | 28,903 | 9,523.23 | 42.67 ms | 1,096 |
| 512 | 29,801 | 9,685.08 | 43.78 ms | 635 |

No HTTP errors, cgroup memory-high events, OOM kills or CPU quota throttling. All received
requests completed. Reported k6 drops did not equal planned minus received; at 512 VUs actual
shortfall was 199, not 635. Keep server arrival counts and k6 drop counts separate. All three
runs failed both the required received count and the zero-drop check. No matched quorum run.
Raw reports: `/tmp/kilo/docker-client-AdKHhB/control-{256,384,512}/`.

**Interpreting k6 drops.** Pinned [constant-arrival-rate executor](https://github.com/grafana/k6/blob/dd9395906d48437a8d7ab53e309afa47ad8d67e0/lib/executor/constant_arrival_rate.go#L313-L369)
uses a timer and duration cutoff, not a fixed iteration count. It emits one `dropped_iterations`
sample when no VU accepts a timer event. It does not emit a final batch of drops for unvisited
slots. Therefore `issued + reported drops` measures starts and failed handoffs, not the configured
slot count. At 512 VUs the original 30,436 total was 436 above plan, consistent with dispatch
continuing past the nominal cutoff. Historical aggregate alone cannot timestamp those drops.

**250 ms diagnostic repeats.** Same 512 VUs, CPUs 6-11, 20 ms responder delay, 10,000/s for 3 s.
Two probes-off controls followed by two probes-on controls; one release binary for all four.

| Control | Issued = received = returned | k6 reported drops | Issued + drops minus 30,000 | Completed/s incl. drain |
| --- | ---: | ---: | ---: | ---: |
| Off 1 | 30,048 | 685 | +733 | 9,667.95 |
| Off 2 | 29,221 | 779 | 0 | 9,666.23 |
| On 1 | 27,053 | 2,948 | +1 | 8,954.98 |
| On 2 | 27,733 | 2,268 | +1 | 9,180.07 |

On 1 recorded drop decisions from 167 to 2,962 ms after scenario start. Worst 250 ms window
started at 681 ms: 329 drops. On 2 recorded drops from 157 to 2,947 ms; worst window started
at 222 ms: 309 drops. Neither run recorded a drop at or after 3,000 ms. Client observed 235 and
225 replies respectively at or after 3,000 ms during drain. Timestamps use millisecond precision;
HTTP calls and replies are not executor handoff timestamps. No HTTP errors. Matched probe-off
rates were higher; CSV output and filtering share generator CPU. Do not use these traced rates
as capacity estimates or infer the exact timing of the off-run +733 from the on runs.

Artifacts: `/tmp/kilo/relia-windows-46rGOP/{off-1,off-2,on-1,on-2}/`; `slot-windows.json` joins
planned, issued, arrived, handled, returned and dropped counts, including the drain windows.
`k6-windows.json` records first/last sample time and counts at/after nominal end for each counter.
No Raft runs. All four 10k controls failed zero-drop qualification.

For transport isolation compare status-only k6 (response bodies discarded) with the full
production-client profile separately. A status check cannot verify a fill. Host-network Docker
on Linux does not put this loopback flow through a Docker bridge. A late positive connecting
time can be a VU's first request: check accepted connections versus reuse before calling it churn.
Do not subtract HTTP p99 from iteration p99 to estimate VM overhead, or treat a loopback delay
fixture's response time as order commit latency.

**Stage A, same k6 executable inside/outside Docker.** Sequential 3 s controls, 10,000 fresh
orders/s, 512 VUs, fixed 20 ms synthetic responder on CPUs 0,1, k6 on 2-7. Docker used host
networking. Both client environments had a six-CPU quota and 1 GiB RAM cap. Two runs per cell;
ranges below are observations, not confidence intervals. Positive connecting times after 200 ms
were counted by issue time. All eight runs had zero such samples and exactly 512 independently
observed workload sockets. All issued requests returned HTTP 200. No TCP churn explanation.

| k6 placement, validation | k6 drops (two runs) | Connecting p99 (ms) | HTTP p99 (ms) | Iteration p99 (ms) |
| --- | --- | ---: | ---: | ---: |
| Docker host, full | 235 / 1,641 | 0.177 / 1.625 | 46.06 / 48.98 | 63.26 / 79.39 |
| Native, full | 329 / 1,199 | 0.347 / 0.174 | 44.99 / 48.86 | 65.11 / 76.06 |
| Docker host, discard body/status only | 21 / 175 | 0.631 / 0.213 | 38.95 / 41.46 | 48.16 / 58.94 |
| Native, discard body/status only | 11 / 44 | 0.241 / 0.354 | 38.60 / 39.51 | 45.46 / 48.39 |

**Stage B, native GET sanity test.** `oha 1.17.0` installed with `cargo install oha --locked`.
Same responder on CPUs 0,1, oha on CPUs 6,7, `TOKIO_WORKER_THREADS=2`, `ulimit -n 65535`.
`oha -n 30000 -q 10000 -c 350 --latency-correction --no-tui` against tagged fixture account
GET, not a market-order placement. All 30,000 HTTP 200s received and returned in 3.024512195 s,
9,918.95/s including drain, no errors, 17% CPU, 350 measured sockets, 29,650 reuses. Corrected
p99 **23.142555 ms** missed the 23.0 ms target; max 33.177715 ms. `somaxconn=4096`, listening
socket backlog 128, two responder workers. No host settings changed. Initial launcher stopped
before producing output; `stage-b-retry/` is the completed attempt. Both assigned CPU pairs
are SMT siblings (one physical P-core per process, two logical CPUs).

Stage A/B raw evidence: `/tmp/kilo/native-qual-Tk6XIj/stage-a/results.json` and
`/tmp/kilo/native-qual-Tk6XIj/stage-b-retry/{oha.json,time.txt,responder-stats.json}`.

**Native sender gate: PASS, 2026-12-17.** Stage C: 30,000 planned, issued, received and validated;
zero drops/errors. Each of twelve 250 ms windows issued exactly 2,500 orders; 203 replies arrived
in drain. Corrected p99 21.116213 ms, max 22.084733 ms. Warmup verified 350 distinct sockets
in 33.486 ms, within 500 ms. Passive `ss` samples during traffic showed 350 established and no
SYN-SENT sockets. Instrumented connector recorded no timed connect attempts. Synthetic orders
only, no proof of Raft persistence.

Stage D used identical binary for three consecutive runs with 10 s cooldowns. Each row scheduled,
issued, received, returned and validated **200,000** distinct slots, with zero drops, zero errors
and zero duplicate order or deal IDs. Rates include drain. CPU is process CPU during the timed
interval, where 100% is one logical CPU. Latencies run from scheduled arrival to full HTTP body.

| Run | Count | Drops | Elapsed (s) | Requests/s | Corrected p99 (ms) | Max (ms) | CPU (%) | New TCP handshakes at/after 250 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 200,000 | 0 | 20.020878366 | 9,989.5717 | 21.134368 | 23.687200 | 62.08 | 0 |
| 2 | 200,000 | 0 | 20.020788622 | 9,989.6165 | 21.232023 | 25.072273 | 67.50 | 0 |
| 3 | 200,000 | 0 | 20.020767412 | 9,989.6271 | 21.164944 | 25.013876 | 67.40 | 0 |

All seven sender checks passed in every run. Generator `taskset -c 6,7`, two Tokio workers,
responder `taskset -c 0,1`, two workers, `ulimit -n 65535`, Rust `1.100.1 (20ddd0171 2026-11-25)`,
Linux `7.0.0-44-generic`, release build `cargo build --release --locked -p relia-bench`.
No commit created: generator was uncommitted on base `31eda127324d7f288555c1abaf8629cb4b28a74f`.
Frozen executable SHA-256 `562d4361ddaf49a9dd339d0cedbbc45b787ae2b2dc613dfbb32f7d5396071eb6`;
responder `6dfe94bb7f7144dcacdfa0676eb1c06e0e2a2f602c5db8880eb50fcb5d85fc2c`;
source archive `generator-source.tgz` SHA-256 `d75b5c379668d591294a8440265e0940764d48c16a75214cc79d1ddea92ecb0f`.
Evidence root `/tmp/kilo/native-qual-Tk6XIj/`: `stage-d/provenance.json` contains per-input hashes,
`stage-d/runs.json` all gate decisions, `stage-d/run-{1,2,3}/client/{slot-windows.json,histograms.json,slot-ledger.jsonl,summary.json}`
per-run measurements, `stage-d/run-{1,2,3}/{responder-stats.json,time.txt}` independent responder
and process evidence. Whole-process GNU time includes warmup and artifact writes; not the rate denominator.

#### Local voter diagnostics (2026-12-17)

Evidence root: `/tmp/kilo/relia-local-77JsyN/`. No dedicated or cloud hosts used. Frozen sender
accepts only its synthetic responder; real-voter tests require a separate local client profile.
Do not attribute differences from the historical 3.059 ms k6 observation to generator overhead
alone. The harnesses use different HTTP stacks, and the earlier result has no paired variance.

**Concurrent sender check.** `scripts/local-dual-stream.py` pinned the frozen HTTP sender and
a fixed-arrival binary quote producer to CPUs 6,7, sibling threads on one physical core. During
10.02145 s of HTTP traffic, all 100,000 synthetic orders validated. A separate loopback receiver
on CPU 8 checked sequence, symbol and fixed-point bid/ask for all 130,000 quotes during a 13 s
schedule covering the HTTP interval. No quote loss. Combined sender CPU **74.81 to 74.82% of
one logical CPU** (bounds from 100-quote sampling); HTTP alone used 68.10%. Receiver, responder,
voters, proxies, IRQs and OS are not included. This synthetic 28-byte UDP feed does **not** inject
prices into Relia. MVP `NodeService::tick_locked` still submits recorded quote commands via Raft;
no separate 10k/s durable feed ingest is claimed. See `dual-stream/report.json`.

**S0 baseline.** Native `real-local` client SHA-256 `2002456d0793814164ad998e616ec91598aa6886ed5067a914a9b7a2e46e6adc`;
unchanged probes-off node `84d39ccc320040200b029987ddbe98fb95d987bca8a1c98319c84e017cf4de14`.
Restored identical snapshot/WAL/audit fixture independently per run; 200 mixed requests/s for 75 s.
Node on CPUs 0,2; client on 4,5. All 45,000 scheduled requests validated, no errors or drops.
Only fresh placements included below. Modify/cancel, replay, local quote/account/position GETs
have separate distributions; linearizable HTTP reads unsupported, zero samples.

| Run | Fresh samples | Submit to full reply p50 / p99 (ms) | Scheduled to full reply p99 (ms) |
| --- | ---: | ---: | ---: |
| 1 | 7,500 | 1.972 / 3.308 | 3.521 |
| 2 | 7,499 | 2.045 / 3.380 | 3.570 |
| 3 | 7,500 | 2.075 / 3.443 | 3.614 |

Spread `(max-min)/min`: 4.09% raw p99, 2.64% corrected. Passed local p99 reproducibility and
5 ms checks; all raw medians missed the distinct 1.2 ms target. Historical k6 3.059 ms p99 had
7,541 fresh samples in a different run. Not a paired transport-overhead experiment.

**S0/S2 attribution.** Complete joins: 7,500/7,500 at 200/s, 5,001/5,001 at 1,000/s. Maximum
per-request exclusive time reconciliation discrepancy: 0 us. In the slowest server p99 cohort
at 200/s, mean wall time 3.583 ms: WAL sync 1.915 ms, committed-pointer sync 1.385 ms, writer
queue 0.075 ms, apply 0.044 ms. At 1,000/s, mean wall time 4.467 ms: queue 2.224 ms, WAL sync
1.092 ms, pointer sync 0.904 ms, apply 0.041 ms. Queue is largest single contributor at S2.
These are means for the **same** tail requests, not sums of marginal p99s. No follower ACK on a
single voter; no independent exact consensus-decision or socket-flush timestamp. All stage
p50/p99s, timestamp definitions and request spans in `single-voter/{s0-trace,s2-trace}/trace-analysis/`.

**S5 single-voter HTTP fill rate: FAIL.** Fresh funded demo account, alternating 0.01 EURUSD,
strict durability and normal background ticks, snapshot and audit. Separate 3 s ramp controls
at 2k, 5k and 10k issued respectively 6,000, 15,000 and 30,000 orders, all filled and verified.
At 10k/s for 20 s, all 200,000 issued and returned, zero client drops; 148,330 validated fills,
51,670 committed rejections. `SYMBOL_STALE` rejection counter increased by exactly 51,670.
Validated fills/s including drain: 7,415.07. Successful fill scheduled-to-full-reply
p50/p99/p99.9/max: 2.486/9.849/25.978/38.149 ms. No valid all-placements fill-latency p99.
Maximum consecutive successful-fill reply gap **5.165512 s**, versus **22.238819 ms** for any
full HTTP reply. Commit-only p99/stall not measured. Do not weaken staleness checks or count
rejections as fills. Trace quote generation, enqueue and applied watermarks across the gap next.

Stopped-copy oracle verified 148,330 acknowledged = committed = audited deals, with no ambiguous
or duplicate fill. Correlated run/slot and original key to deterministic client order ID, allocated
order/deal IDs and integer ledger; request header alone is not a persisted receipt. Ending flat,
balance and equity both 9,110,033 cents; full committed `T1-N1-12872` state SHA-256
`9d7c2f33c2fee275b79df8e6d7cedd5db42a507445c758b27bceca8dc34cb96b`.
Artifacts in `single-voter/suite-manifest.json`, `single-voter/s5-full/{run.json,oracle.stdout,oracle-check.json}`.
Independent stopped-copy extraction `single-voter/s5-full/rejections-verified.json` confirms
the persisted response code distribution: `SYMBOL_STALE: 51670`, with the same state hash.
Follow-up diagnosis from the saved samples: the run's one snapshot took 8,162,107 us at applied
index 9,999, and `ticks_ingested_total` stopped advancing across that span (samples
190087982082961 to 190095976469764 ns). The combined ticker task awaited `maybe_snapshot` before
the next quote tick, so quotes crossed the 3 s staleness limit and orders were rejected. The
ticker is now split: `spawn_quote_ticker` polls at 250 ms (the 1 s quote interval remains
internally gated) and `spawn_snapshot_worker` owns snapshot/purge work; the regression
`segmented_quote_ticker` passed with a 4 s forced snapshot delay. The historical S5 result
remains FAIL until it is rerun with the fixed executables.

**S5 rerun after ticker split: local PASS.** Release node SHA-256
`289442f43c436783254380c367a9a635f4e4dc4fed7335937f9d1f96c1b59301`, same frozen native client.
The first rerun had zero rejections and 199,978 valid fills but hit the client's 512-lane cap
during an isolated ~60 ms early latency spike, dropping 22 slots (`s5-rerun-NdiLH5`). A second
fresh run had 200,000 planned/issued/returned/validated, `errors=0`, `drops=0`,
`achieved_rps=9997.61`, all 200,000 `fresh_market` outcomes `ok`. Full-body submit latencies:
p50 3.164 ms, p99 14.944 ms, p99.9 26.980 ms, max 44.999 ms; scheduled-to-full-body p99
15.258 ms; longest between full replies 23.308 ms. One snapshot landed at index 9,999 (purge
9,899); `ticks_ingested_total` rose 6 to 120 across the run with no pause, and cgroups reported
`resource_safe`.
Artifacts in `/tmp/kilo/relia-s5-rerun-hsQFl9/s5-full/` (clean) and
`/tmp/kilo/relia-s5-rerun-NdiLH5/s5-full/` (22-drop noise attempt). The stopped-copy oracle
verified 200,000 acknowledged = committed = audited deals, zero unacked/dropped/duplicate rows,
`safe_to_ramp=true`, committed `T1-N1-10380`, state SHA-256
`0e0f05fb00dc12e47ec351d08f7035ccd31f1de76d04722bb9377370cd78889d`.

**10 ms target follow-up: local PASS.** Sampled ack diagnostics with `relia_ack=info` showed
`metrics_scrape` up to 16.8 ms holding the core state lock while scanning all orders, plus
compliance lock waits during audit writes. Moving order/position gauges to incremental
`ApplyObserver` updates and removing those locks from `/metrics` produced two clean S5 runs on
release node SHA-256 `81961df07628fc8c43ec92e0632b7e108d15a2ddd9889c829cc2ef6310a3ca76`:
both had 200,000 planned/issued/returned/validated fills, `errors=0`, `drops=0`, zero rejections.
Submit-to-full-body p99 was 8.232 ms and 7.928 ms (p99.9 21.439/19.922 ms, max 45.461/42.431 ms);
scheduled-to-full-body p99 was 8.460/8.031 ms; longest between full replies 27.714/26.909 ms.
The stopped-copy oracle passed the second run with `safe_to_ramp=true` and state SHA-256
`08e9bc76be2a7157d29370768616c5f3fc61da0e01941b43da7b15dab9fb7fad`.
Artifacts: `/tmp/kilo/relia-s5-metrics-FM7VE6/s5-full/` and
`/tmp/kilo/relia-s5-metrics2-NExgoe/s5-full/`.

**Connection warmup follow-up.** `real-local` now opens 512 gated login connections before
`t0` (no orders), matching the synthetic client's connection warmup. The clean warmed S5 run
had zero connections established after `t0`, p50 2.838 ms, p99 6.061 ms, p99.9 17.752 ms,
max 27.527 ms, with all 200,000 fills valid and no errors/drops/rejects. A diagnostic warmed
run measured p99 5.819 ms, p99.9 11.837 ms, max 21.148 ms; the remaining outliers are late
(~18-19 s) bursts, not startup. Artifacts: `/tmp/kilo/relia-s5-warm-NmjigS/s5-full/` and
`/tmp/kilo/relia-s5-warmdiag-rQNVrQ/s5-full/`.

**Tail-batching follow-up.** Batching audit reconciliation to one append/HEAD fsync per sync,
removing the WAL mutex from metric counters and streaming the snapshot state hash produced a
clean warmed S5 run at node SHA-256 `c7d6dec2f49ca7b7ce4e49ab874bb48158ea6ea188e64d5b287e9f52708644d1`:
200,000 valid fills, zero errors/drops/rejects, p50 3.166 ms, p99 6.338 ms, p99.9 9.577 ms,
max 13.766 ms, longest reply gap 9.147 ms. Remaining >10 ms bursts were small late windows
(1.7 s, 10.2-10.3 s, 17.2 s), not connection startup. Artifacts:
`/tmp/kilo/relia-s5-opt-Je3SPj/s5-full/`.

**Snapshot encoding follow-up.** `encode_cut` now serializes the snapshot body and hashes the
state slice from that same postcard pass instead of serializing the full state twice. A warmed S5
run at node `83e4d1e0…` had 200,000 valid fills, zero errors/drops/rejects, p50 2.546 ms, p99
6.432 ms, p99.9 10.642 ms, max 14.674 ms. Tail was comparable within host variance; p50 improved
and snapshot encode work was reduced. Artifacts: `/tmp/kilo/relia-s5-enc-DsvITG/s5-full/`.
A lower-priority snapshot-thread experiment was tested and reverted: p99 was 5.932 ms but p99.9
and max worsened to 13.367/18.797 ms.

S5 has zero rejects/drops and p99 is below 10 ms locally; dedicated three-host acceptance is
still required.

**D1-D5: PASS locally at 100 fresh orders/s, not at production capacity.** Three private Docker
network namespaces on one NVMe, separate management and shaped peer bridges; 0.5 ms configured
added peer RTT. Idle ICMP median 0.545 ms (range 0.542 to 1.078 ms). Each voter had a 1 GiB cap,
768 MiB high and zero swap. Four phases, 800 scheduled placements each. All owned networks and
containers removed. Failed setup/drill attempts 1-5 retained separately, not pooled into attempt 6.

| Drill | Observed evidence on successful attempt 6 |
| --- | --- |
| D1: follower SIGKILL | Majority acknowledged all 800 placements; 699 scheduled after cut while follower down. Restarted follower caught up. |
| D2: leader SIGKILL during identified write | N3 acknowledged a fresh order 981.081 ms after N1 SIGKILL; longest consecutive ACK gap 986.873 ms. 734 original validations; other 66 recovered using original identities. |
| D3: isolated leader | Minority direct write timed out. Its WAL grew, but its persisted commit stayed `T2-N3-1619`, state hash unchanged, minority key absent after healing. Majority committed and audited 800 more deals. |
| D4: full cluster SIGKILL | Recovered from same directories, not a reseed. Raw leader had 3,188 committed deals; derived audit lagged by 51. All three recovered 3,188 audited deals before retries. Twelve pending requests reconciled with original keys. Stale compliance lock moved aside only after confirming old process dead. Not a power-loss test. |
| D5: canonical reconciliation | All three copies matched at `T3-N1-3234`: 3,200 unique orders/deals, no lost acknowledged writes, zero duplicate fills, balance 9,980,768 cents each. Canonical state 723,565 bytes; SHA-256 `ab24a2f78505dbce3b105b74c79abbda18dd38c81aa2ea10b8816ea1905dd84a`. |

See `fault-drills/attempt-6/{manifest.json,D5-oracle.json}`. The overall `manifest.json` in the
local evidence root indexes span CSVs, results and reconciliation artifacts. Local failover PASS
does not clear the grown-state learner, independent storage, dedicated HTTP or HA capacity gates.

**Segmented WAL control freeze, 2026-12-17.** Private, read-only copies on this host:
`.relia/control-freeze-20261217/` (excluded from Git). Old executable `bin/release-node` matches
both the probes-off S0 runs and drill attempt 6: SHA-256
`84d39ccc320040200b029987ddbe98fb95d987bca8a1c98319c84e017cf4de14`.
All 298 files passed `sha256sum --check --strict --quiet SHA256SUMS` from the archive directory.
`SHA256SUMS` SHA-256: `a1767417ca747f77a19a120d1e09bacc543b275da924a075b7693834df6653f7`.

- All 91 files from three probes-off S0 runs and traced S0/S2 match the original suite index,
  including slot ledgers, raw server traces and span CSVs. The six starting snapshot/WAL/audit
  files match all five run manifests. The archive excludes the demo seed file.
- `evidence/fault-drills/attempt-6/` contains all 124 files, including the D2 cut and retries,
  all three D4 crash and before-retry copies, and all three D5 copies. Fourteen files match the
  historical top-level index, including the drill manifest and D5 oracle. The other 110 have
  freeze-time checksums only. No new drill or stopped-copy replay ran during verification.
- `suite-inputs/` matches all 65 recorded suite-time source hashes and three drill script hashes.
  Its `Cargo.lock` SHA-256 is `2cdd4d0a5418300bc513247835de387fda891883bbd1b301116568abf6bf1c4c`.
  The suite recorded these inputs in a dirty checkout after the old node was built. No build-time
  record ties that exact lock and source tree to the executable. Use the frozen binary for
  comparisons; a rebuild would not establish historical identity.

**Segmented candidate: offline only (2026-12-17, Linux debug build).** No three-arm S0/S2
measurement or candidate D2/D3/D4/D5 drill ran. Prior strict-control latency and client ACK
reconciliation do not transfer to the new format.

| Check | Observed result |
| --- | --- |
| Old executable, disposable clean candidate | Frozen binary above exited 1. `strace` showed `read` on the `wal.log` directory returned `EISDIR`; all five files and both subdirectories were unchanged. Seed outside fixture. |
| Real rollover and corruption | A `64 MiB + 128` byte logical record crossed epochs and reopened intact. Pinned prefix stayed readable across append. Sealed corruption, wiped final frame and nonzero ready padding failed closed. |
| SIGKILL after synced append | Snapshot, hint and purge proved `T3-N7-1`; later `T3-N7-2` stayed unclassified. Replay restored one account. After replacing the conflicting suffix and committing `T4-N8-2`, clean reopen restored two accounts. No client ACK or majority inferred from local sync. |
| Loss of unsynced pages (model only) | Four first/last 4 KiB page combinations for each of a small append and a hint flush. Both pages lost: prior cut; both survived: valid new record; split survival: corruption. Not a power-loss test. |
| Restart fence | Isolated voter stayed unready. A resumed leader's successful heartbeat returned an older no-op while the suffix was still unapplied. Restarted follower stayed closed until local apply reached the quorum-confirmed full ID. |
| Follower install and purge, candidate v3 | OpenRaft 0.9.26 `install_full_snapshot` passed with short, conflicting and matching follower logs in each arm. After purge/reopen: exact cut `T3-N1-3`, membership `{1,2}` at `T3-N1-2`, committed vote for node 1 in term 5. A heartbeat applied retained matching `T3-N1-4` without retransmission. |
| Unresolved snapshot install | With a synced prepare record, the exact old file aborted the install and the exact new file finished it on reopen. A missing expected file and a different body at the same full ID both failed closed. Stopped inspection left the prepare record unresolved on disk in all four cases. Injected failures, not a power-cut measurement. |
| Checkpointed reclamation | A purge synced its record and changed hint, then wrote a digest-checked checkpoint at a new base epoch and removed old epochs. A live pin blocked reclamation without deleting a file. Reopen loaded the checkpoint state before replaying base records; stale old epochs and an unpublished checkpoint temp were ignored by stopped inspection and removed on writable recovery. A damaged checkpoint digest made both inspection and recovery fail closed. Follow-up: pins now keep their selected checkpoint bytes and open handles, so reclamation can unlink old epoch names while a pin exists and pinned replay stays exact; named epochs remain bounded. |
| Live fixture lifecycle | In a Linux `segmented-fixture` debug build, both arms opened a fresh node, fenced on quorum, accepted a quote tick, triggered snapshot/purge/reclamation, wrote a clean-stop marker, and reopened. Injected storage failure made readiness false, rejected reads and ticks, surfaced the failure signal, and `shutdown_unclean` left the fixture unclean. No HTTP or multi-voter failover timing was measured. |

Reproduce the old-executable check on this host:

```sh
RELIA_FROZEN_NODE="$PWD/.relia/control-freeze-20261217/bin/release-node" \
  cargo test --locked -p relia-store --features segmented-fixture --test segmented_crash \
  frozen_control_refuses_candidate_without_modifying_bytes -- --ignored --exact --nocapture
```

**Stop gate:** the opt-in Linux `segmented-fixture` node selector is available for disposable
fixtures; offline/live debug lifecycle checks cover startup fencing, fail-stop rejection and clean
restart. Reclamation is capped at 256 MiB of checkpoint state (larger states leave segments
unreclaimed), and the checks do not establish a syscall-by-syscall crash matrix, the full storage
trait suite, multi-voter failover or HTTP throughput. No measured sync count per append batch,
three-arm S0/S2 result or candidate D2/D3/D4/D5 drill result exists.

Reports: `/tmp/kilo/quorum-capped-YQHcgW/{failover2,healthy-*}/report.json`; `failover/` retains
the initial harness startup failure before traffic. Example with a fresh output path and unit name:

```sh
systemd-run --user --collect --quiet --wait --pipe --same-dir --unit="relia-quorum-$(date +%s)" \
  -p Delegate=memory -p MemoryMax=7168M -p MemorySwapMax=0 -p RuntimeMaxSec=120 \
  python3 -B scripts/quorum_diagnostic.py failover --capped --rate 100 --seconds 9 --rtt-ms 1 \
  --binary /tmp/kilo/quorum-capped-YQHcgW/release-node --out "/tmp/kilo/quorum-repeat-$(date +%s)"
```

| Gate | Status | Evidence |
| --- | --- | --- |
| Three-host sustained capacity and latency | BLOCKED | No operator inventory and no HA acceptance run. Local control is not this gate. |
| Dedicated 200 mixed HTTP req/s | BLOCKED | No dedicated paired runs. Earlier shared Docker p99 of 7.83 ms missed 5 ms. |
| Six execution paths and restart | PASS | `six_execution_paths_survive_durable_apply_and_restart`. |
| Grown quote fan-out | BLOCKED | FIFO/OCO regression tests passed; 1,000-account shock drill not run. |
| Under-load failover and grown learner install | BLOCKED | Local process kill recovered a fresh write in 1.396 s; dedicated-host and grown learner drill still unmeasured. |
| Clean backup restore | BLOCKED | Committed-tail and interruption tests passed; isolated operational restore not run. |
| Compatibility | PASS (local) | Legacy snapshot tests passed. Prior-source binary recovered `T1-N1-13140` plus committed tail through `T1-N1-17315` on a stopped copy, started its listener, and verified audit deal IDs 1 through 202,000. |
| CI | PASS | `just ci`, `cargo build --workspace --locked`, `cargo deny check`. |

Rollback binary: built from the archived pre-fix source; SHA-256
`3b45c9f9cc7f9625cfeb4c4e85b36bb1b4d32cc6f34b2d22de982523eb2b21f3`.
Original stopped fixture `snapshot.bin`, `wal.log`, `wal.meta` SHA-256 respectively:
`572ca3544976805752e1cfd11d2185a0cf6f2d0e8f519172239f3e013d90eff1`,
`5ab450027aa7989b11de88e7c307b8d3d3dca9fa3a7a55cee70fe3b610b8207b`,
`2b3e119d7b946d33c91676ee9b2739a0e2866103177e9a30427e7ab9df565ae5`.

Next bounded experiment: verify grown replay/install resource ceilings and disk failure around
directory sync. Replay bounds WAL input bytes, not full decoded state or retained inode size;
leave Phase D blocked for storage review before the five-run gate. Then build the HA acceptance
driver and exercise it on operator-supplied test hosts.
