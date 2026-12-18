# Latency Optimization Strategy

## Goal

Reduce S5 single-voter HTTP fill tail latency below the 10 ms p99 target and, as a secondary
stretch goal, reduce p99.9 and max below 10 ms without weakening:

- `wal.fsync = "strict"` or commit-before-ack durability
- deterministic replay/state hashes
- snapshots, purge or audit durability
- existing benchmark semantics (no order warmup, no dropped/rejected requests, no cherry-picking)

Strict legacy WAL remains the production default. Segmented WAL remains an opt-in Linux fixture
until its remaining safety gates and matched measurements pass.

## Current Evidence

Latest verified local results:

- Clean warmed S5 (`c7d6dec2…`): 200,000 valid fills, zero errors/drops/rejects, p50 3.166 ms,
  p99 6.338 ms, p99.9 9.577 ms, max 13.766 ms, longest reply gap 9.147 ms.
- Single-pass snapshot encode run (`83e4d1e0…`): 200,000 valid fills, zero errors/drops/rejects,
  p50 2.546 ms, p99 6.432 ms, p99.9 10.642 ms, max 14.674 ms.
- Connection warmup and audit batching fixed the earlier startup 42 ms max and the 51,670
  `SYMBOL_STALE` failures.
- Remaining >10 ms outliers are late short bursts around snapshot capture/encode and audit/WAL
  fsync contention, not HTTP connection setup or metrics scrape.
- Stage diagnostics measured snapshot capture 368-623 ms, snapshot encode 84-303 ms, snapshot
  write 32-98 ms, audit flush 5-16 ms, and legacy WAL/meta fsync spikes up to roughly 11-14 ms.
- Lowering snapshot blocking-thread priority was tested and reverted: p99 5.932 ms but p99.9/max
  worsened to 13.367/18.797 ms.

Current uncommitted worktree state to reconcile first:

- `crates/relia-store/src/core_state.rs`: single-pass snapshot body/hash encoding.
- `bench/HARDWARE.md`: snapshot encoding follow-up note.
- `scripts/__pycache__/` is generated and must not be committed.

## Constraints and Decisions

1. Fix p99 <=10 ms first; p99.9/max <=10 ms is the next stretch target, not an excuse to weaken
   correctness or hide slow requests.
2. Keep legacy strict WAL as default. Do not change snapshot, audit or durability semantics just
   to pass a local latency run.
3. Benchmark with the warmed `real-local` client, fixed release executables and hashes, fresh
   fixture data, external seed, cgroup resource limits and no order warmup.
4. Every optimization needs representative equivalence tests and stopped-copy oracle verification.
5. Do not move the node beyond its pinned benchmark CPUs or move snapshots beyond the measured
   topology as a shortcut.
6. Keep the 10 ms target distinct from dedicated three-host Phase D acceptance; local results do
   not replace dedicated-host runs.

## Ordered Implementation Plan

### 0. Reconcile and freeze the baseline

- Verify the uncommitted single-pass snapshot encode change preserves canonical snapshot bytes,
  manifest state hash and replay equality. Run store snapshot/hash tests, then commit it separately
  or fold it into task 1 after the baseline is recorded.
- Record current commit, release node/client SHA-256 hashes and build commands.
- Run two clean warmed S5 baseline runs on fresh roots. Keep one diagnostic run with
  `RELIA_ACK_DIAGNOSTICS=1` and `RUST_LOG=warn,relia_node=info,relia_ack=info`.
- Archive raw client ledger, `run.json`, sampled queue, node stdout/stderr, cgroup stats and oracle
  output under a new `/tmp/kilo` run root. Never overwrite historical evidence.
- Acceptance: baseline reproduces zero errors/drops/rejects, p99 below 10 ms, and records p99.9/max,
  stage durations and slow-slot timestamps.

### 1. Snapshot replay fast path (highest expected tail gain)

Files: `crates/relia-core/src/apply.rs`, `crates/relia-store/src/core_state.rs`,
`crates/relia-store/src/raft.rs`, focused tests.

- Profile replay allocations and CPU separately from previous-snapshot decode and replay apply.
- Introduce an internal replay-oriented apply path that avoids unnecessary event/response
  allocations only where it is provably state-equivalent. Replay must still preserve all state
  mutations, including `state.last_seq`, event sequence advancement, idempotency records and
  command responses that are retained in state.
- Do not assume events can be skipped: `emit`/`next_seq` advance state. Refactor toward a replay
  sink or conditional event builder that keeps exact state transitions and hashes without creating
  discarded `EventEnvelope` payloads/strings.
- Keep the public `apply_command` behavior unchanged for live apply, observer paths and tests.
- Add parity tests over representative command traces: fresh market order, pending/resting order,
  modify/cancel, quote tick, stop-out/position flip, rejection, idempotent replay, account and risk
  paths. Assert live/replay state equality and `state_hash` equality.
- Acceptance: snapshot capture CPU/elapsed drops materially without changing snapshot bytes,
  state hashes, membership, quote sequences or oracle results; full store and node tests pass.

### 2. Snapshot scheduling and frequency matrix

Files: `crates/relia-node/src/service.rs`, `crates/relia-node/src/main.rs`, benchmark scripts and
documentation.

- Run the same warmed S5 workload with `snapshot_every_entries` values 2,500, 5,000 and 10,000,
  using identical release binaries and fresh roots.
- For each run record snapshot capture/encode/write durations, count, WAL size, replay/recovery
  time, p50/p99/p99.9/max and oracle proof.
- Prefer the setting that reduces p99.9/max without increasing recovery time or WAL growth beyond
  the documented fixture budgets. Do not disable snapshots or defer them indefinitely under load.
- If adaptive scheduling is considered, define an explicit bounded catch-up rule and test slow
  snapshot plus shutdown interaction before adopting it.

### 3. Legacy WAL/meta fsync and batching experiments

Files: `crates/relia-store/src/meta.rs`, `crates/relia-store/src/raft.rs`,
`crates/relia-store/src/wal.rs`, `crates/relia-node/src/service.rs`, crash tests.

- Measure `wal_sync`, `committed_meta_persist` and `meta_slot_sync` distributions for the fixed
  warmed S5 deployment.
- Test writer batch coalescing/window tuning only as a controlled experiment. Record the p50 cost
  versus p99/p99.9/max gain; reject if p50 or queue depth regresses without a clear tail win.
- Evaluate `sync_data` versus `sync_all` only for files proven fixed-size with preallocated slots.
  It is not accepted until the strict crash and recovery tests prove the same durable prefix and
  no acknowledged write can disappear. Never weaken strict durability to gain latency.
- After segmented WAL safety gates pass, run matched strict/piggyback segmented measurements and
  report syncs per batch and tail distributions. Do not enable segmented WAL in production by
  default during this plan.

### 4. Audit and snapshot I/O contention

Files: `crates/relia-node/src/compliance.rs`, `crates/relia-node/src/service.rs`,
snapshot/audit tests.

- Keep audit reconciliation at one append/HEAD durability cycle per sync. Measure streaming JSON
  directly to the journal to avoid multi-megabyte temporary buffers.
- Evaluate whether audit journal and snapshot files can be isolated to a separate filesystem or
  I/O priority in deployment documentation. Do not assume code can fix single-device fsync
  contention.
- Changes to HEAD checkpoint frequency require an explicit crash-recovery proof that a complete
  journal suffix is recoverable and audited deals remain exactly once. Do not change this without
  passing compliance tests and stopped-copy oracle checks.
- Acceptance: audit remains durable and exactly once, with lower audit/WAL fsync contention and no
  new `AuditFlush` tail spikes.

### 5. Observability and regression guards

- Keep order/position gauges in incremental `ApplyObserver` updates; never restore state scans or
  compliance locks to `/metrics`.
- Keep WAL metric counters atomic and lock-free; add a regression test that `/metrics` does not
  touch the state or compliance mutex.
- Keep quote ticks independent from snapshot work and keep the 250 ms poll with internal 1 s quote
  gate; retain the forced-snapshot-delay regression test.
- Retain snapshot lock/capture/encode/write diagnostics and record slow-stage timestamps in S5
  evidence.

## Validation Matrix

Run for every accepted optimization:

1. `cargo fmt --all -- --check`
2. `cargo clippy --locked --workspace --all-targets -- -D warnings`
3. `cargo clippy --locked --workspace --all-targets --features segmented-fixture -- -D warnings`
4. `cargo test --locked --workspace --all-targets`
5. `cargo test --locked --workspace --all-targets --features segmented-fixture`
6. `just ci` and `cargo deny check`
7. Targeted replay/hash, snapshot, audit, metrics, crash and oracle tests.

S5 protocol for each candidate:

- Fresh private run root and external seed; fixed release node/client hashes.
- Warmed `real-local` client, 200,000 fills over 20 s at 10,000/s, normal ticks, snapshots, audit.
- Verify zero errors, zero drops, zero rejections, 200,000 valid fills and `safe_to_ramp=true`.
- Report p50, p99, p99.9, max and longest reply gap; run at least two fresh repeats before accepting
  a tail claim.
- Keep slow or noisy runs in the record; do not discard them to improve a headline number.

## Stop and Rollback Rules

- Any state-hash mismatch, replay divergence, snapshot mismatch, missing audit record or oracle
  failure is a hard stop; revert the optimization.
- Any crash/fsync change that cannot prove strict durability is rejected.
- A change that improves one local run but worsens p99.9/max or creates new queue/fsync spikes is
  not adopted without repeated evidence.
- Do not edit generated `scripts/__pycache__/` files; exclude them from commits.
- After local optimization, run dedicated three-host Phase D acceptance before clearing any
  production throughput or latency gate.
