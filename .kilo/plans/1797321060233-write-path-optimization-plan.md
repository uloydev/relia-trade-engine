# Write-Path Optimization Plan (before Bit 13)

## Goal

Recover write-path throughput and tail latency on the 2-P-core / 4 GiB Docker baseline without
weakening durability, determinism, or API semantics. Keep `wal.fsync = "strict"` and ack only
after durable Raft commit.

## Evidence (current baseline)

- k6 load, 200 req/s mixed, 10s: 0 errors, 0 dropped, order ack p99 9.6 ms.
- k6 stress staircase, 2s stages: 1 VU 262 req/s / p99 6 ms; 8 VUs 322 req/s / p99 52 ms;
  32 VUs 299 req/s / p99 208 ms; 128 VUs 243 req/s / p99 993 ms. Knee ~320 mixed req/s.
- `perf_suite` baseline (Docker, `i5-12450h-2c-4g`): `wal_append_fsync_batch` p50 ~743 us,
  `raft_single_commit` p50 ~2434 us / p99 ~2795 us, `orders_apply` p99 ~16 us.
- Per-request workload is ~60% order mutations; each mutation currently goes through one
  openraft entry, one WAL fsync, one metadata write, state apply, and response encode.

## Confirmed hot spots in code

1. `crates/relia-store/src/core_state.rs` (`apply`, `publish`): every apply batch deep-clones
   the whole `State` (`inner.data.state.clone()`), then `publish` clones it again. Cost grows
   with orders, deals, ledger, and idempotency history.
2. `crates/relia-store/src/meta.rs` (`MetaStore::store`): every metadata write creates a temp
   file, `sync_all`, renames, and `sync_all`s the directory (two fsyncs + rename). Called from
   `WalLogStore::save_committed` on the commit path; explains much of `raft_single_commit` vs
   bare WAL fsync difference.
3. `crates/relia-store/src/wal.rs` (`read_range`/`read_bounds`): linear scan, clone, filter over
   the full in-memory `entries` vector on every `try_get_log_entries`; `append_batch` allocates
   a `Vec` per frame and grows `encoded` without reservation.
4. `crates/relia-node/src/service.rs`: each `submit_command` calls `raft.client_write` with one
   entry (one fsync per command); `tick_locked` awaits six quote commands serially. API handlers
   call `state_snapshot()` and clone full state for reads. `outcome_order_result` uses a linear
   `.values().find`.
5. `crates/relia-node/src/metrics.rs`: `on_apply` calls `refresh_gauges`, which scans all
   orders on every applied command; `NodeService::metrics()` also refreshes gauges on scrape.
6. `crates/relia-core/src/apply.rs`: `cancel_pending_for_inactive_accounts` scans all orders on
   every command; `sweep_expired` allocates `Vec`/`BTreeSet` even with no due expiries;
   `apply_place_order_v2` scans all orders for duplicate `client_order_id`; `protective_levels`
   in `service.rs` scans all orders per position view.
7. No batching of concurrent commands: docs/23 §6 explicitly calls for group commit, one fsync
   per N ordered commands, and batching rule commands never reorder.

## Decisions / constraints

- Keep strict durability and Raft commit-before-ack. Never weaken fsync for benchmarks.
- Preserve existing WAL v1 `LogCommand` decoding, snapshots v1-v3 upcasting, deterministic
  replay/state hash, and API response shapes.
- Add new state schema/indexes only where measured necessary; bump schema and provide upcast.
- No unbounded queues; explicit bounded backpressure on command ingestion.
- Change one layer at a time and record before/after measurements on the pinned Docker baseline.

## Ordered implementation tasks

### Phase 0 — Attribution and microbench coverage

1. Add microbench cases to `crates/relia-node/examples/perf_suite.rs`:
   - `meta_store_write` (single `MetaStore::store`), `wal_read_bounds` at 1k/10k entries,
     `state_clone` at 1k/10k orders/deals/idempotency, and a growing-state node apply case.
   - Keep existing suites and JSON schema; add results to comparison output only as new suites.
2. Add lightweight timing/counters (or temporary benchmark breakdown) for WAL encode/write/fsync,
   meta write, apply, response encode, and queue wait; confirm the ranking before editing.
3. Record baseline k6 `loadtest-smoke` and `stress-smoke` reports plus `perf-smoke` report in
   `/tmp` (or a temporary local report) for before/after comparison.

### Phase 1 — Remove accidental O(N) work and redundant syncs (no wire/state format change except
backward-compatible meta v2)

1. **State read-through / no per-apply full clone**
   - Add `CoreStateMachine::with_state<R>(&self, f: impl FnOnce(&State) -> R) -> Result<R, StoreError>`
     (or equivalent) that locks the inner state and runs a non-async read closure.
   - Remove full-state clone at end of `CoreStateMachine::apply` and the double clone in
     `publish`. Keep `snapshot_view()` as on-demand clone/cache for tests/snapshot paths; do not
     update it on every apply. Make `install_snapshot` avoid extra clones too.
   - Convert read-only `NodeService` handlers to `with_state` closures (no `.await` while the
     lock is held), building API DTOs inside the closure. Keep `state_snapshot()` as a test/public
     convenience only.
   - Fix `outcome_order_result` to use `state.orders.get(&OrderId::new(order_id))`.
2. **WAL hot path**
   - Change `Wal::read_range`/`read_bounds` to `partition_point` binary search on sorted entries
     (O(log n + k)); add tests for purge/truncate boundaries and non-zero starting seq.
   - In `append_batch`, reserve one encode buffer for total frames and encode frames directly
     into it (avoid per-frame `Vec` allocation); preserve exact frame bytes/CRC and `sync_all`.
   - Keep strict `sync_all`; do not switch to `sync_data` in this phase.
3. **Metadata single-sync format**
   - Replace `MetaStore::store` temp-file/rename/dir-sync with a fixed-size dual-slot meta file
     format v2 using pwrite + one fsync (`sync_data`/`sync_all` on one file), CRC + sequence per
     slot; loader accepts legacy v1 and selects newest valid v2 slot; corrupt/torn-slot recovery
     tests. Keep field semantics for vote/purged/committed.
   - Verify how often openraft calls `save_committed` in single-voter mode; add a test/counter if
     needed. Do not disable durability.
4. **Apply scans/fast paths**
   - `sweep_expired`: early return when `expiry_schedule` is empty or first key > `ts`; avoid
     allocating `Vec`/`BTreeSet` with no due expiries.
   - `cancel_pending_for_inactive_accounts`: stop scanning `state.orders.values()` every command;
     iterate only resting order IDs from `pending_by_symbol` (dedupe ascending OrderId) or trigger
     only on account-status transition; preserve deterministic order/reasons/events.
   - `protective_levels`: derive from resting indices instead of scanning all historical orders.
   - Reduce obvious allocations in `check_stops_level`, `tick_locked` snapshot handling, and
     avoid cloning specs/accounts where a short borrow works.
5. **Metrics off the apply loop**
   - Remove `refresh_gauges(self, state)` from `NodeMetrics::on_apply`; keep event counters
     atomically updated. Refresh gauges in `NodeService::metrics()` (and startup) from one
     state view under the read guard; preserve existing metric names/values and test assertions.
6. Record Phase 1 microbench and k6 before/after; verify no deterministic hash/API changes.

### Phase 2 — Remove remaining O(N) lookups and add bounded indexes

1. Add deterministic `client_orders: BTreeMap<(AccountId, String), OrderId>` (or equivalent) to
   `State` for duplicate-client-order-id checks; use it in place/order validation instead of
   scanning all orders. Bump `CORE_SCHEMA_VERSION` to 4 and add v1/v2/v3 legacy upcasters that
   rebuild the index from existing orders. Update store core_state tests and any golden snapshot
   fixtures via testkit (never hand-edit `testdata/`).
2. Re-evaluate other scans from Phase 0: per-symbol position holder index for
   `apply_record_quote`, protective lookup index if needed, and incremental account aggregates
   only if measurements show them on the hot path. Do not add speculative structures.

### Phase 3 — Group commit / command batching (main throughput lever)

1. Add a bounded writer queue in `NodeService` (e.g. `tokio::sync::mpsc` capacity ~1024) with a
   single background writer task. `submit_command` sends `(CommandEnvelope, ts_micros, oneshot)`
   and awaits per-request response; preserve FIFO order and backpressure; no unbounded channel.
2. Writer drains all currently queued requests up to a max batch count/byte limit (start 64
   commands / 256 KiB), with no artificial delay when only one request is waiting. Submit one
   Raft `client_write` per drained batch and fan responses back by batch index.
3. Versioned log payload:
   - Keep v1 `LogCommand` encode/decode unchanged for old WAL frames and single-command writes.
   - Add a v2 batch payload (`Vec<{ts_micros, CommandEnvelope}>`) with explicit version dispatch;
     update `LogCommand`/payload decoder, `CoreStateMachine::apply` to apply each item in order
     with the entry's term and item timestamp, and encode `Vec<CommandResponse>` as the entry
     response; writer maps responses to callers in order.
   - Preserve event seq ordering, idempotency behavior (including duplicate keys within one
     batch), reject responses, and gap/contiguity checks. Update fuzz target to cover v2 decode.
4. Batch quote ticks: `tick_quotes`/`tick_locked` enqueue the six symbol `RecordQuote` commands
   together (deterministic symbol order) so they share one commit/fsync instead of six.
5. Metrics/tests: add batch counters (e.g. `raft_batch_flushes_total`,
   `raft_batch_commands_total`, queue depth) for verification; add concurrent NodeService/HTTP
   tests proving all responses complete, state hash equals replay, duplicate keys are safe, and
   WAL frame count/entries reflect batching. Ensure bounded backpressure behavior is tested.

### Phase 4 — Validation, documentation, and baselines

1. Run full gates: `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
   `cargo test --workspace --all-targets`, replay/determinism properties, invariants, `cargo deny
   check`, UI copy check, fuzz smoke (`command_decode`, WAL/snapshot/API targets).
2. Add/update regression tests for every format/behavior change: WAL range/purge, meta v1/v2 and
   corrupt slots, state v4 upcast, v1+v2 log command decode, batched apply order/idempotency,
   batched tick quotes, metrics gauges after removal from `on_apply`.
3. Run pinned Docker baseline (`PERF_HARDWARE=i5-12450h-2c-4g PERF_CPUS=0,2 PERF_MEM_MB=4096
   PERF_RUNNER=docker`):
   - `scripts/perf-smoke.sh` + `scripts/perf-compare.py` (record microbench changes; update
     `bench/baselines/*.json` only after review with the same 1.5x shared-host envelope process).
   - `scripts/loadtest-smoke.sh` (200 req/s) and `scripts/stress-smoke.sh` VU staircase; compare
     against the pre-optimization baseline.
4. Update docs: `docs/22-database-contracts.md` (meta v2, batch log payload v2), relevant
   `docs/23-performance-architecture.md` notes/metrics, `bench/HARDWARE.md`/baseline README only
   if baseline numbers are refreshed.

## Acceptance criteria

- Strict durability preserved: no acknowledged command lost after restart; WAL old frames and
  snapshots v1-v3 still open; v4 upcast verified; replay state hash equal.
- No regression in API responses, async ordering, idempotency, metrics names, or bounded queues.
- Phase 1: `raft_single_commit` p50/p99 improves (expect removal of one metadata fsync + state
  clone; target p50 <= ~1.8 ms, p99 <= ~3 ms without regressing WAL microbench), and state
  clone no longer occurs on every apply batch.
- Phase 3 target: k6 stress staircase clean throughput knee at least ~2x baseline (~320 -> >=650
  mixed req/s at p99 <50 ms) and load 200 req/s order ack p99 <=5 ms, with zero errors/dropped
  iterations; if target is missed, stop and profile the remaining bottleneck before further
  speculative changes.
- All existing gates plus new tests green; commits split by phase with measurements recorded.
