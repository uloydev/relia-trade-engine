# 23 — Performance Architecture

Goal: **fastest correct engine**, not fastest-looking benchmark. Correctness, determinism, and
durability are hard constraints; within them we design for maximum throughput and minimum tail
latency. Every number below is a **budget/target** proven by the harness (17/§6), not a claim.

---

## 1. Latency & throughput budgets

| Path | Budget | Notes |
| --- | --- | --- |
| Feed parse (FIX/binary) | < 2 µs/msg | zero-copy, preallocated buffers |
| Spike filter | < 1 µs/quote | branch-light, precomputed thresholds |
| Quote sequencer + record | < 2 µs/quote | batched writes, no syscall per tick |
| Risk delta / position | 20–50 ns | O(positions in symbol), SoA |
| 10k positions valuation | 200–500 µs | incremental, per-symbol index |
| Order validation | < 5 µs | dense tables, interned symbols |
| Matching apply (market) | < 20 µs | no allocation, no syscall |
| WAL append + fsync (batched) | 20–150 µs | NVMe, group commit |
| Single-voter commit | < 300 µs p99 | local fsync, no network |
| 3-voter commit same DC | 0.5–2 ms p99 | majority round trip |
| Order ack end-to-end p99 | < 20 ms | client network dominates |
| Snapshot throughput | > 500 MB/s | background, compressed |
| Replay | > 100k cmds/s per core | snapshot + tail |
| Quote fan-out | 1M+ updates/s aggregated | coalesced, delta frames |

Scale-out model: one apply core per shard; a 16-core node runs many shards, not one giant lock.

---

## 2. Golden rules

1. **Hot path is allocation-free and syscall-free.**
2. **Keep data hot and contiguous:** SoA, dense ids, no pointer chasing, no `HashMap` per tick.
3. **Batch all I/O:** fsync, network sends, metrics, audit writes.
4. **Pin threads; isolate cores; bind NUMA.** Shard state, WAL, and NIC queue on one node.
5. **No async in apply.** Tokio only at API/edge; the apply loop is a dedicated OS thread.
6. **Monomorphic hot loops.** No `dyn Trait` dispatch per order or per tick.
7. **Precompute everything constant:** limits, reciprocals, price ladders, session calendars.
8. **Bounded queues with explicit coalescing.** Never unbounded; drop/merge is a policy.
9. **Measure tails.** HDR histograms with coordinated-omission correction; p999, not mean.
10. **No optimization without a benchmark.** Perf regression gates in CI.

---

## 3. Threading & CPU topology

```mermaid
flowchart LR
  subgraph NIC["NIC queues (RSS)"]
    Q1["queue 0"]
    Q2["queue 1"]
  end
  subgraph CoreA["Core 0 (isolated)"]
    FEED1["Feed parse thread"]
    SEQ1["Sequencer / record"]
    APPLY["Shard apply thread"]
    WAL["WAL / fsync thread"]
  end
  subgraph CoreB["Core 1 (isolated)"]
    RISK["Risk delta thread"]
  end
  subgraph CoreC["Core 2"]
    API["Tokio: API / control"]
    EDGE["Edge fan-out"]
  end
  Q1 --> FEED1
  Q2 --> RISK
  FEED1 --> SEQ1
  SEQ1 --> APPLY
  SEQ1 --> RISK
  APPLY --> WAL
  APPLY -. "state snapshot (seqlock)" .-> API
  SEQ1 --> EDGE
```

- The apply thread is the only writer of engine state. It never blocks on disk, network, DB, or
  logging.
- WAL fsync is a separate thread fed by an SPSC ring; it acknowledges commit back to apply.
- Market data threads feed apply via bounded SPSC queues, one per feed, merged by a deterministic
  sequencer.
- API reads use a **seqlock/RCU snapshot** of account/position views; readers never block apply.
- Optional `isolcpus`/`nohz_full` for apply and feed cores; IRQ affinity to the NIC core.

---

## 4. Memory & data layout

| Structure | Layout | Why |
| --- | --- | --- |
| Symbols | dense array indexed by `SymbolId` (u32) | O(1), cache-resident |
| Accounts | slab with generational index | stable ids, no hash per command |
| Positions | **SoA arrays** + per-symbol dense `Vec<PositionIdx>` | iterate only positions in symbol |
| Account aggregates | one cache-line-aligned struct per account | O(1) equity/margin |
| Price ladders | integer index `(price - base) / tick`, ring buffer of levels | no tree, cache-friendly |
| Pending stops | per-symbol binary heap keyed by trigger price + generation | O(log n), lazy delete |
| Idempotency | per-account ring + open-address set, bloom front | bounded, no global map |
| Ledger | append-only `Vec<Posting>` | sequential writes, O(1) balance |
| Order/position hot fields | separate arrays from cold metadata | minimize cache lines touched |

Rules:
- `#[repr(C, align(64))]` for hot per-account/per-thread structs; pad to avoid false sharing.
- Preallocate with capacity policy; **no `Vec` growth in the hot loop**. `try_reserve` at
  boundaries; reject commands on memory pressure.
- Prefault arenas at startup; optionally `mlock`/hugepages for state.
- Intern all symbols, currencies, and reason codes to integers at the edge. No `String` in
  matching/risk.
- Avoid `Arc<Mutex<…>>` entirely in the engine. Ownership is structural: single writer.

---

## 5. Tick path (highest volume)

1. **Parse** in place from a preallocated buffer (no copy); fixed-size message structs.
2. **Normalize** with integer math only; no string formatting, no allocation.
3. **Spike filter** with precomputed per-symbol thresholds; branch-light accept path.
4. **Sequence + record** into the per-symbol stream; buffer writes and flush in batches
   (e.g., 1–5 ms or 64 KB) on a dedicated thread.
5. **Risk delta** over the per-symbol position index; update per-account aggregates.
6. **Fan-out** coalesces to latest per symbol per flush window; subscribers get delta frames.

Determinism: the **recorded** quote sequence is what live and replay consume. Batching is allowed
for I/O and fan-out only; risk decisions still follow per-tick order.

Clock: one clock read per batch for non-regulatory uses; hardware/source timestamps for regulatory
fields. Never `gettimeofday` per tick.

---

## 6. Order path & Raft tuning

- Validation uses dense per-symbol/per-account structs; rejections are table-driven.
- Apply writes only to in-memory structures; **no disk/network/DB calls** inside apply.
- WAL: dedicated NVMe (separate from snapshots/audit), preallocated files (`fallocate`),
  `pwritev`/io_uring, group commit, `fdatasync` per batch.
- openraft tuning: `max_payload_entries`, replication batching, pipelining, heartbeat and
  election timeouts sized to the DC; snapshot streaming chunked.
- Intra-cluster network: tonic with connection reuse and mTLS session resumption; no per-command
  connection setup; optional compression off for small commands.
- Ack after commit; failures return retryable codes and rely on idempotency keys.

**Batching rule:** batch *commands*, never reorder them. One fsync for N commands, applied in
`Seq` order.

**Current MVP write path (implemented):**

- `NodeService` has a bounded writer queue (`mpsc` capacity 1024) and one writer task. It drains
  all queued commands up to 64 commands / 256 KiB with no artificial delay, submits one Raft
  `client_write`, and fans responses back in batch order. Single commands keep the v1
  `LogCommand` payload; batches use the v2 `LogBatch` payload. Quote ticks enqueue all six symbol
  `RecordQuote` commands as one group so they share one commit/fsync.
- Strict durability is unchanged: ack only after WAL `sync_all` and Raft commit.
  `wal.meta` uses two fixed slots with pwrite + one `fsync` instead of temp-file/rename/dir-sync.
- State-machine apply mutates state in place; reads use `CoreStateMachine::with_state` closures,
  `snapshot_view()` clones on demand, and `client_order_id` uniqueness uses the schema-v4
  `State.client_orders` index rather than scanning all orders.
- Metrics gauges refresh on scrape (`NodeService::metrics`) instead of `on_apply`. Write-path
  metrics: `raft_batch_flushes_total`, `raft_batch_commands_total`, `command_queue_depth`,
  `meta_writes_total`, `save_committed_calls_total`.
- WAL appends use pwrite at the tracked offset, reuse a scratch encoding buffer, reserve vectors,
  and best-effort `fallocate(FALLOC_FL_KEEP_SIZE)` extent preallocation while keeping `sync_all`.
  `MetaStore` caches the next slot/sequence (no read syscalls per write) and skips unchanged
  vote/committed/purged metadata writes.
- Quote valuation uses the schema-v5 `position_holders` index instead of scanning all accounts,
  and risk/challenge evaluation borrows account fields instead of cloning full accounts.
- Idempotency records store a 32-byte BLAKE3 fingerprint of the canonical postcard command instead
  of cloning the full command; conflict/replay semantics are unchanged.
- Phase C adds a schema-v6 symbol registry/override command surface, fixed-point FX conversion with
  auditable `fx_conversions` legs (no f64), spike-filter quarantine before risk/trigger evaluation,
  deterministic 1m OHLCV bars, and `/v1/bars` + market-data metrics (`ticks_rejected_total`,
  `bars_closed_total`, `symbols_quarantined`).

---

## 7. Risk / valuation hot loop

```
for pos_idx in positions_by_symbol[symbol] {
    let delta = (new_px - pos.last_px) * pos.qty * dir * contract_size;
    pos.last_px = new_px;
    pos.unrealized += delta;
    accounts[pos.account].floating_pnl += delta;
}
```

- O(positions in symbol), not O(all positions).
- Integer multiply via `i128` intermediate with a precomputed reciprocal for rescaling (avoid
  division in the loop).
- Stop-out check is a comparison against a per-account cached margin level; full stop-out scan
  runs only when a threshold is crossed.
- Margin requirement is cached per position and recomputed only on qty/price/leverage change,
  not every tick.
- Background invariant check (sampled, off-thread) asserts incremental == full recompute.

---

## 8. Matching / book structures (as they arrive)

- **Market orders (MVP):** direct lookup of top-of-book; constant time.
- **Limit book (Bit 11):** array ladder indexed by price tick, ring buffer per level; no
  `BTreeMap` in the hot path. Best bid/ask tracked as indices.
- **Pending triggers:** per-symbol heap; lazy deletion by generation counter; batch-evaluate on
  quote flush.
- **Expiry:** hierarchical timer wheel; no per-order timer thread.
- **Order index:** slab with generational handles; free-list reuse; no allocation per order.

---

## 9. Persistence I/O

| Concern | Design |
| --- | --- |
| WAL writes | dedicated thread, group commit, preallocated files, separate NVMe |
| Encoding | `postcard`/`bincode` (compact, fast); JSON only at API |
| CRC | hardware CRC32C |
| Snapshots | background serialize + zstd; `rkyv`/bincode for fast load later |
| Snapshot pause | minimize; double-buffer or fork-COW for large state (see below) |
| Replay | mmap snapshot + sequential log scan; parallel per shard |
| Compaction | truncate compacted prefix; never rewrite live tail |

Snapshot strategy options:
1. **MVP:** brief stop-the-world serialize (state is small for prop-firm); measure the pause.
2. **Scale:** double-buffered/epoch snapshot: apply continues into a new arena while the old is
   serialized; requires arena indirection.
3. **Fork + COW:** viable only with a single-threaded apply core and no held locks; avoids pause.

Pick per measured pause vs. complexity; never claim zero-pause without proof.

Audit journal: hash chaining is computed on the apply thread (cheap BLAKE3 over record bytes) but
**writing/fsync is batched off-thread**. Default: bounded-lag audit (e.g., < 100 ms) with the
Raft commit as the recovery truth; a strict synchronous-audit mode exists for compliance regimes
that require it, at a latency cost (documented in 07/§9).

---

## 10. Networking & API

- Edge: `io_uring` or epoll + `SO_REUSEPORT`, `TCP_NODELAY`, busy-poll (`SO_BUSY_POLL`) for feed
  sockets; optional AF_XDP/DPDK only where measured to matter.
- Feed parsing: zero-copy from socket buffers; no intermediate `String`.
- Client quotes: binary WS, delta frames, coalesced per flush; per-client bounded send buffer;
  slow clients are coalesced, never allowed to grow memory unboundedly.
- HTTP/JSON only for control/admin/low-frequency trading; never on the tick path.
- gRPC intra-cluster with connection reuse; avoid TLS handshakes per command.
- Backpressure: bounded channels everywhere; explicit policies (`CoalesceLatest`, `DropOldest`,
  `Reject`) per path; overload is visible in metrics.

---

## 11. Observability overhead

- Counters: relaxed atomics, per-thread shards summed at scrape.
- Latency: HDR histograms with preallocated buckets; no allocation per observation.
- Logging: bounded lock-free ring → background writer; debug/trace levels drop under load.
- Tracing: sampling, never per-tick spans on the hot path.
- Metrics scrape must not take a lock the apply thread needs.

---

## 12. OS / kernel tuning (production)

- CPU governor `performance`; `isolcpus`/`nohz_full`/`rcu_nocbs` for hot cores.
- IRQ affinity: NIC queues on dedicated cores; avoid sharing with apply.
- Huge pages (2 MB) for state arenas; `mlockall` where safe.
- TCP: tuned buffers, `somaxconn`, reuseport; RPS/RFS only where it helps.
- Filesystem: XFS/ext4 on NVMe; `noatime`; preallocated WAL; consider `O_DIRECT` for WAL.
- NUMA: shard memory and its WAL device on the same node; no cross-node hot access.
- Watch for: page faults, THP stalls, context switches, run-queue latency, steal time.

---

## 13. Benchmark methodology

- **Hardware pinned** in `bench/HARDWARE.md` (CPU model, cores, RAM, NVMe, NIC, kernel).
- Workloads: tick ingest, order burst, 10k-position valuation, stop-out storm, snapshot under
  load, failover under load, replay throughput, fan-out with N clients.
- HDR histograms, coordinated-omission corrected; report p50/p99/p999/max and throughput.
- Per-stage histograms so a regression is localized (parse vs. apply vs. fsync vs. commit).
- `perf stat` (IPC, cache misses, branch misses), flamegraphs for CPU, off-CPU analysis for waits.
- CI perf gate: fail a release on > 10% p99 regression on a pinned runner; nightly full suite.
- Never quote a latency without workload, hardware, and percentile.

---

## 14. Capacity model

| Resource | Baseline (per core, pinned) |
| --- | --- |
| Tick parse + filter | 200k–500k msgs/s |
| Command apply (simple) | 50k–100k cmds/s |
| Risk delta | 20–50 ns/position |
| Positions per shard | 100k+ (SoA) |
| Fan-out | 100k+ updates/s/core |
| WAL fsync (batched) | 5k–50k batches/s |
| Replay | 100k+ cmds/s |

Shards scale linearly until NIC/disk/kernel limits. Capacity is validated, not assumed.

---

## 15. Anti-patterns (banned)

- `HashMap`/`BTreeMap` lookups per tick or per order in the hot path.
- `String` formatting or allocation in matching/risk.
- `Vec` growth, `clone()` of state, or `Arc<Mutex<…>>` in apply.
- One syscall (fsync, send, clock) per tick/order.
- `async`/`await` inside apply; blocking the runtime with CPU work.
- `dyn Trait` dispatch per event; unbounded channels; global locks.
- JSON on the hot path; `f64` money; logging per event.
- Benchmarking without percentiles or with coordinated omission.

---

## 16. Trade-offs (explicit)

| Choice | Fast | Cost |
| --- | --- | --- |
| Strict fsync before ack | Yes (batched) | Higher ack latency than relaxed |
| Sync replication (Raft) | Majority commit | +0.5–2 ms vs. async |
| Synchronous audit mode | Compliance | +one durable write per batch |
| Single writer per shard | Deterministic, cache-local | Limited per-shard parallelism |
| Netting first | Smaller hot state | No hedging workflows yet |
| Zero-copy / `unsafe` buffers | Minimal copies | Audited unsafe surface |
| Stop-the-world MVP snapshot | Simple | Short pause on large state |
| Kernel bypass (optional) | Lowest ingest latency | Ops complexity; not default |

Rule: optimize only with measurement; never trade correctness or determinism for a benchmark.

---

## Performance harness commands

```sh
./scripts/perf-smoke.sh > perf-report.json
python3 scripts/perf-compare.py perf-report.json
python3 scripts/perf-compare.py perf-report.json --threshold 0.10 --baseline-dir bench/baselines
```

The harness reports JSON suites (`orders_apply`, `valuation`, `replay`,
`wal_append_fsync_batch`, `raft_single_commit`) with fixed-bucket histograms and
p50/p99/p999/max values. Public runners use the absolute smoke ceiling only. The 10% p99
regression gate applies when `bench/baselines/<suite>.json` exists; baselines are updated only
from a recorded run on pinned hardware listed in `bench/HARDWARE.md`. See `bench/README.md`.

### Offline native HTTP attribution (one voter)

Use the probes-off baseline for latency comparisons. For a separate diagnostic, the
existing node `fresh-trace` feature and `RELIA_FRESH_TRACE_FILE` capture up to 160,000
events in one process, flushing on graceful shutdown. Overflow or a crash gives no complete
footer. Preserve the orchestrator's run manifest, binary hashes, single-voter membership,
pins, client job, and trace path together: order IDs can repeat across restored fixtures.
Use login/read-only setup, no warmup orders. After the node and sender have stopped:

```sh
python3 -B scripts/analyze-native-trace.py --server "$STAGE/server.jsonl" \
  --client "$STAGE/client" --out "$STAGE/trace-analysis"
python3 -B scripts/test-native-trace.py -v
```

`client` holds the native `real-local` sender's `summary.json` and `slot-ledger.jsonl`.
The analyzer verifies the server and ledger digests against the same completed stage's
`run.json` and the ledger digest against the sender's summary.
`spans.csv` joins each validated fresh placement by its returned order ID and the server's
non-replay reply, then by request, command and full Raft LogId. Never join by time, row
position, or log index alone. Replays are reconciled separately; existing per-request
probes do not cover PATCH, DELETE or GET. An exact commit record is required; do not assign
some later committed high-water mark to the request. One voter has no remote ACK. The
WAL sync and committed-pointer persistence for the log are distinct from the unprobed
Raft decision itself. Ingress starts at edge middleware, not NIC receipt; response ends
at object availability, not socket flush. State-machine apply includes entry decode,
ordered commands, observers, and response encoding (no per-command timer in a batch).

`report.json` lists stage p50/p99 and contributions from the actual rows at or above
each nearest-rank p99 (server, submit-to-body, scheduled-to-body). `excl_*_us` columns
partition each request's full edge span. Nested sync is not charged twice. Concurrent
peer spans share one `concurrent_unknown` interval; gaps remain named, not treated as
disk, consensus, or network. Whole batch waits belong in each waiter's latency, not in
a sum across requests estimating disk work. Client dispatch and exterior residual are
outside the server sum. Every complete row must reconcile exactly at server clock
resolution (1 us). Missing, duplicate, or inconsistent evidence exits nonzero and
withholds run percentiles; known missing boundaries on joined requests remain in CSV.
