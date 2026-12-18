# 07 — Persistence, Replication & HA (openraft)

## 1. Decision

Use **openraft** as the replication layer. Wrap it behind an internal trait so `relia-core` never
depends on it directly. Run **one voter in MVP**, grow to 3 voters for HA with no redesign.
See [ADR-004](adr/ADR-004-openraft-replication.md) for the Raft decision. Strict `wal.log` and
`wal.meta` remain the default. [ADR-012](adr/ADR-012-segmented-wal-commit-hints.md) defines a
fixture-only candidate, not a supported upgrade.

## 2. What is replicated

- The **Raft log stores commands** (client intents), not derived events. Every node applies
  commands through the same deterministic `relia-core` state machine, producing identical state
  and identical domain events.
- **Domain events** are derived on apply and written to an append-only **audit journal**
  (hash-chained) for compliance, reporting, and projections. They are reconstructable from the
  log, so they are not the authoritative truth — the committed Raft log is.
- **Market data (ticks)** does not go through Raft (volume too high). It is captured in a
  separate durable, per-symbol sequenced quote stream that replay consumes (see 03/§9). Snapshot
  metadata pins the last consumed quote seq per symbol.

**Authority:** the last validated snapshot and the committed Raft prefix after it determine
state. A synced entry can still belong to an uncommitted minority suffix. The audit journal
records derived events; the quote stream records market inputs.

## 3. openraft integration

Implement two openraft traits over our store:

| Trait | Implementation |
| --- | --- |
| `RaftLogStorage` | framed append-only WAL `[len][seq][term][type][payload][crc32c]`, fsync policy, truncate-on-conflict, range reads |
| `RaftStateMachine` | apply committed commands via `relia-core`, snapshot export/import, event emission to audit journal |
| `RaftNetwork` | Bounded, length-prefixed postcard TCP RPCs between voters; single voter opens no peer connections |

- Pin the openraft minor version; upgrades are explicit bits with a compatibility test.
- The store crate (`relia-store`) is the only crate that touches disk.

## 4. Write path & latency

```
client → gateway → engine.propose(command)
        openraft: append(term,index) → replicate to majority → commit
        → apply on state machine (deterministic) → events → audit
        → respond ack to client (after commit)
```

- **Group commit / batching:** commands arriving within a short window are batched into one
  append+fsync, amortizing durability cost. Config `max_batch`, `max_batch_delay`.
- **ACK semantics:** respond only after Raft commits the command with majority durability and
  the state machine applies it. Neither a local flush nor a saved commit pointer is a client ACK.
- **Latency expectations:**
  - Single voter: commit = local append + fsync; network-free.
  - 3 voters same-DC: + one majority round trip + fsync (~0.5–3 ms typical).
  - This is dominated by client network RTT in practice (5–50 ms); it does not violate the
    "sub-ms matching decision" because matching is still computed deterministically and quickly —
    only the durability ack waits for commit.
- **Slow follower** never blocks commit beyond majority; lag is metriced and a lagging voter can
  be caught up via snapshot.

Tuning details (dedicated WAL NVMe, group fsync, `pwritev`/io_uring, preallocated files, openraft
batching, pinned threads) are in `23-performance-architecture.md` §6/§9.

## 5. Snapshots

- Periodic engine snapshots (default every N applied entries or T seconds) + on log growth.
- Snapshot contains: full engine state (accounts, positions, orders, ledger, risk, prop rules),
  `last_applied_seq`, per-symbol `last_quote_seq`, schema version, and a state hash.
- Explicit non-authoritative events are NOT in the snapshot; they are re-derivable and live in
  the audit journal.
- Snapshot install to a new/lagging voter streams the snapshot, then replays log tail.
- Log compaction: entries ≤ snapshot index are truncated per openraft policy; audit journal
  retention is independent (compliance-driven).

Bit 16 defaults: snapshot after 5,000 applied Raft entries or 300 seconds with new applied
entries. Keep 100 covered entries by default. Override with `RELIA_SNAPSHOT_EVERY_ENTRIES`,
`RELIA_SNAPSHOT_INTERVAL_SECONDS` (zero disables the time trigger), and
`RELIA_COMPACTION_KEEP_ENTRIES`. Compaction persists the purge boundary before replacing the WAL;
startup finishes interrupted cleanup and replays the committed tail after the snapshot.

The core snapshot worker captures the applied cutoff, membership, state sequence, and quote
watermarks, then reconstructs state from the last durable snapshot and the committed WAL interval.
It replays without observers. The WAL replay interval is capped at 128 MiB; a pinned file
descriptor keeps the interval readable across a purge rename. This cap does not bound decoded
state size or the full retained WAL inode. One snapshot writer stages, syncs, renames, and syncs
the directory before advertising the cutoff. Follower purge waits for a covering durable snapshot;
startup checks persisted purge metadata against the recovered snapshot before WAL cleanup.

## 6. Recovery

The table gives recovery guidance for the legacy layout. Its EOF rule must not be used
to repair a preallocated candidate segment.

| Scenario | Recovery |
| --- | --- |
| Process crash | restart from snapshot, replay the committed tail; leave any later entries to Raft |
| Torn tail (partial append) | discard past last valid CRC, log `TORN_TAIL`, continue |
| CRC mismatch mid-log | hard fail (`CORRUPT_LOG`) — do not guess; restore from peer/snapshot |
| Disk full | reject new commands (`LOG_FULL`), keep serving reads, alert |
| Whole-cluster loss | restore from latest snapshot + log backup; audit journal for verification |
| New/replaced voter | install snapshot + replay tail |

### 6.1 Candidate restart: prove the prefix before serving

These are requirements for both proposed segmented modes. Track three frontiers on the same
log history, each by full `LogId` (term, leader node ID, index):

| Frontier | What it proves on this voter |
| --- | --- |
| Readable log tip | Raft can read consecutive entries through this point. The writer may still owe a sync. |
| Durable log tip | The voter has completed the required file and directory syncs for entries through this point. Raft may still replace an uncommitted suffix. |
| Known committed prefix | Raft has established commitment through this point. Only this prefix may enter state-machine apply. |

The **persisted commit hint** is a separate on-disk `LogId`, not the live commit decision. It
can lag even an acknowledged order. Conversely, a minority can flush a conflicting order that
was never committed. The bytes after a hint can look the same in both cases: neither replay
to EOF nor declaring everything after the hint lost is sound.

1. Validate the shard, log chain, snapshot, purge boundary and hint under the
   [storage contract](22-database-contracts.md#313-segmented-wal-candidate) before local replay.
   Start at the validated snapshot (or genesis); replay only the contiguous committed interval
   a matching hint proves beyond it. Preserve the remaining log for Raft conflict resolution.
2. On **every restarted voter, including followers**, keep Raft transport and recovery running,
   but keep application readiness false. Obtain a fresh quorum-backed committed `LogId` that
   covers pre-restart commitments. Wait until local apply covers that exact history through
   the fence. An election, a cached leader ID, a restored account, or matching index alone
   does not establish this.
3. Until both conditions hold, serve no local reads or client writes, publish no exports, and
   run no audit reconciliation or tick side effects. Without quorum, stay unavailable; do not
   serve the last snapshot as a fallback. After the fence, reconcile the audit chain against
   authoritative applied deals. Never truncate an audit head to match a lagging hint. Preserve
   evidence and fail closed if the chain and recovered state cannot be reconciled.

## 7. Read consistency

| Read | Consistency |
| --- | --- |
| Account/position/equity (trading UI) | linearizable via ReadIndex/leader lease |
| Market data quotes/bars | local stale-tolerant (not Raft), bounded by staleness policy |
| Reports/BI | projections (eventually consistent, lag SLO < 1s) |

## 8. Topologies

For three voters, use separate data directories, distinct `RELIA_NODE_ID` and `RELIA_RAFT_ADDR`
values, and the same `RELIA_RAFT_PEERS` map (`id=address,id=address,...`) on all nodes. Set
`RELIA_RAFT_INITIAL_MEMBERS` when starting a node outside the initial voter set. The lowest
initial ID bootstraps a new cluster; membership changes use the leader's Raft control methods.
The peer listener is plaintext and unauthenticated. Bind it only on an isolated, trusted peer
network; public HTTP TLS does not protect this listener. Route trade writes to the leader and
retry uncertain outcomes with the original idempotency key. HTTP sessions are local to a node;
clients may need to sign in again after failover. Follower HTTP views are local, not ReadIndex reads.

| Phase | Raft topology |
| --- | --- |
| 1 | 1 voter |
| 2 | 3 voters, same DC, sync commit |
| 3 | 3 or 5 voters; cross-AZ; witness for even splits |
| 4 | multi-shard: one group per account range + meta group for topology |

- Multi-shard: commands route to the owning group; cross-shard ops are 2-phase (Phase 3), MVP
  forbids cross-shard balance transfer.
- Meta group holds shard map + tenant map; read-mostly.

## 9. Zero-loss semantics (precise)

"Zero lost committed trades" means: once a command is **committed** (persisted on a majority),
it survives loss of any minority and is present after failover. It does **not** mean zero loss of
in-flight uncommitted commands — those may be retried by the client via idempotency key.

- RPO = 0 for committed, by definition of commit.
- RTO < 5 s: leader election + client redirect (Phase 2 drill proves it).
- Anything less than synchronous majority commit cannot claim this; async warm standby would
  give RPO > 0. Hence openraft (native Raft) over hand-rolled async replication.

## 10. Membership changes

- Add/remove voter via openraft joint-consensus membership change, one at a time.
- Rolling upgrade: upgrade followers, then leader step-down, then leader upgrade.
- Config/schema version gates: a node refuses to join a cluster with incompatible schema.

## 11. Backup

- Periodic snapshot export to object storage (encrypted).
- Log archive (compressed) per retention window.
- Restore drill on a schedule; restores verified by state hash against audit journal.

## 12. Observability (Raft)

`raft_term`, `raft_commit_index`, `raft_last_applied`, `raft_log_lag{peer}`, `raft_snapshot_age`,
`raft_leader_changes_total`, `wal_fsync_seconds`, `wal_bytes`, `snapshot_seconds`.

### Offline native benchmark check (S5/D5)

This command reads the shipped **legacy layout only**. It cannot classify a segmented fixture.

Build `cargo build --release --locked -p relia-node --example stopped_verify`. Stop the
voter processes before copying their data. Run the verifier on stopped copies, not on a live
volume. Supply the original `real-local markets` slot ledger and its sibling `summary.json`:

```sh
target/release/examples/stopped_verify --ledger "$CLIENT/slot-ledger.jsonl" --slots 200000 \
  --account 1 --funding 10000000 --data "$STOPPED_VOTER"
```

`--funding` is initial USD cents, not final balance. Each input directory must contain
`wal.meta`, `wal.log`, `snapshot.bin` if present, and `compliance/{audit.log,audit.head,subjects.json}`.
The verifier uses only these files and performs normal store recovery on temporary copies.
No election, catch-up, synthetic audit backfill, HTTP export, or seed credentials. Protect
inputs and `TMPDIR`; allow disk space for one copy at a time. Up to three voters, 200,000
total slots, 16 KiB per row, 256 MiB each for WAL/snapshot, and 512 MiB for the audit journal.

Repeat `--ledger ... --slots ...` for distinct phases on one initially fresh account. Repeat
`--data ...` to compare voters. Default: identical committed tips. `--cut-index common` (or
an explicit index) compares an available post-workload cut at/below every persisted tip,
at/above every snapshot. A later committed trading command makes that cut ineligible. The
verifier checks each remaining committed prefix, available overlapping log identities and
payloads, and exact canonical `postcard(State)` bytes at the same full LogId. It reports byte
length, SHA-256 and membership separately. Purged WAL bytes cannot be verified from a snapshot.

Per-slot proof binds `request_id == idempotency_key == placement_key` to the persisted
command fingerprint, key-derived client ID, order, deal and original response digest. The
request header is **not** separately persisted. `--absent-key KEY` excludes a committed
mutation of that key, not an uncommitted append. The independent netting check uses durable
deal order and prices, final bid/ask, and the initial deposit to rebuild posting multiplicity,
balance, quantity, weighted entry, marked P&L, margin and equity in integer units. This oracle
supports plain 0.01-lot EURUSD markets, USD/100:1, no hedging tickets or unrelated trades;
it rejects mixed or grown fixtures rather than asserting unsupported replay parity.

Exit zero means the reported durable and audit checks passed; it does **not** certify
throughput or that every scheduled slot succeeded. `copies[].rows` counts validated ACKs,
committed fills without a validated ACK, durable rejections, issued keys absent at the cut,
and unissued/dropped slots separately. A valid but lagging audit prefix reports
`core_verified:true`, `audit_complete:false`, missing deal count, and exits nonzero. Local
authentication audit rows need not match between voters. `cargo test --locked -p relia-node
--example stopped_verify` runs offline mismatch fixtures.

### Candidate stopped copies and recovery drills (required, not shipped)

Capture the client's slot ledger, summary and validated ACKs separately from the voters. Stop
processes before copying. Preserve the original directories; recover only on working copies.
Candidate backup, fixture-copy tools, diagnostic readers and `stopped_verify` must recognize
the complete segment chain (including ready files), control metadata, node/shard identity,
snapshot and compliance files. Bound file count and aggregate copy size; budget space for the
preallocated files as well as the snapshot. A legacy two-file WAL copy is not a backup here.

| Evidence | Required operator and verifier behavior |
| --- | --- |
| Clean stop | Stop admissions, quiesce Raft and all producers, drain writes, persist and sync the final known commit hint, then join the workers. Propagate any failure; a process exit alone is not a clean stop. Prove the exact final committed `LogId` and canonical state at that tip, not merely a common lower cut or the last physical entry. |
| Raw SIGKILL copy | Report the validated snapshot/hint as a **proven committed lower bound** and any later log as an **unclassified suffix**. A key absent at this cut is not proof of loss. A valid later frame is not proof of commitment. Do not backfill audit or retry to improve the result. SIGKILL leaves kernel page cache intact; test loss of unsynced writes separately. |
| After quorum recovery | Recover from the same fixture, wait for the fence and local apply, then check **every previously acknowledged key before any retry** against the original ledger, response and order/deal identity. Retry uncertain outcomes only with the original keys; require no duplicate fills. |

Repeat D2/D4/D5 on three isolated disposable voters. Cut on both sides of real 64 MiB rollover
and sync, and between a durable ACK and hint flush. Include a D3 minority-only durable suffix,
follower restart without quorum, and snapshot install/purge. D2 requires a fresh majority ACK
less than 5 s after leader loss. Confirm the old process is dead before moving a stale compliance
lock aside; record this operator intervention separately.
At the final committed `LogId` require identical canonical state bytes on all three, exact
integer balances and matching audit-deal identities, with zero lost ACKed writes, duplicate
fills or minority-only commits. A failed check stops the experiment; existing legacy drill
results do not satisfy these candidate gates.
