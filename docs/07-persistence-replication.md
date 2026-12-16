# 07 — Persistence, Replication & HA (openraft)

## 1. Decision

Use **openraft** as the replication layer. Wrap it behind an internal trait so `relia-core` never
depends on it directly. Run **one voter in MVP**, grow to 3 voters for HA with no redesign.
Full rationale and alternatives in `adr/ADR-004-openraft.md`.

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

**Truth hierarchy:** synced Raft log + snapshots → state; audit journal → derived events;
quote stream → market inputs.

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
- **Ack semantics:** ack is sent **after commit** (majority durable), never after in-memory apply.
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

## 6. Recovery

| Scenario | Recovery |
| --- | --- |
| Process crash | restart, replay log tail from last snapshot, resume |
| Torn tail (partial append) | discard past last valid CRC, log `TORN_TAIL`, continue |
| CRC mismatch mid-log | hard fail (`CORRUPT_LOG`) — do not guess; restore from peer/snapshot |
| Disk full | reject new commands (`LOG_FULL`), keep serving reads, alert |
| Whole-cluster loss | restore from latest snapshot + log backup; audit journal for verification |
| New/replaced voter | install snapshot + replay tail |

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
