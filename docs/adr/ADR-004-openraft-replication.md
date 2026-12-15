# ADR-004 — Use openraft for replication and HA

## Status
Accepted (2026-12-14). Approved with single-voter MVP, 3 voters in Phase D.

## Context
The engine needs a durable, ordered, replicated command log with leader election, failover, and
snapshots. The HA claim is "failover < 5 s with zero lost committed trades", which requires
**synchronous majority commit**, not async warm standby. We need to choose between hand-rolling,
a lower-level Raft crate, or openraft.

## Decision
Adopt **openraft** as the Raft implementation, behind an internal `Replication` abstraction so
`relia-core` does not depend on it. Ship **single-voter in MVP**, grow to 3 voters in Phase 2.

- Raft log stores **commands**; apply is the deterministic `relia-core` state machine (ADR-002).
- Implement openraft's `RaftLogStorage`, `RaftStateMachine`, and `RaftNetwork` over `relia-store`
  and tonic.
- Pin the openraft minor version; upgrades are explicit, tested bits.
- Group-commit/batch appends to amortize fsync; ack client **after commit**.

## Rationale
- Native Raft gives election, log replication, snapshot install, membership changes, and
  linearizable reads — the exact machinery of the HA requirement.
- Async Rust API fits tokio; pluggable storage/network lets us reuse our WAL and snapshots.
- Single-voter mode is a valid Raft config: commit = local append+fsync, no network, so MVP
  latency is fine and the 3-voter path needs no redesign.
- Command replication over openraft keeps determinism and audit intact.

## Alternatives
- **Hand-rolled primary-backup with sync ack**: simpler and lower-dependency, but no automatic
  election, split-brain risk, and we would own consensus correctness — high long-term cost. Rejected.
- **`raft-rs` (TiKV)**: capable but lower-level and less ergonomic async integration; more glue.
- **etcd/Consul for coordination only**: does not replicate our command log; insufficient.
- **Async warm standby**: cannot claim RPO=0; rejected by the HA requirement.

## Consequences / risks
- **API churn**: openraft is pre-1.0; mitigate with version pin, thin adapter, upgrade drills.
- **Latency**: majority commit adds a round trip + fsync in 3-voter mode (~0.5–3 ms same-DC),
  dominated by client RTT; documented honestly. Matching decisions remain fast; only durability
  ack waits.
- **Storage coupling**: we must faithfully implement the storage traits; corruption/truncation
  semantics must match openraft's expectations — covered by fuzz + crash tests.
- **Determinism**: apply must remain pure; ticking inputs use the recorded quote stream.
- **Multi-shard**: one Raft group per account shard later; meta group for topology.

## Acceptance of this ADR
- Single-voter cluster passes replay/restart tests (M1–M5).
- 3-voter failover drill < 5 s with zero committed loss (M8).
- openraft upgrade drill documented and passing.
