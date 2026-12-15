# ADR-002 — Deterministic, event-sourced engine with command replication

## Status
Accepted.

## Context
Trading state must be reproducible, auditable, and race-free. We also need replication for HA.
Two axes: how state is represented (events vs. mutable rows), and what is replicated
(commands vs. events).

## Decision
- The engine is a **deterministic state machine**.
- The **replicated Raft log stores commands**; each node applies commands deterministically.
- **Domain events are derived on apply** and written to an append-only **audit journal**.
- State is reconstructable: `snapshot + log tail` reproduces byte-identical state (state hash).

## Rationale
- **Determinism** makes race conditions structural: one writer, log order decides. No locks.
- **Command replication** keeps followers simple: they run the same apply function; events are
  identical everywhere; the log is compact and intent-preserving.
- **Audit journal** gives regulators an append-only, hash-chained record while keeping the
  authoritative recovery path as Raft log + snapshots.
- Replay enables debugging against any historical `seq`.

## Alternatives
- **Mutable row state + separate audit**: simpler to start, but audit can diverge from state and
  replay is not guaranteed; rejected.
- **Event replication (leader computes events)**: followers become dumb appliers; simpler follower
  but leader must be trusted to compute correctly, events can be larger, and apply-side invariants
  are lost. Rejected for the core; still viable for read projections.
- **CRDTs / eventual consistency**: inappropriate for money/risk.

## Consequences
- Apply must be **pure**: no clock, RNG, network, env. Enforced by lint/import gate.
- Tick-driven state needs a recorded, sequenced quote stream so replay is exact (03/§9).
- Every event carries a schema version + upcaster for forward compatibility.
- CI gate: live state hash == replay state hash.
