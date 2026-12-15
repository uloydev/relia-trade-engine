# ADR-007 — Observability in the MVP

## Status
Accepted.

## Context
The original roadmap deferred most operational concerns. A trading engine without metrics cannot
prove latency SLOs, detect ledger imbalance, or debug incidents; retrofitting observability is
costly and delays trust.

## Decision
Ship metrics, structured logs, tracing, and health endpoints in the first vertical slice (MVP),
not in a later phase. Define SLOs early and measure them against pinned hardware.

## Rationale
- The µs/ms claims are unprovable without measurement.
- Ledger imbalance and state-hash mismatch are P1 signals that must exist from day one.
- Replay + metrics together make incidents reproducible.

## Consequences
- Slightly more work in MVP; far cheaper than retrofitting.
- Metrics/log schema becomes a reviewed interface.
- Load harness and hardware spec doc are required deliverables, not optional.
