# 17 — Testing & Quality

## 1. Test pyramid

| Layer | Purpose | Tooling |
| --- | --- | --- |
| Unit | types, rounding, ledger postings, state transitions | `cargo test` |
| Property | invariants over random inputs | `proptest` |
| Model-based | engine vs. reference model | custom harness |
| Replay determinism | live == replay from log/snapshot | `relia-testkit` |
| Fuzz | WAL/codec/parser robustness | `cargo-afl` (AFL++, stable Rust) |
| Integration | API → engine → store end-to-end | testcontainers-style |
| Load | throughput/latency SLOs | custom harness |
| Chaos | crash/failover/partition | `litmus`-style + scripts |
| E2E UI | web trader flows | Playwright |

## 2. Determinism gates (CI, mandatory)

1. Random command stream → live state hash == replay state hash.
2. Snapshot + tail replay → same hash as full replay.
3. No `f64` in money crates (grep/lint gate).
4. No clock/RNG/network calls in `relia-core` (lint/import gate).
5. Every event schema version has an upcaster test.

## 3. Property tests (examples)

- Ledger always balances.
- Netting: qty and entry price match reference model after any fill sequence.
- Incremental equity == full recompute.
- Margin level monotonic properties; no negative used margin.
- Idempotency: same key twice == once.
- Sequence gaps never occur.

## 4. Model-based testing

- Reference implementation (simple, slow, obviously correct) vs. engine under random command
  streams; compare state after each step.

## 5. Fuzzing

- WAL decoder: random/truncated/bitten frames must never panic; recovery must be safe.
- API parsers: malformed JSON, huge numbers, unicode.
- Wire protocol (Phase 2).

## 6. Load & latency benchmarks

- Hardware spec pinned in `bench/HARDWARE.md`; results recorded per release.
- Scenarios: tick ingest 50k+/s, order burst, 10k positions valuation, stop-out storm, snapshot
  under load, failover under load.
- Report p50/p99/p999; fail release if SLO regresses beyond budget.

## 7. Chaos / HA

- Kill leader mid-commit; assert no committed loss + failover < 5 s.
- Partition minority; assert no split-brain writes.
- Disk full; assert `LOG_FULL` and recovery.
- Torn tail injection; assert clean recovery.
- Snapshot install to a new node under load.

## 8. CI pipeline stages

1. fmt + clippy (`-D warnings`)
2. unit + property + model-based
3. replay determinism + gates
4. fuzz smoke (time-boxed)
5. integration + e2e
6. load smoke (nightly full)
7. chaos (nightly)

## 9. Release gates

All CI stages green, SLOs recorded, no new `f64`/clock/RNG leaks, audit hash re-derives, chaos
nightly green for the release candidate.
