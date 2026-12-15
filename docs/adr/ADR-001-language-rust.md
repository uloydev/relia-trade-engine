# ADR-001 — Rust as the implementation language

## Status
Accepted.

## Context
The engine has a hard latency budget, strict correctness needs (money arithmetic, state machines),
a multi-year lifecycle, and must run as an always-on backend. Candidate languages: Rust, Go,
C++, Java/Kotlin, TypeScript.

## Decision
Rust (edition 2021+), tokio runtime.

## Rationale
- Predictable performance, no GC pauses; strong for a single-writer hot loop.
- Memory safety without GC; fewer classes of production bugs in a money system.
- Strong type system for state machines and fixed-point newtypes; exhaustive matching.
- Good async ecosystem (tokio/axum/tonic) and a mature Raft implementation (openraft).
- Wasm tooling for plugin sandboxing.

## Alternatives
- **Go**: faster to write, excellent concurrency, but GC pauses and weaker type expressiveness for
  the invariants we want encoded; acceptable but second choice.
- **C++**: performance parity, but memory-safety burden and tooling risk dominate long-term cost.
- **Java/Kotlin**: mature trading stacks, but GC tuning and JVM footprint add ops complexity.
- **TypeScript**: unsuitable for the hot path.

## Consequences
- Steeper ramp-up; longer compile times; two-language split with Go avoided by not using Go at all.
- Must enforce `no f64 in money` and `no clock/RNG in core` with CI gates.
- Split core (pure) vs. node (I/O) to keep the deterministic core testable.
