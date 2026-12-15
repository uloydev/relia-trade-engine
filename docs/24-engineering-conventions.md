# 24 — Engineering Conventions

Rules for the codebase. Architecture is in `01`/`23`; this is how we build it.

## 1. Workspace layout

```
Cargo.toml                workspace, profiles, lints
rust-toolchain.toml       pinned toolchain
crates/
  relia-types/            money, ids, time, errors (no internal deps)
  relia-core/             commands, events, state, matching, risk, ledger (pure)
  relia-store/            WAL, snapshots, openraft storage adapters (only disk)
  relia-api/              HTTP/WS adapters over core (no business logic)
  relia-node/             binary: wires store + core + api, config, shutdown
  relia-testkit/          reference model, golden harness, fakes
bench/                    hardware baseline, load/bench definitions
testdata/                 golden streams, corrupt logs, market fixtures
migrations/               Postgres migrations (docs/22)
openapi/                  API contracts
scripts/                  CI helper scripts
docs/                     design docs
```

## 2. Crate dependency rules

| Crate | May depend on | Must NOT depend on |
| --- | --- | --- |
| `relia-types` | std, serde, thiserror | any other relia crate |
| `relia-core` | `relia-types` | tokio, axum, reqwest, sqlx, rand, relia-store/api/node |
| `relia-store` | `relia-types`, `relia-core`, openraft, serde | axum, relia-api |
| `relia-api` | `relia-types`, `relia-core` | relia-store internals, relia-node |
| `relia-node` | all of the above | — |
| `relia-testkit` | all (dev) | — |

Enforced by review + a dependency gate in CI (`cargo tree` assertions). `relia-core` is
**I/O-free**: no filesystem, network, env, process, or wall clock. The clock is a trait.

## 3. Determinism rules (hard)

- No `f64`/`f32` in money, price, quantity, rate, or PnL. CI grep gate.
- No `SystemTime::now`, `Instant::now`, `rand`, `uuid::new_v4`, `HashMap` iteration where order
  affects output inside `relia-core`.
- IDs allocated from per-shard counters in apply, recorded in events.
- Deterministic maps only: sorted `Vec`, `BTreeMap`, or dense indexed arrays.
- Any nondeterminism must enter as a recorded input (tick, command, clock snapshot).
- Replay equality is a release gate.

## 4. Error handling

- Libraries: `thiserror` enums with stable codes (`27-error-taxonomy.md`). No `anyhow` in libs.
- Binaries/tests: `anyhow` allowed.
- No `unwrap`/`expect`/panic on request paths. Startup config validation may fail fast.
- Errors crossing the API carry `code`, `message`, `request_id`; never internal details.
- Retryability is a property of the code (`Retryable::Yes/No/Idempotent`), not guessed by clients.

## 5. Unsafe and performance code

- `#![deny(unsafe_code)]` in every crate by default.
- Exceptions: audited modules (ring buffers, SIMD, mmap, zero-copy parse) with
  `#[allow(unsafe_code)]`, a `// SAFETY:` comment per block, tests, and a `miri` CI job.
- No `dyn Trait` in per-event/per-tick loops; use generics or enums.
- No allocation or syscalls in apply/matching/risk hot loops (see `23`).
- Benchmarks before and after any optimization; no speculative micro-tuning.

## 6. Async and threading

- `relia-core` has no async. Apply runs on a dedicated pinned OS thread.
- tokio only in `relia-api`/`relia-node`/edge. Never spawn blocking work on the runtime.
- Channels in the engine are bounded (`tokio::sync::mpsc` only at edges; SPSC ring internally).
- No `Arc<Mutex<State>>`; ownership is structural (single writer).

## 7. Naming and units

- Units in names: `_minor` (money), `_micros` (time), `_bps` (basis points), `_seq`.
- Signed position quantity is explicit; document direction.
- Newtypes for all IDs and money; no bare `i64` in public signatures.
- Booleans in APIs are banned where an enum is clearer (`Side`, `PositionMode`).

## 8. Serialization and versioning

- WAL/snapshots: `postcard` (deterministic, compact) with an explicit version.
- API: JSON with money as decimal strings; no floats.
- Never change the meaning of an existing field; add new fields/versions and write an upcaster.
- Every schema change ships with a replay/upcaster test.

## 9. Testing

- Unit tests colocated (`#[cfg(test)]`) for pure logic; integration tests in `tests/`.
- Property tests for ledger balance, netting math, valuation delta==full, idempotency.
- Golden streams in `testdata/` are immutable; regeneration requires review.
- No randomness without a recorded seed; failing seeds become regression fixtures.
- Every bug fix adds the smallest reproducing test.

## 10. Logging and observability

- `tracing` with structured fields (`seq`, `account_id`, `symbol_id`, `trace_id`).
- No secrets, tokens, passwords, PANs, or full PII in logs (CI fixture grep).
- Per-tick logging is banned; use counters/histograms.
- Every metric name is documented in `15-observability.md`.

## 11. Dependencies

- Pin versions; commit `Cargo.lock`; `cargo-deny` in CI.
- No wildcard versions, no git dependencies in production crates.
- Each new dependency needs a one-line justification in the PR.
- Prefer std + a small set of vetted crates; keep the core dependency-light.

## 12. Git and review

- Conventional commits (`feat:`, `fix:`, `docs:`, `perf:`, `test:`, `chore:`).
- One bit per PR where possible; PR links the bit in `PLAN.md`.
- Code review checks: determinism, tests, docs updated, no new `f64`, no hot-path allocation.
- Generated artifacts are marked and reproducible; no secrets.

## 13. Definition of done (per bit)

1. `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test` green.
2. Replay-determinism gate green (Bit 3+).
3. New behavior documented (docs + rustdoc on public items).
4. Metrics/logs added for new failure modes.
5. No new dependency without justification.
