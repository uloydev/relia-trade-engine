# Relia Trade Engine

Deterministic, event-sourced trading engine for prop firms and brokers: matching, real-time risk,
ledger, market data, APIs, and the services around them.

**Status:** Bits 1 to 10 implemented: fixed-point types, WAL/snapshots/openraft adapters,
deterministic core with ledger, market orders, valuation, stop-out/NBP, prop-firm rules,
HTTP node and the thin web trader. The node now runs a single-voter openraft instance with all
mutations through `Raft::client_write`, state snapshots, and a challenge API plus read-only web
challenge panel. See `PLAN.md`, `openapi/openapi-v1.yaml`, and `web/README.md`.

## Docs

Start at `docs/README.md`. Key entry points:

- `DESIGN.md` — summary and decision record
- `docs/01-system-architecture.md` — components and data flow
- `docs/21-diagrams.md` — architecture, sequence, and state diagrams
- `docs/22-database-contracts.md` — Postgres DDL and engine storage contracts
- `docs/23-performance-architecture.md` — hot-path design and budgets
- `docs/24-engineering-conventions.md` — crate rules and coding standards

## Layout

```
crates/relia-types     money, ids, time, errors
crates/relia-core      deterministic engine (no I/O)
crates/relia-store     WAL, snapshots, openraft adapters
crates/relia-api       HTTP/JSON adapters
crates/relia-node      node wiring / binary
crates/relia-testkit   reference model and golden harness
web/                   Bit 10 React/Vite web trader and Playwright smoke tests
docs/                  design and contracts
openapi/               API contract
design/                Penpot exports and copy
bench/                 hardware baseline and suites
testdata/              golden fixtures
migrations/            Postgres migrations
infra/penpot/          self-hosted Penpot for design
```

## Quickstart

Requires the pinned toolchain in `rust-toolchain.toml`.

```sh
cargo build --workspace
cargo test --workspace
just ci          # fmt check + clippy -D warnings + tests
./scripts/perf-smoke.sh > perf-report.json
python3 scripts/perf-compare.py perf-report.json

# Web trader and API node
cargo build -p relia-node
RELIA_DEMO_PASSWORD=relia-demo-pass ./target/debug/relia-node
cd web && npm install && npm run dev
cd web && npm run test:smoke
```

## Non-negotiables

- No `f64` in money paths; fixed-point `i64` minor units only.
- `relia-core` is deterministic: no clock, RNG, network, env, or filesystem.
- Ephemeral inputs (ticks, time) enter as recorded events; replay must reproduce state exactly.
- Ack after durable commit; strict fsync is the default.
- Plugins are Wasm-only.
- Every behavior change updates the docs in `docs/`.

## License

Proprietary, all rights reserved. See `LICENSE` and `docs/adr/ADR-008-license.md`.
