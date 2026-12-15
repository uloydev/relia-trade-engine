# AGENTS.md

Working agreement for coding agents in this repository.

## Read first

1. `DESIGN.md` and `docs/24-engineering-conventions.md`
2. The doc for the area you touch (`docs/01`–`23`)
3. `PLAN.md` for the current bit and its acceptance criteria

## Commands

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
cargo build --workspace
just ci
cargo deny check
```

## Hard rules

- **No `f64`/`f32`** in money, price, quantity, rate, or PnL. Fixed-point `i64` minor units.
- **`relia-core` is pure:** no clock, RNG, network, env, filesystem, or process access.
  Time arrives via the injected clock or recorded events.
- **Determinism:** IDs come from per-shard counters; no unordered map iteration influencing output.
  Replay equality is a release gate.
- **Durability:** ack only after commit; `wal.fsync = "strict"` is the default. Never weaken it for
  a benchmark.
- **No secrets** in code, config, fixtures, logs, or commits.
- **No `unsafe`** outside audited modules with `// SAFETY:` comments and a Miri test.
- **No hot-path allocation/syscalls** in apply, matching, or risk loops (see `docs/23`).
- Bounded queues only; never unbounded channels in the engine.
- Plugins are Wasm-only.

## Workflow

- Work one `PLAN.md` bit at a time. Update the doc and tests in the same change.
- Keep public behavior documented (rustdoc + `docs/`).
- Add a regression test for every bug fix.
- Do not edit golden fixtures in `testdata/` by hand; regenerate with the testkit tool and review.
- Do not commit generated data, build artifacts, secrets, or `target/`.
- Conventional commits (`feat:`, `fix:`, `docs:`, `perf:`, `test:`, `chore:`).

## UI work

- Read `docs/30-mvp-scope.md`, `docs/31-design-system.md`, and `docs/32-ui-ux-design-process.md`
  before any client change.
- Design artifacts live in self-hosted Penpot at `http://localhost:9010` (`infra/penpot`).
  There are no `.pen` files and no VS Code dependency. Penpot MCP is optional.
- No web implementation before design gate G5. Build only from the approved handoff.
- Apply the antislop skills during UI and copy work. No em dashes, emojis, gradients, glass,
  fake data, dead controls, or marketing copy.
- Both themes, AA contrast, keyboard operation, and 44 px touch targets are requirements.
- Do not add charts until the bars API exists; do not build a landing page.

## Definition of done

`cargo fmt --check`, `clippy -D warnings`, and `cargo test` green; determinism gate green from
Bit 3; docs updated; metrics/logs for new failure modes; no unjustified dependency added.
