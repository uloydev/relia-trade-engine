# Relia Trade Engine — Build Plan

Companion to `DESIGN.md` and `docs/`. Bit-by-bit. Each bit is one shippable, tested increment.
No bit starts until the prior bit's acceptance + verification is green.

Rule: **every bit ends with `cargo build`, `cargo test`, `cargo clippy -D warnings`, and (from
Bit 3) the replay-determinism gate green.** A bit that cannot be verified is not done.

---

## Bit 0 — Design sign-off (done)

- **Goal:** approve `DESIGN.md` §6 (openraft + 5 scope questions) and the docs set.
- **Deliverable:** approved design record + diagrams (`docs/21`) + database contracts (`docs/22`) +
  P0 engineering contracts (`docs/24`–`28`, `openapi/`, `bench/`, `testdata/`, repo scaffold).
- **Done when:** user signs off. **Approved 2026-12-14** — all six decisions accepted as proposed.

---

## Phase A — Foundations (Raft-backed from the start)

### Bit 1 — `relia-types`
Fixed-point `Price`/`Qty`/`Money` (i64, scale), checked arithmetic, decimal parse/format, ID/
`Seq`/`Timestamp` newtypes, error enum.
**Tests:** parse/format round-trip, overflow rejection, rounding, scale mismatch. **Gate:** no f64.

### Bit 2 — `relia-store` + openraft storage
Framed WAL `[len][seq][term][type][payload][crc32c]`, append+fsync, torn-tail recovery, range
reads, snapshot write/load. Implement openraft `RaftLogStorage` + `RaftStateMachine` adapters over it.
**Tests:** round-trip, torn tail, bitflip CRC, fuzz decoder, crash/restart. **Gate:** fuzz clean.

### Bit 3 — `relia-core` event model + deterministic apply + replay
Versioned `Event`/`Command`, `State`, pure `apply`, engine command loop over an abstract sink,
injected clock + fake clock, single-voter openraft wiring.
**Tests:** replay determinism (live hash == replay hash), snapshot+tail hash, upcaster test.

### Bit 4 — Accounts + double-entry ledger
Account state, ledger postings, idempotency keys, running-balance rebuild.
**Tests:** balanced-ledger property, idempotent replay, duplicate key rejected.

### Bit 5 — Market order + netting fill
Quote event, validation pipeline (session/volume/duplicate/free margin), B-Book fill, netting
VWAP open/increase/reduce/flip/close.
**Tests:** netting math vs. reference model; deterministic ordering.

### Bit 6 — Valuation + fixed-leverage margin
Incremental floating P/L, equity/credit/used/free/margin-level, `MarginModel` trait.
**Tests:** incremental == full recompute (property), zero-used-margin edge.

### Bit 7 — Stop-out + NBP
Margin-call + stop-out thresholds, atomic liquidation, `NBPWriteOff` posting.
**Tests:** threshold boundaries, atomicity, no double close, balanced NBP.

### Bit 8 — `relia-api` + `relia-node` (vertical slice live)
HTTP/JSON subset (`POST /orders`, accounts/positions, admin deposit, health, metrics); node
wiring, graceful shutdown, Prometheus, structured logs, tracing.
**Tests:** e2e deposit→order→position→equity; kill+restart replay identical; metrics present.
**Gate:** latency SLO measured on pinned hardware and recorded; performance harness + budgets from
`docs/23` wired into CI (p50/p99/p999, per-stage histograms).

**Phase A gate:** walking skeleton demoable: one symbol, one account, market order, netting,
fixed leverage, durable, replayable, observable.

---

## Phase B — Prop-firm beachhead

### Bit 9 — Prop-firm rule engine
Challenge config (profit target, max daily loss, max drawdown, consistency, phases, reset);
rule evaluation on equity events; violations emit events + policy actions (block/close).
**Tests:** per-rule boundaries, phase progression, reset.

### Bit 10A — UI/UX design phase (Penpot)

Produces the reviewable design before any web code. Process, gates, and checklists: `docs/32`.
- Flows and screen inventory, lo-fi wireframes, hi-fi light and dark, component sheet, clickable
  prototype, accessibility annotations.
- Source of truth: self-hosted Penpot at `http://localhost:9010` (`infra/penpot`). Tokens must
  match `docs/31`. No VS Code and no `.pen` files.
- Gates G1 to G5; **Bit 10 starts only after G5 handoff**.
- Setup: start the Docker stack, create the local account, team `Relia`, project `Web Trader`,
  file `Relia Web Trader v1`. Penpot MCP is optional.

**Gate:** G5 package complete, anti-slop report PASS, acceptance mapping for A1 to A9.

### Bit 10 — Thin web trader
Order ticket, positions, equity/margin, quotes over HTTP API; session auth; 1s quote polling.
Stack: TypeScript + React + Vite, responsive/PWA, both themes. No charts until the bars API.
Scope and acceptance: `docs/30-mvp-scope.md`. Visual contract: `docs/31-design-system.md`.
Builds only from the Bit 10A handoff; visual drift is a defect.
Lives in `web/`; later surfaces in `docs/29`.
**Tests:** Playwright smoke e2e against running node; design gate report attached.

**Phase B gate:** a user completes the prop-firm demo flow in a browser.

---

## Phase C — Extend the engine

- **Bit 11 — Pending orders:** limit/stop/stop-limit, deterministic trigger watcher on accepted
  quotes, FIFO, gap fills at first available quote, GTC/Day/GTD expiry sweep, modify/cancel,
  trading calendar with DST/overrides, stops/freeze levels, web ticket/actions, HTTP PATCH/DELETE,
  metrics, perf suite. Per-symbol/order expiry config; broker/group/account override layers
  deferred to Bit 14/9.
- **Bit 12 — SL/TP + partial close:** server-side protective SL/TP orders created after entry
  fill, OCO sibling cancellation, reduce-only protection, partial close with protection quantity
  sync, ModifyOrderV2 SL/TP update/clear, API/OpenAPI, web ticket/dialog/positions/orders, and
  schema v3 snapshot upcast from v1/v2.
- **Bit 13 — Multi-currency:** account currencies, fixed-point conversion, margin in account ccy.
- **Bit 14 — Symbol registry + sessions:** full contract spec, trading calendar, spread markup, rounding,
  and deferred broker/group/account calendar/expiry overrides (account has group_id; group config
  model is not yet present).
- **Bit 15 — Market data hardening:** spike filter, 1m OHLCV bars, bad-tick quarantine before risk.

---

## Phase D — HA & production

- **Bit 16 — Snapshots + compaction:** periodic snapshots, log compaction, fast startup.
- **Bit 17 — HA: 3-voter openraft:** synchronous commit, leader election, failover drill (< 5 s,
  zero committed loss), membership change, snapshot install to new voter.
- **Bit 18 — Edge/access servers:** TLS, rate limit, bar cache, IP masking (Epic 15 subset).
- **Bit 19 — Dealing desk exposure:** net exposure matrix + dealer queue + circuit breakers
  (Epic 8). **Before** any A-Book routing.
- **Bit 20 — Hedging mode:** multi-ticket positions, partial/Close-By (only if product needs it).
- **Bit 21 — Compliance:** µs wall-clock stamping + monotonic deal records + audit export.
- **Bit 22 — SQL export:** CDC / transactional outbox, no dual-write backpressure.

---

## Phase E — Deferred programs (own roadmaps, not bits)

**Blocked on Phase D release gates.** See [sustained durable-fill gate](.kilo/plans/1797474698678-sustained-10k-phase-d-gate.md) and [measurement results](bench/HARDWARE.md).

A-Book/FIX routing (Epic 4) · multi-tenant (Epic 9) · copy/MAM (Epic 10) · payments/subscriptions
(Epic 11) · full 5-API suite (Epic 12) · VPS/backtest (Epic 14). Each needs its own design review.

---

## Dependency graph

```
0 → 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8          (Phase A gate)
                                  ├→ 9 → 10A → 10   (Phase B gate)
                                  └→ 11 → 12 → 13 → 14 → 15
                                                      → 16 → 17 → 18 → 19 → 20 → 21 → 22
```

## Verification gates (every bit)

1. `cargo build --workspace`
2. `cargo test --workspace`
3. `cargo clippy --workspace -- -D warnings`
4. replay-determinism gate (Bit 3+)
5. no-`f64`-in-money gate (Bit 1+)
6. no clock/RNG/network imports in `relia-core` (Bit 3+)
7. latency SLO measured + recorded with hardware spec (Bit 8+)
8. chaos/failover drill (Bit 17+)

## Current position

Bits 0 through 22 have implementations. Phase D adds snapshot compaction and restart recovery,
three-voter failover and learner snapshot install, the HTTP edge controls, dealing and hedging,
committed-deal audit export, and durable PostgreSQL projection batches.

The three-voter loopback drill checks a successful replacement-leader write within five seconds,
preservation of both acknowledged deposits, restart catch-up, and addition of a new voter.
The pinned single-node Docker smoke (`i5-12450h-2c-4g`, CPUs 0 and 2, 4 GiB) measured about
200 mixed requests/s with no errors or dropped iterations and 7.83 ms order-ack p99. That run
missed the earlier 5 ms target and does not establish a production SLO.

Deployment limits: keep Raft peer sockets private; HTTP sessions are node-local; hedge ticket
operations use engine commands; audit is locally tamper-evident, not WORM; SQL spool delivery
uses a separate ordered importer. Phase E programs remain separate design tracks.

Phase D release remains blocked. Local checks pass for six durable execution/restart fixtures,
protective FIFO/OCO, and workspace CI. The 20-second single-voter control verified 202,000 fills
at 10,096.98/s including drain (4.519 ms p99), but neither the dedicated three-voter gate nor the
dedicated HTTP gate has run. Fan-out, under-load failover, and clean restore still need their
separate drills. See the individual [gate statuses](bench/HARDWARE.md#phase-d-release-decision).

The native HTTP S5 run is distinct from that in-process control. In 20 seconds all 200,000
fresh requests reached the single voter, but only 148,330 filled. The other 51,670 were committed
rejections (`SYMBOL_STALE` in server counters); all acknowledged fills reconciled to audit and
recovered state. Track quote freshness across the 5.166-second gap in successful fill replies
before treating this path as sustained 10k capacity. Dedicated sign-off remains blocked.
