# Relia Trade Engine — Design Summary & Decision Record

Status: APPROVED (2026-12-14). Implementation may begin at `PLAN.md` Bit 1.
Details live in `docs/`. This file is the summary and decision record.

---

## 1. What this is

A deterministic, event-sourced trading platform: matching/execution, real-time risk, market data,
ledger, dealer desk, APIs and brokerage services. Beachhead is **prop firms**; the same core serves
retail later. The 15 epics in `init.md` are the long-range map; `PLAN.md` is the corrected,
dependency-ordered build plan.

## 2. Architecture in one page

- **Sharded single-writer engines.** One deterministic state machine per shard; no locks in the
  hot path. Scale by adding shards.
- **Command replication via openraft.** The Raft log stores commands; every node applies them
  deterministically. Committed log + snapshots are the authoritative truth.
- **Events are derived** on apply and written to an append-only, hash-chained audit journal for
  compliance, projections, and reporting.
- **Market data** does not enter Raft; a recorded, per-symbol sequenced quote stream makes tick
  inputs replayable and keeps determinism exact.
- **Control plane** (CRM/reporting/payments) is stateless + Postgres; it never sits in the order
  path and never blocks the engine.
- **Ack after commit** (durable, replicated). No "apply in memory, lose on crash".

## 3. Locked decisions

| # | Decision | Where |
| --- | --- | --- |
| D1 | Rust, Cargo workspace, split core/store/api/node/testkit | ADR-001 |
| D2 | Deterministic event-sourced core, command replication | ADR-002 |
| D3 | Fixed-point i64 money, no f64 | ADR-003 |
| D4 | `Seq` is the ordering key; injected clock, no wall clock in core | docs/02, ADR-002 |
| D5 | Ack after commit (durable/replicated) | docs/07 |
| D6 | **openraft** for replication/HA; single voter in MVP | ADR-004 |
| D7 | Netting first, hedging deferred behind a mode switch | ADR-005 |
| D8 | Market orders first; pending/SL/TP later bits | docs/04 |
| D9 | Fixed-leverage margin first, model behind a trait | docs/05 |
| D10 | Incremental valuation, not per-tick rescan | docs/05 |
| D11 | Wasm-only plugins, sandboxed | ADR-006 |
| D12 | Observability in the MVP | ADR-007 |
| D13 | Synchronous majority commit is the only zero-loss design | docs/07 |
| D14 | Performance-first hot path: single-writer, allocation/syscall-free, SoA, batched I/O, pinned cores, no async in apply | docs/23 |
| D15 | Proprietary license (all rights reserved) provisionally | ADR-008 |
| D16 | Transport policy: REST/JSON MVP; WS for client streams; gRPC for internal/manager; custom binary for the terminal | ADR-009 |
| D17 | No MT5 protocol compatibility; MT5 integration only via a licensed server/bridge | ADR-010 |
| D18 | Web trader: React + TS for MVP, hot path bypasses framework, benchmark gate before Bit 10 | ADR-011 |
| D19 | MVP is a dense, quiet, both-theme trading console; no landing page, charts, or fabricated data | docs/30, docs/31 |
| D20 | UI/UX is a gated design phase in self-hosted Penpot before web implementation | docs/32, Bit 10A |

## 4. Build order (summary)

`PLAN.md` Bits 1–22: foundations (types, store, openraft single voter, event model/replay) →
accounts/ledger → execution → risk/stop-out/NBP → HTTP vertical slice → prop-firm rules + web
trader → extended engine (pending, SL/TP, multi-ccy, symbols, MD hardening) → HA (3 voters) →
liquidity/exposure → compliance/APIs → ecosystem programs.

## 5. Risk posture (honest)

This is a multi-year program for a funded team. Phase 1 alone is a substantial product; solo, the
realistic target is Phase 1 + prop-firm demo. Phases 2–4 are team-scale; ecosystem epics are
separate programs, not bits. Do not promise Phase 4 dates.

## 6. Sign-off (approved 2026-12-14)

| # | Question | Decision |
| --- | --- | --- |
| 1 | Replication/HA | **Adopt openraft**; single voter in MVP, 3 voters in Phase D (ADR-004) |
| 2 | Sharding | **One shard in MVP**; shard by account id + meta group in Phase D |
| 3 | Account currency | **USD-only in MVP**; multi-currency + conversion legs as Bit 13 |
| 4 | Durability | **Strict fsync-before-ack default**; fast/batched mode behind a flag, never live default |
| 5 | Client surface | **API-first**; thin web trader as Bit 10 |
| 6 | Prop-firm rules | **Own bit (Bit 9)** after risk; engine core stays generic |

## 7. Document map

`docs/00` product vision · `01` architecture · `02` domain · `03` market data · `04` execution ·
`05` risk/margin · `06` ledger · `07` persistence/replication (openraft) · `08` APIs ·
`09` edge/clients · `10` compliance/audit · `11` multi-tenant · `12` copy/MAM ·
`13` payments/subscriptions · `14` VPS/backtest · `15` observability · `16` security ·
`17` testing · `18` operations · `19` roadmap · `20` glossary · `21` diagrams ·
`22` database/storage contracts · `23` performance architecture · `24` engineering conventions ·
`25` configuration · `26` command/event catalog · `27` error taxonomy · `28` ID/routing ·
`29` terminal/ecosystem · `30` MVP scope · `31` design system · `32` design process ·
`adr/` decisions.
