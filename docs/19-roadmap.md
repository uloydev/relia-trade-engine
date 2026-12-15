# 19 — Roadmap, Milestones & Risk Register

## 1. Phases and exit criteria

| Phase | Milestone | Epics | Exit criteria |
| --- | --- | --- | --- |
| 1 | Core Execution & Risk MVP | 1,2,3,5 + prop rules | Walking skeleton live: order→fill→equity→stop-out, durable, replayable, observable; prop-firm challenge demo |
| 2 | Liquidity, EOD & HA | 4,6,7,15 | A-Book routing; EOD swaps/statements; 3-voter HA with <5s failover; edge servers |
| 3 | Dealing Desk, Compliance & APIs | 8,12,13 | Exposure matrix + dealer queue; µs audit + reports; 5-API suite + SQL export |
| 4 | Multi-Tenant & Ecosystem | 9,10,11,14 | White-label isolation; copy/MAM; payments/subscriptions; VPS + distributed backtest |

## 2. Milestones (engineering)

| M | Name | Contents |
| --- | --- | --- |
| M0 | Design sign-off | DESIGN + docs + ADRs approved |
| M1 | Foundations | types, store, Raft single voter, event model, replay gate |
| M2 | Accounts & ledger | double-entry, idempotency, property tests |
| M3 | Execution | market order, netting, fills, rejections |
| M4 | Risk | valuation, fixed margin, stop-out, NBP |
| M5 | Vertical slice | HTTP API + node + metrics, e2e + restart-replay |
| M6 | Prop-firm demo | rule engine + web trader |
| M7 | Extended engine | pending, SL/TP, multi-ccy, symbols, MD hardening |
| M8 | HA | 3-voter, failover drill, snapshots/compaction |
| M9 | Liquidity | A-Book FIX, partial fills, exposure before routing |
| M10 | Compliance/APIs | µs audit, reports, 5-API suite, SQL export |
| M11 | Ecosystem | multi-tenant, copy/MAM, payments, VPS |

## 3. Bit-level plan

See `PLAN.md` (Bits 1–22) for the dependency-ordered, verifiable increments.

## 4. Risk register

| Risk | Impact | Likelihood | Mitigation |
| --- | --- | --- | --- |
| Scope explosion (15 epics) | Fatal | High | Walking skeleton gate; defer ecosystem; ship vertical slice |
| openraft API churn | Rework | Medium | Pin version; thin adapter; upgrade drill |
| Raft commit latency vs µs claims | SLO miss | Medium | Group commit; ack-after-commit only; honest latency docs |
| Deterministic tick handling | Audit/replay break | High | Recorded quote stream + snapshot quote seq (03/§9) |
| Stop-out mass cascade | Market/financial | Medium | Circuit breakers, disconnect/toxicity guards, staged liquidation |
| Hedge-mode scope | Delay | High | Netting first; hedging deferred |
| Regulatory assumptions | Legal | Medium | Jurisdiction config; compliance phase; legal review |
| Market-data licensing | Blocker | Medium | Entitlements; licensing before L2/backtest |
| Plugin security | Breach | Medium | Wasm sandbox + capability model |
| LP/FIX certification | Delay | Medium | Staging conformance suite; phase 2 gate |
| Team/solo capacity | Fatal | High | Bit-by-bit; ruthlessly defer; no-date honesty |
| Observability debt | Blind ops | Medium | In MVP (ADR-007) |
| SQL export backpressure | Perf | Medium | CDC/outbox, never dual-write |

## 5. Effort posture (honest)

This is a multi-year program for a funded team. Phase 1 alone is a substantial product. Solo, the
realistic outcome is Phase 1 + prop-firm demo over a long horizon; phases 2–4 are team-scale.
Do not promise Phase 4 dates. Plan bets on the beachhead and the deterministic-core moat.

## 6. Deferred programs (each its own roadmap)

Epic 4 A-Book · Epic 9 multi-tenant · Epic 10 copy/MAM · Epic 11 payments · Epic 12 full APIs ·
Epic 14 VPS/backtest. Each requires its own design review before it becomes a build commitment.
