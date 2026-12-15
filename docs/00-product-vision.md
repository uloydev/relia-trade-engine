# 00 — Product Vision

## 1. Product

A multi-asset trading platform: matching/execution engine, real-time risk, market data, dealer
desk, account management, APIs, and the surrounding brokerage services (copy-trading, payments,
hosting). It can serve a retail broker, a prop-firm, or a multi-brand white-label operator.

## 2. Who it is for

| Persona | Needs |
| --- | --- |
| Prop-firm operator | Challenge rule enforcement, fast account provisioning, per-account risk, cheap scale |
| Retail broker | Multi-symbol execution, LP routing, dealing desk, swaps, statements, compliance |
| Dealing desk / risk manager | Live net exposure, manual intervention, circuit breakers |
| Algo trader / EA developer | Low-latency order path, backtesting on exact broker data, VPS hosting |
| Back-office / CRM | Account lifecycle, balances, reports, SQL/BI export |
| End client | Terminal/web trader, accurate fills, statements, copy-trading |

## 3. Beachhead: prop firms

Prop firms are the first market: fast-growing, less regulatory burden than running a licensed
retail broker, tolerate a rough UI, and pay for exactly what this engine is good at
(deterministic execution + per-account risk + challenge rules). The engine core is generic, so
the same core serves retail later.

Consequence: the **prop-firm rule engine is a first-class MVP capability**, not an afterthought
(it was missing from `init.md`).

## 4. Long-range capability map (from `init.md`, corrected ordering)

| Phase | Capability | Notes |
| --- | --- | --- |
| 1 | Core execution, risk, accounts, market data | Prop-firm demo ready |
| 2 | Liquidity/A-Book, EOD, HA, wire protocol | Live retail ready |
| 3 | Dealing desk, compliance/µs audit, 5-API suite | Regulated broker ready |
| 4 | Multi-tenant, copy-trading, payments, VPS | Ecosystem scale |

Corrections vs. `init.md`: risk visibility precedes LP routing; µs ordering/time foundation is
Phase 1 (certification Phase 3); observability is Phase 1; prop-firm rules are Phase 1.

## 5. Success metrics

| Metric | Target | Proven by |
| --- | --- | --- |
| Order ack p99 (edge→durable) | < 20 ms same-region | load harness, pinned hardware |
| Engine apply latency p99 | < 1 ms per command batch | metrics |
| Tick ingest | 50k+/s sustained | load harness |
| Determinism | 100% replay equality | CI replay gate |
| HA | RTO < 5 s, RPO = 0 for committed | failover drill |
| Availability | 99.95% (Phase 2+) | SLO dashboard |

## 6. Non-goals (v1)

- Being a bank or holding client funds (we integrate PSPs/custodians).
- Crypto custody / on-chain settlement.
- Exchange-grade co-located matching for institutional HFT.
- A full charting/terminal product in v1 (thin web trader only).
- MT5 terminal protocol compatibility or reverse engineering; only a licensed MT5-server bridge
  integration (ADR-010).
- Options pricing / Greeks engine in v1 (spot/CFD/futures-style first).

## 7. Differentiation

1. **Deterministic event-sourced core** — every state reproducible, auditable, testable.
2. **Prop-firm native** — challenge rules, drawdown, phase progression built in.
3. **Open API suite** — Server/Gateway/Manager/Web/Report APIs, Wasm plugins.
4. **Honest HA** — synchronous replication, defined zero-loss semantics.
