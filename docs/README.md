# Relia Trade Engine — Documentation

Source of truth for the full platform. `DESIGN.md` is the summary + decision record.
`PLAN.md` is the phased roadmap. `init.md` is the original 15-epic roadmap (historical).

## Reading order

| # | Doc | Covers |
| --- | --- | --- |
| 00 | `00-product-vision.md` | Personas, segments, beachhead, success metrics, non-goals |
| 01 | `01-system-architecture.md` | Components, data flows, topologies, sharding, tech stack |
| 02 | `02-domain-model.md` | Entities, IDs, instruments, money, invariants |
| 03 | `03-market-data.md` | Feed ingest, spike filter, DOM, bars, fan-out |
| 04 | `04-execution-engine.md` | Order lifecycle, types, fills, netting/hedging, pending |
| 05 | `05-risk-margin.md` | Valuation, margin models, stop-out, NBP, limits |
| 06 | `06-ledger.md` | Double-entry, postings, idempotency, client money |
| 07 | `07-persistence-replication.md` | WAL, snapshots, openraft, HA, zero-loss semantics |
| 08 | `08-api.md` | 5-API suite, endpoints, auth, errors, versioning |
| 09 | `09-edge-clients.md` | Access servers, wire protocol, web trader, mobile |
| 10 | `10-compliance-audit.md` | Timestamps, audit journal, regulatory reporting |
| 11 | `11-multi-tenant.md` | Isolation, groups, symbol namespaces, noisy neighbor |
| 12 | `12-copytrading-mam.md` | Signals, MAM/PAMM allocation |
| 13 | `13-payments-subscriptions.md` | PSP, cashier, subscriptions, entitlements |
| 14 | `14-vps-backtest.md` | Algo VPS, distributed strategy tester |
| 15 | `15-observability.md` | Metrics, logs, traces, SLOs, alerting |
| 16 | `16-security.md` | Threat model, authn/z, sandboxing, secrets |
| 17 | `17-testing-quality.md` | Test pyramid, determinism, fuzz, chaos, load |
| 18 | `18-operations.md` | Deployment, runbooks, DR, capacity |
| 19 | `19-roadmap.md` | Phases, milestones, risk register, effort |
| 20 | `20-glossary.md` | Terms |
| 21 | `21-diagrams.md` | Architecture, sequence, state, flow diagrams (Mermaid) |
| 22 | `22-database-contracts.md` | Postgres DDL, WAL/snapshot/event contracts |
| 23 | `23-performance-architecture.md` | Hot-path design, budgets, data layout, I/O, tuning, benchmarks |
| 24 | `24-engineering-conventions.md` | Workspace, crate rules, coding standards, CI gates |
| 25 | `25-configuration.md` | Config keys, defaults, profiles, secrets |
| 26 | `26-event-command-catalog.md` | Command/event schemas and compatibility |
| 27 | `27-error-taxonomy.md` | Stable error codes, HTTP/retry mapping |
| 28 | `28-id-routing.md` | ID allocation, idempotency, shard routing |
| 29 | `29-terminal-ecosystem.md` | Web/mobile/desktop clients, SDKs, ecosystem phasing |
| 30 | `30-mvp-scope.md` | Exact MVP features, flows, acceptance criteria |
| 31 | `31-design-system.md` | Visual language, tokens, components, anti-slop rules |
| 32 | `32-ui-ux-design-process.md` | Penpot design phase, gates, handoff |
| ADR | `adr/` | Architecture decision records |

## Status

Approved 2026-12-14. Implementation starts at `PLAN.md` Bit 1 (`relia-types`).
