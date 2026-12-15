# 01 — System Architecture

## 1. Principles

1. **Sharded single-writer engines.** Each shard is a deterministic state machine owned by one
   Raft group. No locks in the hot path. Scale = more shards, not more threads on shared state.
2. **Command log is the truth.** Clients submit commands; the replicated log orders them; the
   state machine applies them deterministically and emits domain events.
3. **Control plane vs data plane.** Provisioning/reporting/CRM are control plane (stateless,
   Postgres). Order flow/risk/matching are data plane (Raft-backed engines).
4. **Market data is shared and not Raft-bound.** Quotes are replicated for resilience but the
   hot fan-out path does not go through Raft per tick.
5. **Everything observable.** Metrics/traces from the first vertical slice.

## 2. Logical components

```
                       ┌───────────── Edge / Access Servers (Phase2) ─────────────┐
 clients ──TLS──►      │ TLS term · auth · rate limit · bar cache · protocol      │
                       └───────────────┬──────────────────────────┬──────────────┘
                                       │ commands                 │ market data (sub)
                              ┌────────▼─────────┐        ┌───────▼────────┐
                              │  API Gateway      │        │  Market Data    │
                              │ (REST/gRPC/WS)    │        │  Hub (fan-out)  │
                              └────────┬─────────┘        └───────┬────────┘
                                       │                          ▲
                     ┌─────────────────▼──────────┐       ┌───────┴────────┐
                     │  Trade Engine Shard (xN)    │◄──────│ Feed Ingest    │
                     │  ┌───────────┐ ┌──────────┐ │ quotes│ (LP/Exchange)  │
                     │  │ Matching  │ │ Risk/    │ │       └────────────────┘
                     │  │ + Ledger  │ │ Margin   │ │
                     │  └───────────┘ └──────────┘ │
                     │  deterministic apply loop   │
                     └──────────┬──────────────────┘
                                │ openraft (1 voter MVP → 3 voters HA)
                     ┌──────────▼──────────┐   ┌───────────────────┐
                     │ Raft log + snapshot │   │ Audit journal     │
                     │ (durable truth)     │   │ (hash-chained)    │
                     └─────────────────────┘   └───────────────────┘

 control plane:  CRM/Admin · Reporting · Payments · Copy/MAM · VPS  →  Postgres
```

## 3. Components

| Component | Role | State | Phase |
| --- | --- | --- | --- |
| Access/Edge Server | TLS, auth, rate limit, bar cache, client protocol, IP masking | stateless | 2 |
| API Gateway | REST/gRPC/WS ingress, translates to commands | stateless | 1 |
| Trade Engine Shard | matching, ledger, risk, margin, position state | Raft-replicated | 1 |
| Market Data Hub | normalize, spike-filter, aggregate, fan-out | in-memory + history | 1 |
| Feed Ingest | LP/exchange FIX/binary adapters | stateless | 1 (one feed) |
| History Server | tick/bar archive, backtest source | object store + index | 2 |
| Watchdog/Orchestrator | health, failover, membership | control | 2 |
| Admin/CRM | accounts, groups, provisioning | Postgres | 1 (minimal) |
| Dealing Desk | exposure matrix, dealer queue, breakers | derived + commands | 3 |
| Reporting/Export | statements, regulatory, SQL/CDC | Postgres | 2–3 |
| Payments | PSP cashier, subscriptions | Postgres + ledger | 4 |
| Copy/MAM | signals, allocation | engine extension | 4 |
| VPS/Backtest | algo hosting, distributed tester | compute cluster | 4 |
| Plugin Runtime | Wasm sandbox | in-process, isolated | 2 |

## 4. Sharding model

- **MVP: one shard.** All accounts on one Raft group (single voter). Simple, correct.
- **Scale: shard by account id** (hash/range). A command for an account routes to its shard.
- **Meta Raft group** holds topology: shard map, tenant map, symbol registry version.
- **Symbols and quotes are global**, replicated to every shard's risk/market-data view; not
  sharded, because exposure and margin are per-account but pricing is shared.
- **Cross-shard operations** (balance transfer between accounts on different shards) use a
  two-phase command coordinated by the gateway; deferred to Phase 3. MVP forbids it.

## 5. Data flows

### 5.1 Order placement
`client → edge → gateway → route(account) → engine shard: validate → propose command to Raft →
commit → apply (matching/ledger/risk) → emit events → audit + projections → ack to client`.

Ack is **after commit** (durable, replicated). Matching decision is deterministic; only the
durability wait costs a Raft commit.

### 5.2 Market data
`feed → ingest → normalize → spike filter → market data hub → (a) risk eval on each shard,
(b) fan-out to edge caches/clients`. Ticks do not enter the Raft log (too high volume); quotes
that *cause state changes* do so via deterministic tick events applied to the shard's risk view
using a shared, ordered quote stream per symbol.

**Determinism caveat:** tick-driven state (floating P/L, stop-outs) depends on tick order. To
keep replay exact, the engine consumes ticks from a **recorded, sequenced per-symbol quote log**,
not live network order. Live mode records the sequence it used; replay uses the record. See 07.

### 5.3 Balance/ledger
All balance mutations are commands on the shard; ledger postings emit events; projections feed
CRM/reporting. No direct DB writes from the engine.

## 6. Deployment topologies

| Phase | Topology |
| --- | --- |
| 1 (MVP) | 1 node: engine shard + API + MD hub + Postgres + local WAL/snapshots |
| 2 | 3 engine voters same-DC; N stateless edge; history server; Postgres HA |
| 3 | + dealing desk services, audit store, SQL export/CDC, multi-region edge |
| 4 | + tenant partitioning, compute cluster (VPS/backtest), payments services |

## 7. Tech stack

| Concern | Choice | Note |
| --- | --- | --- |
| Language | Rust (edition 2021+) | ADR-001 |
| Async runtime | tokio | |
| HTTP | axum + tower | |
| gRPC | tonic (Phase 2+) | |
| Serialization | serde; WAL payloads versioned | |
| Replication | **openraft** | ADR-004 |
| Metrics | prometheus / metrics-rs | |
| Tracing | tracing + OpenTelemetry | |
| Control-plane DB | PostgreSQL | CRM/reporting only |
| Reporting export | CDC / transactional outbox | no dual-write |
| Plugin sandbox | wasmtime | Wasm-only |
| Object storage | S3-compatible | tick/bar archive, snapshots |

## 8. Failure domains

- Engine shard fails → Raft elects new leader (Phase 2) or restart+replay (MVP).
- Feed fails → stale-quote policy: mark symbol stale, block new orders, keep risk running.
- Postgres fails → control plane degrades, trading continues (engine never blocks on DB).
- Edge fails → clients reconnect to another edge (Phase 2), sessions resume.
- Disk full → engine rejects commands (`LOG_FULL`), never silently drops committed data.

## 9. Explicit anti-patterns

- Shared mutable state across threads → forbidden; use single-writer or message passing.
- Engine writing directly to Postgres → forbidden; use events/projections.
- f64 in money → forbidden (CI gate).
- Async replication claimed as zero-loss → forbidden; ADR-004 mandates sync commit.
- In-process native plugins → forbidden; Wasm only.
