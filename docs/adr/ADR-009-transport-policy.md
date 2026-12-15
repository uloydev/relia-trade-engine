# ADR-009 — Transport policy: REST, gRPC, WebSocket, binary wire

## Status
Accepted (2026-12-14).

## Context
We need client trading/control, client market-data streaming, manager/dealing streaming,
intra-cluster replication, LP adapters, and plugin hooks. Candidate transports: HTTP/JSON (REST),
gRPC, WebSocket, and a custom binary wire protocol. Each has different browser support, latency,
typing, and operational cost.

## Decision

| Layer | MVP | Phase 2+ |
| --- | --- | --- |
| Client trading/control | **REST/JSON** | REST/JSON (unchanged) |
| Client market data | none (API-only MVP) | **WebSocket binary frames**, resume by `seq` |
| Manager / dealing streaming | none | **gRPC server-streaming** (tonic) |
| Intra-cluster Raft | in-process (single voter) | **gRPC** (tonic) + mTLS |
| Gateway API (LP/exchange adapters) | none | in-process Rust trait; **gRPC only** for out-of-process adapters |
| Server API (plugins) | none | **Wasm ABI** — never a network transport |
| Reporting / CRM | REST/JSON | REST/JSON; gRPC optional internal |
| Latency-critical desktop terminal | none | **custom binary wire protocol** at the edge; WS is the fallback |

Rules:
- **MVP uses neither gRPC nor WS.** REST/JSON + `/metrics` only.
- **gRPC is for typed internal/service-to-service and manager streaming**, not browser clients.
- **WS is the browser/desktop streaming bridge** for quotes and account updates.
- **The custom binary protocol (Epic 15) is the long-term hot client path**; WS is not the final
  wire protocol.
- No JSON on the tick/order hot path. Binary frames, coalesced by the edge.
- Every stream is versioned, bounded, and resumable by `seq`; backpressure is explicit.
- TLS everywhere; mTLS between cluster nodes.
- Transports translate to commands/queries; they never contain business rules.

## Rationale
- Browsers cannot speak raw gRPC without a proxy; REST + WS keeps the web trader simple.
- gRPC gives typed contracts and streaming for internal/manager use where a proxy is acceptable.
- WS handles browser streaming and reconnect well; binary frames keep bandwidth near budget.
- A custom binary protocol is the only way to hit the per-client bandwidth/latency targets for a
  full terminal; adopting it from day one would impose client SDK work before the core is proven.
- Wasm plugins must not be network-facing; the ABI is the contract.

## Consequences
- No gRPC/WS code in MVP; `relia-api` starts as axum REST.
- `docs/08` streaming section is Phase 2+, `docs/09` wire protocol remains the edge target.
- WS messages follow the same versioning and idempotency rules as REST.
- Manager API and Raft share tonic but are separate services/ports.
- Client SDKs (later) implement REST first, then WS, then the binary protocol.

## Alternatives
- **gRPC-web for browsers**: extra proxy, worse debugging, no benefit for MVP.
- **WS for everything**: weak typing and streaming semantics for internal services.
- **Custom binary from day one**: best latency, but delays the vertical slice and client ecosystem.
