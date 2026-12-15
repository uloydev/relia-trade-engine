# 08 — API Suite

## 1. Five APIs (Epic 12), phased

| API | Purpose | Transport | Phase |
| --- | --- | --- | --- |
| Server API | in-process event hooks | **Wasm** plugin ABI | 2 |
| Gateway API | custom exchange/LP adapters | Rust trait + FFI/gRPC | 2 |
| Manager API | streaming admin/dealing | gRPC streaming | 3 |
| Web API | stateless CRM/prop dashboards | HTTPS/JSON | 1 |
| Report API | server-side regulatory reports | Rust trait + export | 3 |

MVP implements a **subset of the Web API** only.

## 2. Web API (MVP subset)

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/v1/auth/login` | issue bearer token |
| POST | `/v1/orders` | place market order |
| DELETE | `/v1/orders/{id}` | cancel (Bit 11) |
| GET | `/v1/accounts/{id}` | balance/equity/margin |
| GET | `/v1/accounts/{id}/positions` | positions |
| POST | `/v1/accounts/{id}/positions/{symbol}/close` | close a netting position |
| GET | `/v1/accounts/{id}/orders` | orders |
| GET | `/v1/quotes?symbols=...` | latest quotes (MVP polling) |
| POST | `/v1/admin/accounts/{id}/deposit` | ledger deposit |
| POST | `/v1/admin/accounts/{id}/withdraw` | ledger withdrawal |
| GET | `/v1/symbols` | symbol registry view |
| GET | `/healthz`, `/readyz` | liveness/readiness |
| GET | `/metrics` | Prometheus |

Later additions: pending orders, SL/TP, statements, reports, tenants, challenges.

## 3. Request/response conventions

- JSON, snake_case, fixed-point numbers encoded as **strings or integer minor units** (never
  float) to avoid precision loss. Document the encoding per field.
- Every mutating request accepts `Idempotency-Key`.
- Errors: `{ "code": "NO_MONEY", "message": "...", "request_id": "..." }`; stable codes from the
  reject catalog (04/§10). HTTP status maps: 400 validation, 402 no money, 409 duplicate,
  429 rate limit, 503 unavailable.
- Pagination: cursor-based.
- Time: RFC3339 with µs; engine seq included for ordering.

## 4. AuthN / AuthZ

- Bearer session tokens (JWT or opaque) issued at login.
- Scopes: `trade`, `read`, `admin`, `dealer`, `tenant_admin`, `report`.
- Master vs. investor credentials (investor = read-only) later (Epic 5).
- Tenant claim scopes every query (see 11).
- All admin actions audited.

## 5. Rate limiting

- Per session: orders/sec, modifications/sec, reads/sec.
- Throttle at edge (Phase 2) and gateway; 429 with `Retry-After`.
- Duplicate detection by idempotency key before engine.

## 6. Streaming (Phase 2+)

Transport policy is locked in `adr/ADR-009-transport-policy.md`. MVP is REST/JSON only.

- **Client quotes/account updates:** WebSocket binary frames, coalesced at the edge, resume by `seq`.
- **Manager/dealing:** gRPC server-streaming (tonic).
- Subscriptions are capped per session; backpressure coalesces rather than queues unboundedly.
- A custom binary wire protocol supersedes WS for latency-critical desktop terminals later.

## 7. Versioning

- URL major version (`/v1`), additive fields only within a major.
- Deprecation policy with sunset headers.
- Plugin ABI and gateway trait versions are explicit and checked at load.

## 8. Server API (Wasm) contract (Phase 2)

- Host imports: read-only account/position/quote views, emit-event, request-command (queued,
  validated like any client). No direct state mutation.
- Deterministic-required hooks (`OnTick`, `OnTradeRequest`) run in a resource-limited,
  time-bounded sandbox; exceeding limits is a fault, not a crash.
- Plugins cannot open sockets or block the apply thread.

## 9. Report API (Phase 3)

- Report definitions compiled server-side; run against snapshots/projections, never the live
  apply thread.
- Output CSV/PDF/JSON; scheduled or on demand; tenant-scoped.
