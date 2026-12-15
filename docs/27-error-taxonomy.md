# 27 — Error & Reason Taxonomy

Stable codes are the client contract. Codes are never renumbered or reused.

## 1. Structure

```json
{
  "code": "NO_MONEY",
  "message": "insufficient free margin",
  "request_id": "018f4d2a-7c31-7b2e-9a55-0d1f2e3a4b5c",
  "retryable": false,
  "details": { "required_minor": 100000, "free_minor": 42000 }
}
```

- `code` is stable and documented.
- `message` is human-readable, non-authoritative; clients branch on `code`.
- `details` is optional and additive.
- `request_id` maps to a trace/log entry; support can correlate without exposing internals.

## 2. Retry semantics

| Class | Retry | Notes |
| --- | --- | --- |
| Validation / domain reject | No | Fix the request |
| Duplicate / conflict | No | Result is the original outcome (idempotent) |
| Rate limited | Yes, after `Retry-After` | |
| Unavailable / timeout | Yes, with the same `idempotency_key` | Safe only for idempotent commands |
| Internal | Yes (bounded), then escalate | Never blindly retry non-idempotent work |
| Corruption / durability | No automatic retry; operate | Page on-call |

## 3. Codes

### 3.1 Client / validation

| Code | HTTP | Retryable | Meaning |
| --- | --- | --- | --- |
| `INVALID_ARGUMENT` | 400 | no | Malformed or out-of-range field |
| `UNSUPPORTED_ORDER_TYPE` | 400 | no | Type not enabled |
| `VOLUME_BELOW_MIN` | 400 | no | qty < symbol min |
| `VOLUME_ABOVE_MAX` | 400 | no | qty > symbol max |
| `VOLUME_STEP` | 400 | no | qty not on step |
| `SYMBOL_UNKNOWN` | 404 | no | Unknown symbol id |
| `ACCOUNT_NOT_FOUND` | 404 | no | Unknown account |
| `ORDER_NOT_FOUND` | 404 | no | Unknown order |
| `POSITION_NOT_FOUND` | 404 | no | No open position |
| `MARKET_CLOSED` | 409 | no | Session closed |
| `SYMBOL_STALE` | 409 | no | Feed stale; orders paused |
| `SYMBOL_FROZEN` | 409 | no | Trading halted / circuit breaker |
| `ACCOUNT_INACTIVE` | 409 | no | Suspended/closed |
| `ORDER_NOT_CANCELLABLE` | 409 | no | Terminal or already filled |
| `ORDER_TOO_CLOSE` | 409 | no | Pending trigger or reference price within stops level of current side price |
| `ORDER_FROZEN` | 409 | no | Modify or cancel within freeze level of the order reference price |
| `DUPLICATE_ORDER_ID` | 409 | no | client_order_id already used |
| `IDEMPOTENCY_CONFLICT` | 409 | no | Same key, different payload |
| `PRICE_DEVIATION` | 409 | no | Fill price outside deviation policy |
| `NO_MONEY` | 402 | no | Insufficient free margin |
| `NO_RATE` | 503 | yes | FX conversion rate unavailable |
| `RATE_LIMITED` | 429 | yes | See `Retry-After` |

### 3.2 Auth / authorization

| Code | HTTP | Retryable | Meaning |
| --- | --- | --- | --- |
| `AUTH_REQUIRED` | 401 | no | Missing credentials |
| `AUTH_INVALID` | 401 | no | Bad login/password/token |
| `AUTH_EXPIRED` | 401 | yes | Refresh token |
| `FORBIDDEN` | 403 | no | Scope/role lacks permission |
| `TENANT_MISMATCH` | 403 | no | Cross-tenant access attempt (audited) |
| `ACCOUNT_LOCKED` | 403 | no | Locked by policy |

### 3.3 System / durability

| Code | HTTP | Retryable | Meaning |
| --- | --- | --- | --- |
| `INTERNAL` | 500 | yes | Unexpected failure; request id given |
| `NOT_LEADER` | 503 | yes | Redirect to leader (Phase 2) |
| `UNAVAILABLE` | 503 | yes | Starting, replaying, or drained |
| `TIMEOUT` | 504 | yes | Commit/apply timed out |
| `LOG_FULL` | 503 | yes | Disk full; writes rejected |
| `CORRUPT_LOG` | 500 | no | Log CRC mismatch; do not serve |
| `SNAPSHOT_FAILED` | 500 | yes | Snapshot write/load failure |
| `STATE_DIVERGENCE` | 500 | no | State hash mismatch; P1 |
| `PLUGIN_FAULT` | 500 | no | Wasm trap/timeout isolated |
| `SHARD_UNAVAILABLE` | 503 | yes | Target shard not serving |

## 4. Engine internal reasons

Engine rejections map 1:1 to the client codes above and are recorded in `OrderRejected` with
`reason_code`. Internal-only codes (never returned to clients): `SUBSCRIPTION_LIMIT`,
`DUPLICATE_COMMAND`, `QUOTE_GAP`, `RECONCILE_MISMATCH`.

## 5. Mapping rules

- One `code` per failure mode. Do not overload codes with different meanings per endpoint.
- HTTP status is a function of the code, not of the handler.
- gRPC mapping (Phase 2): validation → `INVALID_ARGUMENT`, auth → `UNAUTHENTICATED`/
  `PERMISSION_DENIED`, conflict → `ALREADY_EXISTS`/`FAILED_PRECONDITION`, unavailable → `UNAVAILABLE`,
  timeout → `DEADLINE_EXCEEDED`.
- Internal errors are logged at `error` with `code`, `request_id`, and no secrets; client messages
  never include stack traces or SQL.

## 6. Alert mapping

| Code / signal | Severity |
| --- | --- |
| `CORRUPT_LOG`, `STATE_DIVERGENCE` | P1 |
| `LOG_FULL`, `SNAPSHOT_FAILED` | P1/P2 |
| `NOT_LEADER` spike | P2 |
| `RATE_LIMITED` spike | P3 (abuse or misconfig) |
| `NO_MONEY` spike | P3 (market move or leverage issue) |
