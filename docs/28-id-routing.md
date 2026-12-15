# 28 — ID & Routing Contract

## 1. ID spaces

| ID | Type | Scope | Allocated by |
| --- | --- | --- | --- |
| `TenantId` (control) | UUID | global | control plane |
| `tenant_id` (engine) | u32 | cluster | control plane mapping |
| `AccountId` (control) | UUID | global | control plane |
| `account_id` (engine) | u64 | shard | state machine counter |
| `OrderId` | u64 | shard | state machine counter |
| `DealId` | u64 | shard | state machine counter |
| `LedgerId` | u64 | shard | state machine counter |
| `txn_id` | UUIDv8 | shard | derived from `(shard_id, seq)` |
| `SymbolId` | u32 | global | control plane registry |
| `Seq` | u64 | shard | state machine, gap-free |
| `client_order_id` | string | account | client |

### 1.1 Deterministic allocation

- Engine counters live in state and advance **inside apply**, so replay reproduces the same IDs.
- IDs are never reused, even after close/delete.
- `txn_id` = UUIDv8 built from `(shard_id, seq, constant namespace)` — deterministic, no clock,
  no randomness. Same input ⇒ same UUID on every node and replay.
- Symbol IDs are assigned by the control plane and immutable; renaming a display symbol does not
  change `SymbolId`.

### 1.2 Control-plane ↔ engine mapping

- `accounts.id` (UUID) ↔ `account_engine_map(account_id, shard_id, engine_account_id)`.
- `tenants.id` (UUID) ↔ `tenants.engine_tenant_id` (u32).
- The engine only ever sees compact ids; UUIDs are resolved at the API/control boundary.
- Mapping rows are written after the engine acknowledges account creation; a missing mapping is a
  provisioning error, never fabricated.

## 2. Idempotency

- Key format: `acct:<engine_account_id>:<operation>:<client_key>` (≤128 chars).
- Scope: per account; admin operations may scope per tenant.
- Duplicate key + identical payload → return the original result.
- Duplicate key + different payload → `IDEMPOTENCY_CONFLICT`.
- Retained for the configured window and in the audit journal for compliance.

## 3. Shard routing

MVP: `shard_count = 1`, `shard_id = 0`.

Scale-out: assign accounts to shards by rendezvous hashing of `account_id` over the shard set,
recorded in the **meta Raft group**:

```
shard = rendezvous(account_id, shards[])
```

- The meta group stores `{shard_id -> voter set, shard_map_version}` and the tenant→shard map.
- Every command envelope carries `shard_id`; the gateway resolves it before proposing.
- Wrong `shard_id` → `SHARD_UNAVAILABLE` or reroute; never apply on the wrong shard.
- Shard membership changes are meta-group commands; clients see a new map version.
- Rendezvous hashing minimizes movement on scale-out; migrated accounts are frozen, snapshotted,
  and replayed on the target as a planned operation (not in MVP).

## 4. Cross-shard operations

- **MVP: forbidden.** Balance transfers between accounts only within the same shard.
- Phase 3: two-phase command (reserve → commit) coordinated by the gateway; both legs are
  idempotent and audited. A failed second phase releases the reservation.
- Copy/MAM child orders target subscribers' shards; fan-out is a batch of independent commands,
  not an atomic cross-shard transaction (documented limitation).

## 5. Ordering guarantees

- Per shard: total order by `Seq`; `Seq` has no gaps.
- Across shards: no global order. Never infer cross-shard causality from timestamps; use
  `causation_id`/`correlation_id`.
- A client sees its own commands ordered if it waits for each ack (read-your-writes within a
  shard).

## 6. Examples

```json
// engine ids after OpenAccount + PlaceOrder
{ "account_id": 42, "order_id": 10077, "deal_id": 55001, "seq": 9001 }
```

```json
// deterministic txn id (illustrative)
{ "shard_id": 0, "seq": 9001, "txn_id": "018f4d2a-7c31-8b2e-9a55-0d1f2e3a4b5c" }
```

## 7. Invariants (tested)

1. `Seq` strictly increases by 1 per shard; no gaps, no reuse.
2. IDs allocated on replay equal IDs allocated live.
3. No two accounts map to the same `(shard_id, engine_account_id)`.
4. A command applied on the wrong shard is rejected, never applied.
5. `txn_id` is a pure function of `(shard_id, seq)`.
