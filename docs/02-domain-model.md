# 02 — Domain Model

## 1. Entities

| Entity | Key | Lifetime | Owner |
| --- | --- | --- | --- |
| Tenant | `TenantId(u64)` | permanent | control plane |
| ClientGroup | `GroupId(u64)` | permanent | control plane |
| Account | `AccountId(u64)` | permanent | engine shard |
| User/Credential | `UserId(u64)` | permanent | control plane |
| Symbol/Contract | `SymbolId(u32)` | versioned | global registry |
| Quote | `SymbolId` + seq | ephemeral | market data |
| Order | `OrderId(u64)` (+ client order id) | mutable → terminal | engine shard |
| Fill/Deal | `DealId(u64)` | permanent | engine shard |
| Position | `(AccountId, SymbolId)` netting / `PositionId` hedging | mutable | engine shard |
| LedgerEntry | `LedgerId(u64)` | permanent | engine shard |
| Session | `SessionId` | ephemeral | edge |
| Challenge | `ChallengeId(u64)` | mutable | prop-firm layer |

## 2. Identifiers

- **Engine IDs** are `u64`, allocated by per-shard monotonic counters encoded in the event log
  (deterministic, replayable). Never UUID-random inside the engine (breaks determinism).
- **Client order id** is an opaque string supplied by the client, scoped per account; used for
  idempotent submission. Duplicate = reject (or return original, configurable).
- **Global IDs** (tenant, user) may be UUID/ULID in the control plane; they are carried into
  engine events as plain values.
- **Ordering key** is the event `Seq(u64)`, gap-free per shard.

## 3. Instruments

Each symbol carries a contract specification:

| Field | Meaning |
| --- | --- |
| `symbol` + display name | identity |
| `asset_class` | FX, CFD-index, commodity, crypto, future |
| `price_scale` | decimals of price (e.g. 5) |
| `tick_size` | minimum price increment (Price) |
| `qty_scale` | decimals of volume (e.g. 2 lots) |
| `min_qty`, `max_qty`, `qty_step` | volume bounds |
| `contract_size` | units per lot |
| `profit_currency`, `margin_currency` | currencies of P/L and margin |
| `sessions` | trading calendar (open/close/breaks/DST) |
| `swap_profile` | overnight swap config (Phase 2) |
| `margin_model` | fixed/tiered/spread |
| `spread_markup` | per group override |
| `execution_profile` | fill behavior |

Symbol registry is versioned; changes are events so replay is deterministic.

## 4. Money (see ADR-003)

`Price`, `Qty`, `Money` = `i64` scaled integers. Scale declared per instrument/currency.
No `f64`. Checked arithmetic everywhere. Rounding only at defined boundaries.

## 5. State machines

### 5.1 Order
```
Received ─validate→ Validated ─fill→ Filled (terminal)
   │                    │
   ├─reject→ Rejected    ├─partfill→ PartiallyFilled ─→ Filled/Cancelled
   └                     └─expire→ Expired
Pending kinds add: Pending → Triggered → (market path) ; Cancelled (terminal)
Protective: Active → Triggered → Filled/Cancelled
```

### 5.2 Position (netting)
`None ↔ Open(qty != 0)` ; qty crosses zero → flip direction; qty==0 → `None`.
Invariant: at most one net position per (account, symbol).

### 5.3 Account status
`Active → MarginCall → StopOut → Active | Suspended | Closed`.

### 5.4 Challenge (prop firm)
`Phase1 → Phase2 → Funded → Failed | Passed`; reset returns to a new `Phase1`.

## 6. Invariants (enforced + property-tested)

1. Ledger is balanced: sum of debits == sum of credits, per entry and in aggregate.
2. Netting: one position per (account, symbol); qty never silently changes without a fill event.
3. Every fill references a valid order; every order belongs to one account.
4. Position `entry_price` is the qty-weighted average of contributing fills.
5. `used_margin >= 0`; `equity` may be negative only transiently before NBP.
6. `Seq` strictly increases by 1 per shard; no gaps.
7. Events are causally ordered: a fill event follows its order event in the same log.
8. Idempotency: applying the same command twice (same idempotency key) is a no-op.
9. Replay from any snapshot yields identical state hash.
10. Money operations never overflow silently (checked; reject on overflow).

## 7. Event taxonomy (versioned)

| Group | Examples |
| --- | --- |
| Account | `AccountOpened`, `AccountStatusChanged`, `LeverageChanged` |
| Ledger | `Deposited`, `Withdrawn`, `Adjusted`, `CommissionCharged`, `NBPWriteOff` |
| Order | `OrderAccepted`, `OrderRejected`, `OrderFilled`, `OrderCancelled`, `OrderExpired` |
| Position | `PositionOpened`, `PositionIncreased`, `PositionReduced`, `PositionClosed`, `PositionFlipped` |
| Risk | `MarginCallTriggered`, `StopOutExecuted`, `ExposureLimitBreached` |
| Market | `QuoteRecorded`, `SymbolStale`, `BarClosed` |
| Prop | `ChallengeStarted`, `RuleViolated`, `PhaseAdvanced`, `ChallengePassed` |

Each event: `{ v: u16, seq: u64, ts_micros: u64, payload }`. Upcasters handle old versions
on replay; historical meaning is never rewritten.

## 8. Command taxonomy

Commands are the inputs to the replicated log: `OpenAccount`, `Deposit`, `Withdraw`,
`PlaceOrder`, `CancelOrder`, `ModifyOrder`, `ClosePosition`, `SetLeverage`, `FreezeSymbol`,
`ResetChallenge`, etc. Each has an idempotency key and a deterministic apply result
(`Ok(events) | Err(reason)`). Rejections are recorded as events too (auditable).
