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
| `calendar` | per-symbol IANA timezone, weekly sessions with breaks and overnight/weekend wraps, date overrides for holidays/early close, optional GTC max age |
| `stops_level_ticks`, `freeze_level_ticks` | price distance guard rails; `0` disables |
| `swap_profile` | overnight swap config (Phase 2) |
| `margin_model` | fixed/tiered/spread |
| `spread_markup` | per group override |
| `execution_profile` | fill behavior |

Order schema v3 appends `sl`, `tp`, and `parent_order_id`; protective orders expose
`parent_order_id` and may be identified as Stop loss (Stop) or Take profit (Limit) in views.
ClosePosition accepts optional partial quantity and adjusts protection deterministically.
Legacy
`trading_open=true` snapshots upcast to a 24/7 UTC daily calendar and `trading_open=false` to a
closed calendar. Per-symbol/order expiry config ships in Bit 11; broker/group/account override
layers are deferred to Bit 14/9. Snapshot schema v2 adds calendar, stops/freeze levels, and pending
order fields; v1 snapshots decode legacy structs and upcast on open.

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
Pending kinds add: Pending → (trigger/fill) Filled or Pending(triggered) → Filled/Rejected;
Pending → Cancelled/Expired (terminal)
Protective: Active (created on entry fill) → Filled (reduce-only) or Cancelled (OCO sibling,
position closed, replaced, account inactive)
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
11. Pending indexes equal the derived set of orders in `Pending`; expiry schedule equals pending
    orders with `expires_at_micros`.
12. No order fills more than once; an order has at most one deal; pending orders hold no margin.
13. Expiry sweep precedes dispatch for non-duplicate commands and is driven only by recorded
    timestamps, never a wall clock.
14. Active protective SL/TP orders share a `parent_order_id`, are reduce-only, never flip a
    position, and OCO guarantees at most one fills; cancelled siblings use reason `oco_sibling`.
15. Active protective order quantities equal the absolute remaining position quantity; partial
    close shrinks them, full close or flip cancels them.
16. Pending expiry schedule contains only Pending orders with expiry; Active protective orders
    have no expiry and appear in the symbol resting index.

## 7. Event taxonomy (versioned)

| Group | Examples |
| --- | --- |
| Account | `AccountOpened`, `AccountStatusChanged`, `LeverageChanged` |
| Ledger | `Deposited`, `Withdrawn`, `Adjusted`, `CommissionCharged`, `NBPWriteOff` |
| Order | `OrderAccepted`, `OrderRejected`, `OrderFilled`, `OrderCancelled`, `OrderExpired`, `OrderModified` |
| Position | `PositionOpened`, `PositionIncreased`, `PositionReduced`, `PositionClosed`, `PositionFlipped` |
| Risk | `MarginCallTriggered`, `StopOutExecuted`, `ExposureLimitBreached` |
| Market | `QuoteRecorded`, `SymbolStale`, `BarClosed` |
| Prop | `ChallengeStarted`, `RuleViolated`, `PhaseAdvanced`, `ChallengePassed` |

Each event: `{ v: u16, seq: u64, ts_micros: u64, payload }`. Upcasters handle old versions
on replay; historical meaning is never rewritten.

## 8. Command taxonomy

Commands are the inputs to the replicated log: `OpenAccount`, `Deposit`, `Withdraw`,
`PlaceOrder` (legacy market-only), `PlaceOrderV2` (pending types, TIF, expiry), `CancelOrder`,
`ModifyOrder`, `ClosePosition`, `SetLeverage`, `FreezeSymbol`, `ResetChallenge`, etc. Each has an idempotency key and a deterministic apply result
(`Ok(events) | Err(reason)`). Rejections are recorded as events too (auditable).
