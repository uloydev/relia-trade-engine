# 26 — Command & Event Catalog (v1)

The contract between clients, the replicated log, the state machine, audit, and projections.
Adding a field/version is allowed; changing meaning is not. Rejections are events too.

## 1. Rules

- Units: money/price/qty are `i64` **minor units**; time is `u64` **microseconds**; rates are
  `i64` scaled to 1e8.
- `seq` is assigned by the state machine on apply; `ts_micros` is recorded, never trusted for
  ordering.
- IDs are engine-allocated (`28-id-routing.md`) unless the command explicitly supplies a client
  id (idempotency only).
- Every mutating command carries `idempotency_key`.
- Command application is a pure function: `apply(state, command) -> Vec<Event>`.
- A rejected command produces exactly one `*Rejected` event (auditable), no state change.

## 2. Command envelope

```json
{
  "v": 1,
  "command_id": "018f4d2a-7c31-7b2e-9a55-0d1f2e3a4b5c",
  "idempotency_key": "acct:42:order:c-0007",
  "tenant_id": 1,
  "shard_id": 0,
  "account_id": 42,
  "type": "PlaceOrder",
  "issued_at_micros": 0,
  "payload": { }
}
```

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `v` | u16 | yes | envelope version |
| `command_id` | UUID string | yes | client-generated, unique |
| `idempotency_key` | string | yes | scoped by account; ≤128 chars |
| `tenant_id` | u32 | yes | compact engine tenant id |
| `shard_id` | u16 | yes | routing target (0 in MVP) |
| `account_id` | u64 | conditional | absent for admin/tenant commands |
| `type` | string | yes | catalog below |
| `issued_at_micros` | u64 | no | informational only |
| `payload` | object | yes | type-specific |

## 3. Command catalog

### 3.1 Account and ledger

| Type | Payload | Preconditions | Emits | Rejects |
| --- | --- | --- | --- | --- |
| `OpenAccount` | `tenant_id?`, `currency`, `leverage`, `group_id` | tenant active, leverage > 0 | `AccountOpened` | `INVALID_ARGUMENT` |
| `Deposit` | `amount_minor`, `currency`, `reference` | account active, amount > 0 | `Deposited` | `INVALID_ARGUMENT`, `IDEMPOTENCY_CONFLICT` |
| `Withdraw` | `amount_minor`, `currency`, `reference` | sufficient free balance | `Withdrawn` | `NO_MONEY`, `INVALID_ARGUMENT` |
| `AdjustBalance` | `amount_minor` (signed), `reason` | elevated scope | `Adjusted` | `INVALID_ARGUMENT`, `FORBIDDEN` |
| `SetLeverage` | `leverage` | 0 < leverage ≤ cap | `LeverageChanged` | `INVALID_ARGUMENT`, `FORBIDDEN` |
| `SetRiskConfig` | risk thresholds/limits | elevated scope | `RiskConfigChanged` | `INVALID_ARGUMENT`, `FORBIDDEN` |

Ledger events carry a `txn_id` = deterministic UUIDv8 derived from `(shard_id, seq)`.

### 3.2 Trading

| Type | Payload | Preconditions | Emits | Rejects |
| --- | --- | --- | --- | --- |
| `PlaceOrder` | `client_order_id`, `symbol_id`, `side`, `order_type`, `qty_minor`, `limit_price_minor?`, `stop_price_minor?`, `sl_minor?`, `tp_minor?` | full validation pipeline (04/§9) | `OrderAccepted` → `OrderFilled`/`OrderPartiallyFilled` + position events | see `27` |
| `CancelOrder` | `order_id` | order open | `OrderCancelled` | `ORDER_NOT_FOUND`, `ORDER_NOT_CANCELLABLE` |
| `ModifyOrder` | `order_id`, new price/qty/sl/tp | order open, not filled | `OrderModified` | `ORDER_NOT_FOUND`, `INVALID_ARGUMENT` |
| `ClosePosition` | `symbol_id`, `qty_minor?` (null = all) | position open | fill + `PositionReduced`/`PositionClosed` | `POSITION_NOT_FOUND`, `NO_MONEY` |
| `FreezeSymbol` | `symbol_id`, `frozen`, `reason` | elevated scope | `SymbolTradingHalted` / `SymbolTradingResumed` | `INVALID_ARGUMENT` |

### 3.3 Prop-firm

| Type | Payload | Emits |
| --- | --- | --- |
| `StartChallenge` | `account_id`, rule set | `ChallengeStarted` |
| `ResetChallenge` | `challenge_id` | `ChallengeReset` |

## 4. Event envelope

```json
{
  "v": 1,
  "seq": 9001,
  "shard_id": 0,
  "term": 7,
  "ts_micros": 1734268800123456,
  "type": "OrderFilled",
  "causation_id": "018f4d2a-7c31-7b2e-9a55-0d1f2e3a4b5c",
  "payload": { },
  "prev_hash": "blake3:...",
  "hash": "blake3:..."
}
```

Event types and payloads:

### 4.1 Account

| Event | Payload |
| --- | --- |
| `AccountOpened` | `account_id`, `tenant_id`, `group_id`, `currency`, `leverage` |
| `AccountStatusChanged` | `account_id`, `status`, `reason` |
| `LeverageChanged` | `account_id`, `old_leverage`, `new_leverage` |
| `RiskConfigChanged` | `account_id?`, `field`, `old_value`, `new_value` |

### 4.2 Ledger (one event per transaction)

| Event | Payload |
| --- | --- |
| `Deposited` | `txn_id`, `account_id`, `currency`, `amount_minor`, `balance_after_minor`, `reference` |
| `Withdrawn` | same shape |
| `Adjusted` | `txn_id`, `account_id`, `amount_minor` (signed), `reason`, `balance_after_minor` |
| `CommissionCharged` | `txn_id`, `account_id`, `amount_minor`, `currency`, `deal_id` |
| `NBPWriteOff` | `txn_id`, `account_id`, `amount_minor`, `equity_after_minor` |
| `SubscriptionCharged` | `txn_id`, `account_id`, `amount_minor`, `plan_code` |

### 4.3 Orders

| Event | Payload |
| --- | --- |
| `OrderAccepted` | `order_id`, `account_id`, `symbol_id`, `client_order_id`, `side`, `order_type`, `qty_minor`, `limit_price_minor?`, `stop_price_minor?` |
| `OrderRejected` | `client_order_id`, `account_id`, `symbol_id`, `reason_code` |
| `OrderFilled` | `order_id`, `deal_id`, `qty_minor`, `price_minor`, `commission_minor`, `realized_pnl_minor` |
| `OrderPartiallyFilled` | `order_id`, `deal_id`, `qty_minor`, `price_minor`, `remaining_minor` |
| `OrderCancelled` | `order_id`, `reason` |
| `OrderExpired` | `order_id`, `reason` |
| `OrderModified` | `order_id`, `limit_price_minor?`, `stop_price_minor?`, `sl_minor?`, `tp_minor?` |

### 4.4 Positions (netting)

| Event | Payload |
| --- | --- |
| `PositionOpened` | `account_id`, `symbol_id`, `qty_minor` (signed), `entry_price_minor`, `deal_id` |
| `PositionIncreased` | `account_id`, `symbol_id`, `qty_minor`, `new_qty_minor`, `new_entry_price_minor` |
| `PositionReduced` | `account_id`, `symbol_id`, `qty_minor`, `new_qty_minor`, `realized_pnl_minor` |
| `PositionClosed` | `account_id`, `symbol_id`, `qty_minor`, `realized_pnl_minor` |
| `PositionFlipped` | `account_id`, `symbol_id`, `closed_qty_minor`, `new_qty_minor`, `new_entry_price_minor`, `realized_pnl_minor` |

### 4.5 Risk

| Event | Payload |
| --- | --- |
| `MarginCallTriggered` | `account_id`, `equity_minor`, `used_margin_minor`, `margin_level_bps` |
| `StopOutExecuted` | `account_id`, `closed_symbols`, `realized_pnl_minor`, `margin_level_after_bps` |
| `ExposureLimitBreached` | `account_id`, `symbol_id?`, `limit_type`, `observed_minor`, `limit_minor` |

### 4.6 Market data (separate durable stream, **not Raft**)

| Event | Payload |
| --- | --- |
| `QuoteRecorded` | `symbol_id`, `quote_seq`, `bid_minor`, `ask_minor`, `source_ts_micros`, `accepted` |
| `SymbolStale` | `symbol_id`, `last_quote_age_ms` |
| `BarClosed` | `symbol_id`, `interval_s`, `open_minor`, `high_minor`, `low_minor`, `close_minor`, `volume_minor`, `bar_start_micros` |

### 4.7 Prop-firm

| Event | Payload |
| --- | --- |
| `ChallengeStarted` | `challenge_id`, `account_id`, `phase`, rule set snapshot |
| `RuleViolated` | `challenge_id`, `rule_code`, `observed_minor`, `limit_minor` |
| `PhaseAdvanced` | `challenge_id`, `from_phase`, `to_phase` |
| `ChallengePassed` / `ChallengeFailed` | `challenge_id`, `reason` |
| `ChallengeReset` | `challenge_id`, `new_phase` |

## 5. Canonical examples

```json
// PlaceOrder payload
{
  "client_order_id": "c-0007",
  "symbol_id": 1001,
  "side": "buy",
  "order_type": "market",
  "qty_minor": 100000000,
  "limit_price_minor": null,
  "stop_price_minor": null,
  "sl_minor": null,
  "tp_minor": null
}
```

```json
// OrderFilled event payload
{
  "order_id": 10077,
  "deal_id": 55001,
  "qty_minor": 100000000,
  "price_minor": 110005000,
  "commission_minor": 0,
  "realized_pnl_minor": 0
}
```

```json
// PositionFlipped payload
{
  "account_id": 42,
  "symbol_id": 1001,
  "closed_qty_minor": 100000000,
  "new_qty_minor": -50000000,
  "new_entry_price_minor": 110010000,
  "realized_pnl_minor": 500000
}
```

## 6. Compatibility

- Additive fields only within a version; unknown fields are ignored on read but rejected on
  command input (strict).
- New event versions require an upcaster chain: `v1 -> v2 -> current`, tested by replaying golden
  streams.
- Enum-like strings are open sets for events (clients must tolerate unknown values) and closed
  sets for commands (reject unknown).
- `reason_code` values are stable identifiers from `27-error-taxonomy.md`; never renumbered.
