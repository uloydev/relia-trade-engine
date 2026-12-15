# 04 — Execution Engine

## 1. Goal

Validate and execute orders deterministically across netting (MVP) and hedging (later), with a
complete order state machine and clear fill semantics.

## 2. Order types

| Type | MVP | Notes |
| --- | --- | --- |
| Market | ✅ | fill at current bid/ask ± spread |
| Limit | Bit 11 | rests or fills at price or better |
| Stop | Bit 11 | triggers on last trade/quote crossing |
| Stop-Limit | Bit 11 | trigger then limit |
| SL / TP (server-side) | ✅ Bit 12 | attached protective orders, active after entry fill |
| OCO | ✅ Bit 12 | one-cancels-other between attached SL and TP |
| Partial close | ✅ Bit 12 | close all or `qty` of a netting position |
| Close-By | later | netting/hedging reconciliation |

## 3. Order state machine

```
                 ┌─────────── reject ───────────┐
Received ──► Validated ──► Accepted ──► PartiallyFilled ──► Filled (terminal)
   │              │             │
   │              │             ├──► Cancelled (terminal)
   │              │             └──► Expired (terminal)
   └──reject──► Rejected (terminal)
Pending: Received→Validated→Pending→(trigger)→Accepted→…
Protective: Accepted→Active→(trigger)→Accepted(market path)
```

All transitions are explicit functions over `(state, command/event)`; invalid transitions are
rejected, never coerced. This is what makes "zero race conditions on simultaneous SL/TP and
manual close" structural: there is one writer, so the log order decides, and the state machine
forbids double-close (second close sees `Closed` and is rejected as no-op).

## 4. Execution modes

| Mode | Behavior |
| --- | --- |
| Instant | fill immediately; if price moved beyond `deviation`, requote or reject |
| Request | quote then confirm (dealer/requote) |
| Market | fill at market, ignore deviation |
| Exchange | route to venue (Phase 2 A-Book) |

MVP: Instant + Market against B-Book. Deviation/requote wired as policy but only exercised when
a routing adapter exists.

## 5. Fill policies

FOK (all-or-nothing), IOC (fill what is available, cancel rest), Return (rest remainder as
limit). MVP market orders = IOC-like full-or-reject for size beyond available liquidity (single
symbol B-Book has full liquidity at top-of-book in MVP; partial fills arrive with A-Book).

## 6. Netting accounting

- One position per (account, symbol), `qty` signed, `entry_price` = VWAP.
- Same-direction fill: increase qty; `entry_price` = weighted average.
- Opposite fill: reduce; realized P/L = (fill − entry) × reduced_qty × direction × contract_size.
- Overshoot: close, then open remainder in the new direction (`PositionFlipped`).
- qty → 0: `PositionClosed`, entry cleared.
- Partial close supported (Bit 12).

## 7. Hedging accounting (deferred, design reserved)

- Multiple tickets per (account, symbol), each with its own entry and SL/TP.
- Partial close closes specific/oldest tickets per policy; `Close-By` pairs opposite tickets.
- Doubles state-machine surface; gated behind `PositionMode` and shipped after netting is solid.

## 8. Pending orders, triggers, sessions, and expiry

### 8.1 Order types and placement

- Market fills at the current side quote (buy ask, sell bid).
- Limit requires a positive on-tick `limit_price` and no stop price; buy fills when ask ≤ limit,
  sell when bid ≥ limit.
- Stop requires a positive on-tick `stop_price` and no limit price; buy triggers when ask ≥ stop,
  sell when bid ≤ stop; trigger fills at the current side quote.
- Stop-Limit requires both prices; it triggers on the stop and fills only when the limit is
  marketable, otherwise rests `Pending` with `triggered=true` and `triggered_ts_micros`.
- Non-marketable limit, stop, and stop-limit orders store state `Pending`, `fill_price=None`,
  `deal_id=None`, and emit `OrderAccepted`. Marketable orders fill immediately at the side quote.
- Pending orders reserve no margin. Placement and modification validate free margin using the
  worst-case reference price: limit price if present, otherwise `max(current side quote, stop)`.
- Trigger fills revalidate free margin at the actual fill price; failure marks the order
  `Rejected` with `NO_MONEY` and emits `OrderRejected`.

### 8.2 Sessions and calendars

- Each symbol carries `TradingCalendar { timezone, weekly_sessions, date_overrides,
  gtc_max_age_days }`. `0` disables stops/freeze levels on `SymbolSpec`.
- Weekly sessions support overnight and weekend wraps; date overrides carry custom windows or an
  empty list for holidays. IANA timezones handle DST: nonexistent local times move to the first
  valid instant after the gap, ambiguous times use the earliest occurrence.
- `is_open(ts)`, `next_close(ts)`, and `next_open(ts)` are pure and driven by recorded timestamps.
- If the session is closed or the symbol is frozen, trigger evaluation is skipped; GTC orders
  remain pending and DAY orders already expired at their close.

### 8.3 Time in force and expiry

- `gtc`: no expiry unless `gtc_max_age_days` is set, then `ts + days`; explicit expiry forbidden.
- `day`: expiry is `calendar.next_close(effective_ts)` strictly after placement/modify timestamp;
  explicit expiry forbidden.
- `gtd`: `expires_at_micros` required and greater than the effective timestamp.
- A deterministic expiry sweep runs at the start of every non-duplicate apply, before command
  dispatch, in ascending `OrderId` order. Orders expiring at a session close cannot fill on a
  quote at or after expiry. No wall-clock timers exist per order.

### 8.4 Quote trigger watcher

On each accepted `RecordQuote`, after storing the quote:

1. If the symbol session is open at `ts` and not frozen, evaluate pending orders for the symbol
   in ascending `OrderId` (FIFO) order.
2. Limit fills when marketable; Stop and triggered Stop-Limit fills execute at the first
   available side quote (gap fills never use the theoretical stop). Deals record
   `requested_price` and adverse `slippage`.
3. Remove filled and rejected orders from pending and expiry indexes.
4. Collect affected accounts (position holders plus accounts with triggered fills or rejections),
   revalue positions, recompute account, evaluate risk/stop-out, and evaluate challenges.

`Pending` and `ExpirySchedule` are deterministic `BTreeMap<..., BTreeSet<OrderId>>` indexes rebuilt
from orders on snapshot upcast.

### 8.5 Modify and cancel

- Only `Pending` orders can be modified; ownership and tenant checks apply. At least one field
  must change. Triggered Stop-Limit orders cannot change stop price, but may change limit price,
  quantity, TIF, and expiry. TIF/expiry changes recompute expiry from the modify timestamp; price
  or quantity-only changes preserve existing expiry. Modification re-evaluates trigger and
  marketability immediately against the current quote.
- Cancel accepts `Pending` and legacy `Accepted` orders; terminal orders reject
  `ORDER_NOT_CANCELLABLE`. Cancel removes indexes, sets `Cancelled`, and emits `OrderCancelled`.
- Stops level: new/modified pending trigger/reference prices must be at least
  `stops_level_ticks` from the current side price (`ORDER_TOO_CLOSE`).
- Freeze level: modify/cancel rejects `ORDER_FROZEN` when the current side price is within
  `freeze_level_ticks` of the order reference price.
- If an account becomes `StopOut`, `Suspended`, or `Closed`, all remaining pending orders are
  cancelled in ascending `OrderId` order.

## 9. Pre-trade validation pipeline (ordered)

1. idempotency / duplicate client order id
2. account active + not suspended
3. symbol exists, trading session open, not stale, not frozen
4. volume within `[min,max]` and on `qty_step`
5. price validity per order type, tick size, positive price, and stops level
6. sufficient free margin using the worst-case reference price
6a. freeze level on modify/cancel
7. rate limit / abuse checks (edge)
8. otherwise accept

Rejections emit `OrderRejected{reason}` with a stable reason code (catalog below).

## 10. Reject reason catalog (stable codes)

`DUPLICATE_ORDER_ID`, `ACCOUNT_INACTIVE`, `SYMBOL_UNKNOWN`, `MARKET_CLOSED`, `SYMBOL_STALE`,
`SYMBOL_FROZEN`, `VOLUME_BELOW_MIN`, `VOLUME_ABOVE_MAX`, `VOLUME_STEP`, `NO_MONEY`,
`PRICE_DEVIATION`, `RATE_LIMITED`, `UNSUPPORTED_ORDER_TYPE`, `ORDER_TOO_CLOSE`, `ORDER_FROZEN`,
`ORDER_NOT_CANCELLABLE`, `INVALID_ARGUMENT`, `INTERNAL`.

## 10a. Protective SL/TP, OCO, and partial close (Bit 12)

- `PlaceOrder`/`PlaceOrderV2` accept optional `sl` and `tp` prices. Buy entries require
  `sl < reference < tp`; sell entries require `tp < reference < sl`; both prices are positive,
  at symbol price scale, on tick, and respect the stops level (`ORDER_TOO_CLOSE`).
- When an entry order with attached SL/TP fills, the engine creates two protective orders for the
  resulting position quantity: a Stop order for SL and a Limit order for TP on the opposite side
  of the position. Both store `parent_order_id` equal to the entry order id and enter state
  `Active` (indexed with resting orders). Protective creation emits `OrderAccepted` events after
  the entry fill events.
- Protective orders are reduce-only: they only close the current position, never flip it. A fill
  rechecks that the position still exists and is on the expected side; stale protection is
  cancelled with reason `position_closed` or `position_flipped`. Protective fills do not recheck
  entry margin.
- When one protective order fills or is cancelled, its OCO sibling is cancelled with reason
  `oco_sibling` in the same deterministic apply, so a gap that crosses both levels cannot
  double-close. Protective fills use the current side quote; Stop fills record requested stop and
  adverse slippage as in Bit 11.
- If an entry without SL/TP changes position size, existing active protective order quantities are
  synchronised to the remaining absolute position quantity (emit `OrderModified` on change). A
  flip or full close cancels active protection (`position_flipped`/`position_closed`). If a new
  entry with SL/TP fills, prior protection is replaced (`replaced`) and new protection is created
  for the resulting position. Account suspension, stop-out, or closure cancels active protection
  with the account reason.
- `ClosePosition { symbol_id, qty? }` closes all or `qty` (positive, within position abs, on
  quantity scale). Partial close realizes proportional P/L, leaves the remaining position, and
  synchronizes active protective quantities to the remainder. Full close cancels all active
  protective orders. Close orders are not allowed to exceed position size or flip.
- `ModifyOrderV2` extends pending modification with optional `sl`/`tp` replacement and explicit
  `clear_sl`/`clear_tp` flags. Validation uses the resulting reference price and side rules.
- Order state `Active` is appended to the enum. State schema is version 3; v1 and v2 snapshots
  decode legacy structs and upcast with empty SL/TP/parent fields and rebuilt indexes.
- Manual cancel accepts `Pending`, `Active`, and legacy `Accepted`; cancelling one active
  protective order cancels its OCO sibling.

## 11. B-Book fill model (MVP)

- Fill price = bid (sell) / ask (buy) adjusted by group spread markup and rounding policy.
- Single-symbol B-Book has synthetic full liquidity at top-of-book for MVP; larger-than-book
  handling arrives with A-Book partial fills.
- Every fill emits `OrderFilled` + position events atomically in the same apply step.

## 12. Routing hook (interface only in MVP)

`Router::route(order) -> Internal | External` — MVP always `Internal`. A-Book (Epic 4) implements
`External` with LP adapters, partial fills, rejections, disconnect timeouts, and coverage hedging.
The engine core depends only on the trait.

## 13. Determinism

- Order priority within a symbol = arrival `Seq` (FIFO). No wall-clock tie-breaking.
- All transitions pure; no I/O, clock, or randomness in apply.
- Property test: for any command stream, `apply` is a total function and state hash is stable.
