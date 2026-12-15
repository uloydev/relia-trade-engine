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
| SL / TP (server-side) | Bit 12 | attached protective orders |
| OCO | Bit 12 | one-cancels-other |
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

## 8. Pending order triggering

- Trigger watcher evaluates pending/stop orders on each accepted quote for the symbol.
- Buy Stop triggers when ask ≥ stop; Sell Stop when bid ≤ stop; limit when price crosses.
- Gap handling: on open gap, trigger price is the first available price, not the theoretical stop
  (slippage recorded on the fill).
- Expiry: GTC, Day (end of session), and explicit time.

## 9. Pre-trade validation pipeline (ordered)

1. idempotency / duplicate client order id
2. account active + not suspended
3. symbol exists, trading session open, not stale, not frozen
4. volume within `[min,max]` and on `qty_step`
5. price/stop distance vs. freeze level (Bit 11+)
6. sufficient free margin (uses current margin model)
7. rate limit / abuse checks (edge)
8. otherwise accept

Rejections emit `OrderRejected{reason}` with a stable reason code (catalog below).

## 10. Reject reason catalog (stable codes)

`DUPLICATE_ORDER_ID`, `ACCOUNT_INACTIVE`, `SYMBOL_UNKNOWN`, `MARKET_CLOSED`, `SYMBOL_STALE`,
`SYMBOL_FROZEN`, `VOLUME_BELOW_MIN`, `VOLUME_ABOVE_MAX`, `VOLUME_STEP`, `NO_MONEY`,
`PRICE_DEVIATION`, `RATE_LIMITED`, `UNSUPPORTED_ORDER_TYPE`, `INTERNAL`.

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
