# 05 — Risk, Margin & Valuation

## 1. Goal

Maintain account equity and margin on every relevant price change, enforce limits, and
liquidate under-margined accounts atomically — with an incremental valuation design that meets a
microsecond budget (not a naive per-tick full rescan).

## 2. Valuation model

Per account:

```
balance        = sum(ledger entries)
credit         = sum(credit entries)
floating_pnl   = Σ position.unrealized(account_ccy)
equity         = balance + credit + floating_pnl
used_margin    = Σ position.required_margin(account_ccy)
free_margin    = equity - used_margin
margin_level   = used_margin == 0 ? ∞ : equity / used_margin * 100
```

### 2.1 Incremental, not rescanned

- Each position caches `last_price` and `unrealized`.
- On an accepted quote for symbol S: `Δpnl = (new - last) × qty × dir × contract_size`, then
  `floating_pnl += Δpnl` and update `last_price`. O(positions in S).
- Account aggregates are maintained incrementally as positions change.
- **Do not** iterate all open positions per tick. This is the only way "10k positions < 500 µs"
  is achievable; naive full recompute is not.

### 2.2 Delta vs. full equivalence

A background invariant check (and property test) recomputes full valuation and asserts it
equals the incrementally maintained value. Live path uses deltas; tests prove equality.

## 3. Margin models (`MarginModel` trait)

| Model | Formula | Phase |
| --- | --- | --- |
| FixedLeverage | `notional / leverage` | MVP |
| TieredDynamic | bracket on exposure → leverage | 2 |
| HedgedReduction | reduce margin for offsetting exposure | 2 |
| SpreadMargin | margin on spread portion for some CFDs | 3 |

`notional = qty × contract_size × price`, converted to account currency.
`required_margin` is per position, summed with rounding policy.

## 4. Cross-currency conversion

- `convert(amount: Money, from, to) -> Money` using a `Price`-scaled rate (no f64).
- Rate source: sequenced conversion-rate stream (`RecordConversionRate`) keyed by `BASE/QUOTE`,
  with its own staleness rule (`FX_STALE_AFTER_MICROS`); stale rate → use last good + warn; if none
  → reject order (`NO_RATE`) rather than guess.
- Implemented in Bit 13: deposits/withdrawals convert to account currency with an auditable
  `fx_conversions` ledger leg; margin and floating/realized P&L convert from symbol profit/margin
  currency to account currency using half-even fixed-point arithmetic.

## 5. Margin call & stop-out

| Trigger | Default | Action |
| --- | --- | --- |
| Margin call | 100% | alert event, no forced action |
| Stop-out | 50% | close positions until `margin_level ≥ stop_out_target` |

- Thresholds configurable per group/account/jurisdiction.
- **Stop-out ordering policy** (per account-type/jurisdiction):
  - `LargestLossFirst` — default policy where allowed.
  - `FIFO` — required in some jurisdictions.
  - Netting mode ⇒ only one position, so ordering is trivial; the policy table exists for
    hedging and multi-symbol portfolios.
- Stop-out is applied **atomically within one apply step**: compute target, emit closes + fills
  + ledger, recompute margin, verify threshold, stop. No partial state is ever observable.
- Prevent re-entrancy: a stop-out-triggered close cannot itself trigger another stop-out loop;
  loop is bounded by position count.

## 6. Negative Balance Protection (NBP)

- After a close, if `equity < 0`, post a balanced `NBPWriteOff` ledger entry so `balance` returns
  to 0 (or configured floor) — explicitly recording who absorbed the loss.
- `equity` never stays negative after apply; the entry is auditable and reversible policy-wise.
- Jurisdiction flag controls whether NBP applies (some regimes require it, some forbid zeroing).

## 7. Commission

- Models: per-lot, per-notional (bps), per-trade, tiered.
- Charged on fill as a ledger `CommissionCharged` entry; affects balance/equity immediately.
- Group-level override; currency conversion at charge time.

## 8. Risk limits (engine-level)

| Limit | Scope | Action |
| --- | --- | --- |
| per-account max exposure | account | reject new orders beyond cap |
| per-symbol broker exposure | broker (Phase 3) | dealer alert / auto-hedge |
| order rate | session | reject/throttle |
| max open positions | account | reject |
| max order size | account/group | reject |

## 9. Prop-firm rule engine (integration)

Rules evaluate on equity/balance snapshots produced by this engine:
profit target, max daily loss, max total drawdown, consistency ratio, minimum trading days,
phase progression. Rules read engine events (never mutate state directly): a violated rule emits
`RuleViolated` and the prop layer issues commands (fail/close account) through the same command
path. This keeps the engine generic and the rules pluggable. See 12/§prop and Bit 9.

## 10. Performance budget

| Operation | Budget | Method |
| --- | --- | --- |
| apply one quote delta | O(positions in symbol) | incremental |
| equity recompute for one account | O(1) | maintained aggregate |
| stop-out decision | O(positions) bounded | atomic step |
| full invariant check | O(all positions) | background only |

## 11. Acceptance

- Incremental == full recompute on random streams (property).
- Stop-out fires atomically at threshold, boundary-tested.
- NBP leaves a balanced ledger and non-negative equity.
- Equity recompute for an account is O(1) after delta update.
