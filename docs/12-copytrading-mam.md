# 12 — Copy-Trading & MAM/PAMM

## 1. Goal

Replicate provider trades to subscribers and allocate master orders across sub-accounts,
server-side, low-latency, without external terminals.

## 2. Signals (copy-trading)

- **Provider** publishes trades (via a provider account flagged as signal source).
- **Subscriber** subscribes with parameters: allocation mode, max drawdown stop, max lot cap,
  symbol mapping, slippage tolerance.
- **Scaling**: equity-pro-rata by default — `subscriber_qty = provider_qty × (sub_equity / provider_equity)`,
  rounded to volume step with a documented residual policy.
- **Fan-out**: provider fill event triggers subscriber commands in the same shard where possible;
  target "followers execute within 5 ms of master fill" measured on pinned hardware.
- **Drawdown stop**: if subscriber drawdown exceeds limit, subscription auto-pauses.
- **Symbol mapping**: provider symbol → subscriber broker symbol via registry aliases.
- **Rejection policy**: insufficient margin → skip + notify, never partial-fill silently.

## 3. MAM / PAMM

- **MAM** (multi-account manager): one master order distributed across many sub-accounts.
- **PAMM** (percentage allocation): pooled capital, P/L split by contribution.
- **Allocation methods**: lot-pro-rata, balance-pro-rata, equity-pro-rata, P/L-pro-rata.
- **Atomicity**: allocation computed once, all child orders submitted as one command batch;
  either all accept or the batch is rolled back before any fill (pre-trade margin all-or-nothing).
- **Rounding drift**: integer minor units; residual assigned to a configured account or the
  master, never silently lost. Deterministic allocation order.

## 4. Determinism

- Allocation math is fixed-point and deterministic given the same master fill + snapshot of
  subscriber equities.
- Copy fan-out order is by subscriber id (deterministic), not map iteration.

## 5. Risk interactions

- Each subscriber's own margin/stop-out still applies; copy does not bypass risk.
- Provider LP latency/toxicity flags may propagate as subscription pause reasons.
- Max aggregate exposure per provider is configurable.

## 6. Data model (sketch)

`Subscription { provider, subscriber, allocation, caps, symbol_map, state }`,
`Allocation { master_order, children[], method, residuals }`, `SignalEvent` on provider fills.

## 7. Acceptance

- Follower fill within latency budget on pinned hardware.
- Partial master fills allocate proportionally with zero rounding drift (residual accounted).
- Drawdown stop pauses subscription without disturbing open positions (policy-configurable).
