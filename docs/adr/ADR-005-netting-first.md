# ADR-005 — Netting-first accounting

## Status
Accepted.

## Context
Brokers support two position models: **netting** (one position per account+symbol, VWAP) and
**hedging** (multiple independent tickets). Supporting both is common (MT5) but roughly doubles
the execution/risk state-machine surface and is a known source of bugs.

## Decision
Ship **netting first**. Keep a `PositionMode` switch and design hooks for hedging, but implement
hedging only after netting is proven and a product need is confirmed.

## Rationale
- Smaller state machine: netting position math is a tractable, testable core.
- Risk/margin/stop-out are simpler with one net position per symbol.
- Prop-firm challenge accounts (beachhead) work fine on netting.
- Hedging can be added behind the same interfaces later without changing the log/event model.

## Consequences
- Some retail workflows (grid/hedge EAs) are unsupported until hedging ships; state this clearly.
- Stop-out ordering policy is trivial in netting but the policy table is kept for later.
- Tests focus on VWAP, reduce, flip-through-zero, partial close.
