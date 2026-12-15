# 13 — Payments & Subscriptions

## 1. Goal

Embed deposits/withdrawals and recurring billing for market-data/service tiers, with ledger
integration and no PCI scope creep.

## 2. Cashier / PSP

- PSP webhook + redirect flow; **tokenized** card data so we never store PANs (avoid PCI DSS
  cardholder scope).
- Flow: client requests deposit → PSP session → webhook confirm (signed, verified) → ledger
  `Deposited` via command → balance update.
- Withdrawals: request → risk/AML checks → PSP payout → `Withdrawn`; status machine
  `Requested → Approved → Paid/Failed`.
- **Idempotency**: PSP event id as idempotency key; webhook replay cannot double-credit.
- **FX**: deposit in currency A to account currency B recorded with an explicit conversion leg
  and applied rate (auditable).
- Chargebacks: post a `Chargeback` ledger entry + risk flag; never silently reverse committed P/L
  without an audit trail.

## 3. Reconciliation

- Daily: PSP settlement file vs. ledger deposits/withdrawals; mismatch = P1.
- Raw PSP events retained for audit.

## 4. Subscriptions (market data / VIP tiers)

- Entitlement catalogue: `L2_exchange_data`, `research_feed`, `VIP`, etc.
- Billing cycle: monthly/annual; charge to balance or PSP token.
- **Entitlements** gate market-data permissions (which symbols/depth a session may subscribe to).
- **Failed renewal policy:** after grace window, revoke entitlement → session loses those
  subscriptions. Must **not** disrupt open positions or risk (positions stay manageable/closeable).
- Ledger: `SubscriptionCharged` balanced entry; refunds/adjustments auditable.

## 5. Entitlement enforcement

- Edge/API checks entitlement at subscribe and on renewal.
- Revocation is an event; clients receive a permission-change message, positions unaffected.

## 6. Failure handling

| Case | Behavior |
| --- | --- |
| PSP down | queue deposit intents, retry with backoff; no partial credit |
| webhook duplicate | idempotent no-op |
| webhook out of order | state machine by event time + idempotency |
| insufficient funds for renewal | grace → revoke entitlement |
| chargeback after withdrawal | ledger reversal + account risk flag |

## 7. Compliance

- KYC/AML gating before withdrawal (Phase 3).
- Client-money segregation for deposits (see 06/§6) when operating as a broker.
- Jurisdiction restrictions on payment methods.

## 8. Acceptance

- Webhook replay never double-credits (test).
- Failed subscription renewal revokes market-data permission but leaves positions intact (test).
- Every payment state change is an audited ledger-consistent event.
