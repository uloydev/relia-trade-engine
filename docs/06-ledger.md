# 06 — Ledger & Accounting

## 1. Principles

- **Double-entry, append-only.** Every balance change posts balanced legs.
- **Engine-owned.** The ledger lives in the engine shard, driven by commands/events, never by
  direct DB writes.
- **Idempotent.** Every mutation carries a key; replay/retry cannot double-post.
- **Auditable.** Entries are part of the event stream and the audit journal.

## 2. Chart of accounts

Per account, logical sub-accounts:

| Code | Purpose |
| --- | --- |
| `CLIENT_CASH` | client deposit currency balance |
| `CLIENT_CREDIT` | bonus/credit (non-withdrawable) |
| `POSITION_PNL` | realized P/L sink/source |
| `COMMISSION` | fees |
| `SWAP` | overnight financing (Phase 2) |
| `ADJUSTMENT` | manual adjustments |
| `NBP_WRITEOFF` | negative-balance absorption |
| `IB_REBATE` | introducing-broker commissions |

Broker-level counter-accounts (e.g. `BROKER_EQUITY`, `LP_CLEARING`) for segregation later.

## 3. Posting templates

| Operation | Debit | Credit |
| --- | --- | --- |
| Deposit | `CLIENT_CASH` | external/broker cash |
| Withdrawal | external/broker cash | `CLIENT_CASH` |
| Commission | `COMMISSION` | `CLIENT_CASH` |
| Realized P/L gain | `POSITION_PNL` | `CLIENT_CASH` |
| Realized P/L loss | `CLIENT_CASH` | `POSITION_PNL` |
| NBP write-off | `NBP_WRITEOFF` | `CLIENT_CASH` |
| Adjustment (+/-) | `ADJUSTMENT` | `CLIENT_CASH` |
| IB rebate | `IB_REBATE` | `CLIENT_CASH` |

Each posting = a transaction with ≥2 legs summing to zero per currency.

## 4. Balance derivation

- Authoritative balance = fold of ledger entries for the account.
- Cached running balance maintained incrementally; rebuilt from log on replay.
- `balance` (withdrawable) and `credit` (non-withdrawable) tracked separately; `equity` includes both.

## 5. Idempotency

- Key = `(account_id, operation, idempotency_key)`.
- Duplicate key → return original result, no new entry.
- Keys retained for a configured window (or forever in audit) to prevent late retries.
- Applies to deposits, withdrawals, adjustments, commission, transfers.

## 6. Client money segregation (Phase 3)

- Separate logical books for client funds vs. broker funds.
- Reconciliation reports: sum(client_cash) == custodian/bank balance.
- Regulatory trust accounting hooks; not required for prop-firm MVP.

## 7. Reconciliation

- Daily: ledger fold vs. cached balances vs. projections (CRM/SQL) must match exactly.
- Mismatch = P1 alert; engine never "fixes" silently.
- P/L reconciliation for A-Book fills vs. LP confirmations (Phase 2).

## 8. Currencies

- One currency per account in MVP (USD).
- Multi-currency (Bit 13): each posting in account currency; FX conversion recorded as its own
  balanced leg with the applied rate, so conversions are auditable, not hidden.

## 9. Invariants (property-tested)

1. Every transaction balances to zero per currency.
2. `balance` equals ledger fold at all times (cached == recomputed).
3. No posting without an idempotency key.
4. `NBPWriteOff` only posts to bring equity to the configured floor.
5. Debits/credits never overflow (checked).
