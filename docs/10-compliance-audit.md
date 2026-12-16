# 10 — Compliance, Audit & Timestamps

## 1. Timestamping (Epic 13)

- **Ordering** already comes from the Raft/command `Seq`; this doc adds regulatory clocks.
- Record, per deal: client receive, engine accept, (LP route), fill, and response times as
  **microsecond, monotonic-backed** stamps plus a synced wall-clock stamp.
- Production clock: `CLOCK_MONOTONIC` for ordering/durations; wall clock discipline via NTP/PTP
  (PTP preferred for sub-µs). Disciplined offset is monitored and alarmed.
- Every deal carries monotonic µs timestamps satisfying MiFID II RTS 25 / ASIC best-execution
  record-keeping intent. Certification is Phase 3; the fields exist from Phase 1.

## 2. Audit journal

Bit 21 records authentication activity and committed deals on each node. Deal records retain the
recorded wall-clock microseconds and use a strictly increasing logical microsecond stamp. The
node reconciles committed deals from snapshot-retained state outside the trade ack path, including
at startup and before personal-data export. There is no clock-discipline or regulatory certification
claim.

Run `relia-node --audit-export` against a stopped node's `RELIA_DATA_DIR` to verify and export its
persisted local journal prefix. Local chain checkpoints detect corruption and inconsistent tails;
they are not a signed or WORM archive. After an abrupt stop, restart and complete deal reconciliation
before exporting a final prefix. Clear a stale compliance `write.lock` only after verifying that
the previous writer has stopped. The demo erasure endpoint tombstones the local PII vault entry;
it does not delete financial evidence, provisioned credentials, or records on other nodes.

- Append-only, **hash-chained** (`hash_i = H(hash_{i-1} || record_i)`) so tampering is detectable.
- Records: connections, auth events, every command and event, dealer actions, config changes,
  margin/stop-out events, admin balance mutations, symbol/freeze changes.
- Stored durably (local + replicated + periodic export to WORM/object storage).
- Independent of projections; reconstructable from the Raft log but retained for compliance even
  after log compaction (retention-driven).

## 3. Retention

- Configurable per jurisdiction; default: trade records and audit ≥ 5 years (often 7).
- Audit journal, statements, and deal records are the retention set.
- Deletion/erasure requests are constrained by regulatory retention; document conflict handling.

## 4. Regulatory reporting (Phase 3)

| Report | Regime | Notes |
| --- | --- | --- |
| Transaction reporting | MiFID II RTS 22/23, EMIR | instrument, parties, timestamps, venue |
| Best execution | MiFID II RTS 27/28 | execution quality metrics |
| Clock sync evidence | RTS 25 | drift logs |
| Client statements | broker duty | daily/monthly HTML/PDF |

The Report API (08/§9) produces these from projections; it never blocks the apply thread.

## 5. Jurisdiction configuration

Per tenant/jurisdiction flags that change engine behavior:

- Leverage caps (retail ESMA-style limits).
- Negative Balance Protection on/off.
- Stop-out ordering (FIFO vs. largest-loss).
- Swap-free rules.
- Required disclosures in statements.

These are **config events**, versioned and auditable, so behavior changes are replayable.

## 6. KYC / AML hooks (Phase 3–4)

- Accounts carry KYC status; inactive/unverified accounts are blocked from trading by policy.
- Sanctions/PEP screening integration points; results are control-plane, enforced as account
  status via commands (engine stays generic).

## 7. Anti-abuse (Epic 13)

- Per-session rate limits, duplicate dedup (already in API/core).
- Toxicity heuristics (latency arbitrage, news straddling, quote stuffing) computed from event
  streams; outputs feed routing policy (A-Book for toxic flow) in Phase 3.
- Actions are auditable; false-positive tuning is a control-plane concern.

## 8. Evidence integrity

- State hash in snapshots + hash-chained audit + signed exports allow proving what the engine
  computed at any seq.
- Restore drills verify the audit chain re-derives the same hashes.
