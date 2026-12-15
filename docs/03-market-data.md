# 03 — Market Data & Pricing

## 1. Goal

Ingest, normalize, validate, and broadcast low-latency quotes for many assets, maintain an
in-memory bar history, and feed both risk evaluation and client fan-out — without letting bad
ticks reach the risk engine.

## 2. Pipeline

```
 LP/exchange feeds ──► Ingest adapters ──► Normalizer ──► Spike filter ──► Quote sequencer
   (FIX/binary/WS)         (per source)      (contract)     (quarantine)     (per-symbol seq)
                                                                                    │
                       ┌────────────────────────────────────────────────────────────┤
                       ▼                        ▼                                   ▼
                 Risk eval (shards)      Bar aggregator (1m OHLCV)          Fan-out / edge cache
```

## 3. Ingest

- One adapter per source type: FIX 4.4 (Bridge/LP), binary LP feeds, exchange WebSocket/REST
  (fallback), synthetic (for tests/demo).
- Adapter responsibilities: connect, authenticate, subscribe, heartbeat, reconnect with
  backoff, sequence-gap detection, normalize to internal `Quote {symbol, bid, ask, ts}`.
- **Stale detection:** per-symbol last-tick age; beyond `stale_after` → `SymbolStale` event;
  new orders on the symbol are blocked, risk keeps valuing at last good price.
- Feed health is a metric; feed disconnect never blocks the engine.

## 4. Normalization

- Map source symbol → internal `SymbolId` via registry; unknown symbol = drop + count.
- Apply `price_scale`, `tick_size` snapping, decimal rounding at ingest edge only.
- Bid ≤ ask enforced (inverted quotes quarantined).
- Timestamps: adapter monotonic µs; wall-clock offset recorded for audit.

## 5. Spike filter (outlier quarantine)

Configurable per symbol/asset-class:

| Parameter | Meaning |
| --- | --- |
| `max_jump_ticks` | max price move vs. last accepted, in ticks |
| `jump_window` | time window for the jump test |
| `min_confirm` | number of confirming ticks before accepting a large move |
| `freeze_after` | consecutive rejects before quarantining the symbol |

Algorithm: a quote exceeding `max_jump_ticks` within `jump_window` is **held**, not published;
if `min_confirm` subsequent quotes confirm the level, accept and release; otherwise discard.
Rejected ticks are counted and sampled, never silently dropped. A quarantined symbol is marked
`SymbolStale` so orders pause; it recovers on confirmed prices.

This satisfies "bad ticks quarantined before the trigger watcher" (Epic 1) because the risk
engine and pending-order trigger watcher only ever see accepted quotes.

## 6. DOM / Level II (Phase 2)

- Book builder per symbol from depth feeds: price levels, sizes, aggregate.
- Snapshot + delta model; sequence-checked; rebuild on gap.
- Not required for MVP (top-of-book only).

## 7. Bar aggregation

- In-memory 1-minute OHLCV per symbol, closed bars emitted as `BarClosed`.
- Async flush to History Server (object store + index) off the hot path.
- Deterministic: bar boundaries are defined by **quote sequence/time from the recorded stream**,
  not wall clock races. Late ticks are attributed by their recorded timestamp.
- Multi-timeframe built by rollup.

## 8. Fan-out

- Per-symbol sequenced quote stream. Subscribers (risk shards, edge caches, clients) receive
  delta-compressed updates.
- **Backpressure policy:** bounded buffers; on overflow, coalesce to latest quote (drop
  intermediate) rather than queue unbounded. Stale-over-flow is explicit and metric-counted.
- Edge servers cache recent bars/ticks to offload the core.

## 9. Determinism boundary

Risk depends on tick order. Therefore:

- Live: engine consumes the sequenced quote stream, and that sequence is **recorded**.
- Replay: engine consumes the recorded sequence, guaranteeing identical valuation/stop-out
  decisions.
- Ticks do not enter the Raft command log; the recorded per-symbol quote stream is a separate,
  durable input that replay uses. Snapshot metadata records the last consumed quote seq per
  symbol.

## 10. Metrics

`ticks_ingested_total`, `ticks_rejected_total{reason}`, `symbol_stale`, `quote_age_ms`,
`bars_closed_total`, `fanout_dropped_total`, `feed_reconnects_total`.

## 11. Acceptance

- 50k+ ticks/s sustained ingest with bounded latency (hardware-pinned benchmark).
- Spike filter quarantines injected bad ticks; risk never sees them.
- Stale symbol blocks new orders but keeps valuation.
