# 15 — Observability

## 1. Principle

If it is not measured, it cannot meet an SLO and cannot be debugged in an incident. Observability
is in the MVP (ADR-007), not deferred.

## 2. Metrics (Prometheus names)

### Engine
`engine_commands_total{result}`, `engine_apply_seconds{quantile}`, `engine_replay_seconds`,
`engine_state_hash_mismatch_total`, `engine_positions_open`, `engine_orders_open`,
`engine_stopouts_total`, `engine_rejections_total{reason}`.

### Raft / storage
`raft_term`, `raft_commit_index`, `raft_last_applied`, `raft_log_lag{peer}`,
`raft_leader_changes_total`, `raft_snapshot_seconds`, `wal_fsync_seconds`,
`wal_append_bytes_total`, `wal_torn_tail_total`, `snapshot_age_seconds`.

### Market data
`ticks_ingested_total`, `ticks_rejected_total{reason}`, `symbol_stale`, `quote_age_ms`,
`feed_reconnects_total`, `bars_closed_total`, `fanout_dropped_total`.

### API / edge
`http_requests_total{route,status}`, `http_request_seconds{route}`, `auth_failures_total`,
`rate_limited_total`, `ws_connections`, `session_resumes_total`.

### Accounting
`ledger_imbalance_total` (must stay 0), `nbp_writeoffs_total`, `commission_charged_total`.

## 3. Logs

- Structured JSON: `ts`, `level`, `seq`, `trace_id`, `span_id`, `tenant`, `account`, `event`,
  `msg`, plus fields.
- No secrets, no PII beyond ids; redaction enforced in the logging layer.
- Audit records are separate and hash-chained (10/§2), not ordinary logs.

## 4. Tracing

- OpenTelemetry spans across gateway → engine propose → Raft commit → apply → response.
- Trace id returned in API errors (`request_id`).
- Market-data path traced at sample rate (high volume).

### Durable acknowledgment diagnostics

Start a disposable release node with `RELIA_ACK_DIAGNOSTICS=1` and include `relia_ack=info`
in `RUST_LOG`. Leave the flag unset for acceptance runs: disabled probes read no clock and
emit nothing. These are sampled `ack_stage` events, not request logs or latency histograms.

| Stages | What the interval covers |
| --- | --- |
| `queue_reserve`, `queue_wait` | Waiting for queue capacity, then time enqueued until admitted to a FIFO batch. |
| `client_write`, `response_build` | Raft write including commit **and apply** (`items` = commands in batch); building the returned order/account view, not HTTP encoding. |
| `storage_lock_wait`, `state_lock_wait` | Acquiring the store mutex on append, save-committed or purge, and the core-state adapter mutex. |
| `wal_encode`, `wal_write`, `wal_sync` | Framing a WAL batch, preallocation/write, and its strict fsync. Log ID identifies the final entry. |
| `committed_meta_persist`, `meta_slot_sync` | Persisting a changed committed pointer; nested slot fsync. Initial creation or legacy replacement is covered by the outer interval. |
| `sm_apply`, `response_encode` | Applying a normal entry after acquiring the state lock, including the observer and nested postcard response encoding. |
| `snapshot_lock_hold`, `snapshot_capture` | Time under the state lock for cutoff capture or install; reconstruction from snapshot and WAL outside the lock (or a nested clone if no replay source is configured). |
| `snapshot_encode`, `snapshot_write`, `snapshot_publish`, `purge` | Body encoding and state hash; temp file write and sync; rename and directory sync; persisting purge boundary and rewriting WAL. |
| `raft_connect`, `raft_append_rpc` | TCP setup and post-connect exchange for nonempty AppendEntries, excluding heartbeats. |
| `quote_tick`, `audit_flush`, `export`, `metrics_scrape` | Quote refresh, audit flush, optional SQL spool export and metrics rendering. |

Use `start_micros` and `elapsed_micros` for interval overlap **within a process**. Join events
by `(log_term, log_leader, log_index)` where present, not by timestamps across hosts. Raft IDs
are event fields, never metric labels. Each stage emits at most one ordinary and one slow
(`>= 5000` microseconds) event per second per process. Ordinary foreground events with a log ID
are eligible every 64th index. Samples can be missing for a matching ID. Use the timeline to
investigate specific stalls; do not estimate quantiles from it or subtract stage p99s to infer
quorum time. Compare probes-on and probes-off workload behavior before relying on attribution.

## 5. SLOs & alerts

| SLO | Target | Alert |
| --- | --- | --- |
| Order ack p99 | < 20 ms | > 50 ms for 5 min |
| Apply p99 | < 1 ms | > 5 ms for 5 min |
| Ledger imbalance | 0 | any > 0 = P1 |
| State hash mismatch | 0 | any = P1 |
| Raft lag | < 1 s | > 5 s for 1 min |
| Feed staleness | < 2 s | symbol stale > 10 s |
| Availability | 99.95% | burn-rate alert |

## 6. Dashboards

- Trading health (acks, rejects, stop-outs, open positions).
- Raft/HA (term, lag, snapshots, elections).
- Market data (tick rate, rejects, staleness, feed health).
- Accounting (deposits, withdrawals, commissions, imbalance).
- Per-tenant view (Phase 4).

## 7. Capacity signals

Tick rate, command rate, positions, fsync latency, disk growth, snapshot size — feed capacity
planning (18/§7).

## 8. Debug tooling

- Deterministic replay from any `seq` to reproduce a bug.
- State hash comparison between nodes.
- Structured event dump for a time range, tenant-scoped.
