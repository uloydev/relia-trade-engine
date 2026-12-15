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
