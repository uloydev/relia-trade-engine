# 18 — Operations

## 1. Deployment

- Binary: `relia-node` (engine + api + md hub in MVP; split later).
- Config via file + env; secrets via secret manager. No secrets in config files in repo.
- Container image; systemd or orchestrator (k8s Phase 2+).
- Zero-downtime deploy via rolling leader step-down (Phase 2).

## 2. Environments

| Env | Purpose |
| --- | --- |
| dev | local, fake clock, in-memory/short log |
| test | ephemeral CI, deterministic harness |
| staging | prod-like, synthetic + real feed, load/chaos |
| prod | live |

## 3. Runbooks (initial set)

| Runbook | Trigger | First actions |
| --- | --- | --- |
| Leader failover | leader lost | confirm election, check RPO/commit index, verify clients recovered |
| No leader | election storm | check network/quorum, clock skew, disk; do not force-write |
| Torn tail / corruption | CRC error | stop node, restore from snapshot+peer, verify hash |
| Disk full | `LOG_FULL` | alert, free space / expand, resume; never delete log blindly |
| Feed disconnect | stale symbol | confirm failover feed, keep orders blocked, monitor recovery |
| Stop-out storm | mass liquidations | verify thresholds/feed sanity; consider market freeze (dealing) |
| Snapshot install | new/lagging node | monitor transfer, then replay tail, verify hash |
| Audit chain break | hash mismatch | P1, isolate node, restore audit from WORM, forensic |
| Postgres down | control plane degraded | trading continues; queue control actions, do not block engine |

## 4. Disaster recovery

- RPO = 0 for committed (Raft majority); RTO < 5 s (Phase 2), < 1 min cross-region (Phase 3+).
- Backups: snapshots + log archives to object storage, encrypted; restore drill monthly.
- Cross-region: async snapshot replication + edge presence; engine primary region single-writer.

## 5. Capacity planning

Signals: tick rate, command rate, positions, fsync latency, log growth, snapshot size, memory.
Rules of thumb documented and validated by load tests; scale by adding shards, not bigger boxes,
beyond a point.

## 6. Change management

- Schema/event changes: versioned + upcaster + migration + replay test.
- openraft upgrades: pinned, tested in staging with cluster upgrade drill.
- Config changes that alter behavior (leverage caps, NBP, stop-out policy) are audited events.

## 7. Incident process

- Severity: P1 (data loss/ledger imbalance/security), P2 (SLO breach), P3 (degraded).
- P1: freeze risky changes, preserve logs/audit, communicate, then postmortem with action items.
- Every incident gets a deterministic replay reproduction where possible.

## 8. On-call dashboards

Trading health, Raft/HA, market data, accounting/ledger, per-tenant (Phase 4).
