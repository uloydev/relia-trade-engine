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

Phase D is not cleared for production. Check the [release gate table](../bench/HARDWARE.md#phase-d-release-decision)
before advancing Phase E. The single-voter control is not a substitute for the three-host or
dedicated HTTP runs.

Snapshot publication errors stop Raft storage operations. For legacy storage, preserve a stopped copy of `snapshot.bin`,
`wal.log`, `wal.meta`, node identity, and compliance data. If startup reports a purge boundary
outside the recovered snapshot, do not delete `wal.meta` or lower the boundary. Restore from an
intact peer or a matching backup. For rollback, verify the prior binary opens an isolated stopped
copy, replays its committed tail, and serves the expected state and audit cursor before restarting
any voter with that binary. Keep the original data untouched during the check.

### Segmented fixtures: preserve first, verify before retry

These instructions apply only to disposable Linux fixtures. A `wal.log` **directory** fences the
candidate from legacy writers. Never replace it with a file, generate `wal.meta`, move an individual
segment between voters, delete a ready segment, or open a candidate copy with a legacy binary.
Rollback means stop and discard the disposable fixture, then create a fresh legacy fixture.
The legacy single-voter and fault-drill scripts do not run candidate recovery or grant retry approval.
Build the opted-in candidate node with `cargo build --locked -p relia-node --features
segmented-fixture`, then select it with `RELIA_FIXTURE_WAL=segmented-strict` or
`RELIA_FIXTURE_WAL=segmented-piggyback` on a fresh empty root or a recognized candidate root.
Keep `RELIA_SEED_FILE` outside the data root. Startup requires a fresh quorum recovery fence before
seeding, serving writes, exports or audit reconciliation; clean shutdown publishes the marker only
after producers stop, writes drain, Raft stops and storage joins. A storage failure rejects reads,
writes and ticks, prevents a clean marker and exits nonzero. `--audit-export` refuses candidate
roots. Fixture identity v3 includes snapshot install and checkpointed segment reclamation. Do not edit an earlier fixture's
identity to reopen it; preserve the old copy and create a new empty fixture. After an interrupted
install, preserve both `snapshot.bin` and any staged file. Never rename a staged file by hand.
Preserve `wal.log/segments/checkpoint`, any `.checkpoint.tmp`, and every `epoch-*` file together;
do not delete a segment or the checkpoint to make a check pass.

1. Stop all writers; confirm the process exited. SIGSTOP does not release the candidate directory
   lock. Preserve the original and record the binary hash, fixture mode, shard, voter identity and
   source path in a private manifest outside the data root. Preserve each pre-crash client ledger,
   its `summary.json`, and any separately acknowledged retry replies. Do not issue a retry.
2. Build the matching offline verifier with `cargo build --locked -p relia-node --features
   segmented-fixture --example stopped_verify`. For each voter, run the command below with a new
   absolute destination under a private directory. Put `TMPDIR` on a private disk-backed volume
   with space for the working copy. The tool takes a nonblocking shared lock on the source root,
   refuses symlinks, and copies recognized files without following links or crossing nested mounts.
   It syncs the capture and publishes it without replacement before inspecting a separate scratch
   copy. Hash every captured file and record its relative path and size in the external manifest.

   ```sh
   target/debug/examples/stopped_verify --proof raw --data "$STOPPED_DIR" --copy-to "$CAPTURE"
   ```

   Include `wal.log/identity`, the whole `wal.log/segments/` directory, `wal.log/clean` if present,
   `snapshot.bin` and its temporary file if present, `fixture-compliance/` (including locks), and
   `export/`. Keep credentials outside the data root. The copier caps each segment file at 64 MiB,
   each checkpoint or checkpoint temp at 256 MiB, each snapshot at 256 MiB, the audit log at 512 MiB
   and total bytes at 1 GiB per copy. It accepts
   at most 64 files in each segment, audit or export directory. On a cap, unsupported layout, lock
   error or corruption, retain the source. Do not remove evidence to get under a cap. Use a trusted
   filesystem image if the copier cannot preserve the layout.
3. Read the raw JSON: `proven_committed_lower_bound` is the prefix justified by the validated
   snapshot and persisted hint. `unclassified_suffix` is the remaining local log interval, if any.
   The verifier does not reconcile audit, infer missing ACKs, or call the suffix committed or lost.
   A completed raw observation has `proof: "raw"`, `copies`, `verified: false`, and exit status 1.
   An `error` instead of `copies` means no observation. Neither result permits retries.
4. For a clean-stop comparison, use `--proof clean` with stopped data directories plus the native
   markets workload arguments (`--account`, `--funding` in minor units, paired `--ledger` and
   `--slots` for every phase). Each copy must have a validated persisted shutdown marker. An
   absent marker, even when hint equals local tip, cannot prove a clean stop. The verifier compares
   the exact committed term, leader node and index, membership and canonical state bytes. It does
   not rewind to a common index. Clean proof alone says nothing about fresh quorum recovery.
5. Before retry after a crash, recover *separate working copies* under the matching candidate
   binary, never the evidence. Proceed only when the gated recovery implementation can establish
   a fresh quorum fence and local apply on all three voters; otherwise remain stopped. Keep writes,
   ticks and retries quiesced while recording the exact common committed full `LogId` from that
   recovery. Capture all three after successful clean shutdown. A leader election, local hint or
   equal indexes from the stopped copies is not a substitute for that independent observation.

   ```sh
   target/debug/examples/stopped_verify --proof recovered --quorum-log-id "$TERM:$NODE:$INDEX" \
     --data "$VOTER1" --data "$VOTER2" --data "$VOTER3" --account 1 --funding 10000000 \
     --ledger "$LEDGER" --slots "$SLOTS"
   ```

   Repeat `--ledger` and `--slots` for additional phases and pass `--retry-acks PATH` for every
   earlier `*-retries.json` from the native fault harness. The tool checks the supplied full ID
   against every recovered tip, joins validated ACKs to their exact order/deal IDs and response
   digests, checks duplicate fills, integer finances and audit deal identities. It cannot contact a
   quorum, authenticate voter provenance, or verify an ACK omitted from the supplied ledgers.
   Tie the three source roots to distinct voters and check the receipt set against the external
   manifest. Independently reconcile any other ACK source. Without that evidence, or on any
   mismatch or nonzero exit, do not retry. Never truncate an audit head to make a check pass.

## 7. Incident process

- Severity: P1 (data loss/ledger imbalance/security), P2 (SLO breach), P3 (degraded).
- P1: freeze risky changes, preserve logs/audit, communicate, then postmortem with action items.
- Every incident gets a deterministic replay reproduction where possible.

## 8. On-call dashboards

Trading health, Raft/HA, market data, accounting/ledger, per-tenant (Phase 4).
