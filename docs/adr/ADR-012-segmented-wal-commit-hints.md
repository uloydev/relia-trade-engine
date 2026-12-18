# ADR-012: Segmented WAL and commit hints on disposable fixtures

## Status
Opt-in Linux fixture implementation. Strict legacy storage remains the default; timing and the
three-voter fault drills are still outstanding. [ADR-004](ADR-004-openraft-replication.md)
stands. No migration, automatic upgrade, production rollout or OpenRaft version change.

## Context
The legacy writer syncs `wal.log` on append and syncs a `wal.meta` slot when the committed
pointer changes. In the [local traces](../../bench/HARDWARE.md), WAL sync and pointer sync
averaged 1.915 ms and 1.385 ms respectively for the slowest S0 server cohort. At S2, writer
queue wait averaged 2.224 ms in that cohort. These are means for requests in each run's tail,
not per-request constants or evidence of a filesystem journal commit per flush.

## Decision
Compare legacy strict, segmented strict and segmented with piggybacked commit hints. Generate
each disposable Linux fixture separately from the same seed. Keep OpenRaft 0.9.26, command encoding,
snapshot schema and public ACK semantics. In the last arm aim for one append `fdatasync` per
ordinary group-commit batch. A hint may share the next eligible sync; an idle writer still owes
a flush at the 25 ms deadline measured from the first dirty hint. Only persistence of the
local commit hint can be deferred, never vote or entry durability needed by Raft.

OpenRaft 0.9.26 waits for both `append` and its `LogFlushed` receiver before dispatching the
subsequent replication command for that batch. A dedicated writer takes blocking disk work
off Tokio; it does not overlap that replication with the local flush. An early success callback
would let Raft count unsynced data and is not an alternative.

## Recovery proof
Name each frontier by its full `LogId` (term, leader node ID, index). The **readable tip** ends
the consecutive log visible to Raft. The **durable tip** ends the local prefix covered by the
required syncs. The **known committed prefix** ends where Raft has established commitment.
The separately persisted hint records a previously known commit on that same durable history.
An ACK requires majority durability, Raft commitment and local state-machine apply, regardless
of whether the hint for that entry has reached disk.

Consider a crash between ACK and hint sync. Replaying only the hint can omit an acknowledged
fill. Replaying every durable frame instead could apply an isolated leader's minority-only
order. Keep both cases safe: reconstruct only the validated snapshot and matching committed
interval through the hint, without side effects. Let Raft reconcile the suffix. Require a
fresh quorum-backed fence that covers commitments made before restart (for example, a new
barrier entry committed by the current leader after restart). Wait for each restarting node,
including a follower, to apply through that full `LogId` on the same history. Until then it
cannot serve application traffic or publish effects, even if it knows the leader. Without a
quorum it stays unready. The fence restores the committed fill while leaving a conflicting
minority order out of applied state; it is not a lease for future linearizable reads.

OpenRaft 0.9.26 can resume the prior leader vote and reuse its old no-op entry. A successful
read heartbeat alone then need not cover a pre-crash ACK beyond the persisted hint. The fixture
fence samples the leader's log tip as a **wait target**, not a replay cut. It requires fresh
quorum confirmation and actual Raft apply through that target on the matching history. The
restarting voter must also prove local apply through the returned full ID. If a purge prevents
checking that identity, obtain a newer fence or stay closed.

Purge removes logical entries only after its record and changed hint sync. Reclamation first seals
the active epoch into a fresh base and atomically publishes a digest-checked checkpoint containing
the current vote, hints, purge boundary, installed snapshot stamp and retained entries. Only then
does it unlink epochs below the base. Each live pin retains the exact checkpoint bytes selected
for its replay and open handles to its contiguous epoch range, so unlinking old names does not
change pinned replay and named segments stay bounded. Recovery resolves an interrupted snapshot
install from the published snapshot bytes and full `LogId` before replaying the new base epoch.

## Consequences and acceptance
- Keep segmented strict as the control for format and writer changes. Reject reusing legacy
  directories or using the prior writer for rollback; recreate the disposable fixture instead.
  [Storage contracts](../22-database-contracts.md#313-segmented-wal-candidate) specify the
  old-binary fence, safe snapshot/purge cuts, hint ordering and corruption policy.
- The clean-stop barrier must yield exact committed-tip proof. A raw crash copy yields only
  a lower bound and an unclassified suffix. [Operator and verifier requirements](../07-persistence-replication.md#candidate-stopped-copies-and-recovery-drills-required-not-shipped)
  require every pre-crash ACK to be found after quorum recovery **before retry**. Neither
  trimming audit to the hint nor retrying first is evidence of recovery.
- Preserve the legacy release binary, dependency lock, input hashes and raw S0/S2/D2/D4/D5
  evidence before comparisons. Before timing, require deterministic fault injection around
  writes, syncs, rollover, hint deadlines, snapshot publication, purge and shutdown; cover
  SIGKILL and loss of unsynced writes separately. Require compatibility, storage-trait,
  decoder fuzz and workspace checks. Reject ambiguous corruption, including damage after ACK.
- Compare matched S0 runs against the 1.2 ms median and 5 ms p99 targets; report misses,
  queue wait and syncs per durable append batch. Separate hint-only syncs, allocation and
  rollover. Do not infer a p99 reduction from syscall counts. The three-voter recovery drills
  remain mandatory. A passing prototype stays opt-in; neither cloud acceptance nor Phase E
  follows from this experiment.
