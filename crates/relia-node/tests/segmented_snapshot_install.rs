//! Drive the follower RPC directly: OpenRaft orders truncate/install/purge, not the test.
#![cfg(all(target_os = "linux", feature = "segmented-fixture"))]

use std::{path::Path, sync::Arc, time::Duration};

use openraft::raft::{AppendEntriesRequest, AppendEntriesResponse};
use openraft::storage::{RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    CommittedLeaderId, Config, Entry, EntryPayload, LogId, Membership, Raft, ServerState, Vote,
};
use relia_core::{Command, CommandEnvelope, State, COMMAND_VERSION};
use relia_node::network::TcpRaftNetworkFactory;
use relia_store::{
    CoreStateMachine, LogCommand, ReliaRaftConfig, SegmentedLogStore, SegmentedMode,
};
use relia_types::{GroupId, ShardId, TenantId};
use tokio::{sync::watch, time::timeout};

const WAIT: Duration = Duration::from_secs(10);
type Record = Entry<ReliaRaftConfig>;

fn id(term: u64, node: u64, index: u64) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(term, node), index)
}

fn account(index: u64) -> Record {
    let cmd = CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: format!("account-{index}"),
        idempotency_key: format!("open-{index}"),
        tenant_id: TenantId::new(1),
        shard_id: ShardId::new(0),
        account_id: None,
        issued_at_micros: index,
        payload: Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(1),
        },
    };
    Record {
        log_id: id(3, 1, index),
        payload: EntryPayload::Normal(LogCommand::new(index, 3, cmd).encode().unwrap()),
    }
}

async fn follower(
    root: &Path,
    mode: SegmentedMode,
) -> (
    Raft<ReliaRaftConfig>,
    CoreStateMachine,
    SegmentedLogStore,
    watch::Receiver<()>,
) {
    let initial = State::new(ShardId::new(0));
    let sm = CoreStateMachine::open(root, 0, initial.clone(), None).unwrap();
    let log = SegmentedLogStore::open_fixture(root, 0, &sm, mode).unwrap();
    let sm = sm
        .with_segmented_snapshot_replay(log.clone(), initial)
        .unwrap();
    let (handle, drained) = sm.fixture_raft_handle();
    let config = Config {
        enable_tick: false,
        enable_elect: false,
        ..Config::default()
    }
    .validate()
    .unwrap();
    let raft = Raft::new(
        2,
        Arc::new(config),
        TcpRaftNetworkFactory::default(),
        log.clone(),
        handle,
    )
    .await
    .unwrap();
    (raft, sm, log, drained)
}

async fn stop(
    raft: Raft<ReliaRaftConfig>,
    mut drained: watch::Receiver<()>,
    log: SegmentedLogStore,
) {
    timeout(WAIT, raft.shutdown()).await.unwrap().unwrap();
    assert!(matches!(
        raft.metrics().borrow().running_state,
        Err(openraft::error::Fatal::Stopped)
    ));
    assert!(timeout(WAIT, drained.changed()).await.unwrap().is_err());
    timeout(WAIT, log.shutdown_unclean())
        .await
        .unwrap()
        .unwrap();
}

async fn append(
    raft: &Raft<ReliaRaftConfig>,
    vote: Vote<u64>,
    prev: Option<LogId<u64>>,
    entries: Vec<Record>,
    commit: LogId<u64>,
) {
    let response = timeout(
        WAIT,
        raft.append_entries(AppendEntriesRequest {
            vote,
            prev_log_id: prev,
            entries,
            leader_commit: Some(commit),
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response, AppendEntriesResponse::Success);
}

#[derive(Clone, Copy, Debug)]
enum Tail {
    Short,
    Conflicting,
    Matching,
}

async fn installs(mode: SegmentedMode, tail: Tail) {
    let source = tempfile::tempdir().unwrap();
    let mut donor =
        CoreStateMachine::open(source.path(), 0, State::new(ShardId::new(0)), None).unwrap();
    let base = Record {
        log_id: LogId::default(),
        payload: EntryPayload::Membership(Membership::new(vec![[1, 2, 3].into()], None)),
    };
    let common = Record {
        log_id: id(1, 1, 1),
        payload: EntryPayload::Blank,
    };
    let membership = Record {
        log_id: id(3, 1, 2),
        payload: EntryPayload::Membership(Membership::new(vec![[1, 2].into()], None)),
    };
    let last = account(3);
    let next = account(4);
    donor
        .apply([
            base.clone(),
            common.clone(),
            membership.clone(),
            last.clone(),
        ])
        .await
        .unwrap();
    let snapshot = donor.build_snapshot().await.unwrap();
    let meta = snapshot.meta.clone();
    assert_eq!(meta.last_log_id, Some(last.log_id));
    assert_eq!(meta.last_membership.log_id(), &Some(membership.log_id));
    assert_eq!(donor.snapshot_view().accounts.len(), 1);
    let cut = last.log_id;

    let dir = tempfile::tempdir().unwrap();
    let (raft, sm, mut log, drained) = follower(dir.path(), mode).await;
    let mut local = vec![base.clone(), common];
    match tail {
        Tail::Short => (),
        Tail::Conflicting => local.extend((2..=4).map(|i| Record {
            log_id: id(2, 3, i),
            payload: EntryPayload::Blank,
        })),
        Tail::Matching => local.extend([membership, last, next.clone()]),
    }
    let old_vote = match tail {
        Tail::Matching => Vote::new_committed(3, 1),
        _ => Vote::new_committed(2, 3),
    };
    let old_tip = local.last().unwrap().log_id;
    append(&raft, old_vote, None, local, base.log_id).await;
    raft.wait(Some(WAIT))
        .applied_index(Some(0), "prior commit")
        .await
        .unwrap();
    assert_eq!(
        log.get_log_state().await.unwrap().last_log_id,
        Some(old_tip)
    );
    assert!(sm.snapshot_view().accounts.is_empty());

    let vote = Vote::new_committed(5, 1);
    let response = timeout(WAIT, raft.install_full_snapshot(vote, snapshot))
        .await
        .expect("install stalled")
        .unwrap_or_else(|e| panic!("{mode:?} {tail:?}: install: {e}"));
    assert_eq!(response.vote, vote);
    let metrics = raft
        .wait(Some(WAIT))
        .purged(Some(cut), "Raft scheduled purge through installed cut")
        .await
        .unwrap();
    assert_eq!(metrics.state, ServerState::Follower);
    assert_eq!(
        sm.applied().unwrap(),
        (Some(cut), meta.last_membership.clone())
    );
    assert_eq!(sm.snapshot_view(), donor.snapshot_view());
    let retained = if matches!(tail, Tail::Matching) {
        vec![next.clone()]
    } else {
        vec![]
    };
    assert_eq!(log.try_get_log_entries(..).await.unwrap(), retained);
    stop(raft, drained, log).await;
    drop(sm);

    let (raft, mut sm, mut log, drained) = follower(dir.path(), mode).await;
    assert_eq!(log.read_vote().await.unwrap(), Some(vote));
    assert_eq!(log.read_committed().await.unwrap(), Some(cut));
    assert_eq!(
        log.get_log_state().await.unwrap().last_purged_log_id,
        Some(cut)
    );
    assert_eq!(log.try_get_log_entries(..).await.unwrap(), retained);
    assert_eq!(
        sm.applied().unwrap(),
        (Some(cut), meta.last_membership.clone())
    );
    assert_eq!(sm.get_current_snapshot().await.unwrap().unwrap().meta, meta);
    assert_eq!(sm.snapshot_view(), donor.snapshot_view());

    // For a matching suffix, commit with a heartbeat only: never resend the entry.
    let (prev, send) = if retained.is_empty() {
        (cut, vec![next.clone()])
    } else {
        (next.log_id, vec![])
    };
    append(&raft, vote, Some(prev), send, next.log_id).await;
    raft.wait(Some(WAIT))
        .applied_index(Some(4), "next command")
        .await
        .unwrap();
    assert_eq!(
        sm.applied().unwrap(),
        (Some(next.log_id), meta.last_membership)
    );
    donor.apply([next]).await.unwrap();
    assert_eq!(sm.snapshot_view().accounts.len(), 2);
    assert_eq!(sm.snapshot_view(), donor.snapshot_view());
    stop(raft, drained, log).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_advances_short_log_then_accepts_next_entry_after_reopen() {
    for mode in [SegmentedMode::Strict, SegmentedMode::Piggyback] {
        installs(mode, Tail::Short).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_discards_conflicting_suffix_but_preserves_matching_suffix() {
    for mode in [SegmentedMode::Strict, SegmentedMode::Piggyback] {
        for tail in [Tail::Conflicting, Tail::Matching] {
            installs(mode, tail).await;
        }
    }
}
