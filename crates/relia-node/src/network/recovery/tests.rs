use super::*;
use crate::network::{serve_raft_rpc, TcpRaftNetworkFactory};
use openraft::raft::AppendEntriesRequest;
use openraft::storage::RaftLogStorageExt;
use openraft::{CommittedLeaderId, Config, Entry, EntryPayload, Membership, Vote};
use relia_store::{ReliaStateMachine, WalLogStore};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

const LIMIT: Duration = Duration::from_secs(3);

fn log(index: u64) -> Id {
    Id::new(CommittedLeaderId::new(4, 1), index)
}

// Reopen an image with a committed vote, old noop at index 1, and a durable
// normal entry at 2. Vary the commit hint independently of the durable tip.
async fn restart(
    root: &Path,
    id: u64,
    peers: BTreeMap<u64, String>,
    hint: u64,
) -> (Raft<ReliaRaftConfig>, WalLogStore, ReliaStateMachine) {
    let logs = {
        let mut logs = WalLogStore::open(root, 1).unwrap();
        logs.save_vote(&Vote::new_committed(4, 1)).await.unwrap();
        logs.blocking_append([
            Entry {
                log_id: Id::default(),
                payload: EntryPayload::Membership(Membership::new(
                    vec![BTreeSet::from([1, 2, 3])],
                    (),
                )),
            },
            Entry {
                log_id: log(1),
                payload: EntryPayload::Blank,
            },
            Entry {
                log_id: log(2),
                payload: EntryPayload::Normal(vec![42]),
            },
        ])
        .await
        .unwrap();
        logs.save_committed(Some(log(hint))).await.unwrap();
        drop(logs);
        WalLogStore::open(root, 1).unwrap()
    };
    let machine = ReliaStateMachine::open(root, 1).unwrap();
    let config = Config {
        enable_tick: false,
        heartbeat_interval: 300,
        election_timeout_min: 600,
        election_timeout_max: 900,
        ..Default::default()
    };
    let raft = Raft::new(
        id,
        Arc::new(config.validate().unwrap()),
        TcpRaftNetworkFactory::new(peers),
        logs.clone(),
        machine.clone(),
    )
    .await
    .unwrap();
    raft.wait(Some(LIMIT))
        .current_leader(1, "restored vote")
        .await
        .unwrap();
    (raft, logs, machine)
}

#[tokio::test]
async fn resumed_leader_without_quorum_cannot_open_even_at_applied_tip() {
    let dir = tempfile::tempdir().unwrap();
    let (raft, logs, machine) = restart(dir.path(), 1, BTreeMap::new(), 2).await;
    assert_eq!(machine.applied().unwrap().0, Some(log(2)));
    assert!(raft.get_read_log_id().await.is_err());
    assert_eq!(
        wait_for_recovery_fence(&raft, &logs, &BTreeMap::new(), Duration::from_millis(180))
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::TimedOut
    );

    // Building the feature does not enable the proof on a legacy listener.
    let legacy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = legacy.local_addr().unwrap();
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(serve_raft_rpc(legacy, raft.clone(), shutdown));
    assert!(tokio::time::timeout(LIMIT, peer_fence(addr, 1))
        .await
        .unwrap()
        .is_err());
    stop.send(()).unwrap();
    server.await.unwrap();
    raft.shutdown().await.unwrap();
}

#[tokio::test]
async fn quorum_heartbeat_does_not_commit_resumed_leaders_durable_suffix() {
    use crate::network::{read_frame, RpcRequest, RpcResponse};
    use openraft::raft::AppendEntriesResponse;

    // A voter handles leadership checks before replying to log replication. Model
    // that legal ordering without time-based fault injection or changing the cluster.
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peers = BTreeMap::from([(2, peer.local_addr().unwrap().to_string())]);
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(serve_connections(
        peer,
        shutdown,
        |mut stream, len| async move {
            let req: RpcRequest = read_frame_body(&mut stream, len).await?;
            let RpcRequest::AppendEntries(rpc) = req else {
                return Err(invalid("expected AppendEntries"));
            };
            if rpc.prev_log_id.is_none() && rpc.entries.is_empty() {
                let reply = RpcResponse::AppendEntries(Ok(AppendEntriesResponse::Success));
                write_frame(&mut stream, &reply).await
            } else {
                // Hold replication until the test closes this connection.
                read_frame::<()>(&mut stream).await
            }
        },
    ));
    let dir = tempfile::tempdir().unwrap();
    let (raft, logs, machine) = restart(dir.path(), 1, peers.clone(), 1).await;
    assert_eq!(
        raft.get_read_log_id().await.unwrap(),
        (Some(log(1)), Some(log(1)))
    );
    assert_eq!(
        wait_for_recovery_fence(&raft, &logs, &peers, Duration::from_millis(180))
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::TimedOut
    );
    assert!(machine.applied_payloads().unwrap().is_empty());
    stop.send(()).unwrap();
    server.await.unwrap();
    raft.shutdown().await.unwrap();
}

#[tokio::test]
async fn restarted_follower_waits_for_local_apply_of_live_quorum_proof() {
    let dir = tempfile::tempdir().unwrap();
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peers = BTreeMap::from([
        (1, first.local_addr().unwrap().to_string()),
        (2, second.local_addr().unwrap().to_string()),
    ]);
    let (witness, wlogs, _) = restart(&dir.path().join("two"), 2, peers.clone(), 2).await;
    let (stop2, rx2) = oneshot::channel();
    let server2 = tokio::spawn(serve_fixture_raft_rpc(second, witness.clone(), wlogs, rx2));
    let (leader, llogs, _) = restart(&dir.path().join("one"), 1, peers.clone(), 1).await;
    let (stop1, rx1) = oneshot::channel();
    let server1 = tokio::spawn(serve_fixture_raft_rpc(first, leader.clone(), llogs, rx1));

    let (follower, mut logs, machine) =
        restart(&dir.path().join("three"), 3, peers.clone(), 1).await;
    let leader_addr = peers[&1].parse().unwrap();
    assert_eq!(
        tokio::time::timeout(LIMIT, peer_fence(leader_addr, 1))
            .await
            .unwrap()
            .unwrap(),
        Some(log(2))
    );
    assert!(machine.applied_payloads().unwrap().is_empty());
    assert_eq!(
        wait_for_recovery_fence(&follower, &logs, &peers, Duration::from_millis(180))
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::TimedOut
    );
    // Deliver the normal commit notification directly; no elections, partitions or fault injection.
    let committed = AppendEntriesRequest {
        vote: Vote::new_committed(4, 1),
        prev_log_id: Some(log(2)),
        entries: vec![],
        leader_commit: Some(log(2)),
    };
    assert!(follower
        .append_entries(committed)
        .await
        .unwrap()
        .is_success());
    assert_eq!(
        wait_for_recovery_fence(&follower, &logs, &peers, LIMIT)
            .await
            .unwrap(),
        log(2)
    );
    assert_eq!(machine.applied_payloads().unwrap(), vec![vec![42]]);

    for index in [1, 2] {
        // skipped and exact applied index, conflicting node ID in same term
        let conflict = Id::new(CommittedLeaderId::new(4, 3), index);
        assert_eq!(
            applied_through(&follower, &mut logs, conflict)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
    stop1.send(()).unwrap();
    stop2.send(()).unwrap();
    server1.await.unwrap().unwrap();
    server2.await.unwrap().unwrap();
    follower.shutdown().await.unwrap();
    leader.shutdown().await.unwrap();
    witness.shutdown().await.unwrap();
}
