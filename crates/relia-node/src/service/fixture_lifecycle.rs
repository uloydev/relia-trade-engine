use super::*;
use crate::network::recovery::wait_for_recovery_fence;
use relia_store::{SegmentedLogStore, SegmentedMode};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixture_clean_stop_requires_quorum_fence_and_drained_machine() {
    let timeout = Duration::from_secs(10);
    for (mode, quorum) in [
        (SegmentedMode::Strict, false),
        (SegmentedMode::Piggyback, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let shard = demo_shard();
        let (machine, logs) = tokio::task::spawn_blocking(move || {
            let initial = State::new(shard);
            let machine = CoreStateMachine::open(&root, shard.get(), initial.clone(), None)?;
            let logs = SegmentedLogStore::open_fixture(&root, shard.get(), &machine, mode)?;
            Ok::<_, relia_store::StoreError>((
                machine.with_segmented_snapshot_replay(logs.clone(), initial)?,
                logs,
            ))
        })
        .await
        .unwrap()
        .unwrap();
        let (raft_machine, mut drained) = machine.fixture_raft_handle();
        let raft = Raft::new(
            1,
            Arc::new(openraft::Config::default().validate().unwrap()),
            TcpRaftNetworkFactory::default(),
            logs.clone(),
            raft_machine,
        )
        .await
        .unwrap();
        let members = if quorum {
            BTreeSet::from([1])
        } else {
            BTreeSet::from([1, 2, 3]) // Neither peer is running.
        };
        tokio::time::timeout(timeout, raft.initialize(members))
            .await
            .unwrap()
            .unwrap();
        let proof = wait_for_recovery_fence(
            &raft,
            &logs,
            &BTreeMap::new(),
            if quorum {
                timeout
            } else {
                Duration::from_millis(300)
            },
        )
        .await;

        if quorum {
            assert_eq!(machine.applied().unwrap().0, Some(*proof.as_ref().unwrap()));
        } else {
            assert_eq!(
                proof.as_ref().unwrap_err().kind(),
                std::io::ErrorKind::TimedOut
            );
        }
        assert_eq!(*logs.failure().borrow(), None);
        assert!(matches!(drained.has_changed(), Ok(false)));
        tokio::time::timeout(timeout, raft.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            raft.metrics().borrow().running_state,
            Err(openraft::error::Fatal::Stopped)
        ));
        assert!(tokio::time::timeout(timeout, drained.changed())
            .await
            .unwrap()
            .is_err());

        let applied = machine.applied().unwrap().0;
        if proof.is_ok() {
            tokio::time::timeout(timeout, logs.shutdown(applied))
                .await
                .unwrap()
                .unwrap();
        } else {
            tokio::time::timeout(timeout, logs.shutdown_unclean())
                .await
                .unwrap()
                .unwrap();
        }
        let stopped = SegmentedLogStore::inspect_fixture(dir.path(), shard.get(), None).unwrap();
        assert_eq!(stopped.clean, quorum);
        if quorum {
            assert_eq!(stopped.committed, applied);
            assert_eq!(stopped.persisted_hint, applied);
        }
        for sidecar in [
            "compliance",
            "fixture-compliance",
            "export",
            "demo-seed.json",
        ] {
            assert!(!dir.path().join(sidecar).exists());
        }
    }
}
