#![cfg(all(feature = "segmented-fixture", target_os = "linux"))]

use std::sync::Arc;

use relia_api::Backend;
use relia_node::{DemoSeed, NodeConfig, NodeService, SystemClock};

fn seed() -> DemoSeed {
    DemoSeed {
        email: "trader@relia.local".into(),
        password: "fixture-password".into(),
        tenant_id: 1,
    }
}

fn select(value: &str) {
    std::env::set_var("RELIA_FIXTURE_WAL", value);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixture_node_fences_startup_purges_and_writes_clean_stop() {
    for selector in ["segmented-strict", "segmented-piggyback"] {
        select(selector);
        let root = tempfile::tempdir().unwrap();
        let mut config = NodeConfig::new(root.path());
        config.compaction_keep_entries = 0;
        config.snapshot_every_entries = 1;
        let service = NodeService::open(config.clone(), seed(), Arc::new(SystemClock))
            .await
            .unwrap();
        assert!(service.ready().await);
        service.tick_quotes(true).await.unwrap();
        assert!(!service.state_snapshot().quotes.is_empty());
        service.trigger_snapshot().await.unwrap();
        assert!(
            relia_store::SegmentedLogStore::inspect_fixture(root.path(), 0, None).is_err(),
            "inspection must not modify a live root"
        );
        service.shutdown_checked().await.unwrap();
        drop(service);
        let machine = relia_store::CoreStateMachine::open(
            root.path(),
            0,
            relia_core::State::new(relia_types::ShardId::new(0)),
            None,
        )
        .unwrap();
        let cutoff = machine.applied().unwrap().0;
        let proof =
            relia_store::SegmentedLogStore::inspect_fixture(root.path(), 0, cutoff).unwrap();
        assert!(proof.clean);
        assert_eq!(proof.committed, cutoff);

        let restarted = NodeService::open(config, seed(), Arc::new(SystemClock))
            .await
            .unwrap();
        assert!(restarted.ready().await);
        restarted.shutdown_checked().await.unwrap();
        std::env::remove_var("RELIA_FIXTURE_WAL");
    }

    select("segmented-piggyback");
    let root = tempfile::tempdir().unwrap();
    let service = NodeService::open(NodeConfig::new(root.path()), seed(), Arc::new(SystemClock))
        .await
        .unwrap();
    assert!(service.ready().await);
    service.inject_storage_failure_for_test("injected live storage failure");
    assert!(!service.ready().await);
    assert!(service.tick_quotes(true).await.is_err());
    assert_eq!(
        service.failure_signal().unwrap().borrow().clone().unwrap(),
        "injected live storage failure"
    );
    service.shutdown_unclean().await;
    drop(service);
    assert!(
        !relia_store::SegmentedLogStore::inspect_fixture(root.path(), 0, None)
            .unwrap()
            .clean
    );
    std::env::remove_var("RELIA_FIXTURE_WAL");
}
