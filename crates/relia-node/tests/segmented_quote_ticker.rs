#![cfg(all(feature = "segmented-fixture", target_os = "linux"))]

use std::sync::Arc;
use std::time::Duration;

use relia_api::Backend;
use relia_core::Clock;
use relia_node::{DemoSeed, NodeConfig, NodeService, SystemClock};

fn seed() -> DemoSeed {
    DemoSeed {
        email: "trader@relia.local".into(),
        password: "fixture-password".into(),
        tenant_id: 1,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quote_ticker_stays_fresh_while_snapshot_worker_is_blocked() {
    std::env::set_var("RELIA_FIXTURE_WAL", "segmented-piggyback");
    let root = tempfile::tempdir().unwrap();
    let mut config = NodeConfig::new(root.path());
    config.snapshot_every_entries = 1;
    config.compaction_keep_entries = 0;
    let service = NodeService::open(config, seed(), Arc::new(SystemClock))
        .await
        .unwrap();
    assert!(service.ready().await);
    let symbol = relia_types::SymbolId::new(1001);
    let before = service.state_snapshot().quotes[&symbol].quote_seq;
    service.set_snapshot_delay_for_test(4_000);
    let quote_ticker = relia_node::service::spawn_quote_ticker(service.clone());
    let snapshot_worker = relia_node::service::spawn_snapshot_worker(service.clone());
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    let quote = service.state_snapshot().quotes[&symbol].clone();
    assert!(
        quote.quote_seq >= before + 3,
        "quote ticker paused during snapshot: before={before}, after={}",
        quote.quote_seq
    );
    let age = SystemClock.now_micros().as_micros() - quote.last_update_micros.as_micros();
    assert!(
        age < 2_000_000,
        "quote became stale during snapshot: {age}us"
    );
    service.set_snapshot_delay_for_test(0);
    quote_ticker.abort();
    snapshot_worker.abort();
    let _ = quote_ticker.await;
    let _ = snapshot_worker.await;
    service.shutdown_checked().await.unwrap();
    drop(service);
    std::env::remove_var("RELIA_FIXTURE_WAL");
}
