use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use relia_api::{Backend, DepositRequest, EdgeConfig, LoginRequest, PlaceOrderRequest, Session};
use relia_core::Clock;
use relia_node::export::{FileSqlSink, ProjectionExporter};
use relia_node::{DemoSeed, NodeConfig, NodeService};
use relia_testkit::state_hash;
use relia_types::Timestamp;
use serde_json::json;
use tokio::net::TcpListener;
use tower::ServiceExt;

struct TestClock(AtomicU64);

impl TestClock {
    fn at(micros: u64) -> Self {
        Self(AtomicU64::new(micros))
    }
    fn advance(&self, delta: u64) {
        self.0.fetch_add(delta, Ordering::Relaxed);
    }
}

impl Clock for TestClock {
    fn now_micros(&self) -> Timestamp {
        Timestamp::from_micros(self.0.load(Ordering::Relaxed))
    }
}

fn seed() -> DemoSeed {
    DemoSeed {
        email: "trader@relia.local".into(),
        password: "relia-test".into(),
        tenant_id: 1,
    }
}

async fn open_with_config(config: NodeConfig, clock: Arc<TestClock>) -> Arc<NodeService> {
    let clock_trait: Arc<dyn Clock + Send + Sync> = clock;
    NodeService::open(config, seed(), clock_trait)
        .await
        .unwrap()
}

async fn open(dir: &Path, clock: Arc<TestClock>) -> Arc<NodeService> {
    open_with_config(NodeConfig::new(dir), clock).await
}

async fn login(service: &NodeService) -> Session {
    let response = service
        .login(&LoginRequest {
            email: "trader@relia.local".into(),
            password: "relia-test".into(),
        })
        .await
        .unwrap();
    service.authenticate(&response.token).await.unwrap()
}

fn market_buy() -> PlaceOrderRequest {
    PlaceOrderRequest {
        symbol: "EURUSD".into(),
        side: "buy".into(),
        qty: "0.10".into(),
        order_type: "market".into(),
        limit_price: None,
        stop_price: None,
        time_in_force: None,
        expires_at_micros: None,
        sl: None,
        tp: None,
    }
}

fn metric_value(metrics: &str, name: &str) -> u64 {
    metrics
        .lines()
        .find_map(|line| {
            let mut parts = line.split_whitespace();
            if parts.next()? == name {
                parts.next()?.parse().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
}

async fn free_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    format!("127.0.0.1:{}", listener.local_addr().unwrap().port())
}

async fn wait_until<F, Fut>(timeout: Duration, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if check().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    false
}

#[tokio::test]
async fn snapshot_policy_compacts_wal_and_restart_replays_tail() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let mut config = NodeConfig::new(dir.path());
    config.snapshot_every_entries = 6;
    config.compaction_keep_entries = 1;
    config.snapshot_interval_micros = 0;
    let service = open_with_config(config.clone(), clock.clone()).await;
    let session = login(&service).await;
    let account_id = session.account_ids[0];
    for index in 0..18 {
        service
            .deposit(
                &session,
                account_id,
                DepositRequest {
                    amount: "1.00".into(),
                    currency: Some("USD".into()),
                    reference: Some("snap".into()),
                },
                &format!("snap-dep-{index}"),
            )
            .await
            .unwrap();
    }
    service.maybe_snapshot().await.unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || async {
            metric_value(&service.metrics().await, "raft_purged_index") > 0
        })
        .await
    );
    let metrics = service.metrics().await;
    assert!(
        metric_value(&metrics, "raft_snapshot_index") > 0,
        "{metrics}"
    );
    assert!(metric_value(&metrics, "raft_purged_index") > 0, "{metrics}");
    assert!(Path::new(&dir.path().join("snapshot.bin")).exists());
    let applied_before_tail = service.applied_index();
    let before = state_hash(&service.state_snapshot());
    for index in 0..3 {
        service
            .deposit(
                &session,
                account_id,
                DepositRequest {
                    amount: "1.00".into(),
                    currency: Some("USD".into()),
                    reference: Some("tail".into()),
                },
                &format!("tail-dep-{index}"),
            )
            .await
            .unwrap();
    }
    let expected = state_hash(&service.state_snapshot());
    assert_ne!(before, expected);
    assert!(service.applied_index() > applied_before_tail);
    drop(service);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let reopened = open_with_config(config, clock).await;
    assert_eq!(state_hash(&reopened.state_snapshot()), expected);
    let metrics = reopened.metrics().await;
    assert!(
        metric_value(&metrics, "startup_snapshot_index") > 0,
        "{metrics}"
    );
    assert!(
        metric_value(&metrics, "startup_wal_entries") < metric_value(&metrics, "raft_log_index"),
        "{metrics}"
    );
    let account = reopened.get_account(&session, account_id).await.unwrap();
    assert_eq!(account.balance, "100021.00");
}

#[tokio::test]
async fn maybe_snapshot_triggers_on_time_interval() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let mut config = NodeConfig::new(dir.path());
    config.snapshot_every_entries = 1_000_000;
    config.snapshot_interval_micros = 10_000;
    let service = open_with_config(config, clock.clone()).await;
    assert!(!service.maybe_snapshot().await.unwrap());
    let session = login(&service).await;
    service
        .deposit(
            &session,
            session.account_ids[0],
            DepositRequest {
                amount: "1.00".into(),
                currency: Some("USD".into()),
                reference: Some("time".into()),
            },
            "time-dep",
        )
        .await
        .unwrap();
    clock.advance(20_000);
    assert!(service.maybe_snapshot().await.unwrap());
    let metrics = service.metrics().await;
    assert!(metric_value(&metrics, "snapshots_total") >= 1);
    assert!(metric_value(&metrics, "snapshot_last_index") > 0);
}

#[tokio::test]
async fn edge_rate_limit_bar_cache_and_ip_masking() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let session = login(&service).await;
    service.tick_quotes(true).await.unwrap();
    clock.advance(60_000_000);
    service.tick_quotes(true).await.unwrap();
    let backend: Arc<dyn Backend> = service.clone();
    let config = EdgeConfig {
        rate_limit_per_second: 1,
        rate_limit_burst: 2,
        bar_cache_ttl_micros: 60_000_000,
        mask_client_ips: true,
    };
    let (app, runtime) = relia_api::edge_router(backend, config);
    let login_body = json!({"email":"trader@relia.local","password":"relia-test"}).to_string();
    let mut statuses = Vec::new();
    for _ in 0..3 {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .extension(axum::extract::ConnectInfo(
                        "203.0.113.7:12345".parse::<std::net::SocketAddr>().unwrap(),
                    ))
                    .body(Body::from(login_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        statuses.push(response.status());
    }
    assert_eq!(statuses[0], StatusCode::OK);
    assert_eq!(statuses[1], StatusCode::OK);
    assert_eq!(statuses[2], StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(runtime.last_masked_client().as_deref(), Some("203.0.113.0"));
    assert_eq!(runtime.rate_limited_total.load(Ordering::Relaxed), 1);

    // Different client key for the cached bars reads; burst allows two calls.
    for _ in 0..2 {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/v1/bars?symbols=EURUSD&limit=5")
                    .header(header::AUTHORIZATION, format!("Bearer {}", session.token))
                    .extension(axum::extract::ConnectInfo(
                        "198.51.100.9:12345"
                            .parse::<std::net::SocketAddr>()
                            .unwrap(),
                    ))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let bars: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(bars.len(), 1);
    }
    assert_eq!(runtime.bar_cache_hits.load(Ordering::Relaxed), 1);
    assert_eq!(relia_api::mask_ip("203.0.113.7"), "203.0.113.0");
    assert_eq!(relia_api::mask_ip("2001:db8::1"), "2001:db8:0:0:0:0:0:0");
}

#[tokio::test]
async fn compliance_audit_chain_export_erasure_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let session = login(&service).await;
    let compliance = service.compliance();
    assert_eq!(
        service.get_exposure(&session).await.unwrap_err().code,
        relia_types::ErrorCode::Forbidden
    );
    let count = compliance.verify_chain().unwrap();
    assert!(count >= 1);
    let exported = service.export_personal_data(&session).await.unwrap();
    assert_eq!(exported["subject"]["email"], "trader@relia.local");
    assert_eq!(exported["subject"]["erased"], false);
    assert!(exported["account"]["account_id"].is_number());
    service.erase_personal_data(&session).await.unwrap();
    let after = service.export_personal_data(&session).await.unwrap();
    assert_eq!(after["subject"]["email"], serde_json::Value::Null);
    assert_eq!(after["subject"]["erased"], true);
    assert!(compliance
        .records()
        .unwrap()
        .iter()
        .any(|record| record.kind == "gdpr_erased"));
    let now = Timestamp::from_micros(
        clock
            .now_micros()
            .as_micros()
            .saturating_add(2_600u64 * 86_400_000_000),
    );
    let candidates = compliance.retention_candidates(now).unwrap();
    assert!(!candidates.is_empty());

    // Tamper detection on a separate copy of the journal.
    let tamper_dir = tempfile::tempdir().unwrap();
    {
        let store = relia_node::compliance::ComplianceStore::open(tamper_dir.path(), 365).unwrap();
        store
            .record_action(
                relia_node::compliance::AuditAction::LoginFailed,
                None,
                None,
                Timestamp::from_micros(1_000),
            )
            .unwrap();
        store.sync().unwrap();
    }
    let audit_path = tamper_dir.path().join("audit.log");
    let mut text = std::fs::read_to_string(&audit_path).unwrap();
    text.push_str("{\"seq\":99}\n");
    std::fs::write(&audit_path, text).unwrap();
    let reopened = relia_node::compliance::ComplianceStore::open(tamper_dir.path(), 365);
    assert!(reopened.is_err());
}

#[tokio::test]
async fn sql_projection_export_is_idempotent_checkpointed_and_lagged() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let session = login(&service).await;
    let account_id = session.account_ids[0];
    service
        .deposit(
            &session,
            account_id,
            DepositRequest {
                amount: "500.00".into(),
                currency: Some("USD".into()),
                reference: Some("export".into()),
            },
            "export-deposit",
        )
        .await
        .unwrap();
    service
        .place_order(&session, market_buy(), "export-order")
        .await
        .unwrap();
    for _ in 0..2 {
        service.sync_committed_audit().await.unwrap();
    }
    let records = service.compliance().export_audit().unwrap().records;
    let deals: Vec<_> = records
        .iter()
        .filter_map(|record| record.deal.as_ref())
        .collect();
    assert_eq!(deals.len(), 1);
    assert_eq!(
        deals[0].deal_id,
        *service.state_snapshot().deals.keys().next().unwrap()
    );
    let metrics = service.metrics().await;
    assert!(metric_value(&metrics, "export_lag_seq") > 0);
    let sink_path = dir.path().join("export/projection.sql");
    let mut sink = FileSqlSink::open(&sink_path).unwrap();
    let (ops, lag) = service.export_projections(&mut sink).unwrap();
    assert!(ops > 0);
    assert_eq!(lag, 0);
    let sql = std::fs::read_to_string(sink.path()).unwrap();
    assert!(sql.contains("INSERT INTO orders"));
    assert!(sql.contains("ON CONFLICT (shard_id, order_id) DO UPDATE"));
    assert!(sql.contains("INSERT INTO deals"));
    assert!(sql.contains("INSERT INTO positions"));
    assert!(sql.contains("INSERT INTO ledger_entries"));
    let (ops_again, lag_again) = service.export_projections(&mut sink).unwrap();
    assert_eq!(ops_again, 0);
    assert_eq!(lag_again, 0);
    let metrics = service.metrics().await;
    assert_eq!(metric_value(&metrics, "export_lag_seq"), 0);

    // A fresh exporter resumes from the checkpoint on disk.
    let mut exporter = ProjectionExporter::open(dir.path().join("export")).unwrap();
    let mut second_sink = FileSqlSink::open(dir.path().join("export/second.sql")).unwrap();
    let state = service.state_snapshot();
    assert_eq!(exporter.export(&state, &mut second_sink).unwrap(), 0);
    drop(service);
}

async fn open_node(
    dir: &Path,
    node_id: u64,
    members: BTreeSet<u64>,
    peers: BTreeMap<u64, String>,
    own_addr: String,
    clock: Arc<TestClock>,
) -> Arc<NodeService> {
    let mut config = NodeConfig::new(dir);
    config.node_id = node_id;
    config.raft_listen_addr = Some(own_addr);
    config.raft_peers = peers;
    config.raft_initial_members = members;
    config.snapshot_every_entries = 4;
    config.compaction_keep_entries = 1;
    config.raft_heartbeat_interval_ms = 100;
    config.raft_election_timeout_min_ms = 500;
    config.raft_election_timeout_max_ms = 1000;
    open_with_config(config, clock).await
}

async fn stable_leader(nodes: &[Arc<NodeService>], alive: &[usize]) -> Option<usize> {
    for candidate in alive {
        let id = nodes[*candidate].node_id();
        if alive.iter().all(|idx| nodes[*idx].leader() == Some(id)) {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if alive.iter().all(|idx| nodes[*idx].leader() == Some(id)) {
                return Some(*candidate);
            }
        }
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_voter_cluster_failover_restart_and_membership_snapshot_install() {
    tokio::time::timeout(Duration::from_secs(30), failover_drill())
        .await
        .expect("failover drill exceeded its deadline");
}

async fn failover_drill() {
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let addrs: Vec<String> = vec![free_addr().await, free_addr().await, free_addr().await];
    let peers: BTreeMap<u64, String> = (1..=3u64)
        .map(|id| (id, addrs[(id - 1) as usize].clone()))
        .collect();
    let members: BTreeSet<u64> = [1u64, 2, 3].into_iter().collect();
    let dirs: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (n1, n2, n3) = tokio::join!(
        open_node(
            dirs[0].path(),
            1,
            members.clone(),
            peers.clone(),
            addrs[0].clone(),
            clock.clone()
        ),
        open_node(
            dirs[1].path(),
            2,
            members.clone(),
            peers.clone(),
            addrs[1].clone(),
            clock.clone()
        ),
        open_node(
            dirs[2].path(),
            3,
            members.clone(),
            peers.clone(),
            addrs[2].clone(),
            clock.clone()
        ),
    );
    let mut nodes = vec![n1, n2, n3];
    let all = [0usize, 1, 2];
    assert!(
        wait_until(Duration::from_secs(8), || async {
            stable_leader(&nodes, &all).await.is_some()
        })
        .await
    );
    assert!(
        wait_until(Duration::from_secs(6), || async {
            nodes
                .iter()
                .all(|node| !node.state_snapshot().accounts.is_empty())
        })
        .await
    );
    let leader_idx = stable_leader(&nodes, &all).await.unwrap();
    let leader = nodes[leader_idx].clone();
    let session = login(&leader).await;
    let account_id = session.account_ids[0];
    leader
        .deposit(
            &session,
            account_id,
            DepositRequest {
                amount: "10.00".into(),
                currency: Some("USD".into()),
                reference: Some("ha-1".into()),
            },
            "ha-dep-1",
        )
        .await
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || async {
            let expected = state_hash(&leader.state_snapshot());
            nodes.iter().enumerate().all(|(idx, node)| {
                idx == leader_idx || state_hash(&node.state_snapshot()) == expected
            })
        })
        .await
    );

    let ack = leader
        .place_order(&session, market_buy(), "ha-ack")
        .await
        .unwrap();
    let acknowledged = leader.state_snapshot();
    // This request can lose its reply even if a quorum has its log entry.
    let started = Instant::now();
    let (racing, ()) = tokio::join!(
        biased;
        tokio::time::timeout(Duration::from_secs(1), leader.place_order(&session, market_buy(), "ha-racing")),
        leader.shutdown(),
    );
    drop(leader);
    let leader_idx_old = leader_idx;
    let survivors: Vec<usize> = (0..3).filter(|idx| *idx != leader_idx_old).collect();
    let survivor = nodes[survivors[0]].clone();
    nodes[leader_idx_old] = survivor;
    assert!(
        wait_until(Duration::from_secs(8), || async {
            stable_leader(&nodes, &survivors).await.is_some()
        })
        .await
    );
    let failover = started.elapsed();
    assert!(
        failover < Duration::from_secs(5),
        "failover took {failover:?}"
    );
    let new_leader_idx = stable_leader(&nodes, &survivors)
        .await
        .expect("new leader elected");
    let new_leader = nodes[new_leader_idx].clone();
    let new_session = login(&new_leader).await;
    let recovered = new_leader.state_snapshot();
    assert!(recovered.ledger.starts_with(&acknowledged.ledger));
    for (id, order) in &acknowledged.orders {
        assert_eq!(recovered.orders.get(id), Some(order));
    }
    let retried = new_leader
        .place_order(&new_session, market_buy(), "ha-ack")
        .await
        .unwrap();
    assert_eq!(retried.order, ack.order);
    let reconciled = new_leader
        .place_order(&new_session, market_buy(), "ha-racing")
        .await
        .unwrap();
    if let Ok(Ok(prior)) = racing {
        assert_eq!(prior.order, reconciled.order);
    }
    let once = new_leader.state_snapshot();
    assert_eq!(once.orders.len(), 2);
    assert_eq!(once.deals.len(), 2);
    assert_ne!(retried.order.order_id, reconciled.order.order_id);
    let twice = new_leader
        .place_order(&new_session, market_buy(), "ha-racing")
        .await
        .unwrap();
    assert_eq!(twice, reconciled);
    let after_retry = new_leader.state_snapshot();
    assert_eq!(after_retry.accounts, once.accounts);
    assert_eq!(after_retry.ledger, once.ledger);
    assert_eq!(after_retry.deals, once.deals);
    assert_eq!(after_retry.orders, once.orders);
    let expected_balance = once.accounts[&account_id]
        .balance
        .checked_add(relia_types::Money::parse("10.00", 2).unwrap())
        .unwrap();
    new_leader
        .deposit(
            &new_session,
            account_id,
            DepositRequest {
                amount: "10.00".into(),
                currency: Some("USD".into()),
                reference: Some("ha-2".into()),
            },
            "ha-dep-2",
        )
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "write service did not recover within five seconds"
    );
    assert!(
        wait_until(Duration::from_secs(5), || async {
            survivors.iter().all(|idx| {
                nodes[*idx]
                    .state_snapshot()
                    .accounts
                    .get(&account_id)
                    .map(|account| account.balance == expected_balance)
                    .unwrap_or(false)
            })
        })
        .await
    );

    // Restart the old leader and verify it catches up with zero committed loss.
    let old_dir = dirs[leader_idx_old].path().to_path_buf();
    let clock_trait: Arc<dyn Clock + Send + Sync> = clock.clone();
    let mut restart_config = NodeConfig::new(old_dir);
    restart_config.node_id = (leader_idx_old + 1) as u64;
    restart_config.raft_listen_addr = Some(addrs[leader_idx_old].clone());
    restart_config.raft_peers = peers.clone();
    restart_config.raft_initial_members = members.clone();
    restart_config.snapshot_every_entries = 4;
    restart_config.compaction_keep_entries = 1;
    restart_config.raft_heartbeat_interval_ms = 100;
    restart_config.raft_election_timeout_min_ms = 500;
    restart_config.raft_election_timeout_max_ms = 1000;
    let restarted = NodeService::open(restart_config, seed(), clock_trait)
        .await
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(8), || async {
            restarted.applied_index() == new_leader.applied_index()
                && state_hash(&restarted.state_snapshot())
                    == state_hash(&new_leader.state_snapshot())
        })
        .await
    );

    // Add a new learner after compaction/snapshot and install the snapshot over RPC.
    let addr4 = free_addr().await;
    let dir4 = tempfile::tempdir().unwrap();
    let mut peers4 = peers.clone();
    peers4.insert(4, addr4.clone());
    let node4 = open_node(
        dir4.path(),
        4,
        members.clone(),
        peers4.clone(),
        addr4.clone(),
        clock.clone(),
    )
    .await;
    new_leader.trigger_snapshot().await.unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || async {
            metric_value(&new_leader.metrics().await, "raft_purged_index") > 0
        })
        .await
    );
    new_leader.add_learner(4, &addr4).await.unwrap();
    let mut members4 = members.clone();
    members4.insert(4);
    new_leader.change_membership(members4).await.unwrap();
    assert!(
        wait_until(Duration::from_secs(10), || async {
            node4.applied_index() == new_leader.applied_index()
                && state_hash(&node4.state_snapshot()) == state_hash(&new_leader.state_snapshot())
                && !node4.state_snapshot().accounts.is_empty()
        })
        .await
    );
    let node4_metrics = node4.metrics().await;
    assert!(
        metric_value(&node4_metrics, "snapshot_last_index") > 0,
        "{node4_metrics}"
    );
    node4.shutdown().await;
    restarted.shutdown().await;
    for idx in survivors {
        nodes[idx].shutdown().await;
    }
}
