use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use relia_api::{
    Backend, ChallengeRulesRequest, ClosePositionRequest, DepositRequest, LoginRequest,
    PlaceOrderRequest, Session, StartChallengeRequest,
};
use relia_core::{apply_command, Clock, CommandEnvelope, State};
use relia_node::{DemoSeed, NodeConfig, NodeError, NodeService};
use relia_store::{LogCommand, LogPayload, RecordType, Wal, WalEntry};
use relia_testkit::{apply_stream, state_hash, Step};
use relia_types::{AccountId, ErrorCode, Seq, Timestamp};
use serde_json::{json, Value};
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

async fn open(dir: &std::path::Path, clock: Arc<TestClock>) -> Arc<NodeService> {
    let clock_trait: Arc<dyn Clock + Send + Sync> = clock;
    NodeService::open(NodeConfig::new(dir), seed(), clock_trait)
        .await
        .unwrap()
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

fn replay_wal_commands(wal: &Wal) -> State {
    let mut state = State::new(relia_types::ShardId::new(0));
    for spec in relia_node::demo_symbols() {
        state.add_symbol(spec);
    }
    for entry in wal.entries() {
        if entry.record_type != RecordType::Command {
            continue;
        }
        match LogPayload::decode(&entry.payload).unwrap() {
            LogPayload::V1(record) => {
                apply_command(
                    &mut state,
                    &record.command,
                    Timestamp::from_micros(record.ts_micros),
                    entry.term,
                );
            }
            LogPayload::V2(batch) => {
                for item in batch.items {
                    apply_command(
                        &mut state,
                        &item.command,
                        Timestamp::from_micros(item.ts_micros),
                        entry.term,
                    );
                }
            }
        }
    }
    state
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

#[tokio::test]
async fn backend_deposit_order_position_equity_close_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let session = login(&service).await;
    let account_id = session.account_ids[0];
    assert_eq!(account_id, AccountId::new(1));

    let account = service.get_account(&session, account_id).await.unwrap();
    assert_eq!(account.balance, "100000.00");
    assert_eq!(account.equity, "100000.00");
    assert_eq!(account.positions_count, 0);

    let quotes = service.get_quotes(&session, Some("EURUSD")).await.unwrap();
    assert_eq!(quotes.len(), 1);
    assert_eq!(quotes[0].bid, "1.08418");
    assert_eq!(quotes[0].ask, "1.08430");
    assert_eq!(quotes[0].spread, "0.00012");

    let result = service
        .place_order(
            &session,
            PlaceOrderRequest {
                symbol: "EURUSD".into(),
                side: "buy".into(),
                qty: "5.00".into(),
                order_type: "market".into(),
                limit_price: None,
                stop_price: None,
                time_in_force: None,
                expires_at_micros: None,
                sl: None,
                tp: None,
            },
            "order-key-1",
        )
        .await
        .unwrap();
    assert_eq!(result.order.state, "filled");
    assert_eq!(result.order.fill_price.as_deref(), Some("1.08430"));
    assert_eq!(result.order.side, "buy");
    assert_eq!(result.account.positions_count, 1);
    assert_eq!(result.account.balance, "100000.00");

    let positions = service.get_positions(&session, account_id).await.unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].symbol, "EURUSD");
    assert_eq!(positions[0].side, "buy");
    assert_eq!(positions[0].qty, "5.00");
    assert_eq!(positions[0].unrealized_pnl, "-60.00");
    let account = service.get_account(&session, account_id).await.unwrap();
    assert_eq!(account.equity, "99940.00");
    assert_eq!(account.used_margin, "5420.90");

    let replay = service
        .place_order(
            &session,
            PlaceOrderRequest {
                symbol: "EURUSD".into(),
                side: "buy".into(),
                qty: "5.00".into(),
                order_type: "market".into(),
                limit_price: None,
                stop_price: None,
                time_in_force: None,
                expires_at_micros: None,
                sl: None,
                tp: None,
            },
            "order-key-1",
        )
        .await
        .unwrap();
    assert_eq!(replay.order.order_id, result.order.order_id);
    assert_eq!(
        service
            .get_positions(&session, account_id)
            .await
            .unwrap()
            .len(),
        1
    );

    let close = service
        .close_position(
            &session,
            account_id,
            "EURUSD",
            ClosePositionRequest::default(),
            "close-key-1",
        )
        .await
        .unwrap();
    assert_eq!(close.order.state, "filled");
    assert_eq!(close.order.realized_pnl.as_deref(), Some("-60.00"));
    assert_eq!(close.account.positions_count, 0);
    assert_eq!(close.account.balance, "99940.00");
    assert_eq!(
        service
            .get_positions(&session, account_id)
            .await
            .unwrap()
            .len(),
        0
    );
    let orders = service.get_orders(&session, account_id).await.unwrap();
    assert_eq!(orders.len(), 2);
    assert!(orders.iter().all(|o| o.state == "filled"));

    let before = state_hash(&service.state_snapshot());
    drop(service);

    let later = Arc::new(TestClock::at(2_000_000_000));
    let reopened = open(dir.path(), later).await;
    let after = state_hash(&reopened.state_snapshot());
    assert_eq!(before, after);
    let session = login(&reopened).await;
    let account = reopened.get_account(&session, account_id).await.unwrap();
    assert_eq!(account.balance, "99940.00");
}

#[tokio::test]
async fn auth_invalid_expired_and_logout() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let invalid = service
        .login(&LoginRequest {
            email: "trader@relia.local".into(),
            password: "wrong".into(),
        })
        .await;
    assert_eq!(invalid.unwrap_err().code, ErrorCode::AuthInvalid);

    let ok = service
        .login(&LoginRequest {
            email: "trader@relia.local".into(),
            password: "relia-test".into(),
        })
        .await
        .unwrap();
    assert!(!ok.token.is_empty());
    let session = service.authenticate(&ok.token).await.unwrap();
    assert!(session.has_scope("trade"));
    clock.advance(3_600_000_001);
    let expired = service.authenticate(&ok.token).await;
    assert_eq!(expired.unwrap_err().code, ErrorCode::AuthExpired);

    let ok2 = service
        .login(&LoginRequest {
            email: "trader@relia.local".into(),
            password: "relia-test".into(),
        })
        .await
        .unwrap();
    service.logout(&ok2.token).await.unwrap();
    assert_eq!(
        service.authenticate(&ok2.token).await.unwrap_err().code,
        ErrorCode::AuthInvalid
    );
}

#[tokio::test]
async fn http_vertical_slice_and_error_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock).await;
    let backend: Arc<dyn Backend> = service.clone();
    let app = relia_api::router(backend);

    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    let metrics = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = metrics.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("engine_commands_total"));
    assert!(text.contains("ticks_ingested_total"));

    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/symbols")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    let unauth_json: Value =
        serde_json::from_slice(&unauth.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(unauth_json["code"], "AUTH_REQUIRED");
    assert_eq!(unauth_json["retryable"], false);
    assert!(unauth_json["request_id"]
        .as_str()
        .unwrap()
        .starts_with("req-"));

    let login_req = Request::builder()
        .method("POST")
        .uri("/v1/auth/login")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"email": "trader@relia.local", "password": "relia-test"}).to_string(),
        ))
        .unwrap();
    let login_res = app.clone().oneshot(login_req).await.unwrap();
    assert_eq!(login_res.status(), StatusCode::OK);
    let login_json: Value =
        serde_json::from_slice(&login_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let token = login_json["token"].as_str().unwrap().to_string();
    let account_id = login_json["account_id"].as_u64().unwrap();

    let order_req = Request::builder()
        .method("POST")
        .uri("/v1/orders")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header("idempotency-key", "http-order-1")
        .body(Body::from(
            json!({"symbol": "EURUSD", "side": "buy", "qty": "5.00", "order_type": "market"})
                .to_string(),
        ))
        .unwrap();
    let order_res = app.clone().oneshot(order_req).await.unwrap();
    assert_eq!(order_res.status(), StatusCode::OK);
    let order_json: Value =
        serde_json::from_slice(&order_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(order_json["order"]["state"], "filled");
    assert_eq!(order_json["order"]["fill_price"], "1.08433");

    let account_req = Request::builder()
        .uri(format!("/v1/accounts/{account_id}"))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    let account_res = app.clone().oneshot(account_req).await.unwrap();
    assert_eq!(account_res.status(), StatusCode::OK);
    let account_json: Value =
        serde_json::from_slice(&account_res.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(account_json["equity"], "99940.00");
    assert_eq!(account_json["positions_count"], 1);

    let pos_req = Request::builder()
        .uri(format!("/v1/accounts/{account_id}/positions"))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    let pos_res = app.clone().oneshot(pos_req).await.unwrap();
    assert_eq!(pos_res.status(), StatusCode::OK);
    let pos_json: Value =
        serde_json::from_slice(&pos_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(pos_json.as_array().unwrap().len(), 1);

    let bad_order = Request::builder()
        .method("POST")
        .uri("/v1/orders")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header("idempotency-key", "http-order-bad")
        .body(Body::from(
            json!({"symbol": "EURUSD", "side": "buy", "qty": "1000.00", "order_type": "market"})
                .to_string(),
        ))
        .unwrap();
    let bad_res = app.clone().oneshot(bad_order).await.unwrap();
    assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST);
    let bad_json: Value =
        serde_json::from_slice(&bad_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(bad_json["code"], "VOLUME_ABOVE_MAX");
    assert!(bad_json["request_id"].as_str().unwrap().starts_with("req-"));
    assert_eq!(bad_json["retryable"], false);
    assert_eq!(
        bad_json["message"],
        "Quantity is above the maximum for this symbol."
    );

    let close_req = Request::builder()
        .method("POST")
        .uri(format!("/v1/accounts/{account_id}/positions/EURUSD/close"))
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header("idempotency-key", "http-close-1")
        .body(Body::from("{}"))
        .unwrap();
    let close_res = app.clone().oneshot(close_req).await.unwrap();
    assert_eq!(close_res.status(), StatusCode::OK);
    let close_json: Value =
        serde_json::from_slice(&close_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(close_json["order"]["realized_pnl"], "-60.00");
    assert_eq!(close_json["account"]["positions_count"], 0);
    assert_eq!(close_json["account"]["balance"], "99940.00");

    // Challenge HTTP lifecycle: start, list, get, reset.
    let start_req = Request::builder()
        .method("POST")
        .uri(format!("/v1/accounts/{account_id}/challenges"))
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header("idempotency-key", "http-challenge-1")
        .body(Body::from(
            json!({
                "rules": {
                    "profit_target": "1000.00",
                    "max_daily_loss": "500.00",
                    "max_total_drawdown": "1000.00",
                    "min_trading_days": 1
                }
            })
            .to_string(),
        ))
        .unwrap();
    let start_res = app.clone().oneshot(start_req).await.unwrap();
    assert_eq!(start_res.status(), StatusCode::OK);
    let start_json: Value =
        serde_json::from_slice(&start_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(start_json["phase"], "phase1");
    assert_eq!(start_json["status"], "active");
    let challenge_id = start_json["challenge_id"].as_u64().unwrap();

    let list_req = Request::builder()
        .uri(format!("/v1/accounts/{account_id}/challenges"))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    let list_res = app.clone().oneshot(list_req).await.unwrap();
    assert_eq!(list_res.status(), StatusCode::OK);
    let list_json: Value =
        serde_json::from_slice(&list_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(list_json.as_array().unwrap().len(), 1);

    let get_req = Request::builder()
        .uri(format!("/v1/challenges/{challenge_id}"))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    let get_res = app.clone().oneshot(get_req).await.unwrap();
    assert_eq!(get_res.status(), StatusCode::OK);

    let reset_req = Request::builder()
        .method("POST")
        .uri(format!("/v1/challenges/{challenge_id}/reset"))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header("idempotency-key", "http-reset-1")
        .body(Body::empty())
        .unwrap();
    let reset_res = app.clone().oneshot(reset_req).await.unwrap();
    assert_eq!(reset_res.status(), StatusCode::OK);
    let reset_json: Value =
        serde_json::from_slice(&reset_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(reset_json["phase"], "phase1");
}

#[tokio::test]
async fn openraft_single_voter_runtime_state_restart_and_no_remote_calls() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    assert_eq!(service.leader(), Some(1));
    assert_eq!(service.remote_rpc_calls(), 0);

    let session = login(&service).await;
    let account_id = session.account_ids[0];
    service
        .deposit(
            &session,
            account_id,
            relia_api::DepositRequest {
                amount: "250.00".into(),
                currency: Some("USD".into()),
                reference: Some("raft-test".into()),
            },
            "deposit-raft-1",
        )
        .await
        .unwrap();
    service
        .place_order(
            &session,
            PlaceOrderRequest {
                symbol: "EURUSD".into(),
                side: "buy".into(),
                qty: "1.00".into(),
                order_type: "market".into(),
                limit_price: None,
                stop_price: None,
                time_in_force: None,
                expires_at_micros: None,
                sl: None,
                tp: None,
            },
            "order-raft-1",
        )
        .await
        .unwrap();
    service
        .close_position(
            &session,
            account_id,
            "EURUSD",
            ClosePositionRequest::default(),
            "close-raft-1",
        )
        .await
        .unwrap();
    let before = state_hash(&service.state_snapshot());
    let wal = Wal::open(dir.path().join("wal.log"), 0).unwrap();
    let direct = replay_wal_commands(&wal);
    assert_eq!(state_hash(&direct), before);
    assert_eq!(service.leader(), Some(1));
    assert_eq!(service.remote_rpc_calls(), 0);
    drop(service);

    let reopened = open(dir.path(), Arc::new(TestClock::at(2_000_000_000))).await;
    assert_eq!(reopened.leader(), Some(1));
    assert_eq!(reopened.remote_rpc_calls(), 0);
    assert_eq!(state_hash(&reopened.state_snapshot()), before);
    assert_eq!(reopened.state_snapshot().accounts.len(), 1);
    assert_eq!(
        reopened.state_snapshot().accounts[&account_id]
            .balance
            .to_string(),
        "100238.00"
    );
}

#[tokio::test]
async fn quote_tick_through_raft_updates_state_metrics_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    service.tick_quotes(true).await.unwrap();
    let snapshot = service.state_snapshot();
    assert_eq!(
        snapshot.quotes[&relia_types::SymbolId::new(1001)].quote_seq,
        2
    );
    let metrics = service.metrics().await;
    assert!(metrics.contains("ticks_ingested_total 6"));
    assert!(metrics.contains("raft_last_applied"));
    let before = state_hash(&snapshot);
    drop(service);

    let reopened = open(dir.path(), Arc::new(TestClock::at(2_000_000_000))).await;
    assert_eq!(
        reopened.state_snapshot().quotes[&relia_types::SymbolId::new(1001)].quote_seq,
        2
    );
    assert_eq!(state_hash(&reopened.state_snapshot()), before);
}

#[tokio::test]
async fn snapshot_then_tail_restart_preserves_state_hash() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let session = login(&service).await;
    service.tick_quotes(true).await.unwrap();
    service.trigger_snapshot().await.unwrap();
    let snapshot_path = dir.path().join("snapshot.bin");
    for _ in 0..50 {
        if snapshot_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(snapshot_path.exists(), "snapshot was not written");
    service
        .deposit(
            &session,
            session.account_ids[0],
            relia_api::DepositRequest {
                amount: "50.00".into(),
                currency: Some("USD".into()),
                reference: Some("tail".into()),
            },
            "deposit-tail-1",
        )
        .await
        .unwrap();
    let before = state_hash(&service.state_snapshot());
    drop(service);

    let reopened = open(dir.path(), Arc::new(TestClock::at(2_000_000_000))).await;
    assert_eq!(state_hash(&reopened.state_snapshot()), before);
}

fn rules(profit_target: &str, max_daily_loss: &str, max_drawdown: &str) -> ChallengeRulesRequest {
    ChallengeRulesRequest {
        profit_target: profit_target.into(),
        max_daily_loss: max_daily_loss.into(),
        max_total_drawdown: max_drawdown.into(),
        min_trading_days: 1,
        max_consistency_bps: None,
    }
}

#[tokio::test]
async fn challenge_lifecycle_profit_phase_reset_restart_and_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let session = login(&service).await;
    let account_id = session.account_ids[0];

    let start_req = StartChallengeRequest {
        rules: rules("10.00", "500.00", "500.00"),
    };
    let started = service
        .start_challenge(&session, account_id, start_req.clone(), "challenge-start-1")
        .await
        .unwrap();
    assert_eq!(started.phase, "phase1");
    assert_eq!(started.status, "active");
    assert_eq!(started.start_balance, "100000.00");
    let challenge_id = started.challenge_id;

    // Duplicate start returns the original challenge without creating another.
    let duplicate = service
        .start_challenge(&session, account_id, start_req, "challenge-start-1")
        .await
        .unwrap();
    assert_eq!(duplicate, started);
    assert_eq!(
        service
            .list_challenges(&session, account_id)
            .await
            .unwrap()
            .len(),
        1
    );

    // Open a position and advance synthetic quotes until Phase 1 profit target is reached.
    service
        .place_order(
            &session,
            PlaceOrderRequest {
                symbol: "EURUSD".into(),
                side: "buy".into(),
                qty: "5.00".into(),
                order_type: "market".into(),
                limit_price: None,
                stop_price: None,
                time_in_force: None,
                expires_at_micros: None,
                sl: None,
                tp: None,
            },
            "challenge-order-1",
        )
        .await
        .unwrap();
    let mut reached = false;
    for _ in 0..12 {
        service.tick_quotes(true).await.unwrap();
        let view = service.get_challenge(&session, challenge_id).await.unwrap();
        if view.phase == "phase2" {
            reached = true;
            break;
        }
    }
    assert!(reached, "profit target did not advance the challenge phase");
    let advanced = service.get_challenge(&session, challenge_id).await.unwrap();
    assert_eq!(advanced.phase, "phase2");
    assert_eq!(advanced.status, "active");

    // Restart preserves the challenge phase and rules.
    let before = state_hash(&service.state_snapshot());
    drop(service);
    let reopened = open(dir.path(), Arc::new(TestClock::at(2_000_000_000))).await;
    assert_eq!(state_hash(&reopened.state_snapshot()), before);
    let session = login(&reopened).await;
    let persisted = reopened
        .get_challenge(&session, challenge_id)
        .await
        .unwrap();
    assert_eq!(persisted.phase, "phase2");
    assert_eq!(persisted.profit_target, "10.00");

    let reset = reopened
        .reset_challenge(&session, challenge_id, "challenge-reset-1")
        .await
        .unwrap();
    assert_eq!(reset.phase, "phase1");
    assert!(reset.violated_rules.is_empty());
    let reset_again = reopened
        .reset_challenge(&session, challenge_id, "challenge-reset-1")
        .await
        .unwrap();
    assert_eq!(reset_again, reset);
}

#[tokio::test]
async fn challenge_violation_authorization_and_idempotency_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let session = login(&service).await;
    let account_id = session.account_ids[0];

    let started = service
        .start_challenge(
            &session,
            account_id,
            StartChallengeRequest {
                rules: rules("100.00", "1.00", "100.00"),
            },
            "challenge-loss-1",
        )
        .await
        .unwrap();

    // Same key with different payload is an idempotency conflict.
    let conflict = service
        .start_challenge(
            &session,
            account_id,
            StartChallengeRequest {
                rules: rules("200.00", "1.00", "100.00"),
            },
            "challenge-loss-1",
        )
        .await
        .unwrap_err();
    assert_eq!(conflict.code, ErrorCode::IdempotencyConflict);

    // A losing quote move violates the daily loss limit.
    service
        .place_order(
            &session,
            PlaceOrderRequest {
                symbol: "EURUSD".into(),
                side: "buy".into(),
                qty: "5.00".into(),
                order_type: "market".into(),
                limit_price: None,
                stop_price: None,
                time_in_force: None,
                expires_at_micros: None,
                sl: None,
                tp: None,
            },
            "challenge-loss-order",
        )
        .await
        .unwrap();
    service.tick_quotes(true).await.unwrap();
    let failed = service
        .get_challenge(&session, started.challenge_id)
        .await
        .unwrap();
    assert_eq!(failed.status, "failed");
    assert!(failed
        .violated_rules
        .contains(&"max_daily_loss".to_string()));
    assert!(failed.reason.is_some());
    let account = service.get_account(&session, account_id).await.unwrap();
    assert_eq!(account.status, "suspended");

    let reset = service
        .reset_challenge(&session, started.challenge_id, "challenge-loss-reset")
        .await
        .unwrap();
    assert_eq!(reset.phase, "phase1");
    assert_eq!(reset.status, "active");
    assert!(reset.violated_rules.is_empty());
    assert!(reset.reason.is_none());

    // Wrong account and wrong tenant are rejected.
    let wrong_account = Session {
        token: "x".into(),
        email: session.email.clone(),
        tenant_id: session.tenant_id,
        account_ids: vec![AccountId::new(999)],
        scopes: session.scopes.clone(),
    };
    assert_eq!(
        service
            .get_challenge(&wrong_account, started.challenge_id)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Forbidden
    );
    assert_eq!(
        service
            .list_challenges(&wrong_account, account_id)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Forbidden
    );
    let wrong_tenant = Session {
        tenant_id: relia_types::TenantId::new(2),
        ..wrong_account
    };
    let tenant_session = Session {
        account_ids: session.account_ids.clone(),
        ..wrong_tenant
    };
    assert_eq!(
        service
            .get_challenge(&tenant_session, started.challenge_id)
            .await
            .unwrap_err()
            .code,
        ErrorCode::TenantMismatch
    );
}

#[tokio::test]
async fn legacy_wal_fails_with_clear_migration_error_and_payload_replays_same_hash() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = State::new(relia_types::ShardId::new(0));
    for spec in relia_node::demo_symbols() {
        state.add_symbol(spec);
    }
    let shard = relia_types::ShardId::new(0);
    let open = CommandEnvelope {
        v: relia_core::COMMAND_VERSION,
        command_id: "legacy-1".into(),
        idempotency_key: "seed:open".into(),
        tenant_id: relia_types::TenantId::new(1),
        shard_id: shard,
        account_id: None,
        issued_at_micros: 1_000,
        payload: relia_core::Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: relia_types::GroupId::new(1),
        },
    };
    let open_out = apply_command(&mut state, &open, Timestamp::from_micros(1_000), 1);
    let account_id = open_out.response.account_id.unwrap();
    let deposit = CommandEnvelope {
        v: relia_core::COMMAND_VERSION,
        command_id: "legacy-2".into(),
        idempotency_key: "seed:deposit".into(),
        tenant_id: relia_types::TenantId::new(1),
        shard_id: shard,
        account_id: Some(account_id),
        issued_at_micros: 2_000,
        payload: relia_core::Command::Deposit {
            amount: relia_types::Money::parse("1000.00", 2).unwrap(),
            currency: "USD".into(),
            reference: "legacy".into(),
        },
    };
    let direct_out = apply_command(&mut state, &deposit, Timestamp::from_micros(2_000), 1);
    assert!(direct_out.response.is_ok());

    let legacy_entries = [
        LogCommand::new(1_000, 1, open.clone()).encode().unwrap(),
        LogCommand::new(2_000, 1, deposit.clone()).encode().unwrap(),
    ];
    let mut wal = Wal::open(dir.path().join("wal.log"), 0).unwrap();
    for (index, payload) in legacy_entries.iter().enumerate() {
        wal.append(WalEntry::new(
            Seq::new(index as u64 + 1),
            1,
            RecordType::Command,
            payload.clone(),
        ))
        .unwrap();
    }
    drop(wal);

    // Legacy frame payloads decode to the same core commands and replay to the same hash.
    let steps: Vec<Step> = legacy_entries
        .iter()
        .map(|bytes| {
            let record = LogCommand::decode(bytes).unwrap();
            Step {
                command: record.command,
                ts_micros: record.ts_micros,
                term: 1,
            }
        })
        .collect();
    let mut initial = State::new(shard);
    for spec in relia_node::demo_symbols() {
        initial.add_symbol(spec);
    }
    let (replayed, _) = apply_stream(&initial, &steps);
    assert_eq!(state_hash(&replayed), state_hash(&state));

    let clock: Arc<dyn Clock + Send + Sync> = Arc::new(TestClock::at(1_000_000_000));
    let result = NodeService::open(NodeConfig::new(dir.path()), seed(), clock).await;
    match result {
        Err(NodeError::LegacyWal(message)) => {
            assert!(message.contains("delete"));
            assert!(
                message.contains(".relia")
                    || message.contains(dir.path().to_string_lossy().as_ref())
            );
        }
        other => panic!("expected clear legacy WAL error, got {other:?}"),
    }
}

#[tokio::test]
async fn concurrent_deposits_batch_and_replay_identically() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock).await;
    let session = login(&service).await;
    let account_id = session.account_ids[0];
    let count = 1_100u64;
    let mut tasks = Vec::with_capacity(count as usize);
    for index in 0..count {
        let service = service.clone();
        let session = session.clone();
        tasks.push(tokio::spawn(async move {
            service
                .deposit(
                    &session,
                    account_id,
                    DepositRequest {
                        amount: "1.00".into(),
                        currency: Some("USD".into()),
                        reference: Some("batch".into()),
                    },
                    &format!("batch-deposit-{index}"),
                )
                .await
        }));
    }
    for task in tasks {
        let account = task.await.unwrap().unwrap();
        assert_eq!(account.currency, "USD");
    }
    let snapshot = service.state_snapshot();
    assert_eq!(
        snapshot.accounts[&account_id].balance.to_string(),
        "101100.00"
    );
    let before = state_hash(&snapshot);
    let metrics = service.metrics().await;
    assert!(metric_value(&metrics, "raft_batch_commands_total") >= count);
    assert!(metric_value(&metrics, "raft_batch_flushes_total") > 0);
    assert_eq!(metric_value(&metrics, "command_queue_depth"), 0);
    drop(service);
    let wal = Wal::open(dir.path().join("wal.log"), 0).unwrap();
    let replayed = replay_wal_commands(&wal);
    assert_eq!(state_hash(&replayed), before);
}

#[tokio::test]
async fn concurrent_duplicate_idempotency_keys_are_safe() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock).await;
    let session = login(&service).await;
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let service = service.clone();
        let session = session.clone();
        tasks.push(tokio::spawn(async move {
            service
                .place_order(
                    &session,
                    PlaceOrderRequest {
                        symbol: "EURUSD".into(),
                        side: "buy".into(),
                        qty: "1.00".into(),
                        order_type: "market".into(),
                        limit_price: None,
                        stop_price: None,
                        time_in_force: None,
                        expires_at_micros: None,
                        sl: None,
                        tp: None,
                    },
                    "concurrent-duplicate-key",
                )
                .await
        }));
    }
    let mut order_ids = Vec::new();
    for task in tasks {
        let result = task.await.unwrap().unwrap();
        order_ids.push(result.order.order_id);
    }
    assert!(order_ids.iter().all(|id| *id == order_ids[0]));
    let snapshot = service.state_snapshot();
    assert_eq!(snapshot.orders.len(), 1);
    let before = state_hash(&snapshot);
    drop(service);
    let wal = Wal::open(dir.path().join("wal.log"), 0).unwrap();
    let replayed = replay_wal_commands(&wal);
    assert_eq!(state_hash(&replayed), before);
}

#[tokio::test]
async fn batched_quote_tick_writes_single_v2_wal_frame_and_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock).await;
    let before = service.metrics().await;
    let calls_before = metric_value(&before, "save_committed_calls_total");
    let writes_before = metric_value(&before, "meta_writes_total");
    service.tick_quotes(true).await.unwrap();
    let metrics = service.metrics().await;
    assert_eq!(
        metric_value(&metrics, "save_committed_calls_total") - calls_before,
        1
    );
    assert_eq!(
        metric_value(&metrics, "meta_writes_total") - writes_before,
        1
    );
    assert_eq!(metric_value(&metrics, "raft_batch_flushes_total"), 1);
    assert_eq!(metric_value(&metrics, "raft_batch_commands_total"), 6);
    assert_eq!(metric_value(&metrics, "command_queue_depth"), 0);
    assert_eq!(metric_value(&metrics, "ticks_ingested_total"), 6);
    assert_eq!(
        service.state_snapshot().quotes[&relia_types::SymbolId::new(1001)].quote_seq,
        2
    );
    let before = state_hash(&service.state_snapshot());
    drop(service);
    let wal = Wal::open(dir.path().join("wal.log"), 0).unwrap();
    let v2_frames: Vec<_> = wal
        .entries()
        .iter()
        .filter(|entry| entry.record_type == RecordType::Command)
        .filter_map(|entry| match LogPayload::decode(&entry.payload).ok()? {
            LogPayload::V2(batch) => Some(batch),
            LogPayload::V1(_) => None,
        })
        .collect();
    assert_eq!(v2_frames.len(), 1);
    assert_eq!(v2_frames[0].items.len(), 6);
    assert!(v2_frames[0].items.iter().all(|item| matches!(
        item.command.payload,
        relia_core::Command::RecordQuote { .. }
    )));
    let replayed = replay_wal_commands(&wal);
    assert_eq!(state_hash(&replayed), before);
}

#[tokio::test]
async fn foreign_currency_deposit_conversion_and_bars_api() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(960_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let session = login(&service).await;
    let account_id = session.account_ids[0];
    let account = service
        .deposit(
            &session,
            account_id,
            DepositRequest {
                amount: "100.00".into(),
                currency: Some("EUR".into()),
                reference: Some("fx".into()),
            },
            "fx-deposit-eur",
        )
        .await
        .unwrap();
    assert_eq!(account.balance, "100108.43");
    let state = service.state_snapshot();
    assert_eq!(state.fx_conversions.len(), 1);
    let leg = state.fx_conversions.values().next().unwrap();
    assert_eq!(leg.from_currency, "EUR");
    assert_eq!(leg.to_currency, "USD");
    assert_eq!(leg.to_amount.to_string(), "108.43");
    let missing = service
        .deposit(
            &session,
            account_id,
            DepositRequest {
                amount: "10.00".into(),
                currency: Some("CHF".into()),
                reference: Some("missing".into()),
            },
            "fx-deposit-chf",
        )
        .await
        .unwrap_err();
    assert_eq!(missing.code, ErrorCode::NoRate);

    service.tick_quotes(true).await.unwrap();
    clock.advance(60_000_000);
    service.tick_quotes(true).await.unwrap();
    let bars = service
        .get_bars(&session, Some("EURUSD"), Some(10))
        .await
        .unwrap();
    assert_eq!(bars.len(), 1);
    assert_eq!(bars[0].symbol, "EURUSD");
    assert_eq!(bars[0].start_micros, 960_000_000);
    assert!(bars[0].volume >= 2);
    let metrics = service.metrics().await;
    assert!(metric_value(&metrics, "bars_closed_total") >= 1);
    assert_eq!(metric_value(&metrics, "symbols_quarantined"), 0);
}
