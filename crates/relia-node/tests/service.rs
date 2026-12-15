use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use relia_api::{Backend, ClosePositionRequest, LoginRequest, PlaceOrderRequest};
use relia_core::Clock;
use relia_node::{DemoSeed, NodeConfig, NodeService};
use relia_testkit::state_hash;
use relia_types::{AccountId, Timestamp};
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

fn open(dir: &std::path::Path, clock: Arc<TestClock>) -> Arc<NodeService> {
    let clock_trait: Arc<dyn Clock + Send + Sync> = clock;
    NodeService::open(NodeConfig::new(dir), seed(), clock_trait).unwrap()
}

fn login(service: &NodeService) -> relia_api::Session {
    let response = service
        .login(&LoginRequest {
            email: "trader@relia.local".into(),
            password: "relia-test".into(),
        })
        .unwrap();
    service.authenticate(&response.token).unwrap()
}

#[test]
fn backend_deposit_order_position_equity_close_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone());
    let session = login(&service);
    let account_id = session.account_ids[0];
    assert_eq!(account_id, AccountId::new(1));

    let account = service.get_account(&session, account_id).unwrap();
    assert_eq!(account.balance, "100000.00");
    assert_eq!(account.equity, "100000.00");
    assert_eq!(account.positions_count, 0);

    let quotes = service.get_quotes(&session, Some("EURUSD")).unwrap();
    assert_eq!(quotes.len(), 1);
    // First refresh advances the synthetic feed from the seq 1 seed to seq 2.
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
            },
            "order-key-1",
        )
        .unwrap();
    assert_eq!(result.order.state, "filled");
    assert_eq!(result.order.fill_price.as_deref(), Some("1.08430"));
    assert_eq!(result.order.side, "buy");
    assert_eq!(result.account.positions_count, 1);
    assert_eq!(result.account.balance, "100000.00");

    let positions = service.get_positions(&session, account_id).unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].symbol, "EURUSD");
    assert_eq!(positions[0].side, "buy");
    assert_eq!(positions[0].qty, "5.00");
    assert_eq!(positions[0].unrealized_pnl, "-60.00");
    let account = service.get_account(&session, account_id).unwrap();
    assert_eq!(account.equity, "99940.00");
    assert_eq!(account.used_margin, "5420.90");

    // Duplicate idempotency key returns the original filled order without a second fill.
    let replay = service
        .place_order(
            &session,
            PlaceOrderRequest {
                symbol: "EURUSD".into(),
                side: "buy".into(),
                qty: "5.00".into(),
                order_type: "market".into(),
            },
            "order-key-1",
        )
        .unwrap();
    assert_eq!(replay.order.order_id, result.order.order_id);
    assert_eq!(
        service.get_positions(&session, account_id).unwrap().len(),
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
        .unwrap();
    assert_eq!(close.order.state, "filled");
    assert_eq!(close.order.realized_pnl.as_deref(), Some("-60.00"));
    assert_eq!(close.account.positions_count, 0);
    assert_eq!(close.account.balance, "99940.00");
    assert_eq!(
        service.get_positions(&session, account_id).unwrap().len(),
        0
    );
    let orders = service.get_orders(&session, account_id).unwrap();
    assert_eq!(orders.len(), 2);
    assert!(orders.iter().all(|o| o.state == "filled"));

    let before = state_hash(&service.state_snapshot().unwrap());
    drop(service);

    // Restart from the same WAL: state hash is identical.
    let later = Arc::new(TestClock::at(2_000_000_000));
    let reopened = open(dir.path(), later);
    let after = state_hash(&reopened.state_snapshot().unwrap());
    assert_eq!(before, after);
    let session = login(&reopened);
    let account = reopened.get_account(&session, account_id).unwrap();
    assert_eq!(account.balance, "99940.00");
}

#[test]
fn auth_invalid_expired_and_logout() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone());
    let invalid = service.login(&LoginRequest {
        email: "trader@relia.local".into(),
        password: "wrong".into(),
    });
    assert_eq!(
        invalid.unwrap_err().code,
        relia_types::ErrorCode::AuthInvalid
    );

    let ok = service
        .login(&LoginRequest {
            email: "trader@relia.local".into(),
            password: "relia-test".into(),
        })
        .unwrap();
    assert!(!ok.token.is_empty());
    let session = service.authenticate(&ok.token).unwrap();
    assert!(session.has_scope("trade"));
    clock.advance(3_600_000_001);
    let expired = service.authenticate(&ok.token);
    assert_eq!(
        expired.unwrap_err().code,
        relia_types::ErrorCode::AuthExpired
    );

    let ok2 = service
        .login(&LoginRequest {
            email: "trader@relia.local".into(),
            password: "relia-test".into(),
        })
        .unwrap();
    service.logout(&ok2.token).unwrap();
    assert_eq!(
        service.authenticate(&ok2.token).unwrap_err().code,
        relia_types::ErrorCode::AuthInvalid
    );
}

#[tokio::test]
async fn http_vertical_slice_and_error_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock);
    let backend: Arc<dyn Backend> = service.clone();
    let app = relia_api::router(backend);

    // Health, readiness, metrics.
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

    // Protected routes require a bearer token and return the error envelope.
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

    // Login via HTTP.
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

    // Place a market order.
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

    // Account and positions.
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

    // Reject a too-large quantity with the stable envelope.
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

    // Close via HTTP.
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
}
