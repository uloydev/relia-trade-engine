use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use relia_api::{Backend, LoginRequest, ModifyOrderRequest, Session};
use relia_core::{Clock, OrderState, TimeInForce};
use relia_node::{DemoSeed, NodeConfig, NodeService};
use relia_testkit::state_hash;
use relia_types::{AccountId, ErrorCode, OrderId, TenantId, Timestamp};
use serde_json::{json, Value};
use tower::ServiceExt;

struct TestClock(AtomicU64);

impl TestClock {
    fn at(micros: u64) -> Self {
        Self(AtomicU64::new(micros))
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

async fn login_http(app: &axum::Router) -> (String, u64) {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/auth/login")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"email": "trader@relia.local", "password": "relia-test"}).to_string(),
        ))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    (
        body["token"].as_str().unwrap().to_string(),
        body["account_id"].as_u64().unwrap(),
    )
}

async fn json_request(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    idem: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(idem) = idem {
        builder = builder.header("idempotency-key", idem);
    }
    let body = match body {
        Some(value) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let res = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let value: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

#[tokio::test]
async fn http_pending_order_modify_cancel_idempotency_metrics_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let app = relia_api::router(service.clone());
    let (token, account_id) = login_http(&app).await;

    // Refresh quotes so the ticker has run.
    let (status, quotes) = json_request(
        &app,
        "GET",
        "/v1/quotes?symbols=EURUSD",
        Some(&token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(quotes.as_array().unwrap().len(), 1);

    let place_body = json!({
        "symbol": "EURUSD",
        "side": "buy",
        "qty": "1.00",
        "order_type": "limit",
        "limit_price": "1.08000",
        "time_in_force": "gtc"
    });
    let (status, placed) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("pending-http-1"),
        Some(place_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{placed}");
    let order_id = placed["order"]["order_id"].as_u64().unwrap();
    assert_eq!(placed["order"]["state"], "pending");
    assert_eq!(placed["order"]["order_type"], "limit");
    assert_eq!(placed["order"]["limit_price"], "1.08000");
    assert_eq!(placed["order"]["stop_price"], Value::Null);
    assert_eq!(placed["order"]["time_in_force"], "gtc");
    assert_eq!(placed["order"]["expires_at_micros"], Value::Null);
    assert_eq!(placed["order"]["triggered"], false);
    assert_eq!(placed["order"]["fill_price"], Value::Null);
    assert_eq!(placed["order"]["deal_id"], Value::Null);
    assert_eq!(placed["order"]["slippage"], Value::Null);
    assert_eq!(placed["account"]["positions_count"], 0);
    assert_eq!(placed["account"]["balance"], "100000.00");

    // Idempotent replay returns the same order.
    let (status, replay) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("pending-http-1"),
        Some(place_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replay["order"]["order_id"], order_id);
    // Same key different payload conflicts.
    let mut changed = place_body;
    changed["qty"] = json!("2.00");
    let (status, conflict) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("pending-http-1"),
        Some(changed),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(conflict["code"], "IDEMPOTENCY_CONFLICT");

    // PATCH modify requires idempotency key and non-empty fields.
    let uri = format!("/v1/orders/{order_id}");
    let (status, err) = json_request(
        &app,
        "PATCH",
        &uri,
        Some(&token),
        None,
        Some(json!({"qty": "2.00"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");
    let (status, err) = json_request(
        &app,
        "PATCH",
        &uri,
        Some(&token),
        Some("modify-empty-1"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");
    let (status, modified) = json_request(
        &app,
        "PATCH",
        &uri,
        Some(&token),
        Some("modify-http-1"),
        Some(json!({"qty": "2.00"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{modified}");
    assert_eq!(modified["order"]["qty"], "2.00");
    assert_eq!(modified["order"]["state"], "pending");
    assert!(modified["order"]["updated_ts_micros"].as_u64().is_some());

    // String validation errors.
    let (status, err) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("bad-tif"),
        Some(json!({
            "symbol": "EURUSD", "side": "buy", "qty": "1.00",
            "order_type": "limit", "limit_price": "1.08000", "time_in_force": "bogus"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");
    let (status, err) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("bad-market-price"),
        Some(json!({
            "symbol": "EURUSD", "side": "buy", "qty": "1.00",
            "order_type": "market", "limit_price": "1.08000"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");

    // DELETE cancel requires idempotency key and succeeds; second cancel conflicts.
    let (status, err) = json_request(&app, "DELETE", &uri, Some(&token), None, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");
    let (status, cancelled) = json_request(
        &app,
        "DELETE",
        &uri,
        Some(&token),
        Some("cancel-http-1"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["order"]["state"], "cancelled");
    let (status, err) = json_request(
        &app,
        "DELETE",
        &uri,
        Some(&token),
        Some("cancel-http-2"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(err["code"], "ORDER_NOT_CANCELLABLE");

    // Auth required.
    let (status, err) = json_request(&app, "DELETE", &uri, None, Some("cancel-noauth"), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(err["code"], "AUTH_REQUIRED");

    // Ownership and tenant checks on the backend.
    let session = Session {
        token: token.clone(),
        email: "trader@relia.local".into(),
        tenant_id: TenantId::new(1),
        account_ids: vec![AccountId::new(account_id)],
        scopes: vec!["read".into(), "trade".into(), "admin".into()],
    };
    let wrong_account = Session {
        account_ids: vec![AccountId::new(999)],
        ..session.clone()
    };
    let wrong_tenant = Session {
        tenant_id: TenantId::new(2),
        ..session.clone()
    };
    // Create a fresh pending order to check ownership.
    let pending2 = service
        .place_order(
            &session,
            relia_api::PlaceOrderRequest {
                symbol: "EURUSD".into(),
                side: "buy".into(),
                qty: "1.00".into(),
                order_type: "limit".into(),
                limit_price: Some("1.07900".into()),
                stop_price: None,
                time_in_force: Some("gtc".into()),
                expires_at_micros: None,
                sl: None,
                tp: None,
            },
            "pending-http-2",
        )
        .await
        .unwrap();
    let pending2_id = OrderId::new(pending2.order.order_id);
    let forbidden = service
        .modify_order(
            &wrong_account,
            pending2_id,
            ModifyOrderRequest {
                qty: Some("2.00".into()),
                ..Default::default()
            },
            "modify-wrong-account",
        )
        .await
        .unwrap_err();
    assert_eq!(forbidden.code, ErrorCode::Forbidden);
    let tenant = service
        .cancel_order(&wrong_tenant, pending2_id, "cancel-wrong-tenant")
        .await
        .unwrap_err();
    assert_eq!(tenant.code, ErrorCode::TenantMismatch);

    // Metrics include pending gauges and modified/cancelled counters.
    let metrics = service.metrics().await;
    assert!(metrics.contains("engine_pending_orders 1"), "{metrics}");
    assert!(
        metrics.contains("engine_orders_modified_total 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains("engine_orders_cancelled_total 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains("engine_orders_expired_total 0"),
        "{metrics}"
    );

    // Persisted pending order survives restart with identical state hash.
    let before = state_hash(&service.state_snapshot());
    assert_eq!(
        service.state_snapshot().orders[&pending2_id].state,
        OrderState::Pending
    );
    drop(app);
    drop(service);
    let reopened = open(dir.path(), Arc::new(TestClock::at(2_000_000_000))).await;
    assert_eq!(state_hash(&reopened.state_snapshot()), before);
    let snapshot = reopened.state_snapshot();
    assert_eq!(snapshot.orders[&pending2_id].state, OrderState::Pending);
    assert_eq!(
        snapshot.orders[&pending2_id].time_in_force,
        TimeInForce::Gtc
    );
    assert!(snapshot
        .pending_by_symbol
        .values()
        .any(|set| set.contains(&pending2_id)));
}

#[tokio::test]
async fn http_stop_limit_gtd_fields_and_validation() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let app = relia_api::router(service.clone());
    let (token, _account_id) = login_http(&app).await;
    let _ = json_request(
        &app,
        "GET",
        "/v1/quotes?symbols=EURUSD",
        Some(&token),
        None,
        None,
    )
    .await;
    let expires = 1_000_000_000u64 + 60_000_000;
    let (status, placed) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("stop-limit-gtd-1"),
        Some(json!({
            "symbol": "EURUSD",
            "side": "buy",
            "qty": "1.00",
            "order_type": "stop_limit",
            "limit_price": "1.09500",
            "stop_price": "1.10000",
            "time_in_force": "gtd",
            "expires_at_micros": expires
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{placed}");
    assert_eq!(placed["order"]["order_type"], "stop_limit");
    assert_eq!(placed["order"]["limit_price"], "1.09500");
    assert_eq!(placed["order"]["stop_price"], "1.10000");
    assert_eq!(placed["order"]["time_in_force"], "gtd");
    assert_eq!(placed["order"]["expires_at_micros"], expires);
    assert_eq!(placed["order"]["state"], "pending");
    assert_eq!(placed["order"]["triggered"], false);

    // Missing expiry for GTD rejected.
    let (status, err) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("gtd-no-expiry"),
        Some(json!({
            "symbol": "EURUSD", "side": "buy", "qty": "1.00",
            "order_type": "limit", "limit_price": "1.08000", "time_in_force": "gtd"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");
    let (status, err) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("gtd-past-expiry"),
        Some(json!({
            "symbol": "EURUSD", "side": "buy", "qty": "1.00",
            "order_type": "limit", "limit_price": "1.08000",
            "time_in_force": "gtd", "expires_at_micros": 500
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");

    // Limit order price validation (stop not allowed) on PATCH too.
    let (status, limit_placed) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("limit-patch-target"),
        Some(json!({
            "symbol": "EURUSD", "side": "buy", "qty": "1.00",
            "order_type": "limit", "limit_price": "1.08000"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{limit_placed}");
    let limit_id = limit_placed["order"]["order_id"].as_u64().unwrap();
    let (status, err) = json_request(
        &app,
        "PATCH",
        &format!("/v1/orders/{limit_id}"),
        Some(&token),
        Some("limit-modify-bad-stop"),
        Some(json!({"stop_price": "1.09000"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");

    // New error codes map to 409 and stable messages.
    assert_eq!(ErrorCode::OrderTooClose.http_status(), 409);
    assert_eq!(ErrorCode::OrderFrozen.http_status(), 409);
    assert_eq!(
        relia_api::message_for_code(ErrorCode::OrderTooClose),
        "Price is too close to the current market."
    );
    assert_eq!(
        relia_api::message_for_code(ErrorCode::OrderFrozen),
        "Order is within the freeze level and cannot be changed."
    );
    let _ = LoginRequest {
        email: "x".into(),
        password: "y".into(),
    };
}
