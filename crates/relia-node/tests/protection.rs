use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use relia_api::{ClosePositionRequest, PlaceOrderRequest};
use relia_core::{Clock, OrderState, OrderType, Side};
use relia_node::{DemoSeed, NodeConfig, NodeService};
use relia_types::{AccountId, Timestamp};
use serde_json::{json, Value};
use tower::ServiceExt;

struct TestClock(AtomicU64);
impl TestClock {
    fn at(micros: u64) -> Self {
        Self(AtomicU64::new(micros))
    }
    fn advance(&self, micros: u64) {
        self.0.fetch_add(micros, Ordering::Relaxed);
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
async fn http_market_sl_tp_creates_oco_protection_and_trigger_closes_position() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let app = relia_api::router(service.clone());
    let (token, account_id) = login_http(&app).await;
    let _ = json_request(
        &app,
        "GET",
        "/v1/quotes?symbols=EURUSD",
        Some(&token),
        None,
        None,
    )
    .await;
    let (status, placed) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("sl-tp-market-1"),
        Some(json!({
            "symbol": "EURUSD",
            "side": "buy",
            "qty": "1.00",
            "order_type": "market",
            "sl": "1.08405",
            "tp": "1.08440"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{placed}");
    let entry_id = placed["order"]["order_id"].as_u64().unwrap();
    assert_eq!(placed["order"]["state"], "filled");
    assert_eq!(placed["order"]["sl"], "1.08405");
    assert_eq!(placed["order"]["tp"], "1.08440");
    assert_eq!(placed["order"]["parent_order_id"], Value::Null);
    assert_eq!(placed["account"]["positions_count"], 1);

    let state = service.state_snapshot();
    let entry = state
        .orders
        .values()
        .find(|o| o.id.get() == entry_id)
        .unwrap();
    let protectives: Vec<_> = state
        .orders
        .values()
        .filter(|o| o.parent_order_id == Some(entry.id))
        .collect();
    assert_eq!(protectives.len(), 2);
    assert_eq!(protectives[0].side, Side::Sell);
    assert_eq!(protectives[0].state, OrderState::Active);
    assert_eq!(
        protectives
            .iter()
            .filter(|o| o.order_type == OrderType::Stop)
            .count(),
        1
    );
    assert_eq!(
        protectives
            .iter()
            .filter(|o| o.order_type == OrderType::Limit)
            .count(),
        1
    );
    assert!(protectives.iter().all(|o| o.qty.to_string() == "1.00"));

    let (status, positions) = json_request(
        &app,
        "GET",
        &format!("/v1/accounts/{account_id}/positions"),
        Some(&token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(positions[0]["stop_loss"], "1.08405");
    assert_eq!(positions[0]["take_profit"], "1.08440");

    let symbol_id = relia_types::SymbolId::new(1001);
    assert!(
        state
            .pending_by_symbol
            .get(&symbol_id)
            .map(|ids| protectives.iter().all(|o| ids.contains(&o.id)))
            .unwrap_or(false),
        "protective orders missing from pending index: {:?}",
        state.pending_by_symbol
    );
    // Advance synthetic quotes until one protective level triggers; OCO must cancel the other.
    let mut closed = false;
    for _ in 0..60 {
        clock.advance(1_100_000);
        service.tick_quotes(true).await.unwrap();
        let snap = service.state_snapshot();
        if snap.accounts[&AccountId::new(account_id)]
            .positions
            .is_empty()
        {
            closed = true;
            break;
        }
    }
    assert!(
        closed,
        "protective order should trigger within synthetic quote cycle"
    );
    let state = service.state_snapshot();
    let filled = protectives
        .iter()
        .filter(|o| state.orders[&o.id].state == OrderState::Filled)
        .count();
    let cancelled = protectives
        .iter()
        .filter(|o| state.orders[&o.id].state == OrderState::Cancelled)
        .count();
    assert_eq!(filled, 1);
    assert_eq!(cancelled, 1);
    let _ = ClosePositionRequest::default();
    let _ = PlaceOrderRequest {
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
    };
}

#[tokio::test]
async fn http_modify_sl_tp_clear_and_partial_close_adjusts_protection() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::at(1_000_000_000));
    let service = open(dir.path(), clock.clone()).await;
    let app = relia_api::router(service.clone());
    let (token, account_id) = login_http(&app).await;
    let _ = json_request(
        &app,
        "GET",
        "/v1/quotes?symbols=EURUSD",
        Some(&token),
        None,
        None,
    )
    .await;

    // Invalid side SL rejected.
    let (status, err) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("bad-sl-1"),
        Some(json!({
            "symbol": "EURUSD", "side": "buy", "qty": "1.00",
            "order_type": "market", "sl": "1.09000"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");

    // Pending order with SL/TP, then modify SL and clear TP.
    let (status, placed) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("pending-sl-1"),
        Some(json!({
            "symbol": "EURUSD", "side": "buy", "qty": "1.00",
            "order_type": "limit", "limit_price": "1.08000",
            "sl": "1.07500", "tp": "1.09000"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{placed}");
    let pending_id = placed["order"]["order_id"].as_u64().unwrap();
    assert_eq!(placed["order"]["state"], "pending");
    assert_eq!(placed["order"]["sl"], "1.07500");
    assert_eq!(placed["order"]["tp"], "1.09000");
    let (status, modified) = json_request(
        &app,
        "PATCH",
        &format!("/v1/orders/{pending_id}"),
        Some(&token),
        Some("modify-sl-1"),
        Some(json!({"sl": "1.07400", "tp": ""})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{modified}");
    assert_eq!(modified["order"]["sl"], "1.07400");
    assert_eq!(modified["order"]["tp"], Value::Null);

    // Invalid modify SL rejected.
    let (status, err) = json_request(
        &app,
        "PATCH",
        &format!("/v1/orders/{pending_id}"),
        Some(&token),
        Some("modify-sl-bad"),
        Some(json!({"sl": "1.09000"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err["code"], "INVALID_ARGUMENT");

    // New market entry 2.00 with protection, then partial close 0.50.
    let (status, entry) = json_request(
        &app,
        "POST",
        "/v1/orders",
        Some(&token),
        Some("market-partial-1"),
        Some(json!({
            "symbol": "EURUSD", "side": "buy", "qty": "2.00",
            "order_type": "market", "sl": "1.06000", "tp": "1.11000"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{entry}");
    let entry_id = entry["order"]["order_id"].as_u64().unwrap();
    let (status, partial) = json_request(
        &app,
        "POST",
        &format!("/v1/accounts/{account_id}/positions/EURUSD/close"),
        Some(&token),
        Some("partial-close-1"),
        Some(json!({"qty": "0.50"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{partial}");
    assert_eq!(partial["order"]["qty"], "0.50");
    assert_eq!(partial["order"]["state"], "filled");
    let (status, positions) = json_request(
        &app,
        "GET",
        &format!("/v1/accounts/{account_id}/positions"),
        Some(&token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(positions[0]["qty"], "1.50");
    let state = service.state_snapshot();
    let entry = state
        .orders
        .values()
        .find(|o| o.id.get() == entry_id)
        .unwrap();
    let active: Vec<_> = state
        .orders
        .values()
        .filter(|o| o.parent_order_id == Some(entry.id) && o.state == OrderState::Active)
        .collect();
    assert_eq!(active.len(), 2);
    assert!(active.iter().all(|o| o.qty.to_string() == "1.50"));

    // Full close by SL trigger after partial close closes remaining; sibling cancels.
    let (status, full) = json_request(
        &app,
        "POST",
        &format!("/v1/accounts/{account_id}/positions/EURUSD/close"),
        Some(&token),
        Some("full-close-1"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{full}");
    let state = service.state_snapshot();
    assert!(state.accounts[&AccountId::new(account_id)]
        .positions
        .is_empty());
    let active_now = state
        .orders
        .values()
        .filter(|o| o.parent_order_id == Some(entry.id) && o.state == OrderState::Active)
        .count();
    assert_eq!(active_now, 0);
    let cancelled_now = state
        .orders
        .values()
        .filter(|o| o.parent_order_id == Some(entry.id) && o.state == OrderState::Cancelled)
        .count();
    assert_eq!(cancelled_now, 2);
}
