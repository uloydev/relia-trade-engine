//! HTTP/JSON adapter for the Relia MVP Web API (docs/08 section 2).
//!
//! No business logic lives here. Every handler validates transport details, calls the injected
//! [`Backend`], and maps errors to `{ code, message, request_id, retryable }`.

pub mod backend;
pub mod edge;
pub mod error;
pub mod model;

#[cfg(feature = "fresh-trace")]
tokio::task_local! {
    /// Ephemeral local HTTP capture identifier. Never part of a Raft command or wire response.
    pub static ORDER_TRACE_ID: u64;
}

#[cfg(feature = "fresh-trace")]
#[derive(Clone, Copy)]
struct ParsedOrder(std::time::Instant, std::time::Instant);

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderName, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use relia_types::{AccountId, ChallengeId, OrderId};
use serde::Deserialize;

pub use backend::Backend;
pub use edge::{client_ip, mask_ip, EdgeConfig, EdgeRuntime};
pub use error::{message_for_code, ApiError, ErrorEnvelope};
pub use model::*;

fn bearer_token(headers: &HeaderMap) -> Result<&str, ApiError> {
    let value = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ApiError::from_code(relia_types::ErrorCode::AuthRequired))?;
    let token = value
        .strip_prefix("Bearer ")
        .ok_or_else(|| ApiError::from_code(relia_types::ErrorCode::AuthRequired))?
        .trim();
    if token.is_empty() {
        return Err(ApiError::from_code(relia_types::ErrorCode::AuthRequired));
    }
    Ok(token)
}

async fn session_of(backend: &Arc<dyn Backend>, headers: &HeaderMap) -> Result<Session, ApiError> {
    let token = bearer_token(headers)?;
    backend.authenticate(token).await
}

fn idempotency_key(headers: &HeaderMap) -> Result<String, ApiError> {
    let name = HeaderName::from_static("idempotency-key");
    let key = headers
        .get(&name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty() && v.len() <= 128)
        .ok_or_else(|| {
            ApiError::new(
                relia_types::ErrorCode::InvalidArgument,
                "Idempotency-Key header is required.",
            )
        })?;
    Ok(key.to_string())
}

fn map_err(err: ApiError) -> (StatusCode, Json<ErrorEnvelope>) {
    error::into_response(err)
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".into(),
    })
}

async fn readyz(State(backend): State<Arc<dyn Backend>>) -> Response {
    let ready = backend.ready().await;
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(ReadyResponse { ready })).into_response()
}

async fn metrics(State(backend): State<Arc<dyn Backend>>) -> Response {
    let body = backend.metrics().await;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/plain; version=0.0.4")
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn login(
    State(backend): State<Arc<dyn Backend>>,
    Json(request): Json<LoginRequest>,
) -> Result<Json<LoginResponse>, (StatusCode, Json<ErrorEnvelope>)> {
    backend.login(&request).await.map(Json).map_err(map_err)
}

async fn logout(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
) -> Result<Json<LogoutResponse>, (StatusCode, Json<ErrorEnvelope>)> {
    let token = bearer_token(&headers).map_err(map_err)?;
    backend.logout(token).await.map_err(map_err)?;
    Ok(Json(LogoutResponse { ok: true }))
}

async fn symbols(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
) -> Result<Json<Vec<SymbolView>>, (StatusCode, Json<ErrorEnvelope>)> {
    let _session = session_of(&backend, &headers).await.map_err(map_err)?;
    Ok(Json(backend.list_symbols().await))
}

#[derive(Debug, Deserialize)]
struct QuotesQuery {
    symbols: Option<String>,
}

async fn quotes(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Query(query): Query<QuotesQuery>,
) -> Result<Json<Vec<QuoteView>>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .get_quotes(&session, query.symbols.as_deref())
        .await
        .map(Json)
        .map_err(map_err)
}

#[derive(Debug, Deserialize)]
struct BarsQuery {
    symbols: Option<String>,
    limit: Option<usize>,
}

async fn bars(
    State(backend): State<Arc<dyn Backend>>,
    Extension(runtime): Extension<Arc<EdgeRuntime>>,
    headers: HeaderMap,
    Query(query): Query<BarsQuery>,
) -> Result<Json<Vec<BarView>>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let cache_key = format!(
        "{}|{}",
        query.symbols.as_deref().unwrap_or(""),
        query.limit.unwrap_or(200)
    );
    if let Some(cached) = runtime.cached_bars(&cache_key) {
        return Ok(Json(cached));
    }
    let bars = backend
        .get_bars(&session, query.symbols.as_deref(), query.limit)
        .await
        .map_err(map_err)?;
    runtime.store_bars(cache_key, bars.clone());
    Ok(Json(bars))
}

async fn dealing_exposure(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
) -> Result<Json<Vec<ExposureView>>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .get_exposure(&session)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn dealing_queue(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
) -> Result<Json<Vec<DealerQueueView>>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .get_dealer_queue(&session)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn compliance_export(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .export_personal_data(&session)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn compliance_erase(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .erase_personal_data(&session)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn account(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(account_id): Path<u64>,
) -> Result<Json<AccountView>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .get_account(&session, AccountId::new(account_id))
        .await
        .map(Json)
        .map_err(map_err)
}

async fn positions(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(account_id): Path<u64>,
) -> Result<Json<Vec<PositionView>>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .get_positions(&session, AccountId::new(account_id))
        .await
        .map(Json)
        .map_err(map_err)
}

async fn orders(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(account_id): Path<u64>,
) -> Result<Json<Vec<OrderView>>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .get_orders(&session, AccountId::new(account_id))
        .await
        .map(Json)
        .map_err(map_err)
}

async fn place_order(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Json(request): Json<PlaceOrderRequest>,
) -> Result<Response, (StatusCode, Json<ErrorEnvelope>)> {
    #[cfg(feature = "fresh-trace")]
    let parsed = ORDER_TRACE_ID.try_with(|_| std::time::Instant::now()).ok();
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let key = idempotency_key(&headers).map_err(map_err)?;
    let order = backend
        .place_order(&session, request, &key)
        .await
        .map_err(map_err)?;
    #[cfg(feature = "fresh-trace")]
    if let Some(parsed) = parsed {
        let marks = ParsedOrder(parsed, std::time::Instant::now());
        let mut response = Json(order).into_response();
        response.extensions_mut().insert(marks);
        return Ok(response);
    }
    Ok(Json(order).into_response())
}

async fn modify_order(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(order_id): Path<u64>,
    Json(request): Json<ModifyOrderRequest>,
) -> Result<Json<OrderResult>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let key = idempotency_key(&headers).map_err(map_err)?;
    backend
        .modify_order(&session, OrderId::new(order_id), request, &key)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn cancel_order(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(order_id): Path<u64>,
) -> Result<Json<OrderResult>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let key = idempotency_key(&headers).map_err(map_err)?;
    backend
        .cancel_order(&session, OrderId::new(order_id), &key)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn close_position(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path((account_id, symbol)): Path<(u64, String)>,
    Json(request): Json<ClosePositionRequest>,
) -> Result<Json<OrderResult>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let key = idempotency_key(&headers).map_err(map_err)?;
    backend
        .close_position(&session, AccountId::new(account_id), &symbol, request, &key)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn deposit(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(account_id): Path<u64>,
    Json(request): Json<DepositRequest>,
) -> Result<Json<AccountView>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let key = idempotency_key(&headers).map_err(map_err)?;
    backend
        .deposit(&session, AccountId::new(account_id), request, &key)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn withdraw(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(account_id): Path<u64>,
    Json(request): Json<WithdrawRequest>,
) -> Result<Json<AccountView>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let key = idempotency_key(&headers).map_err(map_err)?;
    backend
        .withdraw(&session, AccountId::new(account_id), request, &key)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn start_challenge(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(account_id): Path<u64>,
    Json(request): Json<StartChallengeRequest>,
) -> Result<Json<ChallengeView>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let key = idempotency_key(&headers).map_err(map_err)?;
    backend
        .start_challenge(&session, AccountId::new(account_id), request, &key)
        .await
        .map(Json)
        .map_err(map_err)
}

async fn list_challenges(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(account_id): Path<u64>,
) -> Result<Json<Vec<ChallengeView>>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .list_challenges(&session, AccountId::new(account_id))
        .await
        .map(Json)
        .map_err(map_err)
}

async fn get_challenge(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(challenge_id): Path<u64>,
) -> Result<Json<ChallengeView>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    backend
        .get_challenge(&session, ChallengeId::new(challenge_id))
        .await
        .map(Json)
        .map_err(map_err)
}

async fn reset_challenge(
    State(backend): State<Arc<dyn Backend>>,
    headers: HeaderMap,
    Path(challenge_id): Path<u64>,
) -> Result<Json<ChallengeView>, (StatusCode, Json<ErrorEnvelope>)> {
    let session = session_of(&backend, &headers).await.map_err(map_err)?;
    let key = idempotency_key(&headers).map_err(map_err)?;
    backend
        .reset_challenge(&session, ChallengeId::new(challenge_id), &key)
        .await
        .map(Json)
        .map_err(map_err)
}

/// Build the Axum router with default edge settings.
pub fn router(backend: Arc<dyn Backend>) -> Router {
    router_with_edge(backend, EdgeConfig::default())
}

/// Build the Axum router with edge rate limiting, bar cache, and IP masking.
pub fn router_with_edge(backend: Arc<dyn Backend>, config: EdgeConfig) -> Router {
    edge_router(backend, config).0
}

/// Build the router and return the shared edge runtime for tests/operators.
pub fn edge_router(backend: Arc<dyn Backend>, config: EdgeConfig) -> (Router, Arc<EdgeRuntime>) {
    let runtime = Arc::new(EdgeRuntime::new(config, backend.clone()));
    let router = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/v1/auth/login", post(login))
        .route("/v1/auth/logout", post(logout))
        .route("/v1/symbols", get(symbols))
        .route("/v1/quotes", get(quotes))
        .route("/v1/bars", get(bars))
        .route("/v1/dealing/exposure", get(dealing_exposure))
        .route("/v1/dealing/queue", get(dealing_queue))
        .route("/v1/compliance/export", get(compliance_export))
        .route("/v1/compliance/erase", post(compliance_erase))
        .route("/v1/accounts/{account_id}", get(account))
        .route("/v1/accounts/{account_id}/positions", get(positions))
        .route("/v1/accounts/{account_id}/orders", get(orders))
        .route(
            "/v1/accounts/{account_id}/positions/{symbol}/close",
            post(close_position),
        )
        .route("/v1/orders", post(place_order))
        .route(
            "/v1/orders/{order_id}",
            patch(modify_order).delete(cancel_order),
        )
        .route("/v1/admin/accounts/{account_id}/deposit", post(deposit))
        .route("/v1/admin/accounts/{account_id}/withdraw", post(withdraw))
        .route(
            "/v1/accounts/{account_id}/challenges",
            get(list_challenges).post(start_challenge),
        )
        .route("/v1/challenges/{challenge_id}", get(get_challenge))
        .route("/v1/challenges/{challenge_id}/reset", post(reset_challenge))
        .layer(middleware::from_fn_with_state(
            runtime.clone(),
            edge::edge_middleware,
        ))
        .layer(Extension(runtime.clone()))
        .with_state(backend);
    (router, runtime)
}
