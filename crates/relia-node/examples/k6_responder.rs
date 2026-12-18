//! Disposable HTTP/1.1 responder for `loadtests/main.js`; no engine, storage, or real authentication.
//! Start one process per run. See `loadtests/README.md` for bounds and counter definitions.
//! `RESPONDER_WINDOWS=1` adds sparse epoch-aligned 250 ms `[received, completed]` counts
//! to `/_control/stats`. A missing bucket is zero only if `windows.overflow` is false.

use std::collections::{btree_map::Entry, BTreeMap};
use std::convert::Infallible;
use std::env;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::{DefaultBodyLimit, MatchedPath, Path, Query, Request, State};
use axum::http::{header::AUTHORIZATION, HeaderMap, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::serve::IncomingStream;
use axum::{Extension, Json, Router};
use relia_api::{
    AccountView, LoginRequest, LoginResponse, ModifyOrderRequest, OrderResult, OrderView,
    PlaceOrderRequest, QuoteView,
};
use relia_node::seed::{demo_symbols, hex_string, quote_bases};
use relia_types::AccountId;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tower::service_fn;

const CONNECTIONS: usize = 1024;
const VUS: usize = 1024;
const MAX_BODY_BYTES: usize = 4096;
const MAX_AGE: Duration = Duration::from_secs(15 * 60);
const BAD: StatusCode = StatusCode::BAD_REQUEST;
type Shared = Arc<Fixture>;
type Reply<T> = Result<Json<T>, StatusCode>;

#[derive(Default, Serialize)]
struct Counts {
    observed_requests: u64,
    completed_responses: u64,
    error_responses: u64,
    measured_connections: u64,
    reused_requests: u64,
    in_flight: u64,
    peak_in_flight: u64,
    first_arrival_us: Option<u64>,
    last_arrival_us: Option<u64>,
    operations: Operations,
    #[serde(skip_serializing_if = "Option::is_none")]
    windows: Option<Windows>,
}

const MAX_BUCKETS: usize = 512; // 128 s of occupied buckets for up to 60 s of load plus setup/drain.

#[derive(Serialize)]
struct Windows {
    width_ms: u128,
    buckets: BTreeMap<u128, [u64; 2]>,
    overflow: bool,
}

enum Event {
    Received,
    Completed,
}

impl Windows {
    fn new() -> Self {
        Self {
            width_ms: 250,
            buckets: BTreeMap::new(),
            overflow: false,
        }
    }

    fn record(&mut self, now: SystemTime, event: Event) {
        let Ok(elapsed) = now.duration_since(UNIX_EPOCH) else {
            self.overflow = true;
            return;
        };
        let full = self.buckets.len() == MAX_BUCKETS;
        let counts = match self.buckets.entry(elapsed.as_millis() / self.width_ms) {
            Entry::Occupied(bucket) => bucket.into_mut(),
            Entry::Vacant(bucket) if !full => bucket.insert([0, 0]),
            Entry::Vacant(_) => {
                self.overflow = true;
                return;
            }
        };
        let count = &mut counts[event as usize];
        if let Some(next) = count.checked_add(1) {
            *count = next;
        } else {
            self.overflow = true;
        }
    }
}

#[derive(Default, Serialize)]
struct Operations {
    place: u64,
    modify: u64,
    cancel: u64,
    quotes: u64,
    account: u64,
    positions: u64,
    other: u64,
}

struct Fixture {
    run_id: String,
    delay: Duration,
    started: Instant,
    counts: Mutex<Counts>,
    accepted: AtomicU64,
    fresh: AtomicU64,
    duplicates: AtomicU64,
    next_order: AtomicU64,
    latest: Vec<Mutex<Option<Latest>>>,
    instruments: Vec<Instrument>,
}

#[derive(Serialize)]
struct Instrument {
    symbol: String,
    symbol_id: u32,
    min_qty: String,
    tick_size: String,
    price_scale: u8,
    #[serde(skip)]
    quote: QuoteView,
}

impl Fixture {
    fn new(run_id: String, delay_ms: u64, windows: bool) -> Result<Shared, &'static str> {
        if run_id.is_empty()
            || run_id.len() > 64
            || !run_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        {
            return Err(
                "LOADTEST_RUN_ID must contain 1..64 ASCII letters, digits, underscores or hyphens",
            );
        }
        if delay_ms > 250 {
            return Err("RESPONDER_DELAY_MS must be in 0..=250");
        }
        let quotes = quote_bases();
        let mut instruments = Vec::new();
        for spec in demo_symbols() {
            let base = quotes
                .iter()
                .find(|q| q.symbol_id == spec.symbol_id)
                .ok_or("missing fixture quote")?;
            let quote = QuoteView {
                symbol_id: spec.symbol_id.get(),
                symbol: spec.symbol.clone(),
                bid: base.base_bid.to_string(),
                ask: base.base_ask.to_string(),
                spread: base
                    .base_ask
                    .checked_sub(base.base_bid)
                    .map_err(|_| "bad fixture spread")?
                    .to_string(),
                quote_seq: 1,
                source_ts_micros: 1,
                last_update_micros: 1,
                stale: false,
                change_bps: 0,
            };
            instruments.push(Instrument {
                symbol: spec.symbol,
                symbol_id: quote.symbol_id,
                min_qty: spec.min_qty.to_string(),
                tick_size: spec.tick_size.to_string(),
                price_scale: spec.price_scale,
                quote,
            });
        }
        Ok(Arc::new(Self {
            run_id,
            delay: Duration::from_millis(delay_ms),
            started: Instant::now(),
            counts: Mutex::new(Counts {
                windows: windows.then(Windows::new),
                ..Counts::default()
            }),
            accepted: 0.into(),
            fresh: 0.into(),
            duplicates: 0.into(),
            next_order: 1.into(),
            latest: (0..VUS).map(|_| Mutex::default()).collect(),
            instruments,
        }))
    }
}

struct Connection {
    measured: AtomicBool,
    _permit: OwnedSemaphorePermit,
}

async fn serve(listener: TcpListener, s: Shared) -> std::io::Result<()> {
    let api = Router::new()
        .route("/v1/auth/login", post(login))
        .route("/v1/symbols", get(symbols))
        .route("/v1/quotes", get(quotes))
        .route("/v1/accounts/{account_id}", get(account))
        .route("/v1/accounts/{account_id}/positions", get(positions))
        .route("/v1/orders", post(place))
        .route("/v1/orders/{id}", patch(modify).delete(cancel))
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(middleware::from_fn_with_state(s.clone(), observe))
        .route("/_control/stats", get(snapshot))
        .with_state(s.clone());
    let slots = Arc::new(Semaphore::new(CONNECTIONS));
    let make = service_fn(move |socket: IncomingStream<'_, TcpListener>| {
        let _ = socket.io().set_nodelay(true);
        s.accepted.fetch_add(1, Relaxed);
        let (api, slots) = (api.clone(), slots.clone());
        async move {
            // Axum waits for this service before accepting the next socket.
            let permit = slots
                .acquire_owned()
                .await
                .expect("semaphore is never closed");
            let conn = Connection {
                measured: false.into(),
                _permit: permit,
            };
            Ok::<_, Infallible>(api.layer(Extension(Arc::new(conn))))
        }
    });
    axum::serve(listener, make).await
}

async fn snapshot(State(s): State<Shared>) -> Json<Value> {
    #[derive(Serialize)]
    struct Snapshot<'a> {
        run_id: &'a str,
        delay_ms: u128,
        accepted_connections_total: u64,
        fresh_orders: u64,
        duplicate_orders: u64,
        #[serde(flatten)]
        counts: &'a Counts,
    }
    let c = s.counts.lock().unwrap_or_else(|e| e.into_inner());
    Json(json!(Snapshot {
        run_id: &s.run_id,
        delay_ms: s.delay.as_millis(),
        accepted_connections_total: s.accepted.load(Relaxed),
        fresh_orders: s.fresh.load(Relaxed),
        duplicate_orders: s.duplicates.load(Relaxed),
        counts: &c
    }))
}

struct TaggedRequest<'a>(&'a Mutex<Counts>);

impl Drop for TaggedRequest<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).in_flight -= 1;
    }
}

async fn observe(
    State(s): State<Shared>,
    Extension(conn): Extension<Arc<Connection>>,
    mut req: Request,
    next: Next,
) -> Response {
    let tagged = req.headers().get("x-relia-run");
    if tagged.is_some_and(|v| v.as_bytes() != s.run_id.as_bytes()) {
        return StatusCode::CONFLICT.into_response();
    }
    let measured = tagged.is_some();
    let flight = measured.then(|| {
        let mut c = s.counts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(windows) = &mut c.windows {
            windows.record(SystemTime::now(), Event::Received);
        }
        let now = s.started.elapsed().as_micros() as u64;
        c.first_arrival_us.get_or_insert(now);
        c.last_arrival_us = Some(now);
        c.observed_requests += 1;
        c.in_flight += 1;
        c.peak_in_flight = c.peak_in_flight.max(c.in_flight);
        if conn.measured.swap(true, Relaxed) {
            c.reused_requests += 1;
        } else {
            c.measured_connections += 1;
        }
        let path = req
            .extensions()
            .get::<MatchedPath>()
            .map(MatchedPath::as_str)
            .unwrap_or("");
        *match (req.method(), path) {
            (&Method::POST, "/v1/orders") => &mut c.operations.place,
            (&Method::PATCH, "/v1/orders/{id}") => &mut c.operations.modify,
            (&Method::DELETE, "/v1/orders/{id}") => &mut c.operations.cancel,
            (&Method::GET, "/v1/quotes") => &mut c.operations.quotes,
            (&Method::GET, "/v1/accounts/{account_id}") => &mut c.operations.account,
            (&Method::GET, "/v1/accounts/{account_id}/positions") => &mut c.operations.positions,
            _ => &mut c.operations.other,
        } += 1;
        TaggedRequest(&s.counts)
    });
    let response = if req.uri().path() == "/v1/auth/login" {
        next.run(req).await
    } else if let Some(id) = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer fixture-"))
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| (1..=(1 << 48)).contains(v))
    {
        req.extensions_mut().insert(AccountId::new(id));
        next.run(req).await
    } else {
        StatusCode::UNAUTHORIZED.into_response()
    };
    if flight.is_some() {
        if !s.delay.is_zero() {
            tokio::time::sleep(s.delay).await;
        }
        let mut c = s.counts.lock().unwrap_or_else(|e| e.into_inner());
        c.completed_responses += 1;
        c.error_responses += u64::from(!response.status().is_success());
        if let Some(windows) = &mut c.windows {
            windows.record(SystemTime::now(), Event::Completed);
        }
    }
    response
}

async fn login(Json(body): Json<LoginRequest>) -> Reply<LoginResponse> {
    if body.email.trim().is_empty() || body.password.is_empty() {
        return Err(BAD);
    }
    let hash = Sha256::digest(body.email.as_bytes());
    let id = hash[..6].iter().fold(0u64, |n, &b| (n << 8) | u64::from(b)) + 1;
    Ok(Json(LoginResponse {
        token: format!("fixture-{id}"),
        email: body.email,
        expires_at_micros: 4_000_000_000_000_000,
        account_id: AccountId::new(id),
    }))
}

async fn symbols(State(s): State<Shared>) -> Response {
    Json(&s.instruments).into_response()
}

#[derive(Deserialize)]
struct Symbols {
    symbols: String,
}

async fn quotes(
    State(s): State<Shared>,
    Query(query): Query<Symbols>,
) -> Result<Response, StatusCode> {
    if query.symbols.len() > 128 {
        return Err(BAD);
    }
    let mut quotes = Vec::new();
    for name in query.symbols.split(',') {
        quotes.push(
            &s.instruments
                .iter()
                .find(|i| i.symbol == name)
                .ok_or(BAD)?
                .quote,
        );
    }
    Ok(Json(quotes).into_response())
}

fn account_view(id: AccountId) -> AccountView {
    AccountView {
        account_id: id,
        currency: "USD".into(),
        leverage: 100,
        status: "active".into(),
        balance: "100000.00".into(),
        credit: "0.00".into(),
        equity: "100000.00".into(),
        floating_pnl: "0.00".into(),
        used_margin: "0.00".into(),
        free_margin: "100000.00".into(),
        margin_level_bps: None,
        positions_count: 0,
    }
}

async fn account(
    Extension(id): Extension<AccountId>,
    Path(path): Path<AccountId>,
) -> Reply<AccountView> {
    if id != path {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(Json(account_view(id)))
}

async fn positions(
    Extension(id): Extension<AccountId>,
    Path(path): Path<AccountId>,
) -> Reply<[(); 0]> {
    if id != path {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(Json([]))
}

struct Latest {
    account: AccountId,
    run: String,
    iter: u64,
    digest: [u8; 32],
    placement: PlaceOrderRequest,
    price_scale: u8,
    order: OrderView,
}

// Keys are k6-<run (may contain '-')>-<VU>-<iteration or ticket>[-place|-modify|-cancel].
fn key_parts<'a>(
    headers: &'a HeaderMap,
    suffix: &str,
) -> Result<(&'a str, &'a str, usize, u64), StatusCode> {
    let key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .filter(|k| k.len() <= 128)
        .ok_or(BAD)?;
    let k = key
        .strip_prefix("k6-")
        .and_then(|k| k.strip_suffix(suffix))
        .ok_or(BAD)?;
    let (left, number) = k.rsplit_once('-').ok_or(BAD)?;
    let (run, vu) = left.rsplit_once('-').ok_or(BAD)?;
    if run.is_empty()
        || headers
            .get("x-relia-run")
            .is_some_and(|v| v.as_bytes() != run.as_bytes())
    {
        return Err(BAD);
    }
    let vu = vu
        .parse::<usize>()
        .ok()
        .filter(|i| (1..=VUS).contains(i))
        .ok_or(BAD)?;
    Ok((key, run, vu - 1, number.parse().map_err(|_| BAD)?))
}

fn price(p: &str, scale: u8) -> bool {
    let Some((whole, frac)) = p.split_once('.') else {
        return false;
    };
    (1..=12).contains(&whole.len())
        && frac.len() == usize::from(scale)
        && whole
            .bytes()
            .chain(frac.bytes())
            .all(|b| b.is_ascii_digit())
        && whole.bytes().chain(frac.bytes()).any(|b| b != b'0')
}

async fn place(
    State(s): State<Shared>,
    Extension(account): Extension<AccountId>,
    headers: HeaderMap,
    Json(p): Json<PlaceOrderRequest>,
) -> Reply<OrderResult> {
    let market = p.order_type == "market";
    let instrument = s
        .instruments
        .iter()
        .find(|i| i.symbol == p.symbol)
        .ok_or(BAD)?;
    if p.qty != instrument.min_qty
        || !matches!(p.side.as_str(), "buy" | "sell")
        || (!market && p.order_type != "limit")
        || p.limit_price.is_some() == market
        || [&p.limit_price, &p.sl, &p.tp]
            .into_iter()
            .flatten()
            .any(|v| !price(v, instrument.price_scale))
        || p.stop_price.is_some()
        || p.expires_at_micros.is_some()
        || p.time_in_force.as_deref().is_some_and(|v| v != "gtc")
    {
        return Err(BAD);
    }
    let (key, run, vu, iter) = key_parts(&headers, if market { "" } else { "-place" })?;
    let measured = headers.contains_key("x-relia-run");
    let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
    let mut slot = s.latest[vu]
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if let Some(prev) = slot.as_ref().filter(|v| v.run == run && iter <= v.iter) {
        if prev.account != account || prev.digest != digest || prev.placement != p {
            return Err(StatusCode::CONFLICT);
        }
        if measured {
            s.duplicates.fetch_add(1, Relaxed);
        }
        return Ok(Json(OrderResult {
            order: prev.order.clone(),
            account: account_view(account),
        }));
    }
    let id = s.next_order.fetch_add(1, Relaxed);
    let order = OrderView {
        order_id: id,
        client_order_id: format!("web-{}", hex_string(&digest[..6])),
        symbol_id: instrument.symbol_id,
        symbol: p.symbol.clone(),
        side: p.side.clone(),
        order_type: p.order_type.clone(),
        qty: p.qty.clone(),
        state: if market { "filled" } else { "pending" }.into(),
        limit_price: p.limit_price.clone(),
        stop_price: None,
        time_in_force: "gtc".into(),
        expires_at_micros: None,
        triggered: false,
        triggered_ts_micros: None,
        updated_ts_micros: None,
        fill_price: market.then(|| {
            if p.side == "buy" {
                &instrument.quote.ask
            } else {
                &instrument.quote.bid
            }
            .clone()
        }),
        slippage: market.then(|| "0.00000".into()),
        sl: p.sl.clone(),
        tp: p.tp.clone(),
        parent_order_id: None,
        deal_id: market.then_some(id),
        reject_code: None,
        realized_pnl: market.then(|| "0.00".into()),
        created_ts_micros: 1,
    };
    *slot = Some(Latest {
        account,
        run: run.to_owned(),
        iter,
        digest,
        placement: p,
        price_scale: instrument.price_scale,
        order: order.clone(),
    });
    if measured {
        s.fresh.fetch_add(1, Relaxed);
    }
    Ok(Json(OrderResult {
        order,
        account: account_view(account),
    }))
}

fn update(
    s: &Fixture,
    account: AccountId,
    headers: &HeaderMap,
    id: u64,
    limit: Option<String>,
) -> Reply<OrderResult> {
    let (_, run, vu, ticket) = key_parts(
        headers,
        if limit.is_some() {
            "-modify"
        } else {
            "-cancel"
        },
    )?;
    let mut slot = s.latest[vu]
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let current = slot
        .as_mut()
        .filter(|v| v.run == run && v.account == account && v.order.order_id == id && ticket == id)
        .ok_or(StatusCode::NOT_FOUND)?;
    if current.order.state != "pending" {
        return Err(StatusCode::CONFLICT);
    }
    if let Some(limit) = limit {
        if !price(&limit, current.price_scale) {
            return Err(BAD);
        }
        current.order.limit_price = Some(limit);
    } else {
        current.order.state = "cancelled".into();
    }
    Ok(Json(OrderResult {
        order: current.order.clone(),
        account: account_view(account),
    }))
}

async fn modify(
    State(s): State<Shared>,
    Extension(account): Extension<AccountId>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Json(p): Json<ModifyOrderRequest>,
) -> Reply<OrderResult> {
    let limit = p.limit_price.ok_or(BAD)?;
    update(&s, account, &headers, id, Some(limit))
}

async fn cancel(
    State(s): State<Shared>,
    Extension(account): Extension<AccountId>,
    Path(id): Path<u64>,
    headers: HeaderMap,
) -> Reply<OrderResult> {
    update(&s, account, &headers, id, None)
}

fn env_u64(name: &'static str) -> Result<u64, &'static str> {
    match env::var(name) {
        Ok(value) => value.parse().map_err(|_| name),
        Err(env::VarError::NotPresent) => Ok(0),
        Err(_) => Err(name),
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let windows = match env::var("RESPONDER_WINDOWS").as_deref() {
        Err(env::VarError::NotPresent) | Ok("0") => false,
        Ok("1") => true,
        _ => return Err("RESPONDER_WINDOWS must be 0 or 1".into()),
    };
    let fixture = Fixture::new(
        env::var("LOADTEST_RUN_ID")?,
        env_u64("RESPONDER_DELAY_MS")?,
        windows,
    )?;
    let port = u16::try_from(env_u64("RESPONDER_PORT")?)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    println!("http://{}", listener.local_addr()?);
    tokio::time::timeout(MAX_AGE, serve(listener, fixture)).await??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn half_open_epoch_buckets() {
        let mut windows = Windows::new();
        let second = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        for (ns, event) in [
            (249_999_999, Event::Received),
            (250_000_000, Event::Completed),
            (499_999_999, Event::Received),
            (1_000_000_000, Event::Completed),
        ] {
            windows.record(second + Duration::from_nanos(ns), event);
        }
        assert_eq!(
            json!(windows),
            json!({"width_ms": 250, "buckets": {"6800000000": [1, 0], "6800000001": [1, 1], "6800000004": [0, 1]}, "overflow": false})
        );
    }

    #[test]
    fn full_window_table_never_evicts_or_silently_drops() {
        let mut windows = Windows::new();
        for i in 0..512 {
            windows.record(UNIX_EPOCH + Duration::from_millis(i * 250), Event::Received);
        }
        assert!(!windows.overflow);
        windows.record(UNIX_EPOCH + Duration::from_secs(128), Event::Received);
        windows.record(UNIX_EPOCH, Event::Completed);
        assert!(windows.overflow);
        assert_eq!(windows.buckets.len(), 512);
        assert_eq!(windows.buckets[&0], [1, 1]);
        assert_eq!(windows.buckets[&511], [1, 0]);
        assert!(!windows.buckets.contains_key(&512));
    }

    #[test]
    fn unrepresentable_event_invalidates_counts() {
        let mut windows = Windows::new();
        windows.record(UNIX_EPOCH - Duration::from_nanos(1), Event::Received);
        assert!(windows.overflow);
        assert!(windows.buckets.is_empty());

        let mut windows = Windows::new();
        windows.buckets.insert(0, [u64::MAX, 0]);
        windows.record(UNIX_EPOCH, Event::Received);
        assert!(windows.overflow);
        assert_eq!(windows.buckets[&0], [u64::MAX, 0]);
    }
}
