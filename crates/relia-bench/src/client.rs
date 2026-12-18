//! HTTP/1.1 transport for the disposable responder only. No proxy, redirect or request retry.

#[path = "real_http.rs"]
pub(crate) mod real;

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Frame, SizeHint};
use hyper::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use hyper::{Method, Request, Uri, Version};
use hyper_util::client::legacy::connect::{HttpConnector, HttpInfo};
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::Barrier;
use tokio::task::JoinSet;
use tokio::time::{timeout_at, Instant as TokioInstant};
use tower_service::Service;

const WARM_CONNECTIONS: usize = 350;
const WARM_BUDGET: Duration = Duration::from_millis(500);
const LATE: Duration = Duration::from_millis(250);
const DEADLINE: Duration = Duration::from_secs(2);
const MAX_BODY: usize = 32 * 1024;
type Check<T> = Result<T, &'static str>;
type Pool = Client<Connector, WireBody>;

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub(crate) struct Connections {
    pub calls_before_250ms: u64,
    pub calls_at_or_after_250ms: u64,
    pub established_before_250ms: u64,
    pub established_at_or_after_250ms: u64,
    pub failures: u64,
}

#[derive(Default)]
struct Meter {
    t0: OnceLock<Instant>,
    // Separate pre-t0, [0,250ms) and [250ms,drain] by observed connector event time.
    calls: [AtomicU64; 3],
    established: [AtomicU64; 3],
    failures: [AtomicU64; 3],
}

impl Meter {
    fn record(&self, counters: &[AtomicU64; 3], now: Instant) {
        let since = self.t0.get().and_then(|t| now.checked_duration_since(*t));
        counters[since.map_or(0, |d| if d < LATE { 1 } else { 2 })].fetch_add(1, Relaxed);
    }

    fn timed(&self) -> Connections {
        Connections {
            calls_before_250ms: self.calls[1].load(Relaxed),
            calls_at_or_after_250ms: self.calls[2].load(Relaxed),
            established_before_250ms: self.established[1].load(Relaxed),
            established_at_or_after_250ms: self.established[2].load(Relaxed),
            failures: self.failures[1].load(Relaxed) + self.failures[2].load(Relaxed),
        }
    }
}

#[derive(Clone)]
struct Connector {
    tcp: HttpConnector,
    meter: Arc<Meter>,
}

impl Service<Uri> for Connector {
    type Response = <HttpConnector as Service<Uri>>::Response;
    type Error = <HttpConnector as Service<Uri>>::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.tcp.poll_ready(cx)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let meter = self.meter.clone();
        meter.record(&meter.calls, Instant::now());
        let connect = self.tcp.call(uri);
        Box::pin(async move {
            let result = connect.await;
            let counts = if result.is_ok() {
                &meter.established
            } else {
                &meter.failures
            };
            meter.record(counts, Instant::now());
            result
        })
    }
}

fn pool(meter: Arc<Meter>) -> Pool {
    let mut tcp = HttpConnector::new();
    tcp.set_nodelay(true);
    tcp.set_connect_timeout(Some(DEADLINE));
    Client::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(512)
        .retry_canceled_requests(false)
        .http1_max_buf_size(MAX_BODY)
        .build(Connector { tcp, meter })
}

// Holding a small *response* body does not pin its HTTP/1 connection: Hyper can
// buffer the entire reply. A login cannot complete before its request body arrives.
struct WireBody {
    data: Full<Bytes>,
    gate: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl WireBody {
    fn new(bytes: Bytes) -> Self {
        Self {
            data: Full::new(bytes),
            gate: None,
        }
    }
}

impl Body for WireBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if let Some(gate) = &mut self.gate {
            std::task::ready!(gate.as_mut().poll(cx));
            self.gate = None;
        }
        Pin::new(&mut self.data).poll_frame(cx)
    }

    fn size_hint(&self) -> SizeHint {
        self.data.size_hint()
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_end_stream()
    }
}

fn loopback(base: &str) -> Check<SocketAddr> {
    let addr = base
        .strip_prefix("http://")
        .and_then(|s| s.strip_suffix('/').unwrap_or(s).parse::<SocketAddr>().ok())
        .filter(|a| a.ip().is_loopback() && a.port() != 0)
        .ok_or("expected_http_loopback_address_and_port")?;
    Ok(addr)
}

fn endpoint(addr: SocketAddr, path: &str) -> Check<Uri> {
    format!("http://{addr}{path}")
        .parse()
        .map_err(|_| "invalid_endpoint")
}

struct Reply {
    issued: Instant,
    status: Option<u16>,
    body_at: Option<Instant>,
    socket: Option<SocketAddr>,
    bytes: Check<Bytes>,
}

impl Reply {
    fn checked(self) -> Check<Bytes> {
        let bytes = self.bytes?;
        if self.status != Some(200) {
            return Err("http_error");
        }
        Ok(bytes)
    }
}

async fn send(pool: &Pool, req: Request<WireBody>) -> Reply {
    let issued = Instant::now();
    let mut status = None;
    let mut socket = None;
    let mut body_at = None;
    let bytes = timeout_at((issued + DEADLINE).into(), async {
        let response = pool.request(req).await.map_err(|_| "transport_error")?;
        status = Some(response.status().as_u16());
        let http11 = response.version() == Version::HTTP_11;
        socket = response
            .extensions()
            .get::<HttpInfo>()
            .map(HttpInfo::local_addr);
        let body = Limited::new(response.into_body(), MAX_BODY)
            .collect()
            .await
            .map_err(|_| "incomplete_or_oversize_body")?;
        let received = Instant::now();
        body_at = Some(received);
        if received > issued + DEADLINE {
            return Err("deadline");
        }
        if !http11 {
            return Err("not_http11");
        }
        Ok(body.to_bytes())
    })
    .await
    .unwrap_or(Err("deadline"));
    Reply {
        issued,
        status,
        body_at,
        socket,
        bytes,
    }
}

fn request(method: Method, uri: Uri, body: WireBody) -> Check<Request<WireBody>> {
    Request::builder()
        .method(method)
        .uri(uri)
        .version(Version::HTTP_11)
        .header(CONTENT_TYPE, "application/json")
        .body(body)
        .map_err(|_| "invalid_request")
}

#[derive(Deserialize)]
struct Snapshot {
    run_id: String,
    delay_ms: u64,
    observed_requests: u64,
    completed_responses: u64,
    fresh_orders: u64,
    duplicate_orders: u64,
    in_flight: u64,
    accepted_connections_total: u64,
}

async fn fresh_snapshot(pool: &Pool, uri: &Uri, run: &str) -> Check<Snapshot> {
    let req = request(Method::GET, uri.clone(), WireBody::new(Bytes::new()))?;
    let bytes = send(pool, req).await.checked()?;
    check_snapshot(&bytes, run)
}

fn check_snapshot(bytes: &[u8], run: &str) -> Check<Snapshot> {
    let s: Snapshot = serde_json::from_slice(bytes).map_err(|_| "not_fixture_stats")?;
    if s.run_id != run || s.delay_ms != 20 || s.accepted_connections_total == 0 {
        return Err("not_matching_delayed_fixture");
    }
    if [
        s.observed_requests,
        s.completed_responses,
        s.fresh_orders,
        s.duplicate_orders,
        s.in_flight,
    ]
    .iter()
    .any(|&n| n != 0)
    {
        return Err("fixture_not_fresh");
    }
    Ok(s)
}

#[derive(Deserialize)]
struct Login {
    token: String,
    email: String,
    account_id: u64,
}

fn fixture_login(raw: &[u8], email: &str) -> Check<Login> {
    let login: Login = serde_json::from_slice(raw).map_err(|_| "invalid_login_reply")?;
    if login.email != email
        || !(1..=1 << 48).contains(&login.account_id)
        || login.token != format!("fixture-{}", login.account_id)
    {
        return Err("not_fixture_login");
    }
    Ok(login)
}

#[derive(Debug, Serialize)]
pub(crate) struct Warmup {
    connections: usize,
    elapsed_ns: u64,
    client_established: u64,
    accepted_before: u64,
    accepted_after: u64,
    observed_before: u64,
    observed_after: u64,
}

#[derive(Clone)]
pub(crate) struct BenchClient {
    pool: Pool,
    meter: Arc<Meter>,
    orders: Uri,
    run: HeaderValue,
    bearer: HeaderValue,
    account_id: u64,
}

impl BenchClient {
    pub(crate) async fn prepare(
        base: &str,
        run: &str,
        email: &str,
        password: &str,
    ) -> Check<(Self, Warmup)> {
        let addr = loopback(base)?;
        if !(1..=64).contains(&run.len())
            || !run
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
            || email.trim().is_empty()
            || email.len() > 254
            || password.is_empty()
            || password.len() > 256
        {
            return Err("invalid_fixture_parameters");
        }
        let stats_uri = endpoint(addr, "/_control/stats")?;
        let login_uri = endpoint(addr, "/v1/auth/login")?;
        let control = pool(Arc::default());
        // No credential or order leaves the process before the unauthenticated fixture guard.
        let before = fresh_snapshot(&control, &stats_uri, run).await?;
        let credentials = Bytes::from(json!({ "email": email, "password": password }).to_string());
        let req = request(
            Method::POST,
            login_uri.clone(),
            WireBody::new(credentials.clone()),
        )?;
        let login = fixture_login(&send(&control, req).await.checked()?, email)?;
        let mut bearer = HeaderValue::try_from(format!("Bearer {}", login.token))
            .map_err(|_| "invalid_login_reply")?;
        bearer.set_sensitive(true);
        let meter: Arc<Meter> = Arc::default();
        let client = Self {
            pool: pool(meter.clone()),
            meter,
            orders: endpoint(addr, "/v1/orders")?,
            run: HeaderValue::try_from(run).map_err(|_| "invalid_run")?,
            bearer,
            account_id: login.account_id,
        };

        let start = Instant::now();
        let deadline = TokioInstant::from_std(start + WARM_BUDGET);
        let warm = timeout_at(deadline, async {
            let mut tasks = JoinSet::new();
            let gate = Arc::new(Barrier::new(WARM_CONNECTIONS));
            for _ in 0..WARM_CONNECTIONS {
                let gate = gate.clone();
                let mut body = WireBody::new(credentials.clone());
                body.gate = Some(Box::pin(async move {
                    gate.wait().await;
                }));
                let req = request(Method::POST, login_uri.clone(), body)?;
                let pool = client.pool.clone();
                tasks.spawn(async move { send(&pool, req).await });
            }
            let mut sockets = BTreeSet::new();
            while let Some(result) = tasks.join_next().await {
                let reply = result.map_err(|_| "warm_task_failed")?;
                let socket = reply.socket.ok_or("missing_warm_socket")?;
                if fixture_login(&reply.checked()?, email)?.account_id != client.account_id
                    || !sockets.insert(socket)
                {
                    return Err("warm_connection_not_distinct");
                }
            }
            let after = fresh_snapshot(&control, &stats_uri, run).await?;
            let count = WARM_CONNECTIONS as u64;
            let established = client.meter.established[0].load(Relaxed);
            if established != count
                || client.meter.calls[0].load(Relaxed) != count
                || sockets.len() != WARM_CONNECTIONS
                || after
                    .accepted_connections_total
                    .checked_sub(before.accepted_connections_total)
                    != Some(count)
            {
                return Err("warm_accept_count_mismatch");
            }
            let elapsed = start.elapsed();
            if elapsed > WARM_BUDGET {
                return Err("warm_deadline");
            }
            Ok(Warmup {
                connections: sockets.len(),
                elapsed_ns: elapsed.as_nanos() as u64,
                client_established: established,
                accepted_before: before.accepted_connections_total,
                accepted_after: after.accepted_connections_total,
                observed_before: before.observed_requests,
                observed_after: after.observed_requests,
            })
        })
        .await
        .map_err(|_| "warm_deadline")??;
        Ok((client, warm))
    }

    pub(crate) fn start_timing(&self, t0: Instant) -> Check<()> {
        self.meter.t0.set(t0).map_err(|_| "already_started")
    }

    pub(crate) fn connections(&self) -> Connections {
        self.meter.timed()
    }

    pub(crate) async fn place(&self, lane: usize, slot: u64) -> Attempt {
        let side = if slot % 2 == 0 { "buy" } else { "sell" };
        let make = || -> Check<_> {
            if !(1..=1024).contains(&lane)
                || self.meter.t0.get().is_none_or(|t| *t > Instant::now())
            {
                return Err("not_submitted");
            }
            let run = self.run.to_str().map_err(|_| "not_submitted")?;
            let key = order_key(run, lane, slot);
            let bytes = if side == "buy" {
                &br#"{"symbol":"EURUSD","qty":"0.01","order_type":"market","side":"buy"}"#[..]
            } else {
                &br#"{"symbol":"EURUSD","qty":"0.01","order_type":"market","side":"sell"}"#[..]
            };
            let mut req = request(
                Method::POST,
                self.orders.clone(),
                WireBody::new(Bytes::from_static(bytes)),
            )?;
            let h = req.headers_mut();
            h.insert(AUTHORIZATION, self.bearer.clone());
            h.insert("x-relia-run", self.run.clone());
            h.insert(
                "x-relia-request-id",
                HeaderValue::try_from(format!("{run}-{slot}")).map_err(|_| "not_submitted")?,
            );
            h.insert(
                "idempotency-key",
                HeaderValue::try_from(&key).map_err(|_| "not_submitted")?,
            );
            Ok((req, key))
        };
        let Ok((req, key)) = make() else {
            return Attempt {
                issued_at: Instant::now(),
                body_at: None,
                status: None,
                result: Err("not_submitted"),
            };
        };
        let reply = send(&self.pool, req).await;
        Attempt {
            issued_at: reply.issued,
            body_at: reply.body_at,
            status: reply.status,
            result: reply
                .checked()
                .and_then(|b| validate_fill(&b, self.account_id, key, side)),
        }
    }
}

pub(crate) fn order_key(run: &str, lane: usize, slot: u64) -> String {
    format!("k6-{run}-{lane}-{slot}")
}

#[derive(Debug)]
pub(crate) struct Attempt {
    /// Submission to Hyper, not a kernel write timestamp.
    pub issued_at: Instant,
    pub body_at: Option<Instant>,
    pub status: Option<u16>,
    pub result: Check<Ack>,
}

#[derive(Debug)]
pub(crate) struct Ack {
    pub order_id: u64,
    pub deal_id: u64,
    pub key: String,
    pub side: &'static str,
    pub order_sha256: String,
}

fn validate_fill(raw: &[u8], account_id: u64, key: String, side: &'static str) -> Check<Ack> {
    let mut value: Value = serde_json::from_slice(raw).map_err(|_| "invalid_order_json")?;
    if value["account"]["account_id"].as_u64() != Some(account_id) {
        return Err("wrong_account");
    }
    let order = value.get_mut("order").ok_or("missing_order")?;
    let key_hash = Sha256::digest(key.as_bytes());
    let client_id = format!(
        "web-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        key_hash[0], key_hash[1], key_hash[2], key_hash[3], key_hash[4], key_hash[5]
    );
    if order["client_order_id"] != client_id || order["side"] != side {
        return Err("wrong_order_identity");
    }
    let price = if side == "buy" { "1.08433" } else { "1.08421" };
    if order["state"] != "filled"
        || order["symbol"] != "EURUSD"
        || order["symbol_id"].as_u64() != Some(1001)
        || order["order_type"] != "market"
        || order["qty"] != "0.01"
        || order["time_in_force"] != "gtc"
        || order["fill_price"] != price
        || order["triggered"].as_bool() != Some(false)
        || [
            "reject_code",
            "limit_price",
            "stop_price",
            "sl",
            "tp",
            "expires_at_micros",
            "parent_order_id",
        ]
        .iter()
        .any(|k| !order.get(*k).is_some_and(Value::is_null))
    {
        return Err("invalid_market_fill");
    }
    let positive_id = |k: &str| {
        order[k]
            .as_u64()
            .filter(|&v| v > 0)
            .ok_or("invalid_fill_id")
    };
    let (order_id, deal_id) = (positive_id("order_id")?, positive_id("deal_id")?);
    order.sort_all_objects();
    // SHA-256 over the complete OrderView as compact UTF-8 JSON with sorted keys.
    let digest = Sha256::digest(serde_json::to_vec(order).map_err(|_| "order_digest")?);
    Ok(Ack {
        order_id,
        deal_id,
        key,
        side,
        order_sha256: format!("{digest:x}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    #[test]
    fn guard_requires_literal_loopback_and_fresh_matching_stats() {
        for bad in [
            "https://127.0.0.1:80",
            "http://localhost:80",
            "http://192.0.2.1:80",
            "http://example.invalid@127.0.0.1:80",
            "http://127.0.0.1:80?x=y",
            "http://127.0.0.1:80/path",
            "http://127.0.0.1:0",
        ] {
            assert!(loopback(bad).is_err());
        }
        assert!(loopback("http://127.0.0.1:8081/").is_ok());
        assert!(loopback("http://[::1]:8081").is_ok());
        let sample = json!({"run_id":"sample","delay_ms":20,"observed_requests":0,
            "completed_responses":0,"fresh_orders":0,"duplicate_orders":0,"in_flight":0,
            "accepted_connections_total":1});
        let check = |s: &Value| check_snapshot(s.to_string().as_bytes(), "sample").is_ok();
        assert!(check(&sample));
        for (field, wrong) in [
            ("run_id", json!("old")),
            ("delay_ms", json!(0)),
            ("observed_requests", json!(1)),
        ] {
            let mut s = sample.clone();
            s[field] = wrong;
            assert!(!check(&s));
        }
    }

    #[test]
    fn split_connector_events_at_observed_time_including_cutoff() {
        let m = Meter::default();
        let t = Instant::now();
        m.t0.set(t).unwrap();
        let ns = Duration::from_nanos(1);
        m.record(&m.calls, t - ns);
        m.record(&m.calls, t + LATE - ns);
        m.record(&m.established, t + LATE);
        let c = m.timed();
        assert_eq!(c.calls_before_250ms, 1);
        assert_eq!(c.calls_at_or_after_250ms, 0);
        assert_eq!(c.established_before_250ms, 0);
        assert_eq!(c.established_at_or_after_250ms, 1);
    }

    fn sample() -> Value {
        json!({"account":{"account_id":42},"order":{
            "client_order_id":"web-81a715dc8fc2", "order_id":7,"deal_id":8,
            "side":"buy", "state":"filled", "symbol":"EURUSD", "symbol_id":1001,
            "order_type":"market", "qty":"0.01", "time_in_force":"gtc", "fill_price":"1.08433",
            "triggered":false,"reject_code":null,"limit_price":null,"stop_price":null,"sl":null,
            "tp":null,"expires_at_micros":null,"parent_order_id":null}})
    }

    #[test]
    fn market_ack_is_not_status_or_id_only() {
        let check = |s: &Value| {
            validate_fill(
                s.to_string().as_bytes(),
                42,
                order_key("sample", 1, 0),
                "buy",
            )
        };
        let sample = sample();
        let ack = check(&sample).unwrap();
        assert_eq!((ack.order_id, ack.deal_id), (7, 8));
        assert_eq!(ack.key, "k6-sample-1-0");
        assert_eq!(ack.side, "buy");
        for (field, wrong) in [
            ("client_order_id", json!("web-000000000000")),
            ("side", json!("sell")),
            ("qty", json!("0.02")),
            ("state", json!("pending")),
            ("fill_price", json!("0.00")),
            ("deal_id", json!(0)),
            ("order_id", json!(-1)),
            ("reject_code", json!("rejected")),
        ] {
            let mut s = sample.clone();
            s["order"][field] = wrong;
            assert!(check(&s).is_err(), "{field}");
        }
        let mut s = sample.clone();
        s["order"].as_object_mut().unwrap().remove("reject_code");
        assert!(check(&s).is_err());
        let mut s = sample.clone();
        s["account"]["account_id"] = json!(43);
        assert!(check(&s).is_err());
        let mut s = sample;
        s["order"]["created_ts_micros"] = json!(42);
        assert_ne!(check(&s).unwrap().order_sha256, ack.order_sha256);
    }

    #[tokio::test]
    async fn two_synthetic_orders_share_socket_and_oversize_chunked_body_fails() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let mock = std::thread::spawn(move || {
            let (tcp, _) = server.accept().unwrap();
            tcp.set_read_timeout(Some(DEADLINE)).unwrap();
            let mut peer = BufReader::new(tcp);
            for slot in 0..2 {
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(peer.read_line(&mut headers).unwrap() > 0);
                }
                assert!(headers.starts_with("POST /v1/orders HTTP/1.1\r\n"));
                for h in [
                    "x-relia-run: sample".to_owned(),
                    format!("x-relia-request-id: sample-{slot}"),
                    format!("idempotency-key: k6-sample-1-{slot}"),
                    "authorization: Bearer fixture-42".to_owned(),
                ] {
                    assert!(headers.lines().any(|line| line == h));
                }
                let len: usize = headers
                    .lines()
                    .find_map(|h| h.strip_prefix("content-length: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                assert!(len < 128);
                let mut buf = vec![0; len];
                peer.read_exact(&mut buf).unwrap();
                let sent: Value = serde_json::from_slice(&buf).unwrap();
                assert_eq!(sent["side"], if slot == 0 { "buy" } else { "sell" });
                if slot == 0 {
                    let reply = sample().to_string();
                    write!(
                        peer.get_mut(),
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                        reply.len(),
                        reply
                    )
                    .unwrap();
                } else {
                    let len = MAX_BODY + 1;
                    write!(
                        peer.get_mut(),
                        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{len:x}\r\n"
                    )
                    .unwrap();
                    let mut chunk = vec![b'x'; len];
                    chunk.extend_from_slice(b"\r\n0\r\n\r\n");
                    peer.get_mut().write_all(&chunk).unwrap();
                }
            }
        });
        let meter: Arc<Meter> = Arc::default();
        let client = BenchClient {
            pool: pool(meter.clone()),
            meter,
            orders: endpoint(addr, "/v1/orders").unwrap(),
            run: HeaderValue::from_static("sample"),
            bearer: HeaderValue::from_static("Bearer fixture-42"),
            account_id: 42,
        };
        client.start_timing(Instant::now()).unwrap();
        let good = client.place(1, 0).await;
        assert_eq!(good.result.unwrap().order_id, 7);
        assert!(good.body_at.unwrap() >= good.issued_at);
        let bad = client.place(1, 1).await;
        assert_eq!(bad.result.unwrap_err(), "incomplete_or_oversize_body");
        assert!(bad.body_at.is_none());
        assert_eq!(bad.status, Some(200));
        let counts = client.connections();
        assert_eq!(
            counts.established_before_250ms + counts.established_at_or_after_250ms,
            1
        );
        mock.join().unwrap();
    }
}
