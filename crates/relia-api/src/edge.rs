//! Edge runtime helpers: rate limiting, recent bar cache, client IP masking, and request metrics.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{ConnectInfo, MatchedPath, Request, State};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use relia_types::ErrorCode;

use crate::backend::Backend;
use crate::error::{self, ApiError};
use crate::model::BarView;

const MAX_CLIENTS: usize = 4096;
const CLIENT_SWEEP_INTERVAL: Duration = Duration::from_secs(30);
const TOKEN: u128 = 1_000_000_000;
const MAX_CACHE_ENTRIES: usize = 128;
const MAX_CACHE_KEY_BYTES: usize = 256;
const MAX_CACHE_ENTRY_BYTES: usize = 128 * 1024;

/// Edge/access server configuration.
#[derive(Debug, Clone)]
pub struct EdgeConfig {
    /// Sustained requests per second per client; zero disables rate limiting.
    /// Clients without peer metadata share one bucket. New clients are refused at capacity.
    pub rate_limit_per_second: u32,
    /// Burst capacity per client.
    pub rate_limit_burst: u32,
    /// Recent bars cache TTL; zero disables it. Enable only for session-independent bar data.
    pub bar_cache_ttl_micros: u64,
    /// Keep the most recent client IP, masked for observation. Limiting uses the full peer IP.
    pub mask_client_ips: bool,
}

impl Default for EdgeConfig {
    fn default() -> Self {
        Self {
            rate_limit_per_second: 0,
            rate_limit_burst: 200,
            bar_cache_ttl_micros: 0,
            mask_client_ips: true,
        }
    }
}

#[derive(Debug)]
struct Bucket {
    credit: u128,
    last: Instant,
}

#[derive(Default)]
struct ClientBuckets {
    entries: BTreeMap<Option<IpAddr>, Bucket>,
    last_sweep: Option<Instant>,
}

impl ClientBuckets {
    fn allow(&mut self, ip: Option<IpAddr>, rate: u32, burst: u32, now: Instant) -> bool {
        if self
            .last_sweep
            .is_none_or(|last| now.duration_since(last) >= CLIENT_SWEEP_INTERVAL)
        {
            // Discard only buckets that would have fully refilled, without granting a new burst early.
            let idle = Duration::from_secs(u64::from(burst.div_ceil(rate)));
            self.entries
                .retain(|_, bucket| now.duration_since(bucket.last) < idle);
            self.last_sweep = Some(now);
        }
        if self.entries.len() >= MAX_CLIENTS && !self.entries.contains_key(&ip) {
            return false;
        }
        let capacity = u128::from(burst) * TOKEN;
        let bucket = self.entries.entry(ip).or_insert(Bucket {
            credit: capacity,
            last: now,
        });
        let refill = now.duration_since(bucket.last).as_nanos() * u128::from(rate);
        bucket.credit = (bucket.credit + refill).min(capacity);
        bucket.last = now;
        if bucket.credit < TOKEN {
            return false;
        }
        bucket.credit -= TOKEN;
        true
    }
}

#[derive(Debug)]
struct CachedBars {
    inserted: Instant,
    bars: Vec<BarView>,
}

#[derive(Default)]
struct BarCache(BTreeMap<Box<str>, CachedBars>);

impl BarCache {
    fn get(&mut self, key: &str, ttl: Duration, now: Instant) -> Option<Vec<BarView>> {
        let entry = self.0.get(key)?;
        if now.duration_since(entry.inserted) >= ttl {
            self.0.remove(key);
            return None;
        }
        Some(entry.bars.clone())
    }

    fn insert(&mut self, key: String, bars: Vec<BarView>, now: Instant) {
        if key.len() > MAX_CACHE_KEY_BYTES {
            return;
        }
        let bytes = bars.capacity().saturating_mul(size_of::<BarView>());
        if bytes > MAX_CACHE_ENTRY_BYTES {
            return;
        }
        let bytes = bars
            .iter()
            .flat_map(|bar| [&bar.symbol, &bar.open, &bar.high, &bar.low, &bar.close])
            .map(String::capacity)
            .fold(bytes, usize::saturating_add);
        if bytes > MAX_CACHE_ENTRY_BYTES {
            return;
        }
        if self.0.len() >= MAX_CACHE_ENTRIES && !self.0.contains_key(key.as_str()) {
            if let Some(oldest) = self
                .0
                .iter()
                .min_by_key(|(_, entry)| entry.inserted)
                .map(|(key, _)| key.clone())
            {
                self.0.remove(&oldest);
            }
        }
        self.0.insert(
            key.into_boxed_str(),
            CachedBars {
                inserted: now,
                bars,
            },
        );
    }
}

impl std::fmt::Debug for EdgeRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeRuntime")
            .field("config", &self.config)
            .finish()
    }
}

/// Per-router edge state. Enforcement and cache storage are bounded independently.
pub struct EdgeRuntime {
    pub config: EdgeConfig,
    backend: Arc<dyn Backend>,
    buckets: Mutex<ClientBuckets>,
    bar_cache: Mutex<BarCache>,
    last_masked_client: Mutex<Option<String>>,
    pub bar_cache_hits: AtomicU64,
    pub bar_cache_misses: AtomicU64,
    pub rate_limited_total: AtomicU64,
    pub http_requests_total: AtomicU64,
}

impl EdgeRuntime {
    pub(crate) fn new(config: EdgeConfig, backend: Arc<dyn Backend>) -> Self {
        Self {
            config,
            backend,
            buckets: Mutex::default(),
            bar_cache: Mutex::default(),
            last_masked_client: Mutex::default(),
            bar_cache_hits: AtomicU64::new(0),
            bar_cache_misses: AtomicU64::new(0),
            rate_limited_total: AtomicU64::new(0),
            http_requests_total: AtomicU64::new(0),
        }
    }

    fn allow(&self, ip: Option<IpAddr>) -> bool {
        let rate = self.config.rate_limit_per_second;
        if rate == 0 {
            return true;
        }
        let burst = self.config.rate_limit_burst.max(1);
        self.buckets
            .lock()
            .is_ok_and(|mut buckets| buckets.allow(ip, rate, burst, Instant::now()))
    }

    /// Retrieve cached bars when fresh.
    pub fn cached_bars(&self, key: &str) -> Option<Vec<BarView>> {
        if self.config.bar_cache_ttl_micros == 0 {
            return None;
        }
        let ttl = Duration::from_micros(self.config.bar_cache_ttl_micros);
        let bars = self
            .bar_cache
            .lock()
            .ok()
            .and_then(|mut cache| cache.get(key, ttl, Instant::now()));
        if bars.is_some() {
            self.bar_cache_hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.bar_cache_misses.fetch_add(1, Ordering::Relaxed);
        }
        self.backend.record_bar_cache(bars.is_some());
        bars
    }

    /// Store bars in the recent-bar cache.
    pub fn store_bars(&self, key: String, bars: Vec<BarView>) {
        if self.config.bar_cache_ttl_micros == 0 {
            return;
        }
        if let Ok(mut cache) = self.bar_cache.lock() {
            cache.insert(key, bars, Instant::now());
        }
    }

    /// Last observed client identifier after masking.
    pub fn last_masked_client(&self) -> Option<String> {
        self.last_masked_client
            .lock()
            .ok()
            .and_then(|value| value.clone())
    }
}

/// Use the peer socket IP installed by the server, never a client-supplied header.
pub fn client_ip(request: &Request) -> Option<IpAddr> {
    request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(peer)| peer.ip().to_canonical())
}

/// Mask an IP address for logs/metrics (IPv4 last octet -> 0, IPv6 last group -> 0).
pub fn mask_ip(raw: &str) -> String {
    let mut candidate = raw.trim();
    if candidate.is_empty() || candidate.eq_ignore_ascii_case("unknown") {
        return "unknown".into();
    }
    if let Some((host, _)) = candidate.rsplit_once(':') {
        if host.parse::<std::net::Ipv4Addr>().is_ok() {
            candidate = host;
        }
    }
    candidate
        .parse::<IpAddr>()
        .map_or_else(|_| "masked".into(), masked_ip)
}

fn masked_ip(ip: IpAddr) -> String {
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            format!("{a}.{b}.{c}.0")
        }
        IpAddr::V6(v6) => {
            let [a, b, c, d, e, f, g, _] = v6.segments();
            format!("{a:x}:{b:x}:{c:x}:{d:x}:{e:x}:{f:x}:{g:x}:0")
        }
    }
}

fn metric_route(path: Option<&MatchedPath>) -> &str {
    path.map_or("unmatched", MatchedPath::as_str)
}

pub(crate) async fn edge_middleware(
    State(runtime): State<Arc<EdgeRuntime>>,
    request: Request,
    next: Next,
) -> Response {
    #[cfg(feature = "fresh-trace")]
    let arrival = (runtime.backend.tracing_fresh_orders()
        && request.method() == axum::http::Method::POST
        && request.uri().path() == "/v1/orders")
        .then(Instant::now);
    let path = request.extensions().get::<MatchedPath>().cloned();
    let route = metric_route(path.as_ref());
    runtime.http_requests_total.fetch_add(1, Ordering::Relaxed);
    let client = client_ip(&request);
    if runtime.config.mask_client_ips {
        if let Ok(mut slot) = runtime.last_masked_client.lock() {
            *slot = Some(client.map_or_else(|| "unknown".into(), masked_ip));
        }
    }
    let skip_limit = matches!(route, "/healthz" | "/readyz" | "/metrics");
    if !skip_limit && !runtime.allow(client) {
        runtime.rate_limited_total.fetch_add(1, Ordering::Relaxed);
        runtime.backend.record_rate_limited();
        let err = ApiError::from_code(ErrorCode::RateLimited);
        runtime.backend.record_http_request(route, 429, 0);
        let (status, json) = error::into_response(err);
        return (status, json).into_response();
    }
    let started = Instant::now();
    #[cfg(feature = "fresh-trace")]
    let request_id = arrival.map(|_| {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.fetch_add(1, Ordering::Relaxed)
    });
    #[cfg(feature = "fresh-trace")]
    let response = if let Some(id) = request_id {
        crate::ORDER_TRACE_ID.scope(id, next.run(request)).await
    } else {
        next.run(request).await
    };
    #[cfg(not(feature = "fresh-trace"))]
    let response = next.run(request).await;
    let micros = started.elapsed().as_micros() as u64;
    runtime
        .backend
        .record_http_request(route, response.status().as_u16(), micros);
    #[cfg(feature = "fresh-trace")]
    if let (Some(id), Some(arrival), Some(marks)) = (
        request_id,
        arrival,
        response.extensions().get::<crate::ParsedOrder>(),
    ) {
        runtime
            .backend
            .record_order_http(id, [arrival, marks.0, marks.1, Instant::now()]);
    }
    response
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use axum::body::{to_bytes, Body};
    use axum::middleware;
    use axum::routing::get;
    use axum::Router;
    use tower::ServiceExt;

    use super::*;

    #[test]
    fn socket_identity_ignores_port_and_normalizes_mapped_ipv6() {
        let mut request = Request::new(Body::empty());
        assert_eq!(client_ip(&request), None);
        for peer in ["192.0.2.7:1234", "[::ffff:192.0.2.7]:4321"] {
            request
                .extensions_mut()
                .insert(ConnectInfo(peer.parse::<SocketAddr>().unwrap()));
            assert_eq!(client_ip(&request), Some(IpAddr::from([192, 0, 2, 7])));
        }
        assert_eq!(mask_ip("192.0.2.7:1234"), "192.0.2.0");
        assert_eq!(mask_ip("2001:db8::7"), "2001:db8:0:0:0:0:0:0");
    }

    #[test]
    fn client_buckets_preserve_fractional_refill_and_keep_clients_separate() {
        let mut buckets = ClientBuckets::default();
        let now = Instant::now();
        let peer = Some(IpAddr::from([192, 0, 2, 7]));
        assert!(buckets.allow(peer, 2, 2, now));
        assert!(buckets.allow(peer, 2, 2, now));
        assert!(!buckets.allow(peer, 2, 2, now));
        assert!(buckets.allow(None, 2, 2, now));
        assert!(!buckets.allow(peer, 2, 2, now + Duration::from_millis(250)));
        assert!(buckets.allow(peer, 2, 2, now + Duration::from_millis(500)));
    }

    #[test]
    fn full_bucket_table_reuses_idle_slots() {
        let now = Instant::now();
        let mut buckets = ClientBuckets::default();
        for suffix in 0..MAX_CLIENTS as u32 {
            let ip = IpAddr::V4(Ipv4Addr::from(u32::from_be_bytes([10, 0, 0, 0]) + suffix));
            assert!(buckets.allow(Some(ip), 1, 2, now));
        }
        let known = Some(IpAddr::from([10, 0, 0, 0]));
        assert!(!buckets.allow(None, 1, 2, now));
        assert!(buckets.allow(known, 1, 2, now));
        assert_eq!(buckets.entries.len(), MAX_CLIENTS);
        assert!(buckets.allow(None, 1, 2, now + CLIENT_SWEEP_INTERVAL));
        assert_eq!(buckets.entries.len(), 1);
    }

    #[test]
    fn bar_cache_expires_and_evicts_oldest_entry() {
        let now = Instant::now();
        let ttl = Duration::from_secs(10);
        let mut cache = BarCache::default();
        cache.insert("first".into(), Vec::new(), now);
        let later = now + Duration::from_secs(1);
        for limit in 1..=MAX_CACHE_ENTRIES {
            cache.insert(format!("EURUSD|{limit}"), Vec::new(), later);
        }
        assert_eq!(cache.0.len(), MAX_CACHE_ENTRIES);
        assert_eq!(cache.get("first", ttl, later), None);
        assert_eq!(cache.get("EURUSD|5", ttl, later), Some(Vec::new()));
        assert_eq!(cache.get("EURUSD|5", ttl, later + ttl), None);
    }

    #[test]
    fn bar_cache_skips_entries_above_budget() {
        let mut cache = BarCache::default();
        let now = Instant::now();
        cache.insert("a".repeat(MAX_CACHE_KEY_BYTES + 1), Vec::new(), now);
        let bars = Vec::with_capacity(MAX_CACHE_ENTRY_BYTES / size_of::<BarView>() + 1);
        cache.insert("EURUSD|1000".into(), bars, now);
        assert!(cache.0.is_empty());
    }

    #[tokio::test]
    async fn route_metrics_use_templates_and_one_fallback() {
        let app = Router::new()
            .route("/accounts/{id}", get(|| async {}))
            .layer(middleware::from_fn(
                |request: Request, _: Next| async move {
                    let path = request.extensions().get::<MatchedPath>();
                    metric_route(path).to_owned()
                },
            ));
        for (uri, label) in [
            ("/accounts/1", "/accounts/{id}"),
            ("/accounts/2", "/accounts/{id}"),
            ("/missing", "unmatched"),
        ] {
            let request = Request::builder().uri(uri).body(Body::empty()).unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(to_bytes(response.into_body(), 64).await.unwrap(), label);
        }
    }
}
