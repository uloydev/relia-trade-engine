//! Disposable voter transport. Shares the qualified pool, not the synthetic responder handshake.

use super::*;
use crate::elapsed_ns;
use crate::real_workload::{Op, Setup};
use std::error::Error;
use std::io::ErrorKind;
use std::sync::atomic::AtomicUsize;
use tokio::sync::RwLock;

pub(crate) const MAX_ATTEMPTS: usize = 8;
pub(crate) const SLOT_BUDGET: Duration = Duration::from_secs(4);
const WARM_CONNECTIONS: usize = 512;

pub(crate) fn voter(base: &str) -> Check<SocketAddr> {
    let addr = loopback(base)?;
    if base != format!("http://{addr}") {
        return Err("expected_canonical_loopback_origin");
    }
    Ok(addr)
}

struct Node {
    addr: SocketAddr,
    token: RwLock<HeaderValue>,
}

pub(crate) struct Voters {
    pool: Pool,
    meter: Arc<Meter>,
    nodes: Vec<Node>,
    preferred: AtomicUsize,
    credentials: Bytes,
    account_id: u64,
    run: HeaderValue,
}

fn reset(mut err: &(dyn Error + 'static)) -> bool {
    loop {
        if err.downcast_ref::<std::io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe
                    | ErrorKind::UnexpectedEof
            )
        }) || err
            .downcast_ref::<hyper::Error>()
            .is_some_and(|e| e.is_incomplete_message() || e.is_closed())
        {
            return true;
        }
        let Some(source) = err.source() else {
            return false;
        };
        err = source;
    }
}

impl Voters {
    pub(crate) async fn prepare(
        addrs: &[SocketAddr],
        run: &str,
        email: &str,
        password: &str,
    ) -> Check<(Self, Setup)> {
        if !matches!(addrs.len(), 1 | 3)
            || !addrs.iter().all(|a| a.ip().is_loopback() && a.port() != 0)
            || addrs.iter().copied().collect::<BTreeSet<_>>().len() != addrs.len()
        {
            return Err("invalid_voter_allowlist");
        }
        if email.is_empty() || email.len() > 254 || password.is_empty() || password.len() > 256 {
            return Err("invalid_disposable_credentials");
        }
        let meter = Arc::new(Meter::default());
        let pool = pool(meter.clone());
        let credentials = Bytes::from(json!({"email":email,"password":password}).to_string());
        let mut nodes = Vec::new();
        let mut account_id = None;
        for &addr in addrs {
            // Refuse a synthetic responder before passing it any test credentials.
            let req = request(
                Method::GET,
                endpoint(addr, "/metrics")?,
                WireBody::new(Bytes::new()),
            )?;
            let bytes = send(&pool, req).await.checked()?;
            if !has_voter_metrics(&bytes) {
                return Err("expected_running_raft_voter");
            }
        }
        for &addr in addrs {
            let (id, token) = login(&pool, addr, &credentials).await?;
            if account_id.replace(id).is_some_and(|other| other != id) {
                return Err("voter_account_mismatch");
            }
            nodes.push(Node {
                addr,
                token: RwLock::new(token),
            });
        }
        let voters = Self {
            pool,
            nodes,
            meter,
            account_id: account_id.ok_or("missing_voter")?,
            credentials,
            preferred: 0.into(),
            run: HeaderValue::try_from(run).map_err(|_| "invalid_run_id")?,
        };
        let symbols = voters.setup_read("/v1/symbols").await?;
        let quotes = voters.setup_read("/v1/quotes").await?;
        let setup = Setup::new(voters.account_id, &symbols, &quotes)?;
        voters.warm_connections().await?;
        Ok((voters, setup))
    }

    async fn warm_connections(&self) -> Check<()> {
        let login_uri = endpoint(self.nodes[0].addr, "/v1/auth/login")?;
        let gate = Arc::new(tokio::sync::Barrier::new(WARM_CONNECTIONS));
        let mut tasks = JoinSet::new();
        for _ in 0..WARM_CONNECTIONS {
            let gate = gate.clone();
            let mut body = WireBody::new(self.credentials.clone());
            body.gate = Some(Box::pin(async move {
                gate.wait().await;
            }));
            let req = request(Method::POST, login_uri.clone(), body)?;
            let pool = self.pool.clone();
            tasks.spawn(async move { send(&pool, req).await.checked().map(|_| ()) });
        }
        while let Some(result) = tasks.join_next().await {
            result.map_err(|_| "warm_task_failed")??;
        }
        Ok(())
    }

    async fn setup_read(&self, path: &str) -> Check<Value> {
        let node = &self.nodes[0];
        let mut req = request(
            Method::GET,
            endpoint(node.addr, path)?,
            WireBody::new(Bytes::new()),
        )?;
        req.headers_mut()
            .insert(AUTHORIZATION, node.token.read().await.clone());
        serde_json::from_slice(&send(&self.pool, req).await.checked()?)
            .map_err(|_| "invalid_setup_json")
    }

    pub(crate) fn start(&self, t0: Instant) -> Check<()> {
        self.meter.t0.set(t0).map_err(|_| "already_started")
    }

    pub(crate) fn connections(&self) -> Connections {
        self.meter.timed()
    }

    async fn renew(&self, node: &Node, used: &HeaderValue) -> Check<()> {
        let mut current = node.token.write().await;
        if *current == *used {
            let (id, token) = login(&self.pool, node.addr, &self.credentials).await?;
            if id != self.account_id {
                return Err("reauth_account_mismatch");
            }
            *current = token;
        }
        Ok(())
    }

    pub(crate) async fn execute(
        &self,
        op: &Op,
        body: &Bytes,
        t0: Instant,
        deadline: Instant,
        attempts: &mut Vec<Observation>,
    ) -> Check<Value> {
        let mut index = self.preferred.load(Relaxed);
        let mut renewed = false;
        for i in 0..MAX_ATTEMPTS {
            if Instant::now() >= deadline {
                return Err("slot_deadline");
            }
            let node = &self.nodes[index];
            let token = timeout_at(deadline.into(), node.token.read())
                .await
                .map_err(|_| "slot_deadline")?
                .clone();
            let mut req = request(
                op.method.clone(),
                endpoint(node.addr, &op.path)?,
                WireBody::new(body.clone()),
            )?;
            let headers = req.headers_mut();
            headers.insert(AUTHORIZATION, token.clone());
            headers.insert("x-relia-run", self.run.clone());
            headers.insert(
                "x-relia-request-id",
                HeaderValue::try_from(&op.request_id).map_err(|_| "invalid_request_id")?,
            );
            if let Some(key) = &op.key {
                headers.insert(
                    "idempotency-key",
                    HeaderValue::try_from(key).map_err(|_| "invalid_key")?,
                );
            } else if op.method != Method::GET {
                return Err("missing_idempotency_key");
            }
            let issued = Instant::now();
            if issued >= deadline {
                return Err("slot_deadline");
            }
            let mut a = Observation {
                voter_index: index,
                issue_ns: elapsed_ns(t0, issued),
                headers_ns: None,
                reply_ns: None,
                http_status: None,
                result: "",
                api_code: None,
                terminal_ns: 0,
            };
            let response = timeout_at(deadline.into(), async {
                let response = self.pool.request(req).await.map_err(|e| {
                    if e.is_connect() {
                        "connect_failure"
                    } else if reset(&e) {
                        "reset"
                    } else {
                        "transport_error"
                    }
                })?;
                a.headers_ns = Some(elapsed_ns(t0, Instant::now()));
                let status = response.status().as_u16();
                a.http_status = Some(status);
                let http11 = response.version() == Version::HTTP_11;
                let bytes = Limited::new(response.into_body(), MAX_BODY)
                    .collect()
                    .await
                    .map_err(|e| {
                        if reset(e.as_ref()) {
                            "reset"
                        } else {
                            "body_error"
                        }
                    })?
                    .to_bytes();
                let received = Instant::now();
                a.reply_ns = Some(elapsed_ns(t0, received));
                if received > deadline {
                    return Err("slot_deadline");
                }
                if !http11 {
                    return Err("not_http11");
                }
                let parsed = serde_json::from_slice::<Value>(&bytes).map_err(|_| "invalid_json")?;
                if status == 200 {
                    return Ok(parsed);
                }
                let code = parsed["code"].as_str();
                a.api_code = code
                    .filter(|s| {
                        s.len() <= 48
                            && !s.is_empty()
                            && s.bytes().all(|b| b == b'_' || b.is_ascii_uppercase())
                    })
                    .map(str::to_owned);
                Err(match (status, code) {
                    (503, Some("NOT_LEADER")) => "not_leader",
                    (401, Some("AUTH_INVALID" | "AUTH_EXPIRED")) => "auth_rejected",
                    _ => "http_error",
                })
            })
            .await
            .unwrap_or(Err("slot_deadline"));
            a.result = response.as_ref().err().copied().unwrap_or("full_reply");
            a.terminal_ns = elapsed_ns(t0, Instant::now());
            let status = a.http_status;
            attempts.push(a);
            let err = match response {
                Ok(value) => {
                    if op.method != Method::GET {
                        self.preferred.store(index, Relaxed);
                    }
                    return Ok(value);
                }
                Err(err) => err,
            };
            if i + 1 == MAX_ATTEMPTS {
                return Err(err);
            }
            match err {
                "auth_rejected" if !renewed => {
                    timeout_at(deadline.into(), self.renew(node, &token))
                        .await
                        .map_err(|_| "slot_deadline")??;
                    renewed = true;
                }
                "not_leader" | "connect_failure" | "reset"
                    if status.is_none_or(|s| s == 200 || err == "not_leader") =>
                {
                    index = (index + 1) % self.nodes.len();
                    // One fixed deadline across attempts, including election backoff and authentication.
                    let next = Instant::now() + Duration::from_millis(10 << i.min(6));
                    tokio::time::sleep_until(next.min(deadline).into()).await;
                }
                _ => return Err(err),
            }
        }
        Err("attempt_limit")
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct Observation {
    pub voter_index: usize,
    pub issue_ns: u64,
    pub headers_ns: Option<u64>,
    pub reply_ns: Option<u64>,
    pub terminal_ns: u64,
    pub http_status: Option<u16>,
    pub result: &'static str,
    pub api_code: Option<String>,
}

fn has_voter_metrics(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(|text| {
        ["raft_term ", "raft_last_applied ", "raft_leader "]
            .iter()
            .all(|name| {
                text.lines().any(|l| {
                    l.strip_prefix(name)
                        .is_some_and(|s| s.parse::<u64>().is_ok_and(|n| n > 0))
                })
            })
    })
}

async fn login(pool: &Pool, addr: SocketAddr, credentials: &Bytes) -> Check<(u64, HeaderValue)> {
    let req = request(
        Method::POST,
        endpoint(addr, "/v1/auth/login")?,
        WireBody::new(credentials.clone()),
    )?;
    let bytes = send(pool, req).await.checked()?;
    let login: Login = serde_json::from_slice(&bytes).map_err(|_| "invalid_login_json")?;
    if login.account_id == 0
        || login.token.is_empty()
        || login.token.len() > 1024
        || login.token.starts_with("fixture-")
    {
        return Err("invalid_voter_login");
    }
    let mut auth = HeaderValue::try_from(format!("Bearer {}", login.token))
        .map_err(|_| "invalid_voter_token")?;
    auth.set_sensitive(true);
    Ok((login.account_id, auth))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::real_workload::{test_setup, Lane};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    type Seen = std::thread::JoinHandle<Vec<(String, Vec<u8>)>>;

    // Each reply closes the connection. None closes after consuming the whole order, before ACK.
    fn peer(replies: Vec<Option<(u16, &'static str)>>) -> (SocketAddr, Seen) {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let mut seen = vec![];
            for reply in replies {
                let mut peer = BufReader::new(server.accept().unwrap().0);
                peer.get_mut()
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(peer.read_line(&mut headers).unwrap() > 0);
                }
                let len: usize = headers
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                let mut bytes = vec![0; len];
                peer.read_exact(&mut bytes).unwrap();
                seen.push((headers, bytes));
                if let Some((status, body)) = reply {
                    write!(peer.get_mut(),"HTTP/1.1 {status} Result\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",body.len()).unwrap();
                }
            }
            seen
        });
        (addr, handle)
    }

    fn test_voters(addrs: &[SocketAddr]) -> Voters {
        let meter = Arc::new(Meter::default());
        Voters {
            pool: pool(meter.clone()),
            meter,
            nodes: addrs
                .iter()
                .enumerate()
                .map(|(i, addr)| Node {
                    addr: *addr,
                    token: RwLock::new(HeaderValue::try_from(format!("Bearer local-{i}")).unwrap()),
                })
                .collect(),
            preferred: 0.into(),
            credentials: Bytes::from_static(b"{}"),
            account_id: 1,
            run: HeaderValue::from_static("test"),
        }
    }

    #[tokio::test]
    async fn failover_keeps_both_ids_and_body_but_changes_bearer() {
        let (first, a) = peer(vec![Some((503, r#"{"code":"NOT_LEADER"}"#))]);
        let (second, b) = peer(vec![None]);
        let (third, c) = peer(vec![Some((200, "{}"))]);
        let voters = test_voters(&[first, second, third]);
        let now = Instant::now();
        let op = Lane::default()
            .next(&test_setup(), true, "test", 1, 17)
            .unwrap();
        let mut attempts = vec![];
        let bytes = Bytes::from(serde_json::to_vec(&op.payload).unwrap());
        assert_eq!(
            voters
                .execute(
                    &op,
                    &bytes,
                    now,
                    now + Duration::from_secs(2),
                    &mut attempts
                )
                .await,
            Ok(json!({}))
        );
        assert_eq!(
            attempts.iter().map(|a| a.result).collect::<Vec<_>>(),
            ["not_leader", "reset", "full_reply"]
        );
        assert!(attempts[1].reply_ns.is_none());
        for (i, thread) in [a, b, c].into_iter().enumerate() {
            let seen = thread.join().unwrap();
            assert_eq!(seen.len(), 1);
            let (headers, body) = &seen[0];
            assert_eq!(body, &bytes[..]);
            for h in [
                "x-relia-request-id: n-test-17".to_owned(),
                "idempotency-key: n-test-17".to_owned(),
                format!("authorization: Bearer local-{i}"),
            ] {
                assert!(headers.lines().any(|l| l == h));
            }
        }
        assert_eq!(voters.preferred.load(Relaxed), 2);
    }

    #[tokio::test]
    async fn reauth_once_only_for_known_auth_and_never_retry_generic_503() {
        let (addr, thread) = peer(vec![
            Some((401, r#"{"code":"AUTH_EXPIRED"}"#)),
            Some((200, r#"{"account_id":1,"email":"mock","token":"renewed"}"#)),
            Some((503, r#"{"code":"UNAVAILABLE","retryable":true}"#)),
        ]);
        let voters = test_voters(&[addr]);
        let now = Instant::now();
        let op = Lane::default()
            .next(&test_setup(), true, "test", 1, 2)
            .unwrap();
        let mut attempts = vec![];
        let bytes = Bytes::from(op.payload.to_string());
        assert_eq!(
            voters
                .execute(&op, &bytes, now, now + SLOT_BUDGET, &mut attempts)
                .await,
            Err("http_error")
        );
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[1].api_code.as_deref(), Some("UNAVAILABLE"));
        let seen = thread.join().unwrap();
        assert!(seen[1].0.starts_with("POST /v1/auth/login "));
        assert!(!seen[1].0.contains("idempotency-key:"));
        assert!(seen[2].0.contains("authorization: Bearer renewed\r\n"));
        assert_eq!(seen[0].1, seen[2].1);
        assert_eq!(
            voters.execute(&op, &bytes, now, now, &mut attempts).await,
            Err("slot_deadline")
        );
        assert_eq!(attempts.len(), 2);
    }
}
