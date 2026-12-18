use super::*;
use crate::money::EUR;
use relia_core::{Command, Deal, Order, OrderState, OrderType, Side, TimeInForce};
use relia_node::compliance::AuditExport;
use relia_types::Qty;
use serde::Deserialize;
use std::io::{BufRead, BufReader, Read};

#[derive(Deserialize)]
struct Slot {
    slot: usize,
    run_id: String,
    outcome: String,
    endpoint: Option<String>,
    issue_ns: Option<u64>,
    complete_ns: Option<u64>,
    http_status: Option<u16>,
    request_id: Option<String>,
    idempotency_key: Option<String>,
    placement_key: Option<String>,
    side: Option<String>,
    method: Option<String>,
    path: Option<String>,
    payload: Option<Value>,
    order_id: Option<u64>,
    deal_id: Option<u64>,
    order_sha256: Option<String>,
    attempts: Vec<Attempt>,
    scheduled_ns: u64,
    error: Option<String>,
}
#[derive(Deserialize)]
struct Attempt {
    issue_ns: u64,
    reply_ns: Option<u64>,
    http_status: Option<u16>,
}
#[derive(PartialEq, Eq)]
pub struct Ack {
    pub order: u64,
    pub deal: u64,
    pub digest: String,
}
pub struct Request {
    pub key: String,
    pub side: Side,
    pub ack: Option<Ack>,
}
pub struct Client {
    pub requests: Vec<Request>,
    pub skipped: usize,
    pub sources: Vec<Value>,
}

impl Client {
    #[cfg(all(target_os = "linux", any(feature = "segmented-fixture", test)))]
    pub fn include_retries(&mut self, files: &[PathBuf]) -> Result<()> {
        #[derive(Deserialize)]
        struct Retry {
            key: String,
            request_id: String,
            status: u16,
            ident: (u64, u64, String),
            prior_identity: Option<(u64, u64, String)>,
        }
        let mut by_key: std::collections::BTreeMap<_, _> = self
            .requests
            .iter_mut()
            .map(|r| (r.key.as_str(), &mut r.ack))
            .collect();
        for path in files {
            let size = bounded_file(path, 16 * MIB)?;
            let mut bytes = Vec::new();
            fs::File::open(path)?
                .take(size + 1)
                .read_to_end(&mut bytes)?;
            require!(bytes.len() as u64 == size, "changed retry ledger");
            let retries: Vec<Retry> = serde_json::from_slice(&bytes)?;
            require!(
                (1..=MAX_SLOTS).contains(&retries.len()),
                "empty or excessive retry receipts"
            );
            let count = retries.len();
            for r in retries {
                require!(
                    r.key == r.request_id
                        && r.status == 200
                        && r.prior_identity.as_ref().is_none_or(|p| p == &r.ident),
                    "invalid or unresolved retry receipt"
                );
                let (order, deal, digest) = r.ident;
                let receipt = Ack {
                    order,
                    deal,
                    digest,
                };
                let slot = by_key
                    .get_mut(r.key.as_str())
                    .ok_or("retry key absent from issued ledger")?;
                require!(
                    slot.as_ref().is_none_or(|ack| ack == &receipt),
                    "conflicting receipts for {}",
                    r.key
                );
                **slot = Some(receipt);
            }
            self.sources
                .push(json!({"retry_acks":path,"count":count,"sha256":digest(&bytes)}));
        }
        Ok(())
    }

    pub fn load(files: &[PathBuf], counts: &[usize]) -> Result<Self> {
        let mut client = Self {
            requests: vec![],
            skipped: 0,
            sources: vec![],
        };
        let mut runs = BTreeSet::new();
        for (file, &planned) in files.iter().zip(counts) {
            bounded_file(file, 512 * MIB)?;
            let summary_path = file.with_file_name("summary.json");
            bounded_file(&summary_path, 4 * MIB)?;
            let summary: Value = serde_json::from_slice(&fs::read(summary_path)?)?;
            let run = summary["run_id"].as_str().ok_or("missing run ID")?;
            require!(
                summary["mode"] == "real-local" && summary["profile"] == "markets",
                "requires real-local markets summary"
            );
            let rate = summary["metadata"]["rate_per_second"]
                .as_u64()
                .filter(|r| (1..=10000).contains(r))
                .ok_or("invalid native rate")?;
            require!(
                runs.insert(run.to_owned())
                    && (1..=64).contains(&run.len())
                    && run
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
                "invalid or repeated run ID"
            );
            let mut reader = BufReader::new(fs::File::open(file)?);
            let (mut sha, mut line) = (Sha256::new(), vec![]);
            let (mut issued, mut validated, mut returned, mut dropped, mut attempts) =
                (0_u64, 0_u64, 0_u64, 0_u64, 0_usize);
            for i in 0..planned {
                line.clear();
                (&mut reader).take(16 * 1024).read_until(b'\n', &mut line)?;
                require!(
                    line.last() == Some(&b'\n'),
                    "{run} slot {i}: short file or oversized row"
                );
                sha.update(&line);
                let r: Slot = serde_json::from_slice(&line)?;
                require!(r.slot == i && r.run_id == run, "wrong slot/run at {i}");
                require!(
                    r.scheduled_ns == i as u64 * 1_000_000_000 / rate
                        && r.attempts.len() <= 8
                        && r.issue_ns == r.attempts.first().map(|a| a.issue_ns)
                        && r.complete_ns == r.attempts.last().and_then(|a| a.reply_ns)
                        && r.http_status == r.attempts.last().and_then(|a| a.http_status),
                    "{run} slot {i}: attempt/schedule mismatch"
                );
                attempts += r.attempts.len();
                let ack = if r.outcome == "ok" {
                    require!(
                        r.issue_ns.is_some()
                            && r.complete_ns.is_some()
                            && r.http_status == Some(200)
                            && r.error.is_none(),
                        "{run} slot {i}: invalid ACK"
                    );
                    Some(Ack {
                        order: r.order_id.filter(|&x| x > 0).ok_or("missing order id")?,
                        deal: r.deal_id.filter(|&x| x > 0).ok_or("missing deal id")?,
                        digest: r.order_sha256.ok_or("missing response digest")?,
                    })
                } else {
                    require!(
                        r.order_id.is_none() && r.deal_id.is_none() && r.order_sha256.is_none(),
                        "non-ACK with ACK fields"
                    );
                    None
                };
                let key = format!("n-{run}-{i}");
                if r.issue_ns.is_none() {
                    let unissued_key = r.outcome == "unissued"
                        && r.request_id.as_ref() == Some(&key)
                        && r.idempotency_key.as_ref() == Some(&key)
                        && r.placement_key.as_ref() == Some(&key);
                    require!(
                        matches!(r.outcome.as_str(), "dropped" | "unissued")
                            && (unissued_key
                                || (r.request_id.is_none()
                                    && r.idempotency_key.is_none()
                                    && r.placement_key.is_none())),
                        "{run} slot {i}: cannot establish non-issuance"
                    );
                    dropped += u64::from(r.outcome == "dropped");
                    client.skipped += 1;
                    continue;
                }
                require!(
                    match r.outcome.as_str() {
                        "ok" => true,
                        "http_error" =>
                            r.complete_ns.is_some() && r.http_status.is_some_and(|s| s != 200),
                        "invalid_response" => r.complete_ns.is_some() && r.http_status == Some(200),
                        "transport_error" => r.complete_ns.is_none(),
                        _ => false,
                    },
                    "{key}: unsupported or inconsistent outcome"
                );
                let side = if i % 2 == 0 { Side::Buy } else { Side::Sell };
                let side_name = if side == Side::Buy { "buy" } else { "sell" };
                require!(
                    r.request_id.as_ref() == Some(&key)
                        && r.idempotency_key.as_ref() == Some(&key)
                        && r.placement_key.as_ref() == Some(&key),
                    "{run} slot {i}: request ID/key/placement binding differs"
                );
                let payload = r.payload.as_ref().ok_or("missing market payload")?;
                require!(
                    r.endpoint.as_deref() == Some("fresh_market")
                        && r.method.as_deref() == Some("POST")
                        && r.path.as_deref() == Some("/v1/orders")
                        && r.side.as_deref() == Some(side_name)
                        && payload["side"] == side_name
                        && payload["symbol"] == "EURUSD"
                        && payload["qty"] == "0.01"
                        && payload["order_type"] == "market"
                        && ["sl", "tp", "stop_price", "limit_price", "expires_at_micros"]
                            .iter()
                            .all(|k| payload[k].is_null())
                        && (payload["time_in_force"].is_null()
                            || payload["time_in_force"] == "gtc"),
                    "{run} slot {i}: unsupported request (fresh plain EURUSD market required)"
                );
                issued += 1;
                returned += u64::from(r.complete_ns.is_some());
                validated += u64::from(ack.is_some());
                client.requests.push(Request { key, side, ack });
            }
            require!(
                reader.fill_buf()?.is_empty(),
                "extra rows after {run} slot count"
            );
            let hash = format!("{:x}", sha.finalize());
            require!(
                summary["ledger_sha256"] == hash
                    && summary["planned"] == planned as u64
                    && summary["issued"] == issued
                    && summary["validated"] == validated
                    && summary["returned"] == returned
                    && summary["http_attempts"] == attempts as u64
                    && summary["dropped"] == dropped
                    && summary["errors"] == planned as u64 - validated - dropped,
                "summary/ledger digest or count mismatch for {run}"
            );
            client.sources.push(json!({"run_id":run,"planned":planned,"issued":issued,"validated":validated,"returned":returned,"ledger_sha256":hash}));
        }
        Ok(client)
    }

    pub fn reconcile(&self, s: &State, aid: AccountId, absent: &BTreeSet<String>) -> Result<Value> {
        let a = s.accounts.get(&aid).ok_or("account missing")?;
        let clients = s.client_orders.get(&aid);
        let (mut orders, mut deals) = (BTreeSet::new(), BTreeSet::new());
        let (mut acked, mut unacked_filled, mut not_found, mut rejected) = (0, 0, 0, 0);
        let mut recorded = 0;
        let mut rejection_codes = std::collections::BTreeMap::<&'static str, usize>::new();
        for key in absent {
            require!(
                !s.idempotency.contains_key(key)
                    && !clients.is_some_and(|m| m.contains_key(&client_id(key))),
                "excluded key present: {key}"
            );
        }
        for r in &self.requests {
            let key = &r.key;
            let cid = client_id(key);
            let lookup = clients.and_then(|m| m.get(&cid));
            let Some(saved) = s.idempotency.get(key) else {
                require!(
                    r.ack.is_none() && lookup.is_none(),
                    "acknowledged key missing or unbound order: {key}"
                );
                not_found += 1;
                continue;
            };
            recorded += 1;
            let payload = command(cid.clone(), r.side);
            require!(
                saved.command_fingerprint == payload.fingerprint()
                    && saved.account_id == Some(aid)
                    && saved.tenant_id == a.tenant_id,
                "{key}: payload or account binding mismatch"
            );
            let resp = &saved.response;
            if let Some(code) = resp.code {
                require!(
                    r.ack.is_none() && resp.deal_id.is_none(),
                    "ACK for rejected request: {key}"
                );
                if let Some(id) = lookup {
                    let o = s.orders.get(id).ok_or("missing rejected order")?;
                    require!(
                        orders.insert(*id)
                            && o.id == *id
                            && o.account_id == aid
                            && o.client_order_id == cid
                            && o.state == OrderState::Rejected
                            && o.reject_code == Some(code)
                            && o.deal_id.is_none(),
                        "unexpected rejected order: {key}"
                    );
                }
                rejected += 1;
                *rejection_codes.entry(code.as_str()).or_default() += 1;
                continue;
            }
            let oid = resp.order_id.ok_or("no saved order ID")?;
            let did = resp.deal_id.ok_or("no saved deal ID")?;
            require!(
                orders.insert(oid) && deals.insert(did) && lookup == Some(&oid),
                "{key}: order/deal ID reused or client index mismatch"
            );
            let o = s.orders.get(&oid).ok_or("missing execution order")?;
            let d = s.deals.get(&did).ok_or("missing execution deal")?;
            require!(
                resp.account_id == Some(aid)
                    && resp.fill_price == Some(d.price)
                    && resp.filled_qty == Some(d.qty)
                    && resp.realized_pnl == Some(d.realized_pnl)
                    && d.id == did
                    && d.order_id == Some(oid)
                    && d.account_id == aid
                    && d.side == r.side
                    && d.symbol_id == EUR
                    && o.id == oid
                    && o.client_order_id == cid
                    && o.deal_id == Some(did)
                    && o.account_id == aid
                    && o.symbol_id == EUR
                    && o.qty == d.qty
                    && o.side == r.side
                    && o.order_type == OrderType::Market
                    && o.state == OrderState::Filled
                    && o.fill_price == Some(d.price)
                    && o.reject_code.is_none()
                    && o.sl.is_none()
                    && o.tp.is_none()
                    && o.limit_price.is_none()
                    && o.stop_price.is_none()
                    && o.parent_order_id.is_none()
                    && o.time_in_force == TimeInForce::Gtc
                    && !o.triggered
                    && o.expires_at_micros.is_none(),
                "{key}: durable market order/deal or saved result mismatch"
            );
            if let Some(ack) = &r.ack {
                require!(
                    ack.order == oid.get()
                        && ack.deal == did.get()
                        && order_hash(o, d)? == ack.digest,
                    "{key}: ACK IDs or OrderView digest differ"
                );
                acked += 1;
            } else {
                unacked_filled += 1;
            }
        }
        require!(
            s.orders.len() == orders.len()
                && s.deals.len() == deals.len()
                && s.client_orders.values().map(|m| m.len()).sum::<usize>() == orders.len(),
            "unexplained/missing orders, deals, or duplicate client index"
        );
        require!(
            s.idempotency.contains_key("seed:open")
                && s.idempotency.contains_key("seed:deposit")
                && s.idempotency.len() == 2 + recorded,
            "unexpected/missing persisted request keys outside native slots and setup"
        );
        require!(
            s.next_order_id == orders.len() as u64 + 1 && s.next_deal_id == deals.len() as u64 + 1,
            "allocator counter mismatch"
        );
        Ok(
            json!({"successful_acks_verified":acked,"committed_without_validated_ack":unacked_filled,"unacked_without_committed_result":not_found,"unacked_committed_rejection":rejected,"persisted_rejection_codes":rejection_codes,"unissued_or_dropped":self.skipped,"orders":orders.len(),"deals":deals.len()}),
        )
    }
}

pub fn client_id(key: &str) -> String {
    format!("web-{}", &digest(key.as_bytes())[..12])
}
pub fn command(cid: String, side: Side) -> Command {
    Command::PlaceOrderV2 {
        client_order_id: cid,
        symbol_id: EUR,
        side,
        order_type: OrderType::Market,
        qty: Qty::try_new(1, 2).expect("constant 0.01"),
        time_in_force: TimeInForce::Gtc,
        sl: None,
        tp: None,
        limit_price: None,
        stop_price: None,
        expires_at_micros: None,
    }
}

// Independent projection of the compact sorted OrderView observed by the native client. Market
// fills are immutable; comparing current OrderView digests would be wrong for mutable limits.
pub fn order_hash(o: &Order, d: &Deal) -> Result<String> {
    let mut v = json!({"order_id":o.id,"client_order_id":o.client_order_id,"symbol_id":o.symbol_id,"symbol":"EURUSD","side":o.side,"order_type":o.order_type,"qty":o.qty.to_string(),"state":o.state,"limit_price":null,"stop_price":null,"time_in_force":o.time_in_force,"expires_at_micros":null,"triggered":o.triggered,"triggered_ts_micros":o.triggered_ts_micros.map(|t|t.as_micros()),"updated_ts_micros":o.updated_ts_micros.map(|t|t.as_micros()),"fill_price":d.price.to_string(),"slippage":d.slippage.map(|p|p.to_string()),"sl":null,"tp":null,"parent_order_id":null,"deal_id":d.id,"reject_code":null,"realized_pnl":d.realized_pnl.to_string(),"created_ts_micros":o.created_ts_micros.as_micros()});
    v.sort_all_objects();
    Ok(digest(&serde_json::to_vec(&v)?))
}

pub fn verify_audit(s: &State, audit: &AuditExport) -> Result<usize> {
    let mut deals = s.deals.values();
    let mut n = 0;
    for rec in &audit.records {
        if let Some(row) = &rec.deal {
            let d = deals.next().ok_or("extra audited deal")?;
            require!(
                rec.account_id == Some(d.account_id.get())
                    && rec.ts_micros == d.ts_micros.as_micros()
                    && row.deal_id == d.id
                    && row.order_id == d.order_id
                    && row.side == d.side
                    && row.symbol_id == d.symbol_id
                    && row.price == d.price
                    && row.qty == d.qty
                    && row.realized_pnl == d.realized_pnl
                    && row.commission == d.commission
                    && row.requested_price == d.requested_price
                    && row.slippage == d.slippage,
                "audit/core mismatch for deal {}",
                d.id
            );
            n += 1;
        }
    }
    Ok(n)
}
