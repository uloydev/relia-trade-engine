//! One logical request per slot. Only successful responses advance a lane's order lifecycle.

use hyper::Method;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

type Check<T> = Result<T, &'static str>;

const SEED: [(u64, &str); 6] = [
    (1001, "EURUSD"),
    (1002, "GBPUSD"),
    (1003, "USDJPY"),
    (1004, "XAUUSD"),
    (1005, "US500"),
    (1006, "BTCUSD"),
];

fn scale(v: &Value) -> Check<u32> {
    v.as_u64()
        .filter(|&n| n <= 18)
        .map(|n| n as u32)
        .ok_or("invalid_scale")
}

fn minor(value: &Value, scale: u32) -> Check<i64> {
    let s = value.as_str().ok_or("invalid_decimal")?;
    let unsigned = s.strip_prefix('-').unwrap_or(s);
    let (whole, frac) = match unsigned.split_once('.') {
        Some((_, "")) => return Err("invalid_decimal"),
        Some(parts) => parts,
        None => (unsigned, ""),
    };
    if whole.is_empty() || frac.len() > scale as usize {
        return Err("invalid_decimal");
    }
    let mut n = 0i128;
    for b in whole.bytes().chain(frac.bytes()) {
        if !b.is_ascii_digit() {
            return Err("invalid_decimal");
        }
        n = n
            .checked_mul(10)
            .and_then(|n| n.checked_add(i128::from(b - b'0')))
            .ok_or("decimal_overflow")?;
    }
    n = n
        .checked_mul(10i128.pow(scale - frac.len() as u32))
        .ok_or("decimal_overflow")?;
    i64::try_from(if unsigned.len() == s.len() { n } else { -n }).map_err(|_| "decimal_overflow")
}

fn positive(value: &Value, scale: u32) -> Check<i64> {
    let n = minor(value, scale)?;
    if n <= 0 {
        return Err("nonpositive_decimal");
    }
    Ok(n)
}

fn positive_id(v: &Value) -> Check<u64> {
    v.as_u64().filter(|&n| n > 0).ok_or("invalid_id")
}

fn offset(base: i64, tick: i64, ticks: i64, scale: u32) -> Check<(i64, String)> {
    let n = tick
        .checked_mul(ticks)
        .and_then(|d| base.checked_add(d))
        .ok_or("price_overflow")?
        .max(1);
    let power = 10i64.pow(scale);
    let price = if scale == 0 {
        n.to_string()
    } else {
        format!(
            "{}.{:0width$}",
            n / power,
            n % power,
            width = scale as usize
        )
    };
    Ok((n, price))
}

fn quote(v: &Value, id: u64, name: &str, scale: u32) -> Check<(i64, i64)> {
    let bid = positive(&v["bid"], scale)?;
    let ask = positive(&v["ask"], scale)?;
    if v["symbol_id"].as_u64() != Some(id)
        || v["symbol"] != name
        || v["stale"] != false
        || ask < bid
    {
        return Err("invalid_quote");
    }
    Ok((bid, ask))
}

#[derive(Debug)]
struct Symbol {
    id: u64,
    name: &'static str,
    price_scale: u32,
    qty_scale: u32,
    qty: String,
    // Buy/sell offsets from the setup snapshot, not from later local-view reads.
    limit: [String; 2],
    modified: [String; 2],
}

/// Seeded registry in server order (the order used by the k6 symbol selector).
#[derive(Debug)]
pub(crate) struct Setup {
    account_id: u64,
    symbols: Vec<Symbol>,
    eurusd: usize,
}

impl Setup {
    pub fn new(account_id: u64, symbols: &Value, quotes: &Value) -> Check<Self> {
        let specs = symbols.as_array().ok_or("invalid_symbols")?;
        let quotes = quotes.as_array().ok_or("invalid_quotes")?;
        if account_id == 0 || specs.len() != SEED.len() || quotes.len() != specs.len() {
            return Err("incomplete_setup");
        }
        let mut symbols = Vec::with_capacity(specs.len());
        for spec in specs {
            let id = positive_id(&spec["symbol_id"])?;
            let &(_, name) = SEED
                .iter()
                .find(|&&(i, name)| i == id && spec["symbol"] == name)
                .ok_or("unexpected_seed_symbol")?;
            if symbols.iter().any(|s: &Symbol| s.id == id) {
                return Err("duplicate_symbol");
            }
            let q = quotes
                .iter()
                .find(|q| q["symbol_id"].as_u64() == Some(id))
                .ok_or("missing_quote")?;
            let price_scale = scale(&spec["price_scale"])?;
            let qty_scale = scale(&spec["qty_scale"])?;
            let tick = positive(&spec["tick_size"], price_scale)?;
            positive(&spec["min_qty"], qty_scale)?;
            let qty = spec["min_qty"]
                .as_str()
                .ok_or("invalid_min_qty")?
                .to_owned();
            let (bid, ask) = quote(q, id, name, price_scale)?;
            let (buy, low) = offset(bid, tick, -500, price_scale)?;
            let (sell, high) = offset(ask, tick, 500, price_scale)?;
            symbols.push(Symbol {
                id,
                name,
                price_scale,
                qty_scale,
                qty,
                limit: [low, high],
                modified: [
                    offset(buy, tick, -5, price_scale)?.1,
                    offset(sell, tick, 5, price_scale)?.1,
                ],
            });
        }
        let eurusd = symbols
            .iter()
            .position(|s| s.name == "EURUSD")
            .ok_or("missing_eurusd")?;
        Ok(Self {
            account_id,
            symbols,
            eurusd,
        })
    }
}

#[derive(Clone, Debug)]
enum Step {
    Market,
    Protected,
    MarketThenReplay,
    Replay(String),
    Limit,
    Modify(u64),
    Cancel(u64),
    Quotes,
    Account,
    Positions,
}

#[derive(Clone, Debug)]
pub(crate) struct Op {
    pub endpoint: &'static str,
    pub method: Method,
    pub path: String,
    pub payload: Value,
    pub key: Option<String>,
    pub placement_key: Option<String>,
    pub request_id: String,
    pub side: Option<&'static str>,
    symbol: usize,
    step: Step,
}

#[derive(Debug)]
pub(crate) struct Ack {
    pub order_id: u64,
    pub deal_id: Option<u64>,
    pub order_sha256: String,
}

#[derive(Debug)]
struct Pending {
    step: Step,
    symbol: usize,
    side: &'static str,
    placement_key: String,
}

#[derive(Debug, Default)]
pub(crate) struct Lane {
    iteration: u32,
    pending: Option<Pending>,
}

impl Lane {
    /// `lane` is one-based, like `__VU`; iteration counts follow-ups as well as fresh selections.
    pub fn next(
        &mut self,
        setup: &Setup,
        markets: bool,
        run: &str,
        lane: u16,
        slot: u32,
    ) -> Check<Op> {
        if lane == 0 {
            return Err("invalid_lane");
        }
        let iter = self.iteration;
        self.iteration = iter.checked_add(1).ok_or("iteration_overflow")?;
        let (step, symbol, side, placement) = if let Some(p) = self.pending.take() {
            (p.step, p.symbol, p.side, Some(p.placement_key))
        } else if markets {
            (Step::Market, setup.eurusd, side_for(slot), None)
        } else {
            let selector = (iter % 100 * 37 + (u32::from(lane) + 1) * 17) % 100;
            let step = match selector {
                0..=35 => Step::Market,
                36..=44 => Step::Protected,
                45..=54 => Step::Limit,
                55..=59 => Step::MarketThenReplay,
                60..=79 => Step::Quotes,
                80..=89 => Step::Account,
                _ => Step::Positions,
            };
            (
                step,
                (iter as usize / 2 + usize::from(lane)) % setup.symbols.len(),
                side_for(iter),
                None,
            )
        };
        let s = &setup.symbols[symbol];
        let idx = usize::from(side == "sell");
        let (endpoint, method, path, payload) = match step {
            Step::Market
            | Step::MarketThenReplay
            | Step::Protected
            | Step::Limit
            | Step::Replay(_) => {
                let mut p =
                    json!({"symbol": s.name, "side": side, "qty": s.qty, "order_type": "market"});
                let name = match step {
                    Step::Limit => {
                        p["order_type"] = json!("limit");
                        p["limit_price"] = json!(s.limit[idx]);
                        p["time_in_force"] = json!("gtc");
                        "fresh_limit"
                    }
                    Step::Protected => {
                        p["sl"] = json!(s.limit[idx]);
                        p["tp"] = json!(s.limit[1 - idx]);
                        "fresh_protected_market"
                    }
                    Step::Replay(_) => "replay",
                    _ => "fresh_market",
                };
                (name, Method::POST, "/v1/orders".into(), p)
            }
            Step::Modify(id) => (
                "modify",
                Method::PATCH,
                format!("/v1/orders/{id}"),
                json!({"limit_price": s.modified[idx]}),
            ),
            Step::Cancel(id) => (
                "cancel",
                Method::DELETE,
                format!("/v1/orders/{id}"),
                Value::Null,
            ),
            Step::Quotes => (
                "local_quotes",
                Method::GET,
                format!("/v1/quotes?symbols={}", s.name),
                Value::Null,
            ),
            Step::Account => (
                "local_account",
                Method::GET,
                format!("/v1/accounts/{}", setup.account_id),
                Value::Null,
            ),
            Step::Positions => (
                "local_positions",
                Method::GET,
                format!("/v1/accounts/{}/positions", setup.account_id),
                Value::Null,
            ),
        };
        let request_id = if matches!(step, Step::Replay(_)) {
            placement.clone().ok_or("missing_replay_key")?
        } else {
            format!("n-{run}-{slot}")
        };
        let write = method != Method::GET;
        let key = write.then(|| request_id.clone());
        Ok(Op {
            endpoint,
            method,
            path,
            payload,
            placement_key: placement.or_else(|| key.clone()),
            key,
            request_id,
            side: write.then_some(side),
            symbol,
            step,
        })
    }

    /// A local-view read has no durable acknowledgement. Only a checked write returns `Some`.
    pub fn accept(&mut self, setup: &Setup, op: &Op, reply: &Value) -> Check<Option<Ack>> {
        let s = &setup.symbols[op.symbol];
        match op.step {
            Step::Quotes => {
                let [q] = reply.as_array().ok_or("invalid_quotes")?.as_slice() else {
                    return Err("invalid_quote_count");
                };
                quote(q, s.id, s.name, s.price_scale)?;
                return Ok(None);
            }
            Step::Account => {
                check_account(setup.account_id, reply)?;
                return Ok(None);
            }
            Step::Positions => {
                check_positions(setup, reply)?;
                return Ok(None);
            }
            _ => {}
        }
        let side = op.side.ok_or("missing_side")?;
        let key = op.placement_key.as_deref().ok_or("missing_placement_key")?;
        let order = reply.get("order").ok_or("missing_order")?;
        let order_id = positive_id(&order["order_id"])?;
        if reply["account"]["account_id"].as_u64() != Some(setup.account_id)
            || order["client_order_id"] != client_order_id(key)
            || order["symbol_id"].as_u64() != Some(s.id)
            || order["symbol"] != s.name
            || order["side"] != side
            || order["qty"] != s.qty
            || order.get("reject_code") != Some(&Value::Null)
        {
            return Err("wrong_order_identity");
        }
        if order["time_in_force"] != "gtc"
            || ["stop_price", "expires_at_micros", "parent_order_id"]
                .iter()
                .any(|f| order.get(*f) != Some(&Value::Null))
            || ["sl", "tp"]
                .iter()
                .any(|f| order.get(*f) != Some(&op.payload[*f]))
        {
            return Err("wrong_order_terms");
        }
        let idx = usize::from(side == "sell");
        let deal_id = match op.step {
            Step::Limit | Step::Modify(_) | Step::Cancel(_) => {
                let (state, price) = match op.step {
                    Step::Modify(id) if id == order_id => ("pending", &s.modified[idx]),
                    Step::Cancel(id) if id == order_id => ("cancelled", &s.modified[idx]),
                    Step::Limit => ("pending", &s.limit[idx]),
                    _ => return Err("wrong_lifecycle_order_id"),
                };
                if order["order_type"] != "limit"
                    || order["state"] != state
                    || order["limit_price"] != *price
                    || ["fill_price", "deal_id"]
                        .iter()
                        .any(|f| order.get(*f) != Some(&Value::Null))
                {
                    return Err("invalid_limit_state");
                }
                None
            }
            _ => {
                if order["state"] != "filled"
                    || order["order_type"] != "market"
                    || order.get("limit_price") != Some(&Value::Null)
                {
                    return Err("invalid_market_fill");
                }
                positive(&order["fill_price"], s.price_scale)?;
                Some(positive_id(&order["deal_id"])?)
            }
        };
        let mut canonical = order.clone();
        canonical.sort_all_objects();
        let order_sha256 = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&canonical).map_err(|_| "order_digest")?)
        );
        let followup = match &op.step {
            Step::MarketThenReplay => Some(Step::Replay(order_sha256.clone())),
            Step::Replay(original) if original != &order_sha256 => return Err("changed_replay"),
            Step::Limit => Some(Step::Modify(order_id)),
            Step::Modify(_) => Some(Step::Cancel(order_id)),
            _ => None,
        };
        self.pending = followup.map(|step| Pending {
            step,
            symbol: op.symbol,
            side,
            placement_key: key.to_owned(),
        });
        Ok(Some(Ack {
            order_id,
            deal_id,
            order_sha256,
        }))
    }
}

fn side_for(i: u32) -> &'static str {
    if i % 2 == 0 {
        "buy"
    } else {
        "sell"
    }
}

fn client_order_id(key: &str) -> String {
    let hash = Sha256::digest(key.as_bytes());
    format!(
        "web-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        hash[0], hash[1], hash[2], hash[3], hash[4], hash[5]
    )
}

fn check_account(id: u64, a: &Value) -> Check<()> {
    if a["account_id"].as_u64() != Some(id) || a["currency"] != "USD" || a["status"] != "active" {
        return Err("wrong_account");
    }
    let balance = minor(&a["balance"], 2)?;
    let credit = minor(&a["credit"], 2)?;
    let floating = minor(&a["floating_pnl"], 2)?;
    let equity = minor(&a["equity"], 2)?;
    let used = minor(&a["used_margin"], 2)?;
    let free = minor(&a["free_margin"], 2)?;
    if used < 0
        || balance
            .checked_add(credit)
            .and_then(|cash| cash.checked_add(floating))
            != Some(equity)
        || equity.checked_sub(used) != Some(free)
    {
        return Err("inconsistent_margin");
    }
    Ok(())
}

fn check_positions(setup: &Setup, reply: &Value) -> Check<()> {
    let mut seen = [false; SEED.len()];
    for p in reply.as_array().ok_or("invalid_positions")? {
        let (i, s) = setup
            .symbols
            .iter()
            .enumerate()
            .find(|(_, s)| p["symbol_id"].as_u64() == Some(s.id) && p["symbol"] == s.name)
            .ok_or("wrong_position_symbol")?;
        if std::mem::replace(&mut seen[i], true)
            || !matches!(p["side"].as_str(), Some("buy" | "sell"))
        {
            return Err("invalid_net_position");
        }
        positive(&p["qty"], s.qty_scale)?;
        positive(&p["entry_price"], s.price_scale)?;
        positive(&p["mark_price"], s.price_scale)?;
    }
    Ok(())
}

#[cfg(test)]
fn seed_views() -> (Value, Value) {
    let mut specs = Vec::new();
    let mut quotes = Vec::new();
    for ((id, name), (price_scale, tick, qty_scale, qty, bid, ask)) in SEED.into_iter().zip([
        (5, "0.00001", 2, "0.01", "1.08421", "1.08433"),
        (5, "0.00001", 2, "0.01", "1.27104", "1.27116"),
        (3, "0.001", 2, "0.01", "149.512", "149.524"),
        (2, "0.01", 2, "0.01", "2350.20", "2350.50"),
        (2, "0.01", 2, "0.01", "5412.25", "5412.50"),
        (2, "0.01", 4, "0.0100", "67250.00", "67255.00"),
    ]) {
        specs.push(json!({"symbol_id":id,"symbol":name,"price_scale":price_scale,"tick_size":tick,"qty_scale":qty_scale,"min_qty":qty}));
        quotes.push(json!({"symbol_id":id,"symbol":name,"bid":bid,"ask":ask,"stale":false}));
    }
    (Value::Array(specs), Value::Array(quotes))
}

#[cfg(test)]
pub(crate) fn test_setup() -> Setup {
    let (specs, quotes) = seed_views();
    Setup::new(1, &specs, &quotes).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order_reply(setup: &Setup, op: &Op) -> Value {
        let s = &setup.symbols[op.symbol];
        let limit = matches!(op.step, Step::Limit | Step::Modify(_) | Step::Cancel(_));
        let mut order = json!({"order_id":123,"deal_id":456,"client_order_id":client_order_id(op.placement_key.as_ref().unwrap()),
            "symbol_id":s.id,"symbol":s.name,"side":op.side,"qty":s.qty,"order_type":"market","state":"filled",
            "fill_price":"100.00","limit_price":null,"time_in_force":"gtc","sl":op.payload["sl"],"tp":op.payload["tp"],
            "parent_order_id":null,"expires_at_micros":null,"stop_price":null,"reject_code":null});
        if limit {
            let idx = usize::from(op.side == Some("sell"));
            order["order_type"] = json!("limit");
            order["state"] = json!(if matches!(op.step, Step::Cancel(_)) {
                "cancelled"
            } else {
                "pending"
            });
            order["limit_price"] = json!(if matches!(op.step, Step::Limit) {
                &s.limit[idx]
            } else {
                &s.modified[idx]
            });
            order["deal_id"] = Value::Null;
            order["fill_price"] = Value::Null;
        }
        json!({"account":{"account_id":1},"order":order})
    }

    #[test]
    fn seed_requires_all_six_and_joins_quotes_by_identity() {
        let (mut specs, mut quotes) = seed_views();
        specs.as_array_mut().unwrap().reverse();
        let setup = Setup::new(1, &specs, &quotes).unwrap();
        assert_eq!(setup.eurusd, 5);
        assert_eq!(setup.symbols[0].limit, ["67245.00", "67260.00"]);
        for (field, bad) in [
            ("stale", json!(true)),
            ("symbol", json!("other")),
            ("symbol_id", json!(1003)),
            ("bid", json!("1.08434")),
            ("ask", json!(1)),
        ] {
            let mut broken = quotes.clone();
            broken[0][field] = bad;
            assert!(Setup::new(1, &specs, &broken).is_err(), "{field}");
        }
        for (field, bad) in [
            ("tick_size", json!("0.001")),
            ("qty_scale", json!(19)),
            ("min_qty", json!("0.0000")),
        ] {
            let mut broken = specs.clone();
            broken[0][field] = bad;
            assert!(Setup::new(1, &broken, &quotes).is_err(), "{field}");
        }
        specs[1] = specs[0].clone();
        assert!(Setup::new(1, &specs, &quotes).is_err());
        quotes.as_array_mut().unwrap().pop();
        assert!(Setup::new(1, &seed_views().0, &quotes).is_err());
    }

    #[test]
    fn exact_decimals_never_round_crossed_quotes_into_agreement() {
        let q = json!({"symbol":"X","symbol_id":1,"stale":false,"bid":"9007199254740993","ask":"9007199254740992"});
        assert!(quote(&q, 1, "X", 0).is_err());
        assert_eq!(minor(&json!("-92233720368547758.08"), 2), Ok(i64::MIN));
        for bad in [
            "92233720368547758.08",
            "0.001",
            "1e2",
            "2.",
            ".2",
            " 1",
            "+1",
            "--1",
        ] {
            assert!(minor(&json!(bad), 2).is_err(), "{bad}");
        }
        assert!(offset(i64::MAX, 1, 500, 0).is_err());
    }

    #[test]
    fn mixed_selector_uses_lane_iterations_including_followups() {
        let setup = test_setup();
        let mut lane = Lane::default();
        let expected = [
            "fresh_market",
            "local_quotes",
            "fresh_market",
            "fresh_limit",
            "modify",
            "cancel",
            "fresh_market",
            "replay",
            "fresh_market",
            "local_quotes",
            "fresh_market",
            "fresh_protected_market",
            "local_quotes",
            "fresh_market",
            "fresh_limit",
            "modify",
            "cancel",
            "local_quotes",
            "fresh_market",
            "fresh_protected_market",
        ];
        for (iter, name) in expected.into_iter().enumerate() {
            let slot = 17 + 3 * iter as u32;
            let op = lane.next(&setup, false, "case", 1, slot).unwrap();
            assert_eq!(op.endpoint, name, "iteration {iter}");
            if iter == 0 {
                assert_eq!(
                    op.payload,
                    json!({"symbol":"GBPUSD","side":"buy","qty":"0.01","order_type":"market"})
                );
            }
            if iter == 3 {
                assert_eq!(op.payload["limit_price"], "150.024");
            }
            if iter == 4 {
                assert_eq!(op.payload, json!({"limit_price":"150.029"}));
            }
            if iter == 11 {
                assert_eq!(op.payload["sl"], "1.08933");
                assert_eq!(op.payload["tp"], "1.07921");
            }
            if op.method == Method::GET {
                assert!(
                    op.side.is_none()
                        && op.key.is_none()
                        && op.placement_key.is_none()
                        && op.payload.is_null()
                );
                let q = seed_views().1[op.symbol].clone();
                assert!(lane.accept(&setup, &op, &json!([q])).unwrap().is_none());
            } else {
                assert_eq!(op.key.as_deref(), Some(op.request_id.as_str()));
                let ack = lane
                    .accept(&setup, &op, &order_reply(&setup, &op))
                    .unwrap()
                    .unwrap();
                assert_eq!(ack.order_id, 123);
                assert_eq!(ack.order_sha256.len(), 64);
                match name {
                    "modify" | "cancel" => {
                        assert_eq!(op.path, "/v1/orders/123");
                        assert_ne!(op.key, op.placement_key);
                        assert!(ack.deal_id.is_none());
                    }
                    "replay" => {
                        assert_eq!(op.request_id, "n-case-35");
                        assert_eq!(ack.deal_id, Some(456));
                    }
                    _ => {
                        assert_eq!(op.key, op.placement_key);
                        assert_eq!(op.request_id, format!("n-case-{slot}"));
                    }
                }
            }
        }
    }

    #[test]
    fn markets_use_global_slot_parity_and_eurusd_not_lane_iteration() {
        let setup = test_setup();
        let mut lane = Lane::default();
        for slot in [17, 79, 80] {
            let op = lane.next(&setup, true, "case", 2, slot).unwrap();
            assert_eq!(op.endpoint, "fresh_market");
            assert_eq!(
                op.payload,
                json!({"symbol":"EURUSD","side":if slot==80 {"buy"} else {"sell"},"qty":"0.01","order_type":"market"})
            );
            assert_eq!(op.path, "/v1/orders");
            assert_eq!(op.method, Method::POST);
            let reply = order_reply(&setup, &op);
            if slot == 17 {
                assert_eq!(reply["order"]["client_order_id"], "web-063fed8bc388");
            }
            for (field, bad) in [
                ("state", json!("pending")),
                ("deal_id", json!(0)),
                ("fill_price", json!(0)),
                ("symbol_id", json!(1002)),
                ("reject_code", json!("NO_MONEY")),
                ("sl", json!("1.00000")),
            ] {
                let mut r = reply.clone();
                r["order"][field] = bad;
                assert!(lane.accept(&setup, &op, &r).is_err(), "{field}");
            }
            let mut wrong = reply.clone();
            wrong["account"]["account_id"] = json!(2);
            assert!(lane.accept(&setup, &op, &wrong).is_err());
            lane.accept(&setup, &op, &reply).unwrap();
        }
    }

    #[test]
    fn replay_retains_request_and_order_digest_but_not_account_snapshot() {
        let setup = test_setup();
        let mut lane = Lane::default();
        let first = lane.next(&setup, false, "r", 14, 4).unwrap();
        let mut reply = order_reply(&setup, &first);
        let ack = lane.accept(&setup, &first, &reply).unwrap().unwrap();
        let replay = lane.next(&setup, false, "r", 14, 99).unwrap();
        assert_eq!(replay.endpoint, "replay");
        assert_eq!(replay.payload, first.payload);
        assert_eq!(replay.key, first.key);
        assert_eq!(replay.request_id, first.request_id);
        assert_eq!(replay.placement_key, first.key);
        for field in ["order_id", "deal_id", "created_ts_micros"] {
            let mut changed = reply.clone();
            changed["order"][field] = json!(900);
            assert_eq!(
                lane.accept(&setup, &replay, &changed).unwrap_err(),
                "changed_replay"
            );
        }
        reply["account"]["balance"] = json!("92.33");
        assert_eq!(
            lane.accept(&setup, &replay, &reply)
                .unwrap()
                .unwrap()
                .order_sha256,
            ack.order_sha256
        );
        assert!(lane.pending.is_none());
    }

    #[test]
    fn bad_placement_or_modification_never_schedules_followup() {
        let setup = test_setup();
        let mut lane = Lane::default();
        let limit = lane.next(&setup, false, "r", 2, 7).unwrap();
        assert_eq!(limit.payload["limit_price"], "149.012");
        let mut reply = order_reply(&setup, &limit);
        reply["order"]["limit_price"] = json!("140.000");
        assert!(lane.accept(&setup, &limit, &reply).is_err());
        assert!(lane.pending.is_none());
        lane.accept(&setup, &limit, &order_reply(&setup, &limit))
            .unwrap();
        let modify = lane.next(&setup, false, "r", 2, 21).unwrap();
        assert_eq!(modify.method, Method::PATCH);
        assert_eq!(modify.placement_key, limit.key);
        let mut reply = order_reply(&setup, &modify);
        reply["order"]["order_id"] = json!(124);
        assert!(lane.accept(&setup, &modify, &reply).is_err());
        assert!(lane.pending.is_none());
        assert_ne!(
            lane.next(&setup, false, "r", 2, 22).unwrap().endpoint,
            "cancel"
        );
    }

    #[test]
    fn local_reads_validate_identity_margin_and_net_positions_not_acks() {
        let setup = test_setup();
        let mut lane = Lane::default();
        let account = lane.next(&setup, false, "r", 4, 0).unwrap();
        assert_eq!(account.endpoint, "local_account");
        assert_eq!(account.path, "/v1/accounts/1");
        let mut a = json!({"account_id":1,"currency":"USD","status":"active","balance":"100.00","credit":"5.00","floating_pnl":"-10.00","equity":"95.00","used_margin":"7.55","free_margin":"87.45"});
        assert!(lane.accept(&setup, &account, &a).unwrap().is_none());
        a["free_margin"] = json!("87.46");
        assert!(lane.accept(&setup, &account, &a).is_err());
        let mut lane = Lane {
            iteration: 7,
            ..Lane::default()
        };
        let pos = lane.next(&setup, false, "r", 1, 1).unwrap();
        assert_eq!(pos.path, "/v1/accounts/1/positions");
        let mut p = json!({"symbol_id":1006,"symbol":"BTCUSD","side":"buy","qty":"0.0100","entry_price":"51000.50","mark_price":"51000.01"});
        for rows in [json!([]), json!([p])] {
            assert!(lane.accept(&setup, &pos, &rows).unwrap().is_none());
        }
        assert!(lane.accept(&setup, &pos, &json!([p, p])).is_err());
        p["symbol_id"] = json!(1001);
        assert!(lane.accept(&setup, &pos, &json!([p])).is_err());
    }
}
