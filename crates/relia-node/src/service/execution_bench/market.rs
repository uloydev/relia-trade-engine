use super::*;
use openraft::storage::RaftLogStorage;
use relia_core::{AccountStatus, LedgerAccount};
use relia_types::DealId;
use serde_json::Value;
use std::{fmt::Write, time::Instant};

const EURUSD: SymbolId = SymbolId::new(1001);
const ROUND_TRIP_LOSS_CENTS: i64 = 12;

fn qty() -> Qty {
    Qty::try_new(1, 2).unwrap()
}

fn price(ticks: i64) -> Price {
    Price::try_new(ticks, 5).unwrap()
}

fn usd(cents: i64) -> Money {
    Money::try_new(cents, 2).unwrap()
}

fn place(key: &str, side: Side, limit_price: Option<Price>) -> Command {
    Command::PlaceOrderV2 {
        client_order_id: key.into(),
        symbol_id: EURUSD,
        side,
        order_type: if limit_price.is_some() {
            OrderType::Limit
        } else {
            OrderType::Market
        },
        qty: qty(),
        limit_price,
        stop_price: None,
        sl: None,
        tp: None,
        time_in_force: TimeInForce::Gtc,
        expires_at_micros: None,
    }
}

async fn seed_history(svc: &NodeService, session: &Session, id: AccountId, history: usize) {
    let first = svc.state_machine.with_state(|s| s.next_order_id).unwrap();
    let pairs = WRITER_MAX_BATCH_COMMANDS / 2;
    let envelope = |key: &str, cmd| {
        (
            svc.next_command(session.tenant_id, Some(id), key, cmd, TS),
            TS,
        )
    };
    for start in (0..history).step_by(pairs) {
        let end = (start + pairs).min(history);
        let mut batch = Vec::with_capacity((end - start) * 2);
        for i in start..end {
            let key = format!("limit-{i}");
            let oid = OrderId::new(first + i as u64);
            batch.push(envelope(&key, place(&key, Side::Buy, Some(price(108_409)))));
            batch.push(envelope(
                &format!("cancel-{i}"),
                Command::CancelOrder { order_id: oid },
            ));
        }
        let replies = svc.submit_commands(batch).await.unwrap();
        assert_eq!(replies.len(), (end - start) * 2);
        let log = replies[0].1;
        for (j, (r, committed)) in replies.into_iter().enumerate() {
            let oid = OrderId::new(first + (start + j / 2) as u64);
            assert_eq!(committed, log, "setup group split");
            assert!(r.is_ok() && !r.idempotent_replay, "setup {oid}: {r:?}");
            assert_eq!(
                (r.account_id, r.order_id, r.deal_id),
                (Some(id), Some(oid), None)
            );
            assert_eq!(r.fill_price, None);
            assert_eq!(r.balance, (j % 2 == 0).then(demo_initial_deposit));
        }
    }
}

// Outside timing, match every persisted row to its scheduled command, not just table sizes.
fn verify_state(s: &State, id: AccountId, history: usize, count: usize) -> Value {
    let a = &s.accounts[&id];
    assert_eq!(s.accounts.len(), 1);
    assert_eq!(
        (a.currency.as_str(), a.status),
        ("USD", AccountStatus::Active)
    );
    assert!(a.positions.is_empty() && s.position_holders.is_empty() && s.hedge_tickets.is_empty());
    assert!(s.pending_by_symbol.is_empty() && s.expiry_schedule.is_empty());
    let q = &s.quotes[&EURUSD];
    assert_eq!((q.bid, q.ask), (price(108_421), price(108_433)));
    let pnl = -ROUND_TRIP_LOSS_CENTS * (count / 2) as i64;
    let funding = demo_initial_deposit().minor();
    let cash = usd(funding + pnl);
    assert_eq!((a.balance, a.equity, a.free_margin), (cash, cash, cash));
    assert_eq!(
        (a.used_margin, a.floating_pnl, a.credit),
        (usd(0), usd(0), usd(0))
    );
    assert_eq!(a.margin_level_bps, None);
    assert_eq!(s.orders.len(), history + count);
    assert_eq!(s.deals.len(), count);
    assert_eq!(s.next_order_id, (history + count + 1) as u64);
    assert_eq!(s.next_deal_id, (count + 1) as u64);
    let clients = s.client_orders.get(&id);
    assert_eq!(clients.map_or(0, BTreeMap::len), s.orders.len());
    let mut key = String::new();
    for (i, (&oid, o)) in s.orders.iter().enumerate() {
        key.clear();
        assert_eq!(
            (oid.get(), o.id, o.account_id, o.symbol_id),
            (i as u64 + 1, oid, id, EURUSD)
        );
        assert_eq!(
            (o.qty, o.sl, o.tp, o.parent_order_id),
            (qty(), None, None, None)
        );
        assert_eq!(clients.unwrap()[&o.client_order_id], oid);
        if i < history {
            write!(key, "limit-{i}").unwrap();
            assert_eq!(o.client_order_id, key);
            assert_eq!(
                (o.state, o.side, o.order_type),
                (OrderState::Cancelled, Side::Buy, OrderType::Limit)
            );
            assert_eq!(
                (o.limit_price, o.deal_id, o.fill_price),
                (Some(price(108_409)), None, None)
            );
        } else {
            let n = i - history;
            let (side, fill, realized) = if n % 2 == 0 {
                (Side::Buy, q.ask, 0)
            } else {
                (Side::Sell, q.bid, -ROUND_TRIP_LOSS_CENTS)
            };
            let did = DealId::new(n as u64 + 1);
            let d = &s.deals[&did];
            write!(key, "market-{n}").unwrap();
            assert_eq!(o.client_order_id, key);
            assert_eq!(
                (o.state, o.side, o.order_type),
                (OrderState::Filled, side, OrderType::Market)
            );
            assert_eq!((o.deal_id, o.fill_price), (Some(did), Some(fill)));
            assert_eq!(
                (d.id, d.order_id, d.account_id, d.symbol_id),
                (did, Some(oid), id, EURUSD)
            );
            assert_eq!(
                (d.side, d.qty, d.price, d.realized_pnl, d.commission),
                (side, qty(), fill, usd(realized), usd(0))
            );
            let r = &s.idempotency[&key].response;
            assert_eq!(
                (r.order_id, r.deal_id, r.realized_pnl),
                (Some(oid), Some(did), Some(usd(realized)))
            );
        }
    }
    assert_eq!(s.ledger.len(), 1 + count / 2);
    for (i, tx) in s.ledger.iter().enumerate() {
        let (offset, amount) = if i == 0 {
            (LedgerAccount::External, funding)
        } else {
            (LedgerAccount::PositionPnl, -ROUND_TRIP_LOSS_CENTS)
        };
        assert_eq!((tx.account_id, tx.postings.len()), (id, 2));
        for (account, cents) in [(LedgerAccount::ClientCash, amount), (offset, -amount)] {
            assert!(
                tx.postings
                    .iter()
                    .any(|p| p.account == account && p.amount == usd(cents)),
                "wrong postings: {tx:?}"
            );
        }
    }
    // Canonical full core State includes idempotency and indexes but no Raft term or batch metadata.
    json!({"logical_hash":relia_testkit::state_hash(s), "last_seq":s.last_seq.get(), "closed_limits":history,
        "distinct_filled_orders":count, "distinct_deals":s.deals.len(), "ledger_transactions":s.ledger.len(),
        "realized_pnl_cents":pnl, "cash_cents":a.balance.minor(), "open_positions":a.positions.len(), "pending_orders":0})
}

async fn market_run(svc: Arc<NodeService>, history: usize, rate: u32, count: usize) -> Value {
    assert!(
        count > 0 && count.is_multiple_of(2),
        "RELIA_MARKET_COUNT must be positive and even"
    );
    assert!((1..=1_000_000_000).contains(&rate));
    let login = svc
        .login(&LoginRequest {
            email: svc.seed.email.clone(),
            password: svc.seed.password.clone(),
        })
        .await
        .unwrap();
    let session = svc.authenticate(&login.token).await.unwrap();
    let id = login.account_id;
    assert!(session.has_scope("trade"));
    svc.with_state(|s| svc.account_for_session(s, &session, id).map(|_| ()))
        .unwrap();
    let setup = Instant::now();
    seed_history(&svc, &session, id, history).await;
    let history_ms = setup.elapsed().as_millis();
    // Both history sizes start a fresh snapshot interval, not opposite sides of a compaction threshold.
    svc.trigger_snapshot().await.unwrap();
    let (applied, membership) = svc.state_machine.applied().unwrap();
    let before = applied.unwrap().index;
    let target = before.saturating_sub(svc.compaction_keep_entries);
    if target > 0 {
        svc.raft
            .wait(Some(Duration::from_secs(10)))
            .metrics(
                |m| m.purged.is_some_and(|p| p.index >= target),
                "setup purge",
            )
            .await
            .unwrap();
    }
    assert_eq!(
        membership.voter_ids().collect::<Vec<_>>(),
        [SINGLE_VOTER_NODE_ID]
    );
    let start = svc
        .state_machine
        .with_state(|s| verify_state(s, id, history, 0))
        .unwrap();
    let generator = svc.clone();
    let mut key = String::new();
    let inputs = (0..count).map(move |n| {
        key.clear();
        write!(key, "market-{n}").unwrap();
        let side = if n % 2 == 0 { Side::Buy } else { Side::Sell };
        Input {
            envelope: generator.next_command(
                session.tenant_id,
                Some(id),
                &key,
                place(&key, side, None),
                TS,
            ),
            outcome: true,
        }
    });
    let m = &svc.metrics;
    let load = |v: &AtomicU64| v.load(Ordering::Relaxed);
    let batches = load(&m.raft_batch_flushes);
    let commands = load(&m.raft_batch_commands);
    let ok = load(&m.commands_ok);
    let meta = svc.log_store.meta_write_count().unwrap();
    let timing = driver::run(&svc, inputs, rate).await;
    let common = json!({"scenario":"market_fill", "history":history,"offered_per_sec":rate,"count":count,
        "history_setup_ms":history_ms,"accounts":1,"voters":1,"strict_wal":true,"http":false,
        "start":start,"applied_index_before":before});
    let flushes = load(&m.raft_batch_flushes) - batches;
    let raft = svc.raft.metrics();
    let raft = raft.borrow().clone();
    let mut report = json!({"status":"invalid_driver_run", "run":common,"timing":timing,
        "snapshot_index_at_drain":raft.snapshot.map(|id|id.index),"purged_index_at_drain":raft.purged.map(|id|id.index),
        "batch_count":flushes,"queue_depth_at_driver_stop":load(&m.command_queue_depth),
        "last_applied_index_at_driver_stop":load(&m.raft_last_applied)});
    if report["timing"]["complete"] != true {
        // A timed-out writer can still hold the state lock; publish its diagnostics before hashing.
        println!("invalid_driver_diagnostics={report}");
        report["last_observed_logical_hash"] =
            json!(svc.state_machine.with_state(relia_testkit::state_hash).ok());
        return report;
    }

    // Keep the driver record if any post-drain invariant, durable pointer or audit check fails.
    let checks = tokio::spawn(async move {
        let m = &svc.metrics;
        let after = svc.state_machine.applied().unwrap().0.unwrap();
        assert_eq!(flushes, after.index - before);
        assert_eq!(load(&m.raft_batch_commands) - commands, count as u64);
        assert_eq!(load(&m.commands_ok) - ok, count as u64);
        assert_eq!(load(&m.commands_rejected), 0);
        assert_eq!(
            (
                load(&m.command_queue_depth),
                load(&m.margin_calls),
                load(&m.stopouts),
                svc.remote_rpc_calls()
            ),
            (0, 0, 0, 0)
        );
        assert_eq!(
            svc.log_store.clone().read_committed().await.unwrap(),
            Some(after)
        );
        let end = svc
            .state_machine
            .with_state(|s| verify_state(s, id, history, count))
            .unwrap();
        svc.sync_committed_audit().await.unwrap();
        let deals = svc.compliance().last_committed_deal_id().unwrap();
        assert_eq!(deals, count as u64);
        json!({"status":"verified","end":end,"applied_index_after":after.index,
        "avg_commands_per_batch":count as f64/flushes as f64,"reconciled_audit_deals":deals,
        "meta_writes":svc.log_store.meta_write_count().unwrap()-meta})
    })
    .await;
    match checks {
        Ok(Value::Object(verified)) => report.as_object_mut().unwrap().extend(verified),
        Ok(_) => unreachable!(),
        Err(e) => {
            report["status"] = json!("failed_verification");
            report["verification_error"] = json!(e.to_string());
            report["timing"]["avg_completed_inputs_per_sec"] = Value::Null;
        }
    }
    report
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_and_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let svc = open(dir.path()).await;
    let report = market_run(svc.clone(), WRITER_MAX_BATCH_COMMANDS / 2 + 1, 100, 4).await;
    svc.shutdown().await;
    assert_eq!(report["status"], "verified", "{report}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release-only, paced single-voter benchmark on disposable disk"]
async fn durable_market_fills() {
    if cfg!(debug_assertions) {
        panic!("use --release");
    }
    let read = |key, default| match std::env::var(key) {
        Ok(raw) => raw
            .parse::<usize>()
            .unwrap_or_else(|_| panic!("invalid {key}: {raw}")),
        Err(std::env::VarError::NotPresent) => default,
        Err(e) => panic!("{key}: {e}"),
    };
    let (history, rate, count) = (
        read("RELIA_MARKET_HISTORY", 1_000),
        u32::try_from(read("RELIA_MARKET_RATE", 1_000)).unwrap(),
        read("RELIA_MARKET_COUNT", 2_000),
    );
    let dir = tempfile::tempdir().unwrap();
    let fs = std::process::Command::new("stat")
        .args(["-f", "-c", "%T"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(fs.status.success());
    let fs_type = std::str::from_utf8(&fs.stdout).unwrap().trim();
    assert!(
        !matches!(fs_type, "tmpfs" | "ramfs" | "rootfs"),
        "use a disk-backed TMPDIR"
    );
    let diagnostics = std::env::var("RELIA_ACK_DIAGNOSTICS").as_deref() == Ok("1");
    if diagnostics {
        tracing_subscriber::fmt()
            .with_env_filter("relia_ack=info")
            .with_writer(std::io::stderr)
            .try_init()
            .unwrap();
    }
    let svc = open(dir.path()).await;
    let mut report = market_run(svc.clone(), history, rate, count).await;
    svc.shutdown().await;
    if std::env::var("RELIA_MARKET_KEEP_DATA").as_deref() == Ok("1") {
        report["stopped_data_dir"] = json!(dir.keep());
    }
    report["filesystem"] = json!(fs_type);
    report["sampled_ack_stage_traces"] = json!(diagnostics);
    println!("market_report={report}");
    assert_eq!(
        report["status"], "verified",
        "invalid run; see market_report"
    );
}
