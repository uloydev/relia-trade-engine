//! Broker-core performance suites with fixed-bucket histograms and JSON output.

use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;
use std::time::Instant;

use openraft::storage::RaftStateMachine;
use relia_api::{ApiError, Backend, DepositRequest, LoginRequest};
use relia_core::{
    apply_command, Account, AccountStatus, Command, CommandEnvelope, CommandResponse, Deal,
    IdempotencyRecord, Order, OrderState, OrderType, Position, Side, State, TimeInForce,
    COMMAND_VERSION, MONEY_SCALE,
};
use relia_node::seed::{demo_symbols, quote_bases, synthetic_quote};
use relia_node::{DemoSeed, NodeConfig, NodeService, SystemClock};
use relia_store::{
    CoreStateMachine, LogCommand, MetaStore, PersistedMeta, RecordType, Wal, WalEntry,
};
use relia_types::{
    AccountId, DealId, GroupId, Money, OrderId, Price, Qty, Seq, ShardId, SymbolId, TenantId,
    Timestamp,
};
use serde_json::{json, Value};

const BUCKETS_US: &[u64] = &[
    1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000,
    200_000, 500_000, 1_000_000, 2_000_000, 5_000_000,
];

struct Histogram {
    bucket_counts: Vec<u64>,
    overflow: u64,
}

impl Histogram {
    fn new() -> Self {
        Self {
            bucket_counts: vec![0; BUCKETS_US.len()],
            overflow: 0,
        }
    }

    fn record(&mut self, micros: u64) {
        match BUCKETS_US.iter().position(|bound| micros <= *bound) {
            Some(index) => self.bucket_counts[index] += 1,
            None => self.overflow += 1,
        }
    }

    fn to_json(&self) -> Value {
        let mut cumulative = 0u64;
        let mut buckets = Vec::new();
        for (index, bound) in BUCKETS_US.iter().enumerate() {
            cumulative += self.bucket_counts[index];
            buckets.push(json!({"le_us": bound, "count": cumulative}));
        }
        json!({"buckets": buckets, "overflow": self.overflow})
    }
}

fn percentile(sorted: &[u64], numerator: usize, denominator: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let index = (sorted.len() - 1) * numerator / denominator;
    sorted[index.min(sorted.len() - 1)]
}

fn suite_json(suite: &str, durations: &[u64], stages: Value, notes: Option<&str>) -> Value {
    let mut sorted = durations.to_vec();
    sorted.sort_unstable();
    let count = sorted.len() as u64;
    let sum: u128 = sorted.iter().map(|value| u128::from(*value)).sum();
    let mean = if count == 0 {
        0
    } else {
        u64::try_from(sum / u128::from(count)).unwrap_or(u64::MAX)
    };
    let mut histogram = Histogram::new();
    for value in &sorted {
        histogram.record(*value);
    }
    let p50 = percentile(&sorted, 50, 100);
    let p99 = percentile(&sorted, 99, 100);
    let p999 = percentile(&sorted, 999, 1_000);
    let max = sorted.last().copied().unwrap_or(0);
    let mut value = json!({
        "suite": suite,
        "count": count,
        "p50_us": p50,
        "p99_us": p99,
        "p999_us": p999,
        "max_us": max,
        "mean_us": mean,
        "histogram": histogram.to_json(),
        "stages": stages,
    });
    if let Some(note) = notes {
        if let Some(object) = value.as_object_mut() {
            object.insert("notes".into(), Value::String(note.into()));
        }
    }
    value
}

fn shard() -> ShardId {
    ShardId::new(0)
}

fn seeded_state() -> State {
    let mut state = State::new(shard());
    for spec in demo_symbols() {
        assert!(state.add_symbol(spec));
    }
    state
}

fn envelope(
    seq: &mut u64,
    payload: Command,
    key: &str,
    account_id: Option<AccountId>,
    ts: u64,
) -> CommandEnvelope {
    let id = *seq;
    *seq += 1;
    CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: format!("perf-{id}"),
        idempotency_key: key.into(),
        tenant_id: TenantId::new(1),
        shard_id: shard(),
        account_id,
        issued_at_micros: ts,
        payload,
    }
}

fn setup_account(state: &mut State, seq: &mut u64, ts: u64, deposit: &str) -> AccountId {
    let open = envelope(
        seq,
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(1),
        },
        "perf:open",
        None,
        ts,
    );
    let opened = apply_command(state, &open, Timestamp::from_micros(ts), 1);
    let account_id = opened.response.account_id.expect("account open rejected");
    let deposit = envelope(
        seq,
        Command::Deposit {
            amount: Money::parse(deposit, MONEY_SCALE).unwrap(),
            currency: "USD".into(),
            reference: "perf".into(),
        },
        "perf:deposit",
        Some(account_id),
        ts,
    );
    let deposited = apply_command(state, &deposit, Timestamp::from_micros(ts), 1);
    assert!(deposited.response.is_ok(), "deposit rejected");
    let base = quote_bases()
        .into_iter()
        .find(|b| b.symbol_id == SymbolId::new(1001))
        .expect("EURUSD base");
    let (bid, ask, source_ts) = synthetic_quote(&base, 1, ts);
    let quote = envelope(
        seq,
        Command::RecordQuote {
            symbol_id: SymbolId::new(1001),
            bid,
            ask,
            quote_seq: 1,
            source_ts_micros: source_ts,
            accepted: true,
        },
        "",
        None,
        ts,
    );
    let quoted = apply_command(state, &quote, Timestamp::from_micros(ts), 1);
    assert!(quoted.response.is_ok(), "quote rejected");
    account_id
}

fn orders_apply() -> Result<Value, Box<dyn Error>> {
    let ts = 1_000_000_000u64;
    let mut seq = 0u64;
    let mut state = seeded_state();
    let account_id = setup_account(&mut state, &mut seq, ts, "1000000.00");
    let qty = Qty::parse("0.10", 2)?;
    let mut durations = Vec::with_capacity(1_000);
    let mut at = ts;
    for index in 0..1_000u64 {
        at += 1_000;
        let side = if index % 2 == 0 {
            Side::Sell
        } else {
            Side::Buy
        };
        let order = envelope(
            &mut seq,
            Command::PlaceOrder {
                client_order_id: format!("perf-{index}"),
                symbol_id: SymbolId::new(1001),
                side,
                order_type: OrderType::Market,
                qty,
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
            },
            &format!("perf:order:{index}"),
            Some(account_id),
            at,
        );
        let started = Instant::now();
        let outcome = apply_command(&mut state, &order, Timestamp::from_micros(at), 1);
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
        if let Some(code) = outcome.response.code {
            return Err(format!("order {index} rejected: {code}").into());
        }
    }
    Ok(suite_json(
        "orders_apply",
        &durations,
        json!({}),
        Some("1000 market orders applied in memory; no WAL or network."),
    ))
}

fn pending_trigger() -> Result<Value, Box<dyn Error>> {
    let ts = 1_000_000_000u64;
    let mut seq = 0u64;
    let mut state = seeded_state();
    let account_id = setup_account(&mut state, &mut seq, ts, "1000000.00");
    let symbol_id = SymbolId::new(1001);
    let qty = Qty::parse("0.01", 2)?;
    let tick = relia_types::Price::parse("0.00001", 5)?;
    let top_limit = relia_types::Price::parse("1.08420", 5)?;
    let seeded_orders = 4_000u64;
    // Seed thousands of non-marketable buy limit orders below the current ask.
    for index in 0..seeded_orders {
        let minor = top_limit.minor() - i64::try_from(index)? * tick.minor();
        let limit = relia_types::Price::try_new(minor, 5)?;
        let order = envelope(
            &mut seq,
            Command::PlaceOrderV2 {
                client_order_id: format!("pending-perf-{index}"),
                symbol_id,
                side: Side::Buy,
                order_type: OrderType::Limit,
                qty,
                limit_price: Some(limit),
                stop_price: None,
                sl: None,
                tp: None,
                time_in_force: relia_core::TimeInForce::Gtc,
                expires_at_micros: None,
            },
            &format!("pending-perf:order:{index}"),
            Some(account_id),
            ts,
        );
        let outcome = apply_command(&mut state, &order, Timestamp::from_micros(ts), 1);
        if let Some(code) = outcome.response.code {
            return Err(format!("pending seed {index} rejected: {code}").into());
        }
    }
    let seeded_pending = state
        .orders
        .values()
        .filter(|o| o.order_type == OrderType::Limit && o.state == relia_core::OrderState::Pending)
        .count();
    assert!(seeded_pending >= 3_000);

    // Each descending quote triggers the next ~10 orders that are now marketable.
    let mut durations = Vec::with_capacity(200);
    let mut at = ts;
    let mut ask_minor = relia_types::Price::parse("1.08415", 5)?.minor();
    let step = tick.minor() * 10;
    let spread = tick.minor() * 12;
    for quote_seq in 2..202u64 {
        at += 1_000;
        let ask = relia_types::Price::try_new(ask_minor, 5)?;
        let bid = relia_types::Price::try_new(ask_minor - spread, 5)?;
        ask_minor -= step;
        let quote = envelope(
            &mut seq,
            Command::RecordQuote {
                symbol_id,
                bid,
                ask,
                quote_seq,
                source_ts_micros: at,
                accepted: true,
            },
            "",
            None,
            at,
        );
        let started = Instant::now();
        let outcome = apply_command(&mut state, &quote, Timestamp::from_micros(at), 1);
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
        if outcome.response.code.is_some() {
            return Err("pending trigger quote rejected".into());
        }
    }
    let remaining_pending = state
        .orders
        .values()
        .filter(|o| o.order_type == OrderType::Limit && o.state == relia_core::OrderState::Pending)
        .count();
    Ok(suite_json(
        "pending_trigger",
        &durations,
        json!({
            "seeded_orders": seeded_orders,
            "seeded_pending": seeded_pending,
            "remaining_pending": remaining_pending,
            "triggered_subset": seeded_pending.saturating_sub(remaining_pending),
            "orders_per_quote_approx": 10
        }),
        Some("4000 pending limit orders seeded; 200 quotes each trigger a subset in FIFO order."),
    ))
}

fn valuation() -> Result<Value, Box<dyn Error>> {
    let ts = 1_000_000_000u64;
    let mut state = seeded_state();
    let symbol_id = SymbolId::new(1001);
    let base = quote_bases()
        .into_iter()
        .find(|b| b.symbol_id == symbol_id)
        .ok_or("missing EURUSD base")?;
    let (bid, ask, source_ts) = synthetic_quote(&base, 1, ts);
    state.quotes.insert(
        symbol_id,
        relia_core::QuoteState {
            symbol_id,
            bid,
            ask,
            quote_seq: 1,
            source_ts_micros: Timestamp::from_micros(source_ts),
            last_update_micros: Timestamp::from_micros(ts),
        },
    );
    let qty = Qty::parse("1.00", 2)?;
    let entry = relia_types::Price::parse("1.08433", 5)?;
    let mark = bid;
    let pnl = relia_core::unrealized_pnl(entry, mark, qty, 100_000, MONEY_SCALE)?;
    let margin = Money::parse("1084.21", MONEY_SCALE)?;
    for id in 1..=10_000u64 {
        let account_id = AccountId::new(id);
        let mut positions = BTreeMap::new();
        positions.insert(
            symbol_id,
            Position {
                account_id,
                symbol_id,
                qty,
                entry_price: entry,
                last_price: mark,
                unrealized_pnl: pnl,
                required_margin: margin,
            },
        );
        let zero = Money::zero(MONEY_SCALE)?;
        state.accounts.insert(
            account_id,
            Account {
                id: account_id,
                tenant_id: TenantId::new(1),
                group_id: GroupId::new(1),
                currency: "USD".into(),
                leverage: 100,
                status: AccountStatus::Active,
                balance: Money::parse("100000.00", MONEY_SCALE)?,
                credit: zero,
                floating_pnl: zero,
                used_margin: zero,
                equity: zero,
                free_margin: zero,
                margin_level_bps: None,
                positions,
            },
        );
        state.recompute_account(account_id);
    }
    state.rebuild_position_holders();
    let mut seq = 0u64;
    let mut at = ts;
    // Warm up one quote tick.
    at += 1_000;
    let (warm_bid, warm_ask, warm_source) = synthetic_quote(&base, 2, at);
    let warm = envelope(
        &mut seq,
        Command::RecordQuote {
            symbol_id,
            bid: warm_bid,
            ask: warm_ask,
            quote_seq: 2,
            source_ts_micros: warm_source,
            accepted: true,
        },
        "",
        None,
        at,
    );
    apply_command(&mut state, &warm, Timestamp::from_micros(at), 1);
    let mut durations = Vec::with_capacity(10);
    for quote_seq in 3..=12u64 {
        at += 1_000;
        let (next_bid, next_ask, next_source) = synthetic_quote(&base, quote_seq, at);
        let quote = envelope(
            &mut seq,
            Command::RecordQuote {
                symbol_id,
                bid: next_bid,
                ask: next_ask,
                quote_seq,
                source_ts_micros: next_source,
                accepted: true,
            },
            "",
            None,
            at,
        );
        let started = Instant::now();
        let outcome = apply_command(&mut state, &quote, Timestamp::from_micros(at), 1);
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
        if outcome.response.code.is_some() {
            return Err("valuation tick rejected".into());
        }
    }
    Ok(suite_json(
        "valuation",
        &durations,
        json!({}),
        Some("10k open positions revalued by one symbol quote tick per sample."),
    ))
}

fn replay() -> Result<Value, Box<dyn Error>> {
    let start_ts = 1_000_000_000u64;
    let mut seq = 0u64;
    let mut steps: Vec<(CommandEnvelope, u64)> = Vec::with_capacity(10_000);
    steps.push((
        envelope(
            &mut seq,
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            "perf:open",
            None,
            start_ts,
        ),
        start_ts,
    ));
    steps.push((
        envelope(
            &mut seq,
            Command::Deposit {
                amount: Money::parse("1000000.00", MONEY_SCALE)?,
                currency: "USD".into(),
                reference: "perf".into(),
            },
            "perf:deposit",
            Some(AccountId::new(1)),
            start_ts,
        ),
        start_ts,
    ));
    let base = quote_bases()
        .into_iter()
        .find(|b| b.symbol_id == SymbolId::new(1001))
        .ok_or("missing EURUSD base")?;
    let (bid, ask, source_ts) = synthetic_quote(&base, 1, start_ts);
    steps.push((
        envelope(
            &mut seq,
            Command::RecordQuote {
                symbol_id: SymbolId::new(1001),
                bid,
                ask,
                quote_seq: 1,
                source_ts_micros: source_ts,
                accepted: true,
            },
            "",
            None,
            start_ts,
        ),
        start_ts,
    ));
    let qty = Qty::parse("0.01", 2)?;
    for index in 0..9_997u64 {
        let at = start_ts + 100 * (index + 3);
        let side = if index % 2 == 0 {
            Side::Buy
        } else {
            Side::Sell
        };
        steps.push((
            envelope(
                &mut seq,
                Command::PlaceOrder {
                    client_order_id: format!("replay-{index}"),
                    symbol_id: SymbolId::new(1001),
                    side,
                    order_type: OrderType::Market,
                    qty,
                    limit_price: None,
                    stop_price: None,
                    sl: None,
                    tp: None,
                },
                &format!("perf:replay:{index}"),
                Some(AccountId::new(1)),
                at,
            ),
            at,
        ));
    }
    // Warm up on a separate state.
    let mut warm_state = seeded_state();
    for (step, at) in steps.iter().take(100) {
        apply_command(&mut warm_state, step, Timestamp::from_micros(*at), 1);
    }
    let mut state = seeded_state();
    let mut durations = Vec::with_capacity(steps.len());
    for (step, at) in &steps {
        let started = Instant::now();
        let outcome = apply_command(&mut state, step, Timestamp::from_micros(*at), 1);
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
        if outcome.response.code.is_some() {
            return Err(format!("replay command {} rejected", step.command_id).into());
        }
    }
    Ok(suite_json(
        "replay",
        &durations,
        json!({}),
        Some("10k recorded commands replayed into a fresh deterministic state."),
    ))
}

fn wal_append_fsync_batch() -> Result<Value, Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let mut wal = Wal::open(dir.path().join("wal.log"), 0)?;
    let mut next_seq = 1u64;
    let append_batch = |wal: &mut Wal, next_seq: &mut u64| -> Result<(), Box<dyn Error>> {
        let mut batch = Vec::with_capacity(10);
        for _ in 0..10 {
            batch.push(WalEntry::new(
                Seq::new(*next_seq),
                1,
                RecordType::Command,
                vec![7u8; 64],
            ));
            *next_seq += 1;
        }
        wal.append_batch(&batch)?;
        Ok(())
    };
    for _ in 0..5 {
        append_batch(&mut wal, &mut next_seq)?;
    }
    let mut durations = Vec::with_capacity(100);
    for _ in 0..100 {
        let started = Instant::now();
        append_batch(&mut wal, &mut next_seq)?;
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(suite_json(
        "wal_append_fsync_batch",
        &durations,
        json!({"fsync": "included in each batch sample"}),
        Some("100 batches of 10 WAL records with strict fsync per batch."),
    ))
}

fn meta_store_write() -> Result<Value, Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let store = MetaStore::new(dir.path().join("wal.meta"));
    let mut meta = PersistedMeta::default();
    meta.set_vote(1, 1, true);
    store.store(&meta)?;
    let mut durations = Vec::with_capacity(100);
    for index in 1..=100u64 {
        meta.set_committed(index, 1);
        let started = Instant::now();
        store.store(&meta)?;
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(suite_json(
        "meta_store_write",
        &durations,
        json!({"sync": "single-file fsync included"}),
        Some("100 metadata writes with sequence update and durable sync."),
    ))
}

fn wal_read_bounds_case(name: &str, entries_count: u64) -> Result<Value, Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let mut wal = Wal::open(dir.path().join("wal.log"), 0)?;
    let batch: Vec<WalEntry> = (1..=entries_count)
        .map(|seq| WalEntry::new(Seq::new(seq), 1, RecordType::Command, vec![3u8; 64]))
        .collect();
    wal.append_batch(&batch)?;
    let start = entries_count / 2;
    let mut durations = Vec::with_capacity(200);
    for _ in 0..200 {
        let started = Instant::now();
        let found = wal.read_bounds(start..start + 16);
        std::hint::black_box(found);
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(suite_json(
        name,
        &durations,
        json!({"entries": entries_count, "read_window": 16}),
        Some("200 contiguous 16-entry range reads from a populated WAL."),
    ))
}

fn populated_state(n: usize) -> Result<State, Box<dyn Error>> {
    let ts = 1_000_000_000u64;
    let mut seq = 0u64;
    let mut state = seeded_state();
    let account_id = setup_account(&mut state, &mut seq, ts, "1000000.00");
    let symbol_id = SymbolId::new(1001);
    let price = Price::parse("1.08433", 5)?;
    let qty = Qty::parse("0.01", 2)?;
    let commission = Money::parse("0.00", MONEY_SCALE)?;
    let zero = Money::zero(MONEY_SCALE)?;
    let template_command = Command::Deposit {
        amount: Money::parse("1.00", MONEY_SCALE)?,
        currency: "USD".into(),
        reference: "hist".into(),
    };
    let template_fingerprint = template_command.fingerprint();
    for index in 0..n {
        let order_id = OrderId::new(1_000_000 + index as u64);
        state.orders.insert(
            order_id,
            Order {
                id: order_id,
                account_id,
                symbol_id,
                client_order_id: format!("hist-order-{index}"),
                side: Side::Buy,
                order_type: OrderType::Market,
                qty,
                limit_price: None,
                stop_price: None,
                state: OrderState::Filled,
                fill_price: Some(price),
                deal_id: Some(DealId::new(1_000_000 + index as u64)),
                reject_code: None,
                created_ts_micros: Timestamp::from_micros(ts),
                time_in_force: TimeInForce::Gtc,
                expires_at_micros: None,
                triggered: false,
                triggered_ts_micros: None,
                updated_ts_micros: None,
                sl: None,
                tp: None,
                parent_order_id: None,
            },
        );
        let deal_id = DealId::new(1_000_000 + index as u64);
        state.deals.insert(
            deal_id,
            Deal {
                id: deal_id,
                order_id: Some(order_id),
                account_id,
                symbol_id,
                side: Side::Buy,
                qty,
                price,
                commission,
                realized_pnl: zero,
                ts_micros: Timestamp::from_micros(ts),
                requested_price: None,
                slippage: None,
            },
        );
        state.idempotency.insert(
            format!("hist-idem-{index}"),
            IdempotencyRecord {
                tenant_id: TenantId::new(1),
                account_id: Some(account_id),
                command_fingerprint: template_fingerprint,
                response: CommandResponse::accepted(),
            },
        );
    }
    Ok(state)
}

fn state_clone_case(name: &str, n: usize) -> Result<Value, Box<dyn Error>> {
    let state = populated_state(n)?;
    let mut durations = Vec::with_capacity(30);
    for _ in 0..30 {
        let started = Instant::now();
        let cloned = state.clone();
        std::hint::black_box(cloned);
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(suite_json(
        name,
        &durations,
        json!({"orders": n, "deals": n, "idempotency": n}),
        Some("30 full State clones with historical orders, deals, and idempotency entries."),
    ))
}

async fn state_apply_growing() -> Result<Value, Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let initial = populated_state(10_000)?;
    let mut sm = CoreStateMachine::open(dir.path(), 0, initial, None)?;
    let mut seq = 0u64;
    let ts = 2_000_000_000u64;
    let mut durations = Vec::with_capacity(100);
    for index in 0..100u64 {
        let at = ts + index * 1_000;
        let deposit = envelope(
            &mut seq,
            Command::Deposit {
                amount: Money::parse("0.01", MONEY_SCALE)?,
                currency: "USD".into(),
                reference: "grow".into(),
            },
            &format!("perf:grow:{index}"),
            Some(AccountId::new(1)),
            at,
        );
        let payload = LogCommand::new(at, 1, deposit).encode()?;
        let entry = openraft::Entry {
            log_id: openraft::LogId::new(
                openraft::CommittedLeaderId::new(1, relia_store::SINGLE_VOTER_NODE_ID),
                index,
            ),
            payload: openraft::EntryPayload::Normal(payload),
        };
        let started = Instant::now();
        let responses = sm.apply(vec![entry]).await?;
        std::hint::black_box(responses);
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(suite_json(
        "state_apply_growing",
        &durations,
        json!({"historical_orders": 10_000, "historical_deals": 10_000, "historical_idempotency": 10_000}),
        Some("100 CoreStateMachine command applies over a 10k-entry historical state."),
    ))
}

fn api_error(err: ApiError) -> Box<dyn Error> {
    format!("{}: {}", err.code, err.message).into()
}

async fn raft_single_commit() -> Result<Value, Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let seed = DemoSeed {
        email: "perf@relia.local".into(),
        password: "perf-test".into(),
        tenant_id: 1,
    };
    let service =
        NodeService::open(NodeConfig::new(dir.path()), seed, Arc::new(SystemClock)).await?;
    let login = service
        .login(&LoginRequest {
            email: "perf@relia.local".into(),
            password: "perf-test".into(),
        })
        .await
        .map_err(api_error)?;
    let session = service
        .authenticate(&login.token)
        .await
        .map_err(api_error)?;
    let account_id = session.account_ids[0];
    for index in 0..5u64 {
        service
            .deposit(
                &session,
                account_id,
                DepositRequest {
                    amount: "0.01".into(),
                    currency: Some("USD".into()),
                    reference: Some("warm".into()),
                },
                &format!("perf:raft:warm:{index}"),
            )
            .await
            .map_err(api_error)?;
    }
    let mut durations = Vec::with_capacity(100);
    for index in 0..100u64 {
        let started = Instant::now();
        service
            .deposit(
                &session,
                account_id,
                DepositRequest {
                    amount: "0.01".into(),
                    currency: Some("USD".into()),
                    reference: Some("perf".into()),
                },
                &format!("perf:raft:{index}"),
            )
            .await
            .map_err(api_error)?;
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(suite_json(
        "raft_single_commit",
        &durations,
        json!({"commit": "client_write through openraft, WAL fsync included"}),
        Some("Single-voter openraft deposit commit end-to-end."),
    ))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let suites = vec![
        orders_apply()?,
        pending_trigger()?,
        valuation()?,
        replay()?,
        wal_append_fsync_batch()?,
        meta_store_write()?,
        wal_read_bounds_case("wal_read_bounds_1k", 1_000)?,
        wal_read_bounds_case("wal_read_bounds_10k", 10_000)?,
        state_clone_case("state_clone_1k", 1_000)?,
        state_clone_case("state_clone_10k", 10_000)?,
        state_apply_growing().await?,
        raft_single_commit().await?,
    ];
    let hardware = std::env::var("PERF_HARDWARE").unwrap_or_else(|_| "dev".into());
    let cpus = std::env::var("PERF_CPUS").unwrap_or_default();
    let memory_limit_mb = std::env::var("PERF_MEM_MB")
        .ok()
        .and_then(|value| value.parse::<u64>().ok());
    let runner = std::env::var("PERF_RUNNER").unwrap_or_else(|_| "host".into());
    let git_sha = std::env::var("PERF_GIT_SHA").unwrap_or_default();
    let report = json!({
        "hardware": hardware,
        "profile": "release",
        "cpus": cpus,
        "memory_limit_mb": memory_limit_mb,
        "runner": runner,
        "git_sha": git_sha,
        "suites": suites,
    });
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}
