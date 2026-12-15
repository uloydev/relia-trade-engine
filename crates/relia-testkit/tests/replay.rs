use relia_core::{Command, CommandEnvelope, OrderType, Side, State, SymbolSpec, COMMAND_VERSION};
use relia_testkit::{apply_stream, replay, snapshot_tail_replay, state_hash, Step};
use relia_types::{AccountId, GroupId, Money, OrderId, Price, Qty, ShardId, SymbolId, TenantId};

fn env(command: Command, key: &str, account_id: Option<AccountId>, id: &str, ts: u64) -> Step {
    Step {
        command: CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: id.into(),
            idempotency_key: key.into(),
            tenant_id: TenantId::new(1),
            shard_id: ShardId::new(0),
            account_id,
            issued_at_micros: ts,
            payload: command,
        },
        ts_micros: ts,
        term: 3,
    }
}

fn stream() -> (State, Vec<Step>) {
    let mut seed = State::new(ShardId::new(0));
    assert!(seed.add_symbol(SymbolSpec {
        symbol_id: SymbolId::new(1001),
        symbol: "EURUSD".into(),
        display_name: "EUR/USD".into(),
        price_scale: 5,
        tick_size: Price::parse("0.00001", 5).unwrap(),
        qty_scale: 2,
        min_qty: Qty::parse("0.01", 2).unwrap(),
        max_qty: Qty::parse("100.00", 2).unwrap(),
        qty_step: Qty::parse("0.01", 2).unwrap(),
        contract_size: 100_000,
        profit_currency: "USD".into(),
        margin_currency: "USD".into(),
        calendar: relia_core::TradingCalendar::daily_utc_247(),
        frozen: false,
        stops_level_ticks: 0,
        freeze_level_ticks: 0,
        asset_class: relia_core::AssetClass::Fx,
        spread_markup_bps: 0,
        price_rounding: relia_core::PriceRounding::HalfEven,
        execution_profile: relia_core::ExecutionProfile::Market,
        spike_filter: relia_core::SpikeFilterConfig::default(),
        version: 1,
    }));
    let account = AccountId::new(1);
    let steps = vec![
        env(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(7),
            },
            "open",
            None,
            "c-open",
            1_000,
        ),
        env(
            Command::Deposit {
                amount: Money::parse("100000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "deposit",
            Some(account),
            "c-deposit",
            2_000,
        ),
        env(
            Command::RecordQuote {
                symbol_id: SymbolId::new(1001),
                bid: Price::parse("1.08421", 5).unwrap(),
                ask: Price::parse("1.08433", 5).unwrap(),
                quote_seq: 1,
                source_ts_micros: 3_000,
                accepted: true,
            },
            "",
            None,
            "c-quote-1",
            3_000,
        ),
        env(
            Command::PlaceOrder {
                client_order_id: "c-1".into(),
                symbol_id: SymbolId::new(1001),
                side: Side::Buy,
                order_type: OrderType::Market,
                qty: Qty::parse("5.00", 2).unwrap(),
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
            },
            "order-1",
            Some(account),
            "c-order-1",
            4_000,
        ),
        env(
            Command::RecordQuote {
                symbol_id: SymbolId::new(1001),
                bid: Price::parse("1.08521", 5).unwrap(),
                ask: Price::parse("1.08533", 5).unwrap(),
                quote_seq: 2,
                source_ts_micros: 5_000,
                accepted: true,
            },
            "",
            None,
            "c-quote-2",
            5_000,
        ),
        env(
            Command::ClosePosition {
                symbol_id: SymbolId::new(1001),
                qty: None,
            },
            "close-1",
            Some(account),
            "c-close-1",
            6_000,
        ),
    ];
    (seed, steps)
}

#[test]
fn live_and_replayed_state_hashes_match() {
    let (seed, steps) = stream();
    let (live, live_events) = apply_stream(&seed, &steps);
    let replayed = replay(&seed, &steps);
    assert_eq!(state_hash(&live), state_hash(&replayed));
    assert!(!live_events.is_empty());
    let mut seq = 1u64;
    for event in &live_events {
        assert_eq!(event.seq.get(), seq);
        seq += 1;
    }
    assert_eq!(live.last_seq.get(), seq - 1);
    assert_eq!(
        live.accounts[&AccountId::new(1)].balance,
        Money::parse("100440.00", 2).unwrap()
    );
}

#[test]
fn snapshot_plus_tail_hash_matches_full_replay() {
    let (seed, steps) = stream();
    let (full, tail) = snapshot_tail_replay(&seed, &steps, 4);
    assert_eq!(full, tail);
    let one = snapshot_tail_replay(&seed, &steps, 1);
    assert_eq!(one.0, one.1);
    let last = snapshot_tail_replay(&seed, &steps, steps.len());
    assert_eq!(last.0, last.1);
}

#[test]
fn different_input_changes_hash() {
    let (seed, mut steps) = stream();
    let (a, _) = apply_stream(&seed, &steps);
    steps[3].ts_micros = 4_001;
    let (b, _) = apply_stream(&seed, &steps);
    assert_ne!(state_hash(&a), state_hash(&b));
}

fn pending_stream() -> (State, Vec<Step>) {
    let (seed, _) = stream();
    let symbol = SymbolId::new(1001);
    let account = AccountId::new(1);
    let price = |value: &str| Price::parse(value, 5).unwrap();
    let qty = |value: &str| Qty::parse(value, 2).unwrap();
    let steps = vec![
        env(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(7),
            },
            "p-open",
            None,
            "p-open",
            1_000,
        ),
        env(
            Command::Deposit {
                amount: Money::parse("100000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "p-deposit",
            Some(account),
            "p-deposit",
            2_000,
        ),
        env(
            Command::RecordQuote {
                symbol_id: symbol,
                bid: price("1.08421"),
                ask: price("1.08433"),
                quote_seq: 1,
                source_ts_micros: 3_000,
                accepted: true,
            },
            "",
            None,
            "p-quote-1",
            3_000,
        ),
        env(
            Command::PlaceOrderV2 {
                client_order_id: "p-limit".into(),
                symbol_id: symbol,
                side: Side::Buy,
                order_type: OrderType::Limit,
                qty: qty("1.00"),
                limit_price: Some(price("1.08000")),
                stop_price: None,
                sl: None,
                tp: None,
                time_in_force: relia_core::TimeInForce::Gtc,
                expires_at_micros: None,
            },
            "p-order-1",
            Some(account),
            "p-order-1",
            4_000,
        ),
        env(
            Command::PlaceOrderV2 {
                client_order_id: "p-stop".into(),
                symbol_id: symbol,
                side: Side::Buy,
                order_type: OrderType::Stop,
                qty: qty("1.00"),
                limit_price: None,
                stop_price: Some(price("1.09000")),
                sl: None,
                tp: None,
                time_in_force: relia_core::TimeInForce::Gtc,
                expires_at_micros: None,
            },
            "p-order-2",
            Some(account),
            "p-order-2",
            4_100,
        ),
        env(
            Command::PlaceOrderV2 {
                client_order_id: "p-stop-limit".into(),
                symbol_id: symbol,
                side: Side::Buy,
                order_type: OrderType::StopLimit,
                qty: qty("1.00"),
                limit_price: Some(price("1.08500")),
                stop_price: Some(price("1.09000")),
                sl: None,
                tp: None,
                time_in_force: relia_core::TimeInForce::Gtc,
                expires_at_micros: None,
            },
            "p-order-3",
            Some(account),
            "p-order-3",
            4_200,
        ),
        env(
            Command::PlaceOrderV2 {
                client_order_id: "p-cancel".into(),
                symbol_id: symbol,
                side: Side::Buy,
                order_type: OrderType::Limit,
                qty: qty("1.00"),
                limit_price: Some(price("1.07000")),
                stop_price: None,
                sl: None,
                tp: None,
                time_in_force: relia_core::TimeInForce::Gtd,
                expires_at_micros: Some(200_000_000_000),
            },
            "p-order-4",
            Some(account),
            "p-order-4",
            4_300,
        ),
        env(
            Command::ModifyOrder {
                order_id: OrderId::new(1),
                qty: Some(qty("2.00")),
                limit_price: None,
                stop_price: None,
                time_in_force: None,
                expires_at_micros: None,
            },
            "p-modify-1",
            Some(account),
            "p-modify-1",
            4_400,
        ),
        env(
            Command::RecordQuote {
                symbol_id: symbol,
                bid: price("1.09500"),
                ask: price("1.09550"),
                quote_seq: 2,
                source_ts_micros: 5_000,
                accepted: true,
            },
            "",
            None,
            "p-quote-2",
            5_000,
        ),
        env(
            Command::ModifyOrder {
                order_id: OrderId::new(3),
                qty: None,
                limit_price: Some(price("1.10000")),
                stop_price: None,
                time_in_force: None,
                expires_at_micros: None,
            },
            "p-modify-2",
            Some(account),
            "p-modify-2",
            5_100,
        ),
        env(
            Command::CancelOrder {
                order_id: OrderId::new(4),
            },
            "p-cancel-1",
            Some(account),
            "p-cancel-1",
            5_200,
        ),
        env(
            Command::PlaceOrderV2 {
                client_order_id: "p-expire".into(),
                symbol_id: symbol,
                side: Side::Buy,
                order_type: OrderType::Limit,
                qty: qty("1.00"),
                limit_price: Some(price("1.07000")),
                stop_price: None,
                sl: None,
                tp: None,
                time_in_force: relia_core::TimeInForce::Gtd,
                expires_at_micros: Some(7_000),
            },
            "p-order-5",
            Some(account),
            "p-order-5",
            6_000,
        ),
        env(
            Command::Deposit {
                amount: Money::parse("1.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "sweep".into(),
            },
            "p-sweep",
            Some(account),
            "p-sweep",
            7_000,
        ),
    ];
    (seed, steps)
}

#[test]
fn pending_trigger_expiry_modify_cancel_stream_replays_and_snapshots_identically() {
    let (seed, steps) = pending_stream();
    let (live, events) = apply_stream(&seed, &steps);
    let replayed = replay(&seed, &steps);
    assert_eq!(state_hash(&live), state_hash(&replayed));
    let mut seq = 1u64;
    for event in &events {
        assert_eq!(event.seq.get(), seq);
        seq += 1;
    }
    assert_eq!(live.last_seq.get(), seq - 1);
    assert_eq!(
        live.orders[&OrderId::new(1)].state,
        relia_core::OrderState::Pending
    );
    assert_eq!(
        live.orders[&OrderId::new(1)].qty,
        Qty::parse("2.00", 2).unwrap()
    );
    assert_eq!(
        live.orders[&OrderId::new(2)].state,
        relia_core::OrderState::Filled
    );
    assert_eq!(
        live.orders[&OrderId::new(3)].state,
        relia_core::OrderState::Filled
    );
    assert_eq!(
        live.orders[&OrderId::new(4)].state,
        relia_core::OrderState::Cancelled
    );
    assert_eq!(
        live.orders[&OrderId::new(5)].state,
        relia_core::OrderState::Expired
    );
    for split in [0, 4, 8, 10, 12, steps.len()] {
        let (full, tail) = snapshot_tail_replay(&seed, &steps, split);
        assert_eq!(full, tail, "snapshot split {split} diverged");
    }
}

fn protective_stream() -> (State, Vec<Step>) {
    let (seed, _) = stream();
    let symbol = SymbolId::new(1001);
    let account = AccountId::new(1);
    let price = |value: &str| Price::parse(value, 5).unwrap();
    let qty = |value: &str| Qty::parse(value, 2).unwrap();
    let steps = vec![
        env(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(7),
            },
            "protect-open",
            None,
            "protect-open",
            1_000,
        ),
        env(
            Command::Deposit {
                amount: Money::parse("100000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "protect-deposit",
            Some(account),
            "protect-deposit",
            2_000,
        ),
        env(
            Command::RecordQuote {
                symbol_id: symbol,
                bid: price("1.08421"),
                ask: price("1.08433"),
                quote_seq: 1,
                source_ts_micros: 3_000,
                accepted: true,
            },
            "",
            None,
            "protect-quote-1",
            3_000,
        ),
        env(
            Command::PlaceOrderV2 {
                client_order_id: "protect-entry".into(),
                symbol_id: symbol,
                side: Side::Buy,
                order_type: OrderType::Market,
                qty: qty("2.00"),
                limit_price: None,
                stop_price: None,
                sl: Some(price("1.07500")),
                tp: Some(price("1.09500")),
                time_in_force: relia_core::TimeInForce::Gtc,
                expires_at_micros: None,
            },
            "protect-entry",
            Some(account),
            "protect-entry",
            4_000,
        ),
        env(
            Command::PlaceOrderV2 {
                client_order_id: "protect-pending".into(),
                symbol_id: symbol,
                side: Side::Buy,
                order_type: OrderType::Limit,
                qty: qty("1.00"),
                limit_price: Some(price("1.06000")),
                stop_price: None,
                sl: None,
                tp: None,
                time_in_force: relia_core::TimeInForce::Gtc,
                expires_at_micros: None,
            },
            "protect-pending",
            Some(account),
            "protect-pending",
            4_100,
        ),
        env(
            Command::ModifyOrderV2 {
                order_id: OrderId::new(4),
                qty: None,
                limit_price: None,
                stop_price: None,
                time_in_force: None,
                expires_at_micros: None,
                sl: Some(price("1.05000")),
                tp: Some(price("1.08000")),
                clear_sl: false,
                clear_tp: false,
            },
            "protect-modify-pending",
            Some(account),
            "protect-modify-pending",
            4_200,
        ),
        env(
            Command::RecordQuote {
                symbol_id: symbol,
                bid: price("1.08000"),
                ask: price("1.08010"),
                quote_seq: 2,
                source_ts_micros: 5_000,
                accepted: true,
            },
            "",
            None,
            "protect-quote-2",
            5_000,
        ),
        env(
            Command::ClosePosition {
                symbol_id: symbol,
                qty: Some(qty("1.00")),
            },
            "protect-partial",
            Some(account),
            "protect-partial",
            5_200,
        ),
        env(
            Command::RecordQuote {
                symbol_id: symbol,
                bid: price("1.07490"),
                ask: price("1.07500"),
                quote_seq: 3,
                source_ts_micros: 6_000,
                accepted: true,
            },
            "",
            None,
            "protect-quote-3",
            6_000,
        ),
        env(
            Command::CancelOrder {
                order_id: OrderId::new(4),
            },
            "protect-cancel-pending",
            Some(account),
            "protect-cancel-pending",
            6_100,
        ),
    ];
    (seed, steps)
}

#[test]
fn protective_orders_oco_and_partial_close_replay_and_snapshot_identically() {
    let (seed, steps) = protective_stream();
    let (live, events) = apply_stream(&seed, &steps);
    let replayed = replay(&seed, &steps);
    assert_eq!(state_hash(&live), state_hash(&replayed));
    let mut seq = 1u64;
    for event in &events {
        assert_eq!(event.seq.get(), seq);
        seq += 1;
    }
    assert_eq!(live.last_seq.get(), seq - 1);
    // Entry market order is 1, entry TP 2? Entry protective order ids SL/TP are 2 and 3.
    assert_eq!(
        live.orders[&OrderId::new(1)].state,
        relia_core::OrderState::Filled
    );
    assert_eq!(
        live.orders[&OrderId::new(2)].state,
        relia_core::OrderState::Filled
    );
    assert_eq!(
        live.orders[&OrderId::new(3)].state,
        relia_core::OrderState::Cancelled
    );
    assert_eq!(
        live.orders[&OrderId::new(4)].state,
        relia_core::OrderState::Cancelled
    );
    assert_eq!(
        live.orders[&OrderId::new(4)].sl,
        Some(Price::parse("1.05000", 5).unwrap())
    );
    assert_eq!(
        live.orders[&OrderId::new(4)].tp,
        Some(Price::parse("1.08000", 5).unwrap())
    );
    assert!(live
        .accounts
        .get(&AccountId::new(1))
        .unwrap()
        .positions
        .is_empty());
    for split in [0, 4, 5, 7, 8, steps.len()] {
        let (full, tail) = snapshot_tail_replay(&seed, &steps, split);
        assert_eq!(full, tail, "snapshot split {split} diverged");
    }
}
