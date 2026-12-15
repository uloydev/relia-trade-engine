use relia_core::{Command, CommandEnvelope, OrderType, Side, State, SymbolSpec, COMMAND_VERSION};
use relia_testkit::{apply_stream, replay, snapshot_tail_replay, state_hash, Step};
use relia_types::{AccountId, GroupId, Money, Price, Qty, ShardId, SymbolId, TenantId};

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
        trading_open: true,
        frozen: false,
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
