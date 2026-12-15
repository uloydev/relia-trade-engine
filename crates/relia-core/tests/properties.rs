use proptest::prelude::*;
use relia_core::{
    apply_command, margin_level_bps, ChallengePhase, ChallengeRules, Command, CommandEnvelope,
    EventEnvelope, EventPayload, LedgerAccount, OrderState, OrderType, RuleCode, Side, State,
    SymbolSpec, TimeInForce, COMMAND_VERSION, MONEY_SCALE,
};
use relia_types::{
    AccountId, ChallengeId, ErrorCode, GroupId, Money, OrderId, Price, Qty, Seq, ShardId, SymbolId,
    TenantId, Timestamp,
};

const SYMBOL: SymbolId = SymbolId::new(1001);
const SHARD: ShardId = ShardId::new(0);

fn spec() -> SymbolSpec {
    SymbolSpec {
        symbol_id: SYMBOL,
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
    }
}

fn seeded_state() -> State {
    let mut state = State::new(SHARD);
    assert!(state.add_symbol(spec()));
    state
}

fn envelope(
    payload: Command,
    key: &str,
    account_id: Option<AccountId>,
    command_id: &str,
    ts: u64,
) -> CommandEnvelope {
    CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: command_id.into(),
        idempotency_key: key.into(),
        tenant_id: TenantId::new(1),
        shard_id: SHARD,
        account_id,
        issued_at_micros: ts,
        payload,
    }
}

fn divide_half_even(numerator: i128, denominator: i128) -> i128 {
    let negative = numerator < 0;
    let magnitude = numerator.unsigned_abs();
    let den = denominator.unsigned_abs();
    let quotient = magnitude / den;
    let remainder = magnitude % den;
    let rounded = if remainder * 2 > den || (remainder * 2 == den && quotient % 2 == 1) {
        quotient + 1
    } else {
        quotient
    };
    let signed = rounded as i128;
    if negative {
        -signed
    } else {
        signed
    }
}

fn assert_ledger_and_cache(state: &State) {
    for txn in &state.ledger {
        let sum: i128 = txn
            .postings
            .iter()
            .map(|p| i128::from(p.amount.minor()))
            .sum();
        assert_eq!(sum, 0, "unbalanced ledger transaction {:?}", txn.txn_id);
    }
    for (account_id, account) in &state.accounts {
        let cash: i128 = state
            .ledger
            .iter()
            .filter(|txn| txn.account_id == *account_id)
            .flat_map(|txn| txn.postings.iter())
            .filter(|p| p.account == LedgerAccount::ClientCash)
            .map(|p| i128::from(p.amount.minor()))
            .sum();
        assert_eq!(
            cash,
            i128::from(account.balance.minor()),
            "client cash mismatch"
        );
        let floating: i128 = account
            .positions
            .values()
            .map(|p| i128::from(p.unrealized_pnl.minor()))
            .sum();
        let used: i128 = account
            .positions
            .values()
            .map(|p| i128::from(p.required_margin.minor()))
            .sum();
        assert_eq!(floating, i128::from(account.floating_pnl.minor()));
        assert_eq!(used, i128::from(account.used_margin.minor()));
        let equity =
            i128::from(account.balance.minor()) + i128::from(account.credit.minor()) + floating;
        assert_eq!(equity, i128::from(account.equity.minor()));
        let free = equity - used;
        assert_eq!(free, i128::from(account.free_margin.minor()));
        let expected_level = margin_level_bps(account.equity, account.used_margin);
        assert_eq!(expected_level, account.margin_level_bps);
    }
}

fn assert_events_gap_free(events: &[EventEnvelope]) {
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.seq, Seq::new(index as u64 + 1));
        if index > 0 {
            assert!(event.seq > events[index - 1].seq);
        }
    }
}

#[derive(Debug, Clone)]
enum Action {
    Deposit(i64),
    Withdraw(i64),
    Quote {
        bid: i64,
        spread: i64,
    },
    Order {
        side: bool,
        qty: i64,
    },
    StartChallenge {
        profit: i64,
        daily: i64,
        drawdown: i64,
    },
    ResetChallenge,
}

fn action_strategy() -> impl Strategy<Value = Action> {
    prop_oneof![
        2 => (1i64..=1_000_000).prop_map(Action::Deposit),
        1 => (1i64..=100_000).prop_map(Action::Withdraw),
        4 => (100_000i64..=120_000, 1i64..=100).prop_map(|(bid, spread)| Action::Quote { bid, spread }),
        5 => (any::<bool>(), 1i64..=500).prop_map(|(side, qty)| Action::Order { side, qty }),
        1 => (100i64..=10_000, 100i64..=10_000, 100i64..=10_000).prop_map(
            |(profit, daily, drawdown)| Action::StartChallenge { profit, daily, drawdown }
        ),
        1 => Just(Action::ResetChallenge),
    ]
}

#[derive(Debug, Clone, Copy)]
struct RefPosition {
    qty: i64,
    entry: Option<i64>,
}

impl RefPosition {
    fn apply_fill(&mut self, signed_fill: i64, fill_price: i64) {
        if self.qty == 0 {
            self.qty = signed_fill;
            self.entry = Some(fill_price);
            return;
        }
        let same_direction = (self.qty > 0 && signed_fill > 0) || (self.qty < 0 && signed_fill < 0);
        if same_direction {
            let old_abs = self.qty.abs();
            let fill_abs = signed_fill.abs();
            let old_entry = self.entry.unwrap_or(fill_price);
            let total = old_abs + fill_abs;
            let numerator = i128::from(old_entry) * i128::from(old_abs)
                + i128::from(fill_price) * i128::from(fill_abs);
            self.qty += signed_fill;
            self.entry = Some(divide_half_even(numerator, i128::from(total)) as i64);
            return;
        }
        let remaining = self.qty + signed_fill;
        if remaining == 0 {
            self.qty = 0;
            self.entry = None;
        } else if (self.qty > 0 && remaining > 0) || (self.qty < 0 && remaining < 0) {
            self.qty = remaining;
        } else {
            self.qty = remaining;
            self.entry = Some(fill_price);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn arbitrary_command_streams_preserve_ledger_cache_events_and_netting(
        actions in prop::collection::vec(action_strategy(), 1..=40),
    ) {
        let mut state = seeded_state();
        let mut events = Vec::new();
        let mut ts = 1_000u64;
        let mut key_counter = 0u64;
        let mut command_counter = 0u64;

        let open = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            "open",
            None,
            "cmd-open",
            ts,
        );
        let opened = apply_command(&mut state, &open, Timestamp::from_micros(ts), 1);
        events.extend(opened.events);
        let account_id = opened.response.account_id.unwrap();
        let deposit = envelope(
            Command::Deposit {
                amount: Money::parse("10000000.00", MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "deposit-seed",
            Some(account_id),
            "cmd-deposit-seed",
            ts,
        );
        let deposited = apply_command(&mut state, &deposit, Timestamp::from_micros(ts), 1);
        events.extend(deposited.events);

        let mut quote_seq = 0u64;
        let mut reference = RefPosition { qty: 0, entry: None };
        let mut challenge_id: Option<ChallengeId> = None;

        for action in actions {
            ts += 1_000;
            key_counter += 1;
            command_counter += 1;
            let key = format!("key-{key_counter}");
            let command_id = format!("cmd-{command_counter}");
            let payload = match action {
                Action::Deposit(cents) => Command::Deposit {
                    amount: Money::try_new(cents, MONEY_SCALE).unwrap(),
                    currency: "USD".into(),
                    reference: "p".into(),
                },
                Action::Withdraw(cents) => Command::Withdraw {
                    amount: Money::try_new(cents, MONEY_SCALE).unwrap(),
                    currency: "USD".into(),
                    reference: "p".into(),
                },
                Action::Quote { bid, spread } => {
                    quote_seq += 1;
                    Command::RecordQuote {
                        symbol_id: SYMBOL,
                        bid: Price::try_new(bid, 5).unwrap(),
                        ask: Price::try_new(bid + spread, 5).unwrap(),
                        quote_seq,
                        source_ts_micros: ts,
                        accepted: true,
                    }
                }
                Action::Order { side, qty } => Command::PlaceOrder {
                    client_order_id: format!("client-{command_counter}"),
                    symbol_id: SYMBOL,
                    side: if side { Side::Buy } else { Side::Sell },
                    order_type: OrderType::Market,
                    qty: Qty::try_new(qty, 2).unwrap(),
                    limit_price: None,
                    stop_price: None,
                    sl: None,
                    tp: None,
                },
                Action::StartChallenge {
                    profit,
                    daily,
                    drawdown,
                } => Command::StartChallenge {
                    rules: ChallengeRules {
                        profit_target: Money::try_new(profit, MONEY_SCALE).unwrap(),
                        max_daily_loss: Money::try_new(daily, MONEY_SCALE).unwrap(),
                        max_total_drawdown: Money::try_new(drawdown, MONEY_SCALE).unwrap(),
                        min_trading_days: 0,
                        max_consistency_bps: None,
                    },
                },
                Action::ResetChallenge => match challenge_id {
                    Some(id) => Command::ResetChallenge { challenge_id: id },
                    None => Command::Deposit {
                        amount: Money::try_new(1, MONEY_SCALE).unwrap(),
                        currency: "USD".into(),
                        reference: "noop".into(),
                    },
                },
            };
            let account = match payload {
                Command::OpenAccount { .. } | Command::RecordQuote { .. } => None,
                _ => Some(account_id),
            };
            let env = envelope(payload.clone(), &key, account, &command_id, ts);
            let outcome = apply_command(&mut state, &env, Timestamp::from_micros(ts), 1);
            events.extend(outcome.events.clone());

            if let Command::StartChallenge { .. } = payload {
                if outcome.response.is_ok() {
                    challenge_id = outcome.response.challenge_id;
                }
            }
            if let Command::PlaceOrder { side, qty, .. } = payload {
                if outcome.response.is_ok() {
                    let fill_price = outcome.response.fill_price.unwrap().minor();
                    let signed_fill = qty.minor() * if side == Side::Buy { 1 } else { -1 };
                    reference.apply_fill(signed_fill, fill_price);
                    let position = state.accounts[&account_id].positions.get(&SYMBOL);
                    match (reference.qty, reference.entry) {
                        (0, _) => prop_assert!(position.is_none()),
                        (qty, Some(entry)) => {
                            let position = position.expect("reference position missing");
                            prop_assert_eq!(position.qty.minor(), qty);
                            prop_assert_eq!(position.entry_price.minor(), entry);
                        }
                        _ => prop_assert!(false, "reference entry missing"),
                    }
                }
            }
            assert_events_gap_free(&events);
            assert_eq!(state.last_seq, Seq::new(events.len() as u64));
            assert_ledger_and_cache(&state);
            for challenge in state.challenges.values() {
                if challenge.failed {
                    prop_assert!(!challenge.violated.is_empty());
                    prop_assert!(challenge.reason.is_some());
                }
                if challenge.passed {
                    prop_assert!(!challenge.failed);
                    prop_assert_eq!(challenge.phase, ChallengePhase::Funded);
                }
            }
        }
        let _ = ErrorCode::Internal;
    }

    #[test]
    fn idempotent_duplicate_produces_no_events_and_no_state_change(
        cents in 1i64..=100_000,
        key in "[a-z]{1,8}",
    ) {
        let mut state = seeded_state();
        let open = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            "open-idem",
            None,
            "cmd-open-idem",
            1_000,
        );
        let opened = apply_command(&mut state, &open, Timestamp::from_micros(1_000), 1);
        let account_id = opened.response.account_id.unwrap();
        let deposit = envelope(
            Command::Deposit {
                amount: Money::parse("10000.00", MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "deposit-idem",
            Some(account_id),
            "cmd-deposit-idem",
            2_000,
        );
        apply_command(&mut state, &deposit, Timestamp::from_micros(2_000), 1);
        let command = envelope(
            Command::Deposit {
                amount: Money::try_new(cents, MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "idem".into(),
            },
            &key,
            Some(account_id),
            "cmd-idem",
            3_000,
        );
        let first = apply_command(&mut state, &command, Timestamp::from_micros(3_000), 1);
        prop_assert!(first.response.is_ok());
        let before = state.clone();
        let seq_before = state.last_seq;
        let second = apply_command(&mut state, &command, Timestamp::from_micros(4_000), 1);
        prop_assert!(second.response.idempotent_replay);
        prop_assert!(second.events.is_empty());
        prop_assert!(state == before);
        prop_assert_eq!(state.last_seq, seq_before);
    }

    #[test]
    fn stop_out_and_nbp_keep_ledger_balanced_and_equity_non_negative(
        deposit_cents in 100_000i64..=10_000_000,
        leverage in 1u32..=500,
        qty_minor in 1i64..=100,
        drop_ticks in 1i64..=200_000,
    ) {
        let mut state = seeded_state();
        let open = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage,
                group_id: GroupId::new(1),
            },
            "open-so",
            None,
            "cmd-open-so",
            1_000,
        );
        let account_id = apply_command(&mut state, &open, Timestamp::from_micros(1_000), 1)
            .response
            .account_id
            .unwrap();
        let deposit = envelope(
            Command::Deposit {
                amount: Money::try_new(deposit_cents, MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "deposit-so",
            Some(account_id),
            "cmd-deposit-so",
            2_000,
        );
        apply_command(&mut state, &deposit, Timestamp::from_micros(2_000), 1);
        let quote = envelope(
            Command::RecordQuote {
                symbol_id: SYMBOL,
                bid: Price::parse("1.10000", 5).unwrap(),
                ask: Price::parse("1.10000", 5).unwrap(),
                quote_seq: 1,
                source_ts_micros: 3_000,
                accepted: true,
            },
            "",
            None,
            "cmd-quote-so",
            3_000,
        );
        apply_command(&mut state, &quote, Timestamp::from_micros(3_000), 1);
        let order = envelope(
            Command::PlaceOrder {
                client_order_id: "so-buy".into(),
                symbol_id: SYMBOL,
                side: Side::Buy,
                order_type: OrderType::Market,
                qty: Qty::try_new(qty_minor, 2).unwrap(),
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
            },
            "order-so",
            Some(account_id),
            "cmd-order-so",
            4_000,
        );
        apply_command(&mut state, &order, Timestamp::from_micros(4_000), 1);
        let new_bid = (110_000 - drop_ticks).max(1);
        let drop = envelope(
            Command::RecordQuote {
                symbol_id: SYMBOL,
                bid: Price::try_new(new_bid, 5).unwrap(),
                ask: Price::try_new(new_bid, 5).unwrap(),
                quote_seq: 2,
                source_ts_micros: 5_000,
                accepted: true,
            },
            "",
            None,
            "cmd-drop-so",
            5_000,
        );
        let outcome = apply_command(&mut state, &drop, Timestamp::from_micros(5_000), 1);
        assert_ledger_and_cache(&state);
        let stopout = outcome
            .events
            .iter()
            .any(|e| matches!(e.payload, EventPayload::StopOutExecuted { .. }));
        let nbp = outcome
            .events
            .iter()
            .any(|e| matches!(e.payload, EventPayload::NbpWriteOff { .. }));
        if stopout {
            prop_assert!(state.accounts[&account_id].status == relia_core::AccountStatus::StopOut);
        }
        if nbp {
            prop_assert!(state.accounts[&account_id].equity.minor() >= 0);
            prop_assert!(state.accounts[&account_id].balance.minor() >= 0);
        }
        if stopout && state.risk.nbp_enabled {
            prop_assert!(state.accounts[&account_id].equity.minor() >= 0);
        }
    }

    #[test]
    fn challenge_daily_loss_boundary(limit_cents in 1i64..=1_000, loss_ticks in 0i64..=2_000) {
        let mut state = seeded_state();
        let open = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 500,
                group_id: GroupId::new(1),
            },
            "open-ch",
            None,
            "cmd-open-ch",
            1_000,
        );
        let account_id = apply_command(&mut state, &open, Timestamp::from_micros(1_000), 1)
            .response
            .account_id
            .unwrap();
        let deposit = envelope(
            Command::Deposit {
                amount: Money::parse("100000.00", MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "deposit-ch",
            Some(account_id),
            "cmd-deposit-ch",
            2_000,
        );
        apply_command(&mut state, &deposit, Timestamp::from_micros(2_000), 1);
        let start = envelope(
            Command::StartChallenge {
                rules: ChallengeRules {
                    profit_target: Money::parse("50000.00", MONEY_SCALE).unwrap(),
                    max_daily_loss: Money::try_new(limit_cents, MONEY_SCALE).unwrap(),
                    max_total_drawdown: Money::parse("50000.00", MONEY_SCALE).unwrap(),
                    min_trading_days: 0,
                    max_consistency_bps: None,
                },
            },
            "start-ch",
            Some(account_id),
            "cmd-start-ch",
            3_000,
        );
        let started = apply_command(&mut state, &start, Timestamp::from_micros(3_000), 1);
        let challenge_id = started.response.challenge_id.unwrap();
        let quote = envelope(
            Command::RecordQuote {
                symbol_id: SYMBOL,
                bid: Price::parse("1.10000", 5).unwrap(),
                ask: Price::parse("1.10000", 5).unwrap(),
                quote_seq: 1,
                source_ts_micros: 4_000,
                accepted: true,
            },
            "",
            None,
            "cmd-quote-ch",
            4_000,
        );
        apply_command(&mut state, &quote, Timestamp::from_micros(4_000), 1);
        let order = envelope(
            Command::PlaceOrder {
                client_order_id: "ch-buy".into(),
                symbol_id: SYMBOL,
                side: Side::Buy,
                order_type: OrderType::Market,
                qty: Qty::parse("0.01", 2).unwrap(),
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
            },
            "order-ch",
            Some(account_id),
            "cmd-order-ch",
            5_000,
        );
        apply_command(&mut state, &order, Timestamp::from_micros(5_000), 1);
        let new_bid = 110_000 - loss_ticks;
        let drop = envelope(
            Command::RecordQuote {
                symbol_id: SYMBOL,
                bid: Price::try_new(new_bid, 5).unwrap(),
                ask: Price::try_new(new_bid, 5).unwrap(),
                quote_seq: 2,
                source_ts_micros: 6_000,
                accepted: true,
            },
            "",
            None,
            "cmd-drop-ch",
            6_000,
        );
        apply_command(&mut state, &drop, Timestamp::from_micros(6_000), 1);
        let challenge = &state.challenges[&challenge_id];
        if loss_ticks >= limit_cents {
            prop_assert!(challenge.failed);
            prop_assert!(challenge.violated.contains(&RuleCode::MaxDailyLoss));
        } else {
            prop_assert!(!challenge.failed);
            prop_assert!(!challenge.violated.contains(&RuleCode::MaxDailyLoss));
        }
    }
}

#[test]
fn margin_call_and_stop_out_threshold_boundaries() {
    // Equity exactly 100% of used margin triggers margin call; just above does not.
    let mut state = seeded_state();
    let open = envelope(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(1),
        },
        "open-mc-bound",
        None,
        "cmd-open-mc-bound",
        1_000,
    );
    let account_id = apply_command(&mut state, &open, Timestamp::from_micros(1_000), 1)
        .response
        .account_id
        .unwrap();
    let deposit = envelope(
        Command::Deposit {
            amount: Money::parse("11000.00", MONEY_SCALE).unwrap(),
            currency: "USD".into(),
            reference: "seed".into(),
        },
        "deposit-mc-bound",
        Some(account_id),
        "cmd-deposit-mc-bound",
        2_000,
    );
    apply_command(&mut state, &deposit, Timestamp::from_micros(2_000), 1);
    let quote = envelope(
        Command::RecordQuote {
            symbol_id: SYMBOL,
            bid: Price::parse("1.10000", 5).unwrap(),
            ask: Price::parse("1.10000", 5).unwrap(),
            quote_seq: 1,
            source_ts_micros: 3_000,
            accepted: true,
        },
        "",
        None,
        "cmd-quote-mc-bound",
        3_000,
    );
    apply_command(&mut state, &quote, Timestamp::from_micros(3_000), 1);
    let order = envelope(
        Command::PlaceOrder {
            client_order_id: "mc-bound".into(),
            symbol_id: SYMBOL,
            side: Side::Buy,
            order_type: OrderType::Market,
            qty: Qty::parse("1.00", 2).unwrap(),
            limit_price: None,
            stop_price: None,
            sl: None,
            tp: None,
        },
        "order-mc-bound",
        Some(account_id),
        "cmd-order-mc-bound",
        4_000,
    );
    apply_command(&mut state, &order, Timestamp::from_micros(4_000), 1);
    // Position 1 lot at 1.1 -> used margin 1100.00. Equity 1100.00 = exactly 100%.
    let exact = envelope(
        Command::RecordQuote {
            symbol_id: SYMBOL,
            bid: Price::parse("1.00000", 5).unwrap(),
            ask: Price::parse("1.00000", 5).unwrap(),
            quote_seq: 2,
            source_ts_micros: 5_000,
            accepted: true,
        },
        "",
        None,
        "cmd-exact-mc",
        5_000,
    );
    let outcome = apply_command(&mut state, &exact, Timestamp::from_micros(5_000), 1);
    assert_eq!(state.accounts[&account_id].margin_level_bps, Some(10_000));
    assert!(outcome
        .events
        .iter()
        .any(|e| matches!(e.payload, EventPayload::MarginCallTriggered { .. })));

    // Stop-out boundary: equity exactly 50% of used margin triggers stop-out.
    let mut state = seeded_state();
    let open = envelope(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(1),
        },
        "open-so-bound",
        None,
        "cmd-open-so-bound",
        1_000,
    );
    let account_id = apply_command(&mut state, &open, Timestamp::from_micros(1_000), 1)
        .response
        .account_id
        .unwrap();
    let deposit = envelope(
        Command::Deposit {
            amount: Money::parse("10500.00", MONEY_SCALE).unwrap(),
            currency: "USD".into(),
            reference: "seed".into(),
        },
        "deposit-so-bound",
        Some(account_id),
        "cmd-deposit-so-bound",
        2_000,
    );
    apply_command(&mut state, &deposit, Timestamp::from_micros(2_000), 1);
    let quote = envelope(
        Command::RecordQuote {
            symbol_id: SYMBOL,
            bid: Price::parse("1.10000", 5).unwrap(),
            ask: Price::parse("1.10000", 5).unwrap(),
            quote_seq: 1,
            source_ts_micros: 3_000,
            accepted: true,
        },
        "",
        None,
        "cmd-quote-so-bound",
        3_000,
    );
    apply_command(&mut state, &quote, Timestamp::from_micros(3_000), 1);
    let order = envelope(
        Command::PlaceOrder {
            client_order_id: "so-bound".into(),
            symbol_id: SYMBOL,
            side: Side::Buy,
            order_type: OrderType::Market,
            qty: Qty::parse("1.00", 2).unwrap(),
            limit_price: None,
            stop_price: None,
            sl: None,
            tp: None,
        },
        "order-so-bound",
        Some(account_id),
        "cmd-order-so-bound",
        4_000,
    );
    apply_command(&mut state, &order, Timestamp::from_micros(4_000), 1);
    // Entry 1.10000, 1 lot * 100k: a 0.10000 drop loses 10000.00. Equity is 500.00 and
    // mark-price margin is 1000.00, so margin level is exactly 50% and triggers stop-out.
    let stop = envelope(
        Command::RecordQuote {
            symbol_id: SYMBOL,
            bid: Price::parse("1.00000", 5).unwrap(),
            ask: Price::parse("1.00000", 5).unwrap(),
            quote_seq: 2,
            source_ts_micros: 5_000,
            accepted: true,
        },
        "",
        None,
        "cmd-stop-so-bound",
        5_000,
    );
    let outcome = apply_command(&mut state, &stop, Timestamp::from_micros(5_000), 1);
    assert!(outcome
        .events
        .iter()
        .any(|e| matches!(e.payload, EventPayload::StopOutExecuted { .. })));
    assert_eq!(
        state.accounts[&account_id].status,
        relia_core::AccountStatus::StopOut
    );
    assert_ledger_and_cache(&state);
    assert!(state.accounts[&account_id].equity.minor() >= 0);
}

#[derive(Debug, Clone)]
enum PendingAction {
    PlaceLimit {
        buy: bool,
        qty: i64,
        offset: i64,
    },
    PlaceLimitGtd {
        buy: bool,
        qty: i64,
        offset: i64,
        expiry_offset: u64,
    },
    PlaceStop {
        buy: bool,
        qty: i64,
        offset: i64,
    },
    PlaceStopLimit {
        buy: bool,
        qty: i64,
        stop_offset: i64,
        limit_offset: i64,
    },
    Quote {
        bid: i64,
        spread: i64,
    },
    Modify {
        pick: u64,
        qty: i64,
        offset: i64,
    },
    Cancel {
        pick: u64,
    },
    PlaceProtectedMarket {
        buy: bool,
        qty: i64,
        sl_offset: i64,
        tp_offset: i64,
        both: bool,
    },
    PartialClose {
        qty: i64,
    },
}

fn pending_action_strategy() -> impl Strategy<Value = PendingAction> {
    prop_oneof![
        4 => (any::<bool>(), 1i64..=100, -8000i64..=8000).prop_map(|(buy, qty, offset)| PendingAction::PlaceLimit { buy, qty, offset }),
        2 => (any::<bool>(), 1i64..=100, -8000i64..=8000, 1u64..=40_000).prop_map(|(buy, qty, offset, expiry_offset)| PendingAction::PlaceLimitGtd { buy, qty, offset, expiry_offset }),
        3 => (any::<bool>(), 1i64..=100, -8000i64..=8000).prop_map(|(buy, qty, offset)| PendingAction::PlaceStop { buy, qty, offset }),
        2 => (any::<bool>(), 1i64..=100, -8000i64..=8000, -8000i64..=8000).prop_map(|(buy, qty, stop_offset, limit_offset)| PendingAction::PlaceStopLimit { buy, qty, stop_offset, limit_offset }),
        5 => (105_000i64..=115_000, 1i64..=500).prop_map(|(bid, spread)| PendingAction::Quote { bid, spread }),
        3 => (0u64..=1000, 1i64..=100, -8000i64..=8000).prop_map(|(pick, qty, offset)| PendingAction::Modify { pick, qty, offset }),
        2 => (0u64..=1000).prop_map(|pick| PendingAction::Cancel { pick }),
        3 => (any::<bool>(), 1i64..=100, -3000i64..=-100, 100i64..=3000, any::<bool>()).prop_map(|(buy, qty, sl_offset, tp_offset, both)| {
            PendingAction::PlaceProtectedMarket {
                buy,
                qty,
                sl_offset: if buy { sl_offset } else { -sl_offset },
                tp_offset: if buy { tp_offset } else { -tp_offset },
                both,
            }
        }),
        2 => (1i64..=100).prop_map(|qty| PendingAction::PartialClose { qty }),
    ]
}

fn assert_pending_indexes(state: &State) {
    let mut expected_holders: std::collections::BTreeMap<
        SymbolId,
        std::collections::BTreeSet<AccountId>,
    > = Default::default();
    for (account_id, account) in &state.accounts {
        for (symbol_id, position) in &account.positions {
            if !position.qty.is_zero() {
                expected_holders
                    .entry(*symbol_id)
                    .or_default()
                    .insert(*account_id);
            }
        }
    }
    assert_eq!(state.position_holders, expected_holders);
    let mut expected_client_orders: std::collections::BTreeMap<
        AccountId,
        std::collections::BTreeMap<String, OrderId>,
    > = Default::default();
    for order in state.orders.values() {
        expected_client_orders
            .entry(order.account_id)
            .or_default()
            .insert(order.client_order_id.clone(), order.id);
    }
    assert_eq!(state.client_orders, expected_client_orders);
    let mut expected_pending: std::collections::BTreeMap<
        SymbolId,
        std::collections::BTreeSet<OrderId>,
    > = Default::default();
    let mut expected_expiry: std::collections::BTreeMap<
        Timestamp,
        std::collections::BTreeSet<OrderId>,
    > = Default::default();
    for order in state.orders.values() {
        if matches!(order.state, OrderState::Pending | OrderState::Active) {
            expected_pending
                .entry(order.symbol_id)
                .or_default()
                .insert(order.id);
            if order.state == OrderState::Pending {
                if let Some(expires) = order.expires_at_micros {
                    expected_expiry.entry(expires).or_default().insert(order.id);
                }
            }
        }
    }
    assert_eq!(state.pending_by_symbol, expected_pending);
    assert_eq!(state.expiry_schedule, expected_expiry);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn pending_trigger_expiry_modify_cancel_streams_preserve_invariants(
        actions in prop::collection::vec(pending_action_strategy(), 1..=35),
    ) {
        let mut state = seeded_state();
        let mut events = Vec::new();
        let mut ts = 1_000_000u64;
        let mut key_counter = 0u64;
        let opened = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            "pending-open",
            None,
            "pending-open",
            ts,
        );
        let opened_out = apply_command(&mut state, &opened, Timestamp::from_micros(ts), 1);
        events.extend(opened_out.events);
        let account_id = opened_out.response.account_id.unwrap();
        let deposit = envelope(
            Command::Deposit {
                amount: Money::parse("10000000.00", MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "pending-deposit",
            Some(account_id),
            "pending-deposit",
            ts,
        );
        let deposited = apply_command(&mut state, &deposit, Timestamp::from_micros(ts), 1);
        events.extend(deposited.events);
        let quote = envelope(
            Command::RecordQuote {
                symbol_id: SYMBOL,
                bid: Price::try_new(110_000, 5).unwrap(),
                ask: Price::try_new(110_010, 5).unwrap(),
                quote_seq: 1,
                source_ts_micros: ts,
                accepted: true,
            },
            "",
            None,
            "pending-quote-0",
            ts,
        );
        let quote_out = apply_command(&mut state, &quote, Timestamp::from_micros(ts), 1);
        events.extend(quote_out.events);

        let mut quote_seq = 1u64;
        let mut filled_orders: std::collections::BTreeSet<OrderId> = Default::default();

        for action in actions {
            ts += 1_000;
            key_counter += 1;
            let key = format!("pending-key-{key_counter}");
            let command_id = format!("pending-cmd-{key_counter}");
            let pending_ids: Vec<OrderId> = state
                .pending_by_symbol
                .get(&SYMBOL)
                .map(|set| set.iter().copied().collect())
                .unwrap_or_default();
            let payload = match action {
                PendingAction::PlaceLimit { buy, qty, offset } => Command::PlaceOrderV2 {
                    client_order_id: format!("client-{key_counter}"),
                    symbol_id: SYMBOL,
                    side: if buy { Side::Buy } else { Side::Sell },
                    order_type: OrderType::Limit,
                    qty: Qty::try_new(qty, 2).unwrap(),
                    limit_price: Some(Price::try_new(110_000 + offset, 5).unwrap()),
                    stop_price: None,
                    sl: None,
                    tp: None,
                    time_in_force: TimeInForce::Gtc,
                    expires_at_micros: None,
                },
                PendingAction::PlaceLimitGtd { buy, qty, offset, expiry_offset } => Command::PlaceOrderV2 {
                    client_order_id: format!("client-{key_counter}"),
                    symbol_id: SYMBOL,
                    side: if buy { Side::Buy } else { Side::Sell },
                    order_type: OrderType::Limit,
                    qty: Qty::try_new(qty, 2).unwrap(),
                    limit_price: Some(Price::try_new(110_000 + offset, 5).unwrap()),
                    stop_price: None,
                    sl: None,
                    tp: None,
                    time_in_force: TimeInForce::Gtd,
                    expires_at_micros: Some(ts + expiry_offset),
                },
                PendingAction::PlaceStop { buy, qty, offset } => Command::PlaceOrderV2 {
                    client_order_id: format!("client-{key_counter}"),
                    symbol_id: SYMBOL,
                    side: if buy { Side::Buy } else { Side::Sell },
                    order_type: OrderType::Stop,
                    qty: Qty::try_new(qty, 2).unwrap(),
                    limit_price: None,
                    stop_price: Some(Price::try_new(110_000 + offset, 5).unwrap()),
                    sl: None,
                    tp: None,
                    time_in_force: TimeInForce::Gtc,
                    expires_at_micros: None,
                },
                PendingAction::PlaceStopLimit { buy, qty, stop_offset, limit_offset } => Command::PlaceOrderV2 {
                    client_order_id: format!("client-{key_counter}"),
                    symbol_id: SYMBOL,
                    side: if buy { Side::Buy } else { Side::Sell },
                    order_type: OrderType::StopLimit,
                    qty: Qty::try_new(qty, 2).unwrap(),
                    limit_price: Some(Price::try_new(110_000 + limit_offset, 5).unwrap()),
                    stop_price: Some(Price::try_new(110_000 + stop_offset, 5).unwrap()),
                    sl: None,
                    tp: None,
                    time_in_force: TimeInForce::Gtc,
                    expires_at_micros: None,
                },
                PendingAction::Quote { bid, spread } => {
                    quote_seq += 1;
                    Command::RecordQuote {
                        symbol_id: SYMBOL,
                        bid: Price::try_new(bid, 5).unwrap(),
                        ask: Price::try_new(bid + spread, 5).unwrap(),
                        quote_seq,
                        source_ts_micros: ts,
                        accepted: true,
                    }
                }
                PendingAction::Modify { pick, qty, offset } => {
                    if pending_ids.is_empty() {
                        Command::Deposit {
                            amount: Money::try_new(1, MONEY_SCALE).unwrap(),
                            currency: "USD".into(),
                            reference: "noop".into(),
                        }
                    } else {
                        let order_id = pending_ids[(pick as usize) % pending_ids.len()];
                        Command::ModifyOrder {
                            order_id,
                            qty: Some(Qty::try_new(qty, 2).unwrap()),
                            limit_price: Some(Price::try_new(110_000 + offset, 5).unwrap()),
                            stop_price: None,
                            time_in_force: None,
                            expires_at_micros: None,
                        }
                    }
                }
                PendingAction::Cancel { pick } => {
                    if pending_ids.is_empty() {
                        Command::Deposit {
                            amount: Money::try_new(1, MONEY_SCALE).unwrap(),
                            currency: "USD".into(),
                            reference: "noop".into(),
                        }
                    } else {
                        let order_id = pending_ids[(pick as usize) % pending_ids.len()];
                        Command::CancelOrder { order_id }
                    }
                }
                PendingAction::PlaceProtectedMarket { buy, qty, sl_offset, tp_offset, both } => {
                    let reference = 110_000i64;
                    let sl = Some(Price::try_new(reference + sl_offset, 5).unwrap());
                    let tp = if both { Some(Price::try_new(reference + tp_offset, 5).unwrap()) } else { None };
                    Command::PlaceOrderV2 {
                        client_order_id: format!("protect-{key_counter}"),
                        symbol_id: SYMBOL,
                        side: if buy { Side::Buy } else { Side::Sell },
                        order_type: OrderType::Market,
                        qty: Qty::try_new(qty, 2).unwrap(),
                        limit_price: None,
                        stop_price: None,
                        sl,
                        tp,
                        time_in_force: TimeInForce::Gtc,
                        expires_at_micros: None,
                    }
                }
                PendingAction::PartialClose { qty: close_minor } => {
                    let pos_abs = state
                        .accounts
                        .get(&account_id)
                        .and_then(|acc| acc.positions.get(&SYMBOL))
                        .and_then(|pos| pos.qty.minor().checked_abs())
                        .unwrap_or(0);
                    if pos_abs <= 0 {
                        Command::Deposit {
                            amount: Money::try_new(1, MONEY_SCALE).unwrap(),
                            currency: "USD".into(),
                            reference: "noop".into(),
                        }
                    } else {
                        let amount = close_minor.min(pos_abs);
                        Command::ClosePosition {
                            symbol_id: SYMBOL,
                            qty: Some(Qty::try_new(amount, state.accounts[&account_id].positions[&SYMBOL].qty.scale()).unwrap()),
                        }
                    }
                }
            };
            let account = match payload {
                Command::RecordQuote { .. } => None,
                _ => Some(account_id),
            };
            let env = envelope(payload, &key, account, &command_id, ts);
            let outcome = apply_command(&mut state, &env, Timestamp::from_micros(ts), 1);
            for event in &outcome.events {
                if let EventPayload::OrderFilled { order_id, .. } = event.payload {
                    prop_assert!(filled_orders.insert(order_id), "order filled twice: {order_id:?}");
                }
            }
            events.extend(outcome.events);

            assert_events_gap_free(&events);
            prop_assert_eq!(state.last_seq, Seq::new(events.len() as u64));
            assert_ledger_and_cache(&state);
            assert_pending_indexes(&state);

            for order in state.orders.values() {
                match order.state {
                    OrderState::Pending => {
                        prop_assert_eq!(order.fill_price, None);
                        prop_assert_eq!(order.deal_id, None);
                        prop_assert!(state
                            .pending_by_symbol
                            .get(&order.symbol_id)
                            .map(|set| set.contains(&order.id))
                            .unwrap_or(false));
                    }
                    OrderState::Filled => {
                        let Some(deal_id) = order.deal_id else {
                            prop_assert!(false, "filled order missing deal id");
                            continue;
                        };
                        let deal = state.deals.get(&deal_id).expect("filled order deal missing");
                        prop_assert_eq!(deal.order_id, Some(order.id));
                        let linked_deals = state
                            .deals
                            .values()
                            .filter(|deal| deal.order_id == Some(order.id))
                            .count();
                        prop_assert_eq!(linked_deals, 1);
                    }
                    _ => {}
                }
            }
            for account in state.accounts.values() {
                for (symbol_id, position) in &account.positions {
                    let pos_abs = position.qty.minor().checked_abs().unwrap_or(0);
                    let protective: Vec<&relia_core::Order> = state
                        .orders
                        .values()
                        .filter(|order| {
                            order.account_id == account.id
                                && order.symbol_id == *symbol_id
                                && order.parent_order_id.is_some()
                                && order.state == OrderState::Active
                        })
                        .collect();
                    prop_assert!(protective.len() <= 2);
                    let expected_side = if position.qty.minor() > 0 { Side::Sell } else { Side::Buy };
                    for order in protective {
                        prop_assert_eq!(order.side, expected_side);
                        prop_assert_eq!(order.qty.minor(), pos_abs);
                    }
                }
                let orphan_active = state.orders.values().any(|order| {
                    order.account_id == account.id
                        && order.parent_order_id.is_some()
                        && order.state == OrderState::Active
                        && !account
                            .positions
                            .get(&order.symbol_id)
                            .map(|position| position.qty.minor() != 0)
                            .unwrap_or(false)
                });
                prop_assert!(!orphan_active);
            }
            for account in state.accounts.values() {
                if matches!(
                    account.status,
                    relia_core::AccountStatus::StopOut
                        | relia_core::AccountStatus::Suspended
                        | relia_core::AccountStatus::Closed
                ) {
                    let inactive_has_no_pending = state.orders.values().all(|order| {
                        order.account_id != account.id
                            || !matches!(order.state, OrderState::Pending | OrderState::Active)
                    });
                    prop_assert!(inactive_has_no_pending);
                }
                if account.status == relia_core::AccountStatus::StopOut && state.risk.nbp_enabled {
                    prop_assert!(account.balance.minor() >= 0);
                    prop_assert!(account.equity.minor() >= 0);
                }
            }
        }
        let _ = ErrorCode::Internal;
    }
}
