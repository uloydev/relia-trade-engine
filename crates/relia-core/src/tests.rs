use relia_types::{
    AccountId, GroupId, Money, Price, Qty, Seq, ShardId, SymbolId, TenantId, Timestamp,
};

use crate::command::{Command, CommandEnvelope, COMMAND_VERSION};
use crate::engine::{Engine, FixedClock, VecSink};
use crate::state::{OrderState, OrderType, RuleCode, Side, State, SymbolSpec, MONEY_SCALE};
use crate::upcast::{
    upcast_v0_to_v1, upcast_v1, EventEnvelopeV0, LegacyAccountOpenedV0, UpcastError,
};

fn eurusd_spec() -> SymbolSpec {
    SymbolSpec {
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
        calendar: crate::TradingCalendar::daily_utc_247(),
        frozen: false,
        stops_level_ticks: 0,
        freeze_level_ticks: 0,
        asset_class: crate::AssetClass::Fx,
        spread_markup_bps: 0,
        price_rounding: crate::PriceRounding::HalfEven,
        execution_profile: crate::ExecutionProfile::Market,
        spike_filter: crate::SpikeFilterConfig::default(),
        version: 1,
    }
}

fn seeded_state() -> State {
    let mut state = State::new(ShardId::new(0));
    assert!(state.add_symbol(eurusd_spec()));
    state
}

fn env(
    command: Command,
    key: &str,
    account_id: Option<AccountId>,
    command_id: &str,
) -> CommandEnvelope {
    CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: command_id.into(),
        idempotency_key: key.into(),
        tenant_id: TenantId::new(1),
        shard_id: ShardId::new(0),
        account_id,
        issued_at_micros: 0,
        payload: command,
    }
}

struct Harness {
    state: State,
    term: u64,
}

impl Harness {
    fn new() -> Self {
        Self {
            state: seeded_state(),
            term: 1,
        }
    }

    fn apply(
        &mut self,
        command: Command,
        key: &str,
        account_id: Option<AccountId>,
        ts_micros: u64,
    ) -> crate::apply::ApplyOutcome {
        let envelope = env(command, key, account_id, &format!("cmd-{key}-{ts_micros}"));
        crate::apply::apply_command(
            &mut self.state,
            &envelope,
            Timestamp::from_micros(ts_micros),
            self.term,
        )
    }

    fn open_and_deposit(&mut self, amount: &str) -> AccountId {
        let opened = self.apply(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(7),
            },
            "open-1",
            None,
            1_000,
        );
        assert!(opened.response.is_ok(), "{:?}", opened.response);
        let account_id = opened.response.account_id.unwrap();
        let deposited = self.apply(
            Command::Deposit {
                amount: Money::parse(amount, 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "deposit-1",
            Some(account_id),
            2_000,
        );
        assert!(deposited.response.is_ok(), "{:?}", deposited.response);
        account_id
    }

    fn quote(
        &mut self,
        bid: &str,
        ask: &str,
        seq: u64,
        ts_micros: u64,
    ) -> crate::apply::ApplyOutcome {
        self.apply(
            Command::RecordQuote {
                symbol_id: SymbolId::new(1001),
                bid: Price::parse(bid, 5).unwrap(),
                ask: Price::parse(ask, 5).unwrap(),
                quote_seq: seq,
                source_ts_micros: ts_micros,
                accepted: true,
            },
            "",
            None,
            ts_micros,
        )
    }

    fn place(
        &mut self,
        account_id: AccountId,
        side: Side,
        qty: &str,
        client_order_id: &str,
        ts_micros: u64,
    ) -> crate::apply::ApplyOutcome {
        self.apply(
            Command::PlaceOrder {
                client_order_id: client_order_id.into(),
                symbol_id: SymbolId::new(1001),
                side,
                order_type: OrderType::Market,
                qty: Qty::parse(qty, 2).unwrap(),
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
            },
            &format!("order-{client_order_id}"),
            Some(account_id),
            ts_micros,
        )
    }
}

#[test]
fn account_order_quote_close_flow() {
    let mut h = Harness::new();
    let account_id = h.open_and_deposit("100000.00");
    h.quote("1.08421", "1.08433", 1, 3_000);
    let placed = h.place(account_id, Side::Buy, "5.00", "c-1", 4_000);
    assert!(placed.response.is_ok(), "{:?}", placed.response);
    assert_eq!(
        placed.response.fill_price,
        Some(Price::parse("1.08433", 5).unwrap())
    );
    assert_eq!(
        placed.response.filled_qty,
        Some(Qty::parse("5.00", 2).unwrap())
    );
    let account = &h.state.accounts[&account_id];
    let position = &account.positions[&SymbolId::new(1001)];
    assert_eq!(position.qty, Qty::parse("5.00", 2).unwrap());
    assert_eq!(position.entry_price, Price::parse("1.08433", 5).unwrap());
    assert_eq!(position.unrealized_pnl, Money::parse("-60.00", 2).unwrap());
    assert_eq!(account.equity, Money::parse("99940.00", 2).unwrap());
    assert_eq!(account.used_margin, Money::parse("5421.05", 2).unwrap());
    assert_eq!(
        h.state.orders.values().next().unwrap().state,
        OrderState::Filled
    );

    // Quote move updates valuation: bid 1.08521 vs entry 1.08433 = +0.00088 * 5 lots * 100k.
    h.quote("1.08521", "1.08533", 2, 5_000);
    let account = &h.state.accounts[&account_id];
    let position = &account.positions[&SymbolId::new(1001)];
    assert_eq!(position.unrealized_pnl, Money::parse("440.00", 2).unwrap());
    assert_eq!(account.equity, Money::parse("100440.00", 2).unwrap());

    let closed = h.apply(
        Command::ClosePosition {
            symbol_id: SymbolId::new(1001),
            qty: None,
        },
        "close-1",
        Some(account_id),
        6_000,
    );
    assert!(closed.response.is_ok(), "{:?}", closed.response);
    assert_eq!(
        closed.response.realized_pnl,
        Some(Money::parse("440.00", 2).unwrap())
    );
    let account = &h.state.accounts[&account_id];
    assert!(account.positions.is_empty());
    assert_eq!(account.balance, Money::parse("100440.00", 2).unwrap());
    assert_eq!(account.equity, Money::parse("100440.00", 2).unwrap());
    assert_eq!(account.free_margin, Money::parse("100440.00", 2).unwrap());
    assert_eq!(account.used_margin, Money::parse("0.00", 2).unwrap());
    assert_eq!(account.margin_level_bps, None);
    assert_eq!(h.state.deals.len(), 2);
}

#[test]
fn event_sequence_is_gap_free_and_ledger_balances() {
    let mut h = Harness::new();
    let mut events = Vec::new();
    let opened = h.apply(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(7),
        },
        "open-seq",
        None,
        1_000,
    );
    let account_id = opened.response.account_id.unwrap();
    events.extend(opened.events);
    let deposited = h.apply(
        Command::Deposit {
            amount: Money::parse("10000.00", 2).unwrap(),
            currency: "USD".into(),
            reference: "seed".into(),
        },
        "dep-seq",
        Some(account_id),
        2_000,
    );
    events.extend(deposited.events);
    events.extend(h.quote("1.08421", "1.08433", 1, 3_000).events);
    events.extend(
        h.place(account_id, Side::Buy, "1.00", "c-seq", 4_000)
            .events,
    );
    let closed = h.apply(
        Command::ClosePosition {
            symbol_id: SymbolId::new(1001),
            qty: None,
        },
        "close-seq",
        Some(account_id),
        5_000,
    );
    events.extend(closed.events);
    assert!(events.len() >= 7);
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.seq, Seq::new((index + 1) as u64));
        assert_eq!(event.v, crate::event::EVENT_VERSION);
    }
    assert_eq!(h.state.last_seq, Seq::new(events.len() as u64));
    for txn in &h.state.ledger {
        let sum: i128 = txn
            .postings
            .iter()
            .map(|p| i128::from(p.amount.minor()))
            .sum();
        assert_eq!(sum, 0);
    }
}

#[test]
fn idempotency_returns_original_and_rejects_conflict() {
    let mut h = Harness::new();
    let account_id = h.open_and_deposit("100.00");
    let cmd = Command::Deposit {
        amount: Money::parse("10.00", 2).unwrap(),
        currency: "USD".into(),
        reference: "dup".into(),
    };
    let first = h.apply(cmd.clone(), "dup-key", Some(account_id), 10_000);
    assert!(first.response.is_ok());
    let seq_after_first = h.state.last_seq;
    let second = h.apply(cmd, "dup-key", Some(account_id), 11_000);
    assert!(second.response.idempotent_replay);
    assert!(second.events.is_empty());
    assert_eq!(h.state.last_seq, seq_after_first);
    assert_eq!(
        h.state.accounts[&account_id].balance,
        Money::parse("110.00", 2).unwrap()
    );
    let conflict = h.apply(
        Command::Deposit {
            amount: Money::parse("11.00", 2).unwrap(),
            currency: "USD".into(),
            reference: "other".into(),
        },
        "dup-key",
        Some(account_id),
        12_000,
    );
    assert_eq!(
        conflict.response.code,
        Some(relia_types::ErrorCode::IdempotencyConflict)
    );
    assert_eq!(
        h.state.accounts[&account_id].balance,
        Money::parse("110.00", 2).unwrap()
    );
}

#[test]
fn stale_quote_and_validation_rejections_emit_events() {
    let mut h = Harness::new();
    let account_id = h.open_and_deposit("1000.00");
    h.quote("1.08421", "1.08433", 1, 3_000_000);
    // 4 seconds after the quote: stale.
    let stale = h.place(account_id, Side::Buy, "0.10", "c-stale", 7_000_000);
    assert_eq!(
        stale.response.code,
        Some(relia_types::ErrorCode::SymbolStale)
    );
    assert!(stale
        .events
        .iter()
        .any(|e| matches!(e.payload, crate::event::EventPayload::OrderRejected { .. })));
    // Too small.
    h.quote("1.08421", "1.08433", 2, 8_000_000);
    let below = h.place(account_id, Side::Buy, "0.00", "c-small", 9_000_000);
    assert_eq!(
        below.response.code,
        Some(relia_types::ErrorCode::VolumeBelowMin)
    );
    // Wrong quantity scale is not on the symbol step.
    let mut env_step = env(
        Command::PlaceOrder {
            client_order_id: "c-step".into(),
            symbol_id: SymbolId::new(1001),
            side: Side::Buy,
            order_type: OrderType::Market,
            qty: Qty::parse("0.100", 3).unwrap(),
            limit_price: None,
            stop_price: None,
            sl: None,
            tp: None,
        },
        "step-key",
        Some(account_id),
        "cmd-step",
    );
    env_step.v = COMMAND_VERSION;
    let off = crate::apply::apply_command(
        &mut h.state,
        &env_step,
        Timestamp::from_micros(9_001_000),
        1,
    );
    assert_eq!(off.response.code, Some(relia_types::ErrorCode::VolumeStep));
    // Not enough margin.
    let huge = h.place(account_id, Side::Buy, "100.00", "c-big", 9_002_000);
    assert_eq!(huge.response.code, Some(relia_types::ErrorCode::NoMoney));
    // Unsupported order type.
    let mut env_lim = env(
        Command::PlaceOrder {
            client_order_id: "c-limit".into(),
            symbol_id: SymbolId::new(1001),
            side: Side::Buy,
            order_type: OrderType::Limit,
            qty: Qty::parse("0.10", 2).unwrap(),
            limit_price: Some(Price::parse("1.08000", 5).unwrap()),
            stop_price: None,
            sl: None,
            tp: None,
        },
        "limit-key",
        Some(account_id),
        "cmd-limit",
    );
    env_lim.v = COMMAND_VERSION;
    let out =
        crate::apply::apply_command(&mut h.state, &env_lim, Timestamp::from_micros(9_003_000), 1);
    assert_eq!(
        out.response.code,
        Some(relia_types::ErrorCode::UnsupportedOrderType)
    );
}

#[test]
fn netting_weighted_average_and_flip() {
    let mut h = Harness::new();
    let account_id = h.open_and_deposit("1000000.00");
    h.quote("1.10000", "1.10000", 1, 3_000);
    assert!(h
        .place(account_id, Side::Buy, "5.00", "b1", 4_000)
        .response
        .is_ok());
    h.quote("1.20000", "1.20000", 2, 5_000);
    assert!(h
        .place(account_id, Side::Buy, "5.00", "b2", 6_000)
        .response
        .is_ok());
    let pos = &h.state.accounts[&account_id].positions[&SymbolId::new(1001)];
    assert_eq!(pos.qty, Qty::parse("10.00", 2).unwrap());
    assert_eq!(pos.entry_price, Price::parse("1.15000", 5).unwrap());

    h.quote("1.30000", "1.30000", 3, 7_000);
    let flipped = h.place(account_id, Side::Sell, "15.00", "s1", 8_000);
    assert!(flipped.response.is_ok(), "{:?}", flipped.response);
    // Realized: (1.30000 - 1.15000) * 10 lots * 100k = 150,000.00.
    assert_eq!(
        flipped.response.realized_pnl,
        Some(Money::parse("150000.00", 2).unwrap())
    );
    let pos = &h.state.accounts[&account_id].positions[&SymbolId::new(1001)];
    assert_eq!(pos.qty, Qty::parse("-5.00", 2).unwrap());
    assert_eq!(pos.entry_price, Price::parse("1.30000", 5).unwrap());
    assert!(flipped.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::PositionFlipped { .. }
    )));
}

#[test]
fn engine_loop_uses_injected_clock_and_sink() {
    let state = seeded_state();
    let clock = FixedClock::new(123_456);
    let mut engine = Engine::new(state, clock, VecSink::new());
    engine.set_term(9);
    let opened = env(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 50,
            group_id: GroupId::new(1),
        },
        "open",
        None,
        "cmd-1",
    );
    let response = engine.process_command(&opened);
    assert!(response.is_ok());
    let events = &engine.sink().events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].ts_micros, Timestamp::from_micros(123_456));
    assert_eq!(events[0].term, 9);
    assert_eq!(events[0].causation_id, "cmd-1");
    assert_eq!(engine.state().accounts.len(), 1);
}

#[test]
fn upcaster_maps_legacy_account_opened_to_v1() {
    let legacy = EventEnvelopeV0 {
        seq: 7,
        ts_micros: 99,
        shard_id: 0,
        payload: LegacyAccountOpenedV0 {
            account_id: AccountId::new(42),
            tenant_id: TenantId::new(1),
            currency: "USD".into(),
            leverage: 100,
        },
    };
    let upgraded = upcast_v0_to_v1(legacy, 3, "cmd-legacy");
    assert_eq!(upgraded.v, crate::event::EVENT_VERSION);
    assert_eq!(upgraded.seq, Seq::new(7));
    assert_eq!(upgraded.shard_id, ShardId::new(0));
    assert_eq!(upgraded.term, 3);
    assert_eq!(upgraded.ts_micros, Timestamp::from_micros(99));
    match &upgraded.payload {
        crate::event::EventPayload::AccountOpened {
            account_id,
            tenant_id,
            group_id,
            currency,
            leverage,
            balance,
        } => {
            assert_eq!(*account_id, AccountId::new(42));
            assert_eq!(*tenant_id, TenantId::new(1));
            assert_eq!(*group_id, GroupId::new(0));
            assert_eq!(currency, "USD");
            assert_eq!(*leverage, 100);
            assert_eq!(*balance, Money::zero(MONEY_SCALE).unwrap());
        }
        other => panic!("unexpected payload: {other:?}"),
    }
    let same = upcast_v1(upgraded.clone()).unwrap();
    assert_eq!(same, upgraded);
    let mut bad = upgraded;
    bad.v = 9;
    assert_eq!(upcast_v1(bad), Err(UpcastError::UnsupportedVersion(9)));
    let _ = RuleCode::ProfitTarget;
}

#[test]
fn ledger_deposit_withdraw_adjust_and_fold_balance() {
    let mut h = Harness::new();
    let account_id = h.open_and_deposit("1000.00");
    let withdraw = h.apply(
        Command::Withdraw {
            amount: Money::parse("400.00", 2).unwrap(),
            currency: "USD".into(),
            reference: "w1".into(),
        },
        "w-1",
        Some(account_id),
        3_000,
    );
    assert!(withdraw.response.is_ok());
    assert_eq!(
        h.state.accounts[&account_id].balance,
        Money::parse("600.00", 2).unwrap()
    );
    let too_much = h.apply(
        Command::Withdraw {
            amount: Money::parse("700.00", 2).unwrap(),
            currency: "USD".into(),
            reference: "w2".into(),
        },
        "w-2",
        Some(account_id),
        4_000,
    );
    assert_eq!(
        too_much.response.code,
        Some(relia_types::ErrorCode::NoMoney)
    );
    let adjust = h.apply(
        Command::AdjustBalance {
            amount: Money::parse("-100.00", 2).unwrap(),
            reason: "correction".into(),
        },
        "adj-1",
        Some(account_id),
        5_000,
    );
    assert!(adjust.response.is_ok());
    assert_eq!(
        h.state.accounts[&account_id].balance,
        Money::parse("500.00", 2).unwrap()
    );
    let cash_minor: i128 = h
        .state
        .ledger
        .iter()
        .flat_map(|t| t.postings.iter())
        .filter(|p| p.account == crate::state::LedgerAccount::ClientCash)
        .map(|p| i128::from(p.amount.minor()))
        .sum();
    assert_eq!(cash_minor, 50_000);
    for txn in &h.state.ledger {
        let sum: i128 = txn
            .postings
            .iter()
            .map(|p| i128::from(p.amount.minor()))
            .sum();
        assert_eq!(sum, 0);
    }
}

#[test]
fn margin_call_then_stop_out_and_nbp_writeoff() {
    let mut h = Harness::new();
    // Open with deposit 10,000 and buy 8 lots at 1.1. Required margin = 8,800.
    let opened = h.apply(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(7),
        },
        "open-mc",
        None,
        1_000,
    );
    let account_id = opened.response.account_id.unwrap();
    assert!(h
        .apply(
            Command::Deposit {
                amount: Money::parse("10000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "dep-mc",
            Some(account_id),
            2_000,
        )
        .response
        .is_ok());
    h.quote("1.10000", "1.10000", 1, 3_000);
    assert!(h
        .place(account_id, Side::Buy, "8.00", "mc-buy", 4_000)
        .response
        .is_ok());
    assert_eq!(
        h.state.accounts[&account_id].used_margin,
        Money::parse("8800.00", 2).unwrap()
    );

    // Loss 4,000: equity 6,000, margin 8,760 -> level ~68% (margin call, no stop-out).
    let mc = h.quote("1.09500", "1.09500", 2, 5_000);
    assert!(mc.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::MarginCallTriggered { .. }
    )));
    assert!(h.events_do_not_include(&mc, |p| matches!(
        p,
        crate::event::EventPayload::StopOutExecuted { .. }
    )));
    assert_eq!(h.state.accounts[&account_id].positions.len(), 1);
    assert_eq!(
        h.state.accounts[&account_id].status,
        crate::state::AccountStatus::MarginCall
    );

    // Drop to 1.0: loss 80,000, equity negative -> stop-out closes and NBP zeroes balance.
    let so = h.quote("1.00000", "1.00000", 3, 6_000);
    assert!(so.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::StopOutExecuted { .. }
    )));
    assert!(so
        .events
        .iter()
        .any(|e| matches!(e.payload, crate::event::EventPayload::NbpWriteOff { .. })));
    let acc = &h.state.accounts[&account_id];
    assert!(acc.positions.is_empty());
    assert_eq!(acc.status, crate::state::AccountStatus::StopOut);
    assert_eq!(acc.balance, Money::parse("0.00", 2).unwrap());
    assert_eq!(acc.equity, Money::parse("0.00", 2).unwrap());
    assert!(!acc.equity.is_negative());
}

#[test]
fn stop_out_handles_nbp_disabled_by_leaving_negative_balance() {
    let mut h = Harness::new();
    h.state.risk.nbp_enabled = false;
    let opened = h.apply(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 200,
            group_id: GroupId::new(7),
        },
        "open-nonbp",
        None,
        1_000,
    );
    let account_id = opened.response.account_id.unwrap();
    assert!(h
        .apply(
            Command::Deposit {
                amount: Money::parse("1000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "dep-nonbp",
            Some(account_id),
            2_000,
        )
        .response
        .is_ok());
    h.quote("1.10000", "1.10000", 1, 3_000);
    assert!(h
        .place(account_id, Side::Buy, "1.00", "nbp-buy", 4_000)
        .response
        .is_ok());
    let so = h.quote("0.90000", "0.90000", 2, 5_000);
    assert!(so.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::StopOutExecuted { .. }
    )));
    assert!(!so
        .events
        .iter()
        .any(|e| matches!(e.payload, crate::event::EventPayload::NbpWriteOff { .. })));
    assert!(h.state.accounts[&account_id].balance.is_negative());
}

impl Harness {
    fn events_do_not_include<F>(&self, outcome: &crate::apply::ApplyOutcome, predicate: F) -> bool
    where
        F: Fn(&crate::event::EventPayload) -> bool,
    {
        !outcome.events.iter().any(|e| predicate(&e.payload))
    }
}

#[test]
fn challenge_phase_progression_and_reset() {
    use crate::state::{ChallengePhase, ChallengeRules};
    let mut h = Harness::new();
    let opened = h.apply(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 500,
            group_id: GroupId::new(7),
        },
        "open-ch",
        None,
        1_000,
    );
    let account_id = opened.response.account_id.unwrap();
    assert!(h
        .apply(
            Command::Deposit {
                amount: Money::parse("10000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "dep-ch",
            Some(account_id),
            2_000,
        )
        .response
        .is_ok());
    let rules = ChallengeRules {
        profit_target: Money::parse("1000.00", 2).unwrap(),
        max_daily_loss: Money::parse("5000.00", 2).unwrap(),
        max_total_drawdown: Money::parse("5000.00", 2).unwrap(),
        min_trading_days: 0,
        max_consistency_bps: None,
    };
    let started = h.apply(
        Command::StartChallenge { rules },
        "start-ch",
        Some(account_id),
        3_000,
    );
    assert!(started.response.is_ok(), "{:?}", started.response);
    let challenge_id = started.response.challenge_id.unwrap();
    assert_eq!(
        h.state.challenges[&challenge_id].phase,
        ChallengePhase::Phase1
    );

    h.quote("1.10000", "1.10000", 1, 4_000);
    assert!(h
        .place(account_id, Side::Buy, "1.00", "ch-buy", 5_000)
        .response
        .is_ok());
    // Price +0.01 on 1 lot * 100k = +1000 -> Phase1 to Phase2.
    let advance = h.quote("1.11000", "1.11000", 2, 6_000);
    assert!(advance
        .events
        .iter()
        .any(|e| matches!(e.payload, crate::event::EventPayload::PhaseAdvanced { .. })));
    assert_eq!(
        h.state.challenges[&challenge_id].phase,
        ChallengePhase::Phase2
    );
    // Next +1000 from the new phase start passes the challenge.
    let pass = h.quote("1.12000", "1.12000", 3, 7_000);
    assert!(pass.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::ChallengePassed { .. }
    )));
    assert_eq!(
        h.state.challenges[&challenge_id].phase,
        ChallengePhase::Funded
    );
    assert!(h.state.challenges[&challenge_id].passed);

    let reset = h.apply(
        Command::ResetChallenge { challenge_id },
        "reset-ch",
        Some(account_id),
        8_000,
    );
    assert!(reset.response.is_ok());
    let ch = &h.state.challenges[&challenge_id];
    assert_eq!(ch.phase, ChallengePhase::Phase1);
    assert!(!ch.passed);
    assert!(!ch.failed);
    assert_eq!(ch.trading_days, 1);
}

#[test]
fn challenge_daily_loss_and_drawdown_violations_fail_and_block() {
    use crate::state::{AccountStatus, ChallengePhase, ChallengeRules};
    // Daily loss boundary.
    let mut h = Harness::new();
    let opened = h.apply(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(7),
        },
        "open-dl",
        None,
        1_000,
    );
    let account_id = opened.response.account_id.unwrap();
    assert!(h
        .apply(
            Command::Deposit {
                amount: Money::parse("10000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "dep-dl",
            Some(account_id),
            2_000,
        )
        .response
        .is_ok());
    let rules = ChallengeRules {
        profit_target: Money::parse("2000.00", 2).unwrap(),
        max_daily_loss: Money::parse("500.00", 2).unwrap(),
        max_total_drawdown: Money::parse("5000.00", 2).unwrap(),
        min_trading_days: 0,
        max_consistency_bps: None,
    };
    let challenge_id = h
        .apply(
            Command::StartChallenge {
                rules: rules.clone(),
            },
            "start-dl",
            Some(account_id),
            3_000,
        )
        .response
        .challenge_id
        .unwrap();
    h.quote("1.10000", "1.10000", 1, 4_000);
    assert!(h
        .place(account_id, Side::Buy, "1.00", "dl-buy", 5_000)
        .response
        .is_ok());
    // Loss exactly 500 on 1 lot at -0.005.
    let hit = h.quote("1.09500", "1.09500", 2, 6_000);
    assert!(hit.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::RuleViolated {
            rule_code: RuleCode::MaxDailyLoss,
            ..
        }
    )));
    assert!(hit.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::ChallengeFailed { .. }
    )));
    let ch = &h.state.challenges[&challenge_id];
    assert!(ch.failed);
    assert_eq!(ch.phase, ChallengePhase::Phase1);
    assert_eq!(
        h.state.accounts[&account_id].status,
        AccountStatus::Suspended
    );
    // Blocked account cannot place a new order.
    let blocked = h.place(account_id, Side::Buy, "0.10", "dl-next", 7_000);
    assert_eq!(
        blocked.response.code,
        Some(relia_types::ErrorCode::AccountInactive)
    );

    // Total drawdown boundary from the peak.
    let mut h2 = Harness::new();
    let opened = h2.apply(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(7),
        },
        "open-dd",
        None,
        1_000,
    );
    let account_id = opened.response.account_id.unwrap();
    assert!(h2
        .apply(
            Command::Deposit {
                amount: Money::parse("10000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "dep-dd",
            Some(account_id),
            2_000,
        )
        .response
        .is_ok());
    let rules = ChallengeRules {
        profit_target: Money::parse("2000.00", 2).unwrap(),
        max_daily_loss: Money::parse("9000.00", 2).unwrap(),
        max_total_drawdown: Money::parse("1000.00", 2).unwrap(),
        min_trading_days: 0,
        max_consistency_bps: None,
    };
    let challenge_id = h2
        .apply(
            Command::StartChallenge { rules },
            "start-dd",
            Some(account_id),
            3_000,
        )
        .response
        .challenge_id
        .unwrap();
    h2.quote("1.10000", "1.10000", 1, 4_000);
    assert!(h2
        .place(account_id, Side::Buy, "1.00", "dd-buy", 5_000)
        .response
        .is_ok());
    // +500 peak.
    h2.quote("1.10500", "1.10500", 2, 6_000);
    // Drawdown exactly 1000 from peak.
    let hit = h2.quote("1.09500", "1.09500", 3, 7_000);
    assert!(hit.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::RuleViolated {
            rule_code: RuleCode::MaxTotalDrawdown,
            ..
        }
    )));
    assert!(h2.state.challenges[&challenge_id].failed);
}

#[test]
fn challenge_consistency_and_min_days_boundaries() {
    use crate::state::{ChallengePhase, ChallengeRules};
    let mut h = Harness::new();
    let opened = h.apply(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 500,
            group_id: GroupId::new(7),
        },
        "open-cons",
        None,
        1_000,
    );
    let account_id = opened.response.account_id.unwrap();
    assert!(h
        .apply(
            Command::Deposit {
                amount: Money::parse("10000.00", 2).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            "dep-cons",
            Some(account_id),
            2_000,
        )
        .response
        .is_ok());
    let rules = ChallengeRules {
        profit_target: Money::parse("1000.00", 2).unwrap(),
        max_daily_loss: Money::parse("9000.00", 2).unwrap(),
        max_total_drawdown: Money::parse("9000.00", 2).unwrap(),
        min_trading_days: 3,
        max_consistency_bps: Some(4000),
    };
    let challenge_id = h
        .apply(
            Command::StartChallenge { rules },
            "start-cons",
            Some(account_id),
            3_000,
        )
        .response
        .challenge_id
        .unwrap();
    h.quote("1.10000", "1.10000", 1, 4_000);
    assert!(h
        .place(account_id, Side::Buy, "1.00", "cons-buy", 5_000)
        .response
        .is_ok());
    // Profit target reached on day 1, but min trading days is 3: no pass yet.
    let day1 = h.quote("1.11000", "1.11000", 2, 6_000);
    assert!(!day1
        .events
        .iter()
        .any(|e| matches!(e.payload, crate::event::EventPayload::PhaseAdvanced { .. })));
    assert_eq!(
        h.state.challenges[&challenge_id].phase,
        ChallengePhase::Phase1
    );
    // Advance to day 2: still below minimum days.
    let day2 = h.quote("1.11000", "1.11000", 3, 6_000 + 86_400_000_000);
    assert!(!day2
        .events
        .iter()
        .any(|e| matches!(e.payload, crate::event::EventPayload::PhaseAdvanced { .. })));
    // Day 3: consistency ratio 100% > 40% emits the violation and blocks the phase.
    let day3 = h.quote("1.11000", "1.11000", 4, 6_000 + 2 * 86_400_000_000);
    assert!(day3.events.iter().any(|e| matches!(
        e.payload,
        crate::event::EventPayload::RuleViolated {
            rule_code: RuleCode::Consistency,
            ..
        }
    )));
    assert_eq!(
        h.state.challenges[&challenge_id].phase,
        ChallengePhase::Phase1
    );
    assert!(h.state.challenges[&challenge_id]
        .violated
        .contains(&RuleCode::Consistency));
}
