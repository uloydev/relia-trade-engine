use std::sync::atomic::{AtomicU64, Ordering};

use relia_core::{
    apply_command, dealer_queue, exposure_matrix, Command, CommandEnvelope, EventPayload,
    OrderState, OrderType, PositionMode, PositionModeScope, PriceRounding, Side, SpikeFilterConfig,
    State, SymbolSpec, TimeInForce, TradingCalendar, COMMAND_VERSION, MONEY_SCALE,
};
use relia_types::{
    AccountId, ErrorCode, GroupId, Money, Price, Qty, ShardId, SymbolId, TenantId, Timestamp,
};

const SHARD: ShardId = ShardId::new(0);
const SYMBOL: SymbolId = SymbolId::new(1001);
static NEXT_KEY: AtomicU64 = AtomicU64::new(1);

fn price(value: &str) -> Price {
    Price::parse(value, 5).unwrap()
}

fn qty(value: &str) -> Qty {
    Qty::parse(value, 2).unwrap()
}

fn spec() -> SymbolSpec {
    SymbolSpec {
        symbol_id: SYMBOL,
        symbol: "EURUSD".into(),
        display_name: "EUR/USD".into(),
        price_scale: 5,
        tick_size: price("0.00001"),
        qty_scale: 2,
        min_qty: qty("0.01"),
        max_qty: qty("100.00"),
        qty_step: qty("0.01"),
        contract_size: 100_000,
        profit_currency: "USD".into(),
        margin_currency: "USD".into(),
        calendar: TradingCalendar::daily_utc_247(),
        frozen: false,
        stops_level_ticks: 0,
        freeze_level_ticks: 0,
        asset_class: relia_core::AssetClass::Fx,
        spread_markup_bps: 0,
        price_rounding: PriceRounding::HalfEven,
        execution_profile: relia_core::ExecutionProfile::Market,
        spike_filter: SpikeFilterConfig::default(),
        version: 1,
    }
}

fn seeded() -> State {
    let mut state = State::new(SHARD);
    assert!(state.add_symbol(spec()));
    state
}

fn env(payload: Command, key: &str, account_id: Option<AccountId>, ts: u64) -> CommandEnvelope {
    let seq = NEXT_KEY.fetch_add(1, Ordering::Relaxed);
    CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: format!("{key}-{ts}-{seq}"),
        idempotency_key: format!("{key}-{seq}"),
        tenant_id: TenantId::new(1),
        shard_id: SHARD,
        account_id,
        issued_at_micros: ts,
        payload,
    }
}

fn apply(
    state: &mut State,
    payload: Command,
    key: &str,
    account: Option<AccountId>,
    ts: u64,
) -> relia_core::CommandResponse {
    apply_command(
        state,
        &env(payload, key, account, ts),
        Timestamp::from_micros(ts),
        1,
    )
    .response
}

fn quote(state: &mut State, seq: u64, bid: &str, ask: &str, ts: u64) {
    let response = apply(
        state,
        Command::RecordQuote {
            symbol_id: SYMBOL,
            bid: price(bid),
            ask: price(ask),
            quote_seq: seq,
            source_ts_micros: ts,
            accepted: true,
        },
        "quote",
        None,
        ts,
    );
    assert!(response.is_ok());
}

fn open_account(state: &mut State, ts: u64) -> AccountId {
    let response = apply(
        state,
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(1),
        },
        "open",
        None,
        ts,
    );
    assert!(response.is_ok(), "{:?}", response.code);
    let account_id = response.account_id.unwrap();
    let deposit = apply(
        state,
        Command::Deposit {
            amount: Money::parse("100000.00", MONEY_SCALE).unwrap(),
            currency: "USD".into(),
            reference: "seed".into(),
        },
        "deposit",
        Some(account_id),
        ts,
    );
    assert!(deposit.is_ok(), "{:?}", deposit.code);
    account_id
}

fn place_market(
    state: &mut State,
    account: AccountId,
    side: Side,
    amount: &str,
    ts: u64,
    key: &str,
) -> relia_core::CommandResponse {
    apply(
        state,
        Command::PlaceOrderV2 {
            client_order_id: key.into(),
            symbol_id: SYMBOL,
            side,
            order_type: OrderType::Market,
            qty: qty(amount),
            limit_price: None,
            stop_price: None,
            sl: None,
            tp: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
        },
        key,
        Some(account),
        ts,
    )
}

#[test]
fn exposure_matrix_dealer_queue_and_breakers() {
    let ts = 1_000_000_000u64;
    let mut state = seeded();
    quote(&mut state, 1, "1.08421", "1.08433", ts);
    let account = open_account(&mut state, ts);
    let opened = place_market(&mut state, account, Side::Buy, "1.00", ts, "market-1");
    assert!(opened.is_ok(), "{:?}", opened.code);

    let exposure = exposure_matrix(&state);
    let row = exposure.iter().find(|row| row.symbol_id == SYMBOL).unwrap();
    assert_eq!(row.net_qty_minor, 100);
    assert_eq!(row.long_qty_minor, 100);
    assert_eq!(row.short_qty_minor, 0);
    assert_eq!(row.accounts_open, 1);
    assert!(!row.breaker_active);

    let pending = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "pending-1".into(),
            symbol_id: SYMBOL,
            side: Side::Buy,
            order_type: OrderType::Limit,
            qty: qty("0.10"),
            limit_price: Some(price("1.08000")),
            stop_price: None,
            sl: None,
            tp: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
        },
        "pending-1",
        Some(account),
        ts,
    );
    assert!(pending.is_ok(), "{:?}", pending.code);
    let queue = dealer_queue(&state);
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].rank, 1);
    assert_eq!(queue[0].symbol_id, SYMBOL);
    assert_eq!(queue[0].limit_price, Some(price("1.08000")));

    let breaker = apply(
        &mut state,
        Command::SetTradingBreaker {
            symbol_id: Some(SYMBOL),
            active: true,
            reason: "manual".into(),
        },
        "breaker-on",
        None,
        ts,
    );
    assert!(breaker.is_ok());
    let blocked = place_market(&mut state, account, Side::Buy, "0.10", ts, "blocked-order");
    assert_eq!(blocked.code, Some(ErrorCode::SymbolFrozen));
    assert!(apply(
        &mut state,
        Command::SetTradingBreaker {
            symbol_id: Some(SYMBOL),
            active: false,
            reason: "clear".into(),
        },
        "breaker-off",
        None,
        ts,
    )
    .is_ok());

    let limit = apply(
        &mut state,
        Command::SetExposureLimit {
            symbol_id: SYMBOL,
            max_net_qty_minor: Some(100),
            reason: "cap".into(),
        },
        "limit-set",
        None,
        ts,
    );
    assert!(limit.is_ok());
    let outcome = apply_command(
        &mut state,
        &env(
            Command::PlaceOrderV2 {
                client_order_id: "over-limit".into(),
                symbol_id: SYMBOL,
                side: Side::Buy,
                order_type: OrderType::Market,
                qty: qty("0.01"),
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
                time_in_force: TimeInForce::Gtc,
                expires_at_micros: None,
            },
            "over-limit",
            Some(account),
            ts,
        ),
        Timestamp::from_micros(ts),
        1,
    );
    assert!(outcome.response.is_ok(), "{:?}", outcome.response.code);
    assert!(outcome
        .events
        .iter()
        .any(|event| matches!(event.payload, EventPayload::ExposureLimitBreached { .. })));
    assert!(state.symbol_breakers.contains_key(&SYMBOL));
    let exposure = exposure_matrix(&state);
    let row = exposure.iter().find(|row| row.symbol_id == SYMBOL).unwrap();
    assert!(row.breaker_active);
    assert_eq!(row.net_qty_minor, 101);
}

#[test]
fn hedging_mode_tickets_close_by_protection_and_netting_unchanged() {
    let ts = 1_000_000_000u64;
    let mut state = seeded();
    quote(&mut state, 1, "1.08421", "1.08433", ts);
    let account = open_account(&mut state, ts);
    let netting = place_market(&mut state, account, Side::Buy, "0.01", ts, "net-open");
    assert!(netting.is_ok(), "{:?}", netting.code);
    assert_eq!(state.hedge_tickets.len(), 0);
    assert!(state.accounts[&account].positions.contains_key(&SYMBOL));

    let configured = apply(
        &mut state,
        Command::ConfigurePositionMode {
            scope: PositionModeScope::Account(account),
            mode: PositionMode::Hedging,
            reason: "hedge opt-in".into(),
        },
        "mode",
        None,
        ts,
    );
    assert_eq!(configured.code, Some(ErrorCode::InvalidArgument));
    assert_eq!(
        state.effective_position_mode(account),
        PositionMode::Netting
    );

    assert!(apply(
        &mut state,
        Command::ClosePosition {
            symbol_id: SYMBOL,
            qty: None,
        },
        "close-netting-2",
        Some(account),
        ts,
    )
    .is_ok());
    assert!(apply(
        &mut state,
        Command::ConfigurePositionMode {
            scope: PositionModeScope::Account(account),
            mode: PositionMode::Hedging,
            reason: "hedge".into(),
        },
        "mode-hedge",
        None,
        ts,
    )
    .is_ok());

    let long = place_market(&mut state, account, Side::Buy, "0.10", ts, "long");
    assert!(long.is_ok(), "{:?}", long.code);
    let short = place_market(&mut state, account, Side::Sell, "0.05", ts, "short");
    assert!(short.is_ok(), "{:?}", short.code);
    assert_eq!(state.hedge_tickets.len(), 2);
    assert!(state.accounts[&account].positions.is_empty());
    let tickets: Vec<_> = state.hedge_tickets.values().cloned().collect();
    let long_ticket = tickets
        .iter()
        .find(|ticket| ticket.position.qty.minor() > 0)
        .unwrap()
        .clone();
    let short_ticket = tickets
        .iter()
        .find(|ticket| ticket.position.qty.minor() < 0)
        .unwrap()
        .clone();
    assert_eq!(long_ticket.position.qty, qty("0.10"));
    assert_eq!(short_ticket.position.qty, qty("-0.05"));
    assert!(state.accounts[&account].used_margin.minor() > 0);
    assert!(state.position_holders[&SYMBOL].contains(&account));

    let exposure = exposure_matrix(&state);
    let row = exposure.iter().find(|row| row.symbol_id == SYMBOL).unwrap();
    assert_eq!(row.long_qty_minor, 10);
    assert_eq!(row.short_qty_minor, 5);
    assert_eq!(row.net_qty_minor, 5);

    let modified = apply(
        &mut state,
        Command::ModifyTicket {
            ticket_id: long_ticket.id,
            sl: Some(price("1.07000")),
            tp: Some(price("1.11000")),
            clear_sl: false,
            clear_tp: false,
        },
        "modify-ticket",
        Some(account),
        ts,
    );
    assert!(modified.is_ok(), "{:?}", modified.code);
    let ticket = &state.hedge_tickets[&long_ticket.id];
    assert_eq!(ticket.sl, Some(price("1.07000")));
    assert_eq!(ticket.tp, Some(price("1.11000")));

    let close_by = apply(
        &mut state,
        Command::CloseBy {
            ticket_a: long_ticket.id,
            ticket_b: short_ticket.id,
        },
        "close-by",
        Some(account),
        ts,
    );
    assert!(close_by.is_ok(), "{:?}", close_by.code);
    assert_eq!(close_by.realized_pnl.unwrap().minor(), -60);
    assert_eq!(state.hedge_tickets.len(), 1);
    let remaining = &state.hedge_tickets[&long_ticket.id];
    assert_eq!(remaining.position.qty, qty("0.05"));
    assert_eq!(remaining.sl, Some(price("1.07000")));
    assert_eq!(remaining.tp, Some(price("1.11000")));

    let close_rest = apply(
        &mut state,
        Command::CloseTicket {
            ticket_id: long_ticket.id,
            qty: None,
        },
        "close-rest",
        Some(account),
        ts,
    );
    assert!(close_rest.is_ok(), "{:?}", close_rest.code);
    assert!(state.hedge_tickets.is_empty());
    assert!(state.hedge_by_account.is_empty());
    assert!(!state.position_holders.contains_key(&SYMBOL));

    // Ticket SL auto-exit on quote move.
    let another = place_market(&mut state, account, Side::Buy, "0.02", ts, "sl-open");
    assert!(another.is_ok(), "{:?}", another.code);
    let another_id = *state.hedge_tickets.keys().next().unwrap();
    assert!(apply(
        &mut state,
        Command::ModifyTicket {
            ticket_id: another_id,
            sl: Some(price("1.08300")),
            tp: None,
            clear_sl: false,
            clear_tp: true,
        },
        "set-sl",
        Some(account),
        ts + 1_000,
    )
    .is_ok());
    assert!(apply(
        &mut state,
        Command::SetTradingBreaker {
            symbol_id: None,
            active: true,
            reason: "pause entries".into()
        },
        "global-breaker",
        None,
        ts + 1_000,
    )
    .is_ok());
    quote(&mut state, 2, "1.08250", "1.08260", ts + 2_000);
    assert!(
        state.hedge_tickets.is_empty(),
        "SL should close ticket even while entries are paused"
    );
}

fn mode(scope: PositionModeScope, mode: PositionMode) -> Command {
    Command::ConfigurePositionMode {
        scope,
        mode,
        reason: "test".into(),
    }
}

fn hedge(state: &mut State, account: AccountId, ts: u64) {
    assert!(apply(
        state,
        mode(PositionModeScope::Account(account), PositionMode::Hedging),
        "hedge",
        None,
        ts
    )
    .is_ok());
}

fn buy_limit(state: &mut State, account: AccountId, key: &str, ts: u64) -> relia_types::OrderId {
    let result = apply(
        state,
        Command::PlaceOrderV2 {
            client_order_id: key.into(),
            symbol_id: SYMBOL,
            side: Side::Buy,
            order_type: OrderType::Limit,
            qty: qty("0.10"),
            limit_price: Some(price("1.08000")),
            stop_price: None,
            sl: None,
            tp: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
        },
        key,
        Some(account),
        ts,
    );
    assert!(result.is_ok(), "{:?}", result.code);
    result.order_id.unwrap()
}

#[test]
fn mode_changes_require_flat_affected_accounts_without_pending_orders() {
    let ts = 1_000_000_000;
    let mut state = seeded();
    quote(&mut state, 1, "1.08421", "1.08433", ts);
    let account = open_account(&mut state, ts);
    let overridden = open_account(&mut state, ts);
    hedge(&mut state, overridden, ts);
    assert!(place_market(&mut state, overridden, Side::Buy, "0.10", ts, "overridden").is_ok());
    let order_id = buy_limit(&mut state, account, "limit", ts);
    let group = PositionModeScope::Group(GroupId::new(1));
    for scope in [PositionModeScope::Account(account), group] {
        assert_eq!(
            apply(
                &mut state,
                mode(scope, PositionMode::Hedging),
                "blocked-mode",
                None,
                ts
            )
            .code,
            Some(ErrorCode::InvalidArgument)
        );
    }
    assert!(!state.group_position_modes.contains_key(&GroupId::new(1)));
    assert!(apply(
        &mut state,
        Command::CancelOrder { order_id },
        "cancel",
        Some(account),
        ts
    )
    .is_ok());
    assert!(apply(
        &mut state,
        mode(group, PositionMode::Hedging),
        "group-hedge",
        None,
        ts
    )
    .is_ok());
    assert!(place_market(&mut state, account, Side::Buy, "0.10", ts, "group-ticket").is_ok());
    assert!(apply(
        &mut state,
        mode(group, PositionMode::Hedging),
        "same-group-mode",
        None,
        ts
    )
    .is_ok());
    for scope in [PositionModeScope::Account(account), group] {
        assert_eq!(
            apply(
                &mut state,
                mode(scope, PositionMode::Netting),
                "blocked-net",
                None,
                ts
            )
            .code,
            Some(ErrorCode::InvalidArgument)
        );
    }
}

#[test]
fn ticket_quotes_are_symbol_local_after_snapshot_index_rebuild() {
    let ts = 1_000_000_000;
    let mut state = seeded();
    let other = SymbolId::new(1002);
    let mut other_spec = spec();
    other_spec.symbol_id = other;
    other_spec.symbol = "GBPUSD".into();
    other_spec.contract_size = 10_000;
    assert!(state.add_symbol(other_spec));
    quote(&mut state, 1, "1.08421", "1.08433", ts);
    let record_other = |bid, ask, seq| Command::RecordQuote {
        symbol_id: other,
        bid: price(bid),
        ask: price(ask),
        quote_seq: seq,
        source_ts_micros: ts + seq,
        accepted: true,
    };
    assert!(apply(
        &mut state,
        record_other("2.00000", "2.00010", 1),
        "other",
        None,
        ts + 1
    )
    .is_ok());
    let account = open_account(&mut state, ts + 1);
    hedge(&mut state, account, ts + 1);
    assert!(place_market(
        &mut state,
        account,
        Side::Buy,
        "0.10",
        ts + 1,
        "main-ticket"
    )
    .is_ok());
    assert!(apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "other-ticket".into(),
            symbol_id: other,
            side: Side::Buy,
            order_type: OrderType::Market,
            qty: qty("0.10"),
            limit_price: None,
            stop_price: None,
            sl: Some(price("1.90000")),
            tp: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
        },
        "other-ticket",
        Some(account),
        ts + 1
    )
    .is_ok());
    let before = state
        .hedge_tickets
        .values()
        .find(|ticket| ticket.symbol_id == other)
        .unwrap()
        .clone();
    let encoded = postcard::to_allocvec(&state).unwrap();
    let mut restored: State = postcard::from_bytes(&encoded).unwrap();
    restored.hedge_by_account.clear();
    restored.position_holders.clear();
    restored.rebuild_hedge_index();
    restored.rebuild_position_holders();
    assert_eq!(restored, state);
    quote(&mut restored, 2, "1.08500", "1.08510", ts + 2);
    assert_eq!(restored.hedge_tickets[&before.id], before);
    assert_eq!(restored.accounts[&account].floating_pnl.minor(), 660);
    assert!(apply(
        &mut restored,
        record_other("1.89000", "1.89010", 3),
        "other",
        None,
        ts + 3
    )
    .is_ok());
    assert!(!restored.hedge_tickets.contains_key(&before.id));
    assert!(restored.position_holders[&SYMBOL].contains(&account));
    assert!(!restored.position_holders.contains_key(&other));
}

#[test]
fn ticket_commands_check_account_tenant_and_partial_quantity() {
    let ts = 1_000_000_000;
    let mut state = seeded();
    quote(&mut state, 1, "1.08421", "1.08433", ts);
    let owner = open_account(&mut state, ts);
    let other = open_account(&mut state, ts);
    hedge(&mut state, owner, ts);
    assert!(place_market(&mut state, owner, Side::Buy, "0.10", ts, "long").is_ok());
    assert!(place_market(&mut state, owner, Side::Sell, "0.05", ts, "short").is_ok());
    let mut ids = state.hedge_tickets.keys().copied();
    let (a, b) = (ids.next().unwrap(), ids.next().unwrap());
    let modify = |sl| Command::ModifyTicket {
        ticket_id: a,
        sl: Some(sl),
        tp: None,
        clear_sl: false,
        clear_tp: false,
    };
    for payload in [
        modify(price("1.07000")),
        Command::CloseTicket {
            ticket_id: a,
            qty: None,
        },
        Command::CloseBy {
            ticket_a: a,
            ticket_b: b,
        },
    ] {
        for account in [None, Some(other)] {
            assert_eq!(
                apply(&mut state, payload.clone(), "unowned", account, ts).code,
                Some(ErrorCode::PositionNotFound)
            );
        }
        let mut request = env(payload, "other-tenant", Some(owner), ts);
        request.tenant_id = TenantId::new(2);
        assert_eq!(
            apply_command(&mut state, &request, Timestamp::from_micros(ts), 1)
                .response
                .code,
            Some(ErrorCode::TenantMismatch)
        );
    }
    for invalid in [price("1.08430"), Price::parse("1.0700", 4).unwrap()] {
        assert_eq!(
            apply(&mut state, modify(invalid), "invalid-sl", Some(owner), ts).code,
            Some(ErrorCode::InvalidArgument)
        );
    }
    assert!(apply(
        &mut state,
        modify(price("1.07000")),
        "valid-sl",
        Some(owner),
        ts
    )
    .is_ok());
    let close = |qty| Command::CloseTicket {
        ticket_id: a,
        qty: Some(qty),
    };
    assert_eq!(
        apply(
            &mut state,
            close(Qty::parse("0.002", 3).unwrap()),
            "wrong-scale",
            Some(owner),
            ts
        )
        .code,
        Some(ErrorCode::InvalidArgument)
    );
    let partial = apply(&mut state, close(qty("0.02")), "partial", Some(owner), ts);
    assert_eq!(partial.filled_qty, Some(qty("0.02")));
    assert_eq!(partial.realized_pnl.unwrap().minor(), -24);
    assert_eq!(state.hedge_tickets[&a].position.qty, qty("0.08"));
    assert_eq!(state.hedge_tickets[&a].sl, Some(price("1.07000")));
    let ledger = state.ledger.last().unwrap();
    assert_eq!(
        ledger
            .postings
            .iter()
            .map(|p| p.amount.minor())
            .collect::<Vec<_>>(),
        [-24, 24]
    );
}

#[test]
fn close_by_second_leg_error_leaves_financial_state_unchanged() {
    let ts = 1_000_000_000;
    let mut state = seeded();
    quote(&mut state, 1, "1.08421", "1.08433", ts);
    let account = open_account(&mut state, ts);
    hedge(&mut state, account, ts);
    assert!(place_market(&mut state, account, Side::Buy, "0.05", ts, "long").is_ok());
    assert!(place_market(&mut state, account, Side::Sell, "0.10", ts, "short").is_ok());
    let mut ids = state.hedge_tickets.keys().copied();
    let (a, b) = (ids.next().unwrap(), ids.next().unwrap());
    // First leg closes fully, but second needs to revalue a residual with missing margin FX.
    state.symbols.get_mut(&SYMBOL).unwrap().margin_currency = "EUR".into();
    let before = state.clone();
    let result = apply_command(
        &mut state,
        &env(
            Command::CloseBy {
                ticket_a: a,
                ticket_b: b,
            },
            "pair-fail",
            Some(account),
            ts,
        ),
        Timestamp::from_micros(ts),
        1,
    );
    assert_eq!(result.response.code, Some(ErrorCode::NoRate));
    assert_eq!(result.events.len(), 1);
    assert!(matches!(
        result.events[0].payload,
        EventPayload::CommandRejected { .. }
    ));
    state.last_seq = before.last_seq;
    state.idempotency = before.idempotency.clone();
    assert_eq!(state, before);
}

#[test]
fn quote_batch_stops_opening_fills_when_first_fill_trips_breaker() {
    let ts = 1_000_000_000;
    let mut state = seeded();
    quote(&mut state, 1, "1.08421", "1.08433", ts);
    let account = open_account(&mut state, ts);
    let first = buy_limit(&mut state, account, "first", ts);
    let second = buy_limit(&mut state, account, "second", ts);
    let cap = |max_net_qty_minor| Command::SetExposureLimit {
        symbol_id: SYMBOL,
        max_net_qty_minor,
        reason: "cap".into(),
    };
    let clear = || Command::SetTradingBreaker {
        symbol_id: Some(SYMBOL),
        active: false,
        reason: "clear".into(),
    };
    assert!(apply(&mut state, cap(Some(5)), "cap", None, ts).is_ok());
    quote(&mut state, 2, "1.07980", "1.07990", ts + 1);
    assert_eq!(state.orders[&first].state, OrderState::Filled);
    assert_eq!(state.orders[&second].state, OrderState::Pending);
    assert!(state.symbol_breakers.contains_key(&SYMBOL));
    assert!(apply(&mut state, clear(), "unsafe-clear", None, ts + 1).is_ok());
    assert!(state.symbol_breakers.contains_key(&SYMBOL));
    assert!(apply(&mut state, cap(Some(20)), "raise-cap", None, ts + 1).is_ok());
    assert!(apply(&mut state, clear(), "safe-clear", None, ts + 1).is_ok());
    quote(&mut state, 3, "1.07980", "1.07990", ts + 2);
    assert_eq!(state.orders[&second].state, OrderState::Filled);
    assert!(!state.symbol_breakers.contains_key(&SYMBOL));
    assert!(apply(&mut state, cap(Some(19)), "lower-cap", None, ts + 2).is_ok());
    assert!(state.symbol_breakers.contains_key(&SYMBOL));
}
