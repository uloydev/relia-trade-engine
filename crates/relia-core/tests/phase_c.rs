use std::sync::atomic::{AtomicU64, Ordering};

use relia_core::{
    apply_command, convert_money, round_div, Command, CommandEnvelope, EventPayload, FixedLeverage,
    MarginModel, OrderType, OverrideConfig, PriceRounding, Side, SpikeFilterConfig, State,
    SymbolSpec, TimeInForce, TradingCalendar, COMMAND_VERSION, MONEY_SCALE,
};
use relia_types::{
    AccountId, ErrorCode, GroupId, Money, Price, Qty, ShardId, SymbolId, TenantId, Timestamp,
};

const SHARD: ShardId = ShardId::new(0);
const SYMBOL: SymbolId = SymbolId::new(1001);
const DAY_MICROS: u64 = 86_400_000_000;
static NEXT_KEY: AtomicU64 = AtomicU64::new(1);

fn price(value: &str) -> Price {
    Price::parse(value, 5).unwrap()
}

fn qty(value: &str) -> Qty {
    Qty::parse(value, 2).unwrap()
}

fn spec_with(spike_filter: SpikeFilterConfig) -> SymbolSpec {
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
        spike_filter,
        version: 1,
    }
}

fn seeded(spike_filter: SpikeFilterConfig) -> State {
    let mut state = State::new(SHARD);
    assert!(state.add_symbol(spec_with(spike_filter)));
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

fn open_account(state: &mut State, currency: &str, group: u32, ts: u64) -> AccountId {
    let response = apply(
        state,
        Command::OpenAccount {
            currency: currency.into(),
            leverage: 100,
            group_id: GroupId::new(group as u64),
        },
        "open",
        None,
        ts,
    );
    assert!(response.is_ok(), "{:?}", response.code);
    response.account_id.unwrap()
}

fn deposit(state: &mut State, account: AccountId, amount: &str, currency: &str, ts: u64) {
    let response = apply(
        state,
        Command::Deposit {
            amount: Money::parse(amount, MONEY_SCALE).unwrap(),
            currency: currency.into(),
            reference: "test".into(),
        },
        "deposit",
        Some(account),
        ts,
    );
    assert!(response.is_ok(), "{:?}", response.code);
}

fn add_rate(state: &mut State, base: &str, quote: &str, rate: &str, ts: u64) {
    let response = apply(
        state,
        Command::RecordConversionRate {
            base_currency: base.into(),
            quote_currency: quote.into(),
            rate: price(rate),
            rate_seq: 1,
            source_ts_micros: ts,
            accepted: true,
        },
        "rate",
        None,
        ts,
    );
    assert!(response.is_ok());
}

fn quote(state: &mut State, seq: u64, bid: &str, ask: &str, ts: u64) -> Vec<EventPayload> {
    let outcome = apply_command(
        state,
        &env(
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
        ),
        Timestamp::from_micros(ts),
        1,
    );
    outcome
        .events
        .into_iter()
        .map(|event| event.payload)
        .collect()
}

#[test]
fn currency_conversion_margin_pnl_ledger_leg_and_missing_rate() {
    let ts = 1_000_000_000u64;
    let mut state = seeded(SpikeFilterConfig::default());
    add_rate(&mut state, "EUR", "USD", "1.08433", ts);
    add_rate(&mut state, "USD", "EUR", "0.92223", ts);
    quote(&mut state, 1, "1.08421", "1.08433", ts);

    let usd = open_account(&mut state, "USD", 1, ts);
    deposit(&mut state, usd, "10000.00", "USD", ts);
    let converted = apply(
        &mut state,
        Command::Deposit {
            amount: Money::parse("100.00", MONEY_SCALE).unwrap(),
            currency: "EUR".into(),
            reference: "fx".into(),
        },
        "deposit-eur",
        Some(usd),
        ts,
    );
    assert!(converted.is_ok(), "{:?}", converted.code);
    assert_eq!(converted.balance.unwrap().to_string(), "10108.43");
    assert_eq!(state.fx_conversions.len(), 1);
    let leg = state.fx_conversions.values().next().unwrap();
    assert_eq!(leg.from_currency, "EUR");
    assert_eq!(leg.to_currency, "USD");
    assert_eq!(leg.from_amount.to_string(), "100.00");
    assert_eq!(leg.to_amount.to_string(), "108.43");

    let missing = apply(
        &mut state,
        Command::Deposit {
            amount: Money::parse("10.00", MONEY_SCALE).unwrap(),
            currency: "CHF".into(),
            reference: "missing".into(),
        },
        "deposit-chf",
        Some(usd),
        ts,
    );
    assert_eq!(missing.code, Some(ErrorCode::NoRate));

    let eur = open_account(&mut state, "EUR", 1, ts);
    deposit(&mut state, eur, "10000.00", "EUR", ts);
    let placed = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "eur-order".into(),
            symbol_id: SYMBOL,
            side: Side::Buy,
            order_type: OrderType::Market,
            qty: qty("1.00"),
            limit_price: None,
            stop_price: None,
            sl: None,
            tp: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
        },
        "order-eur",
        Some(eur),
        ts,
    );
    assert!(placed.is_ok(), "{:?}", placed.code);
    let position = state.accounts[&eur].positions[&SYMBOL].clone();
    let usd_margin = FixedLeverage
        .required_margin(position.last_price, qty("1.00"), 100_000, 100, MONEY_SCALE)
        .unwrap();
    let expected_margin = convert_money(usd_margin, price("0.92223"), MONEY_SCALE).unwrap();
    assert_eq!(position.required_margin, expected_margin);

    quote(&mut state, 2, "1.09000", "1.09010", ts + 1_000);
    let position = state.accounts[&eur].positions[&SYMBOL].clone();
    let base_pnl = relia_core::unrealized_pnl(
        position.entry_price,
        position.last_price,
        qty("1.00"),
        100_000,
        MONEY_SCALE,
    )
    .unwrap();
    let expected_pnl = convert_money(base_pnl, price("0.92223"), MONEY_SCALE).unwrap();
    assert_eq!(position.unrealized_pnl, expected_pnl);
    assert_eq!(
        state.accounts[&eur].equity,
        state.accounts[&eur]
            .balance
            .checked_add(position.unrealized_pnl)
            .unwrap()
    );
}

#[test]
fn registry_overrides_markup_rounding_calendar_and_expiry() {
    let ts = 1_000_000_000u64;
    let mut state = seeded(SpikeFilterConfig::default());
    quote(&mut state, 1, "1.08421", "1.08433", ts);
    let first = open_account(&mut state, "USD", 7, ts);
    let second = open_account(&mut state, "USD", 7, ts);
    deposit(&mut state, first, "100000.00", "USD", ts);
    deposit(&mut state, second, "100000.00", "USD", ts);

    let configured = apply(
        &mut state,
        Command::ConfigureSymbol {
            spec: spec_with(SpikeFilterConfig::default()),
            reason: "reconfigure".into(),
        },
        "cfg-symbol",
        None,
        ts,
    );
    assert!(configured.is_ok());
    assert_eq!(state.symbols[&SYMBOL].version, 2);

    let group = OverrideConfig {
        spread_markup_bps: Some(10),
        price_rounding: Some(PriceRounding::HalfEven),
        calendar: None,
        gtc_max_age_days: Some(1),
    };
    assert!(apply(
        &mut state,
        Command::ConfigureGroup {
            group_id: GroupId::new(7),
            config: group,
            reason: "group".into(),
        },
        "cfg-group",
        None,
        ts,
    )
    .is_ok());

    let order1 = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "markup-group".into(),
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
        "order-group",
        Some(first),
        ts,
    );
    assert!(order1.is_ok(), "{:?}", order1.code);
    let deal = state.deals[&order1.deal_id.unwrap()].clone();
    let expected_group = Price::try_new(
        price("1.08433").minor()
            + i64::try_from(round_div(1_084_330, 10_000, PriceRounding::HalfEven)).unwrap(),
        5,
    )
    .unwrap();
    assert_eq!(deal.price, expected_group);

    let account_cfg = OverrideConfig {
        spread_markup_bps: Some(20),
        price_rounding: Some(PriceRounding::HalfUp),
        calendar: Some(TradingCalendar::daily_utc_247()),
        gtc_max_age_days: Some(2),
    };
    assert!(apply(
        &mut state,
        Command::ConfigureAccountOverrides {
            account_id: first,
            config: account_cfg.clone(),
            reason: "account".into(),
        },
        "cfg-account",
        None,
        ts,
    )
    .is_ok());
    let order2 = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "markup-account".into(),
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
        "order-account",
        Some(first),
        ts,
    );
    assert!(order2.is_ok(), "{:?}", order2.code);
    let deal2 = state.deals[&order2.deal_id.unwrap()].clone();
    let expected_account = Price::try_new(
        price("1.08433").minor()
            + i64::try_from(round_div(2_168_660, 10_000, PriceRounding::HalfUp)).unwrap(),
        5,
    )
    .unwrap();
    assert_eq!(deal2.price, expected_account);

    let closed = OverrideConfig {
        spread_markup_bps: None,
        price_rounding: None,
        calendar: Some(TradingCalendar::closed_utc()),
        gtc_max_age_days: None,
    };
    assert!(apply(
        &mut state,
        Command::ConfigureGroup {
            group_id: GroupId::new(7),
            config: closed,
            reason: "closed".into(),
        },
        "cfg-closed",
        None,
        ts,
    )
    .is_ok());
    let first_order = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "open-account-calendar".into(),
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
        "order-cal-1",
        Some(first),
        ts,
    );
    assert!(first_order.is_ok(), "{:?}", first_order.code);
    let second_order = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "closed-group-calendar".into(),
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
        "order-cal-2",
        Some(second),
        ts,
    );
    assert_eq!(second_order.code, Some(ErrorCode::MarketClosed));

    let pending = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "gtc-expiry".into(),
            symbol_id: SYMBOL,
            side: Side::Buy,
            order_type: OrderType::Limit,
            qty: qty("0.01"),
            limit_price: Some(price("1.08000")),
            stop_price: None,
            sl: None,
            tp: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
        },
        "order-expiry",
        Some(first),
        ts,
    );
    assert!(pending.is_ok(), "{:?}", pending.code);
    let order = state.orders.get(&pending.order_id.unwrap()).unwrap();
    assert_eq!(
        order.expires_at_micros,
        Some(Timestamp::from_micros(ts + 2 * DAY_MICROS))
    );

    let broker = OverrideConfig {
        spread_markup_bps: Some(0),
        price_rounding: None,
        calendar: Some(TradingCalendar::daily_utc_247()),
        gtc_max_age_days: None,
    };
    assert!(apply(
        &mut state,
        Command::ConfigureBroker {
            config: broker,
            reason: "broker".into(),
        },
        "cfg-broker",
        None,
        ts,
    )
    .is_ok());

    let bad = apply(
        &mut state,
        Command::ConfigureSymbol {
            spec: SymbolSpec {
                tick_size: price("0.00000"),
                ..spec_with(SpikeFilterConfig::default())
            },
            reason: "bad".into(),
        },
        "cfg-bad",
        None,
        ts,
    );
    assert_eq!(bad.code, Some(ErrorCode::InvalidArgument));
}

#[test]
fn spike_filter_quarantine_pauses_orders_and_recovers_on_confirmations() {
    let ts = 1_000_000_000u64;
    let filter = SpikeFilterConfig {
        max_jump_ticks: 5,
        jump_window_micros: 1_000_000,
        min_confirm: 4,
        freeze_after: 2,
    };
    let mut state = seeded(filter);
    let account = open_account(&mut state, "USD", 1, ts);
    deposit(&mut state, account, "100000.00", "USD", ts);
    let events = quote(&mut state, 1, "1.08421", "1.08433", ts);
    assert!(events
        .iter()
        .any(|event| matches!(event, EventPayload::QuoteRecorded { accepted: true, .. })));
    assert_eq!(state.quotes[&SYMBOL].quote_seq, 1);

    let events = quote(&mut state, 2, "1.10000", "1.10010", ts + 1_000);
    assert!(events.iter().any(|event| matches!(
        event,
        EventPayload::QuoteRecorded {
            accepted: false,
            ..
        }
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        EventPayload::TickRejected { reason, .. } if reason == "spike_held"
    )));
    assert_eq!(state.quotes[&SYMBOL].quote_seq, 1);
    assert_eq!(state.market_states[&SYMBOL].rejected_ticks, 1);

    let events = quote(&mut state, 3, "1.10000", "1.10010", ts + 2_000);
    assert!(events.iter().any(|event| matches!(
        event,
        EventPayload::SymbolTradingHalted { reason, .. } if reason == "spike_quarantine"
    )));
    assert!(state.market_states[&SYMBOL].quarantined);

    let rejected = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "blocked".into(),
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
        "order-blocked",
        Some(account),
        ts + 2_500,
    );
    assert_eq!(rejected.code, Some(ErrorCode::SymbolStale));

    let _ = quote(&mut state, 4, "1.10000", "1.10010", ts + 3_000);
    let events = quote(&mut state, 5, "1.10000", "1.10010", ts + 4_000);
    assert!(events
        .iter()
        .any(|event| matches!(event, EventPayload::SymbolTradingResumed { .. })));
    assert!(!state.market_states[&SYMBOL].quarantined);
    assert_eq!(state.quotes[&SYMBOL].quote_seq, 5);
    let resumed = apply(
        &mut state,
        Command::PlaceOrderV2 {
            client_order_id: "resumed".into(),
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
        "order-resumed",
        Some(account),
        ts + 4_100,
    );
    assert!(resumed.is_ok(), "{:?}", resumed.code);
}

#[test]
fn one_minute_bars_close_deterministically_and_emit_events() {
    let mut state = seeded(SpikeFilterConfig::default());
    let events = quote(&mut state, 1, "1.08421", "1.08433", 0);
    assert!(!events
        .iter()
        .any(|event| matches!(event, EventPayload::BarClosed { .. })));
    let _ = quote(&mut state, 2, "1.08500", "1.08510", 10_000_000);
    let events = quote(&mut state, 3, "1.08300", "1.08310", 60_000_000);
    let closed = events
        .iter()
        .find_map(|event| match event {
            EventPayload::BarClosed {
                symbol_id,
                start_micros,
                open,
                high,
                low,
                close,
                volume,
            } => Some((
                *symbol_id,
                start_micros.as_micros(),
                *open,
                *high,
                *low,
                *close,
                *volume,
            )),
            _ => None,
        })
        .expect("BarClosed emitted");
    assert_eq!(closed.0, SYMBOL);
    assert_eq!(closed.1, 0);
    assert_eq!(closed.2, price("1.08421"));
    assert_eq!(closed.3, price("1.08500"));
    assert_eq!(closed.4, price("1.08421"));
    assert_eq!(closed.5, price("1.08500"));
    assert_eq!(closed.6, 2);
    let bars = &state.bars[&SYMBOL];
    assert_eq!(bars[&Timestamp::from_micros(0)].close, price("1.08500"));
    let current = state.market_states[&SYMBOL].current_bar.clone().unwrap();
    assert_eq!(current.start_micros.as_micros(), 60_000_000);
    assert_eq!(current.open, price("1.08300"));
    assert_eq!(current.volume, 1);
}
