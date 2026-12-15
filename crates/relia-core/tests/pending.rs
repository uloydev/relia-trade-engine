use relia_core::{
    apply_command, AccountStatus, ChallengeRules, Command, CommandEnvelope, EventPayload,
    LocalTime, OrderState, OrderType, Side, State, SymbolSpec, TimeInForce, TradingCalendar,
    Weekday, WeeklySessionWindow, COMMAND_VERSION, MONEY_SCALE,
};
use relia_types::{
    AccountId, ErrorCode, GroupId, Money, OrderId, Price, Qty, ShardId, SymbolId, TenantId,
    Timestamp,
};

const SYMBOL: SymbolId = SymbolId::new(1001);
const SHARD: ShardId = ShardId::new(0);

fn price(value: &str) -> Price {
    Price::parse(value, 5).unwrap()
}

fn qty(value: &str) -> Qty {
    Qty::parse(value, 2).unwrap()
}

fn spec_with(
    calendar: TradingCalendar,
    stops_level_ticks: u32,
    freeze_level_ticks: u32,
) -> SymbolSpec {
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
        calendar,
        frozen: false,
        stops_level_ticks,
        freeze_level_ticks,
        asset_class: relia_core::AssetClass::Fx,
        spread_markup_bps: 0,
        price_rounding: relia_core::PriceRounding::HalfEven,
        execution_profile: relia_core::ExecutionProfile::Market,
        spike_filter: relia_core::SpikeFilterConfig::default(),
        version: 1,
    }
}

fn default_spec() -> SymbolSpec {
    spec_with(TradingCalendar::daily_utc_247(), 0, 0)
}

fn envelope(
    command: Command,
    key: &str,
    account_id: Option<AccountId>,
    ts: u64,
) -> CommandEnvelope {
    CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: format!("cmd-{key}-{ts}"),
        idempotency_key: key.into(),
        tenant_id: TenantId::new(1),
        shard_id: SHARD,
        account_id,
        issued_at_micros: ts,
        payload: command,
    }
}

struct Harness {
    state: State,
    ts: u64,
    key_seq: u64,
}

impl Harness {
    fn new(spec: SymbolSpec) -> Self {
        let mut state = State::new(SHARD);
        assert!(state.add_symbol(spec));
        Self {
            state,
            ts: 1_000_000,
            key_seq: 0,
        }
    }

    fn default_harness() -> Self {
        Self::new(default_spec())
    }

    fn next_key(&mut self, prefix: &str) -> String {
        self.key_seq += 1;
        format!("{prefix}-{}", self.key_seq)
    }

    fn apply(
        &mut self,
        command: Command,
        key: &str,
        account_id: Option<AccountId>,
        ts: u64,
    ) -> relia_core::ApplyOutcome {
        let env = envelope(command, key, account_id, ts);
        apply_command(&mut self.state, &env, Timestamp::from_micros(ts), 1)
    }

    fn open_and_deposit(&mut self, amount: &str) -> AccountId {
        let opened = self.apply(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            "open",
            None,
            self.ts,
        );
        assert!(opened.response.is_ok(), "{:?}", opened.response);
        let account_id = opened.response.account_id.unwrap();
        let key = self.next_key("deposit");
        let deposited = self.apply(
            Command::Deposit {
                amount: Money::parse(amount, MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            &key,
            Some(account_id),
            self.ts,
        );
        assert!(deposited.response.is_ok(), "{:?}", deposited.response);
        account_id
    }

    fn quote(&mut self, bid: &str, ask: &str, ts: u64) -> relia_core::ApplyOutcome {
        self.apply(
            Command::RecordQuote {
                symbol_id: SYMBOL,
                bid: price(bid),
                ask: price(ask),
                quote_seq: ts,
                source_ts_micros: ts,
                accepted: true,
            },
            "",
            None,
            ts,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn place(
        &mut self,
        account_id: AccountId,
        side: Side,
        order_type: OrderType,
        qty_value: &str,
        limit: Option<&str>,
        stop: Option<&str>,
        tif: TimeInForce,
        expires_at_micros: Option<u64>,
        ts: u64,
    ) -> relia_core::ApplyOutcome {
        let key = self.next_key("place");
        let client_order_id = key.clone();
        self.apply(
            Command::PlaceOrderV2 {
                client_order_id,
                symbol_id: SYMBOL,
                side,
                order_type,
                qty: qty(qty_value),
                limit_price: limit.map(price),
                stop_price: stop.map(price),
                sl: None,
                tp: None,
                time_in_force: tif,
                expires_at_micros,
            },
            &key,
            Some(account_id),
            ts,
        )
    }
}

fn has_event(
    outcome: &relia_core::ApplyOutcome,
    predicate: impl Fn(&EventPayload) -> bool,
) -> bool {
    outcome.events.iter().any(|e| predicate(&e.payload))
}

fn assert_indexes(state: &State) {
    let mut pending_by_symbol: std::collections::BTreeMap<
        SymbolId,
        std::collections::BTreeSet<OrderId>,
    > = Default::default();
    let mut expiry: std::collections::BTreeMap<Timestamp, std::collections::BTreeSet<OrderId>> =
        Default::default();
    for order in state.orders.values() {
        if order.state == OrderState::Pending {
            pending_by_symbol
                .entry(order.symbol_id)
                .or_default()
                .insert(order.id);
            if let Some(expires) = order.expires_at_micros {
                expiry.entry(expires).or_default().insert(order.id);
            }
        }
    }
    assert_eq!(state.pending_by_symbol, pending_by_symbol);
    assert_eq!(state.expiry_schedule, expiry);
}

#[test]
fn placement_validates_order_type_price_fields_and_tick() {
    let mut h = Harness::default_harness();
    let account_id = h.open_and_deposit("100000.00");
    h.quote("1.08421", "1.08433", 3_000);
    // Limit needs limit, forbids stop.
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        None,
        None,
        TimeInForce::Gtc,
        None,
        4_000,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        Some("1.09000"),
        TimeInForce::Gtc,
        None,
        4_001,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    // Stop needs stop, forbids limit.
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::Stop,
        "1.00",
        Some("1.09000"),
        None,
        TimeInForce::Gtc,
        None,
        4_002,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    // Stop-limit needs both.
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::StopLimit,
        "1.00",
        Some("1.09000"),
        None,
        TimeInForce::Gtc,
        None,
        4_003,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    // Wrong price scale.
    let bad = h.apply(
        Command::PlaceOrderV2 {
            client_order_id: "bad-scale".into(),
            symbol_id: SYMBOL,
            side: Side::Buy,
            order_type: OrderType::Limit,
            qty: qty("1.00"),
            limit_price: Some(Price::parse("1.0800", 4).unwrap()),
            stop_price: None,
            sl: None,
            tp: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
        },
        "bad-scale-key",
        Some(account_id),
        4_004,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    // Market forbids limit/stop.
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::Market,
        "1.00",
        Some("1.08000"),
        None,
        TimeInForce::Gtc,
        None,
        4_005,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    // GTD requires future expiry, GTC/Day forbid expiry.
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        None,
        TimeInForce::Gtd,
        None,
        4_006,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        None,
        TimeInForce::Gtd,
        Some(4_006),
        4_006,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        None,
        TimeInForce::Gtc,
        Some(9_000),
        4_007,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    let bad = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        None,
        TimeInForce::Day,
        Some(9_000),
        4_008,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
}

#[test]
fn non_marketable_limit_rests_pending_and_marketable_limit_fills_at_quote() {
    let mut h = Harness::default_harness();
    let account_id = h.open_and_deposit("100000.00");
    h.quote("1.08421", "1.08433", 3_000);
    let placed = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        None,
        TimeInForce::Gtc,
        None,
        4_000,
    );
    assert!(placed.response.is_ok(), "{:?}", placed.response);
    let order_id = placed.response.order_id.unwrap();
    let order = &h.state.orders[&order_id];
    assert_eq!(order.state, OrderState::Pending);
    assert_eq!(order.fill_price, None);
    assert_eq!(order.deal_id, None);
    assert_eq!(order.time_in_force, TimeInForce::Gtc);
    assert!(!order.triggered);
    assert_eq!(h.state.pending_by_symbol[&SYMBOL].len(), 1);
    assert_indexes(&h.state);

    // Marketable sell limit at bid fills immediately.
    let filled = h.place(
        account_id,
        Side::Sell,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        None,
        TimeInForce::Gtc,
        None,
        4_100,
    );
    assert!(filled.response.is_ok(), "{:?}", filled.response);
    assert_eq!(filled.response.fill_price, Some(price("1.08421")));
    assert_eq!(
        h.state.orders[&filled.response.order_id.unwrap()].state,
        OrderState::Filled
    );
    // Marketable buy limit at ask fills immediately at ask.
    let filled_buy = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08500"),
        None,
        TimeInForce::Gtc,
        None,
        4_200,
    );
    assert_eq!(filled_buy.response.fill_price, Some(price("1.08433")));
    assert_indexes(&h.state);
}

#[test]
fn limit_trigger_fifo_order_and_stop_gap_slippage() {
    let mut h = Harness::default_harness();
    let account_id = h.open_and_deposit("1000000.00");
    h.quote("1.08421", "1.08433", 3_000);
    let first = h
        .place(
            account_id,
            Side::Sell,
            OrderType::Limit,
            "1.00",
            Some("1.09000"),
            None,
            TimeInForce::Gtc,
            None,
            4_000,
        )
        .response
        .order_id
        .unwrap();
    let second = h
        .place(
            account_id,
            Side::Sell,
            OrderType::Limit,
            "1.00",
            Some("1.09000"),
            None,
            TimeInForce::Gtc,
            None,
            4_001,
        )
        .response
        .order_id
        .unwrap();
    let stop = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Stop,
            "1.00",
            None,
            Some("1.09000"),
            TimeInForce::Gtc,
            None,
            4_002,
        )
        .response
        .order_id
        .unwrap();
    assert_indexes(&h.state);
    // Quote crosses limit and stop with a gap above stop.
    let outcome = h.quote("1.09000", "1.09500", 5_000);
    assert!(outcome.response.is_ok());
    assert_eq!(h.state.orders[&first].state, OrderState::Filled);
    assert_eq!(h.state.orders[&second].state, OrderState::Filled);
    assert_eq!(h.state.orders[&stop].state, OrderState::Filled);
    assert_eq!(h.state.orders[&stop].fill_price, Some(price("1.09500")));
    assert!(h.state.orders[&stop].triggered);
    assert!(h.state.orders[&stop].triggered_ts_micros.is_some());
    let deal = &h.state.deals[&h.state.orders[&stop].deal_id.unwrap()];
    assert_eq!(deal.requested_price, Some(price("1.09000")));
    assert_eq!(deal.slippage, Some(price("0.00500")));
    // Limit deals have no requested price or slippage.
    let limit_deal = &h.state.deals[&h.state.orders[&first].deal_id.unwrap()];
    assert_eq!(limit_deal.requested_price, None);
    assert_eq!(limit_deal.slippage, None);
    // Fills occurred in OrderId order.
    let fill_ids: Vec<OrderId> = outcome
        .events
        .iter()
        .filter_map(|e| match e.payload {
            EventPayload::OrderFilled { order_id, .. } => Some(order_id),
            _ => None,
        })
        .collect();
    assert_eq!(fill_ids, vec![first, second, stop]);
    assert_indexes(&h.state);
}

#[test]
fn stop_limit_rests_triggered_until_limit_marketable() {
    let mut h = Harness::default_harness();
    let account_id = h.open_and_deposit("1000000.00");
    h.quote("1.08000", "1.08010", 3_000);
    let id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::StopLimit,
            "1.00",
            Some("1.08500"),
            Some("1.09000"),
            TimeInForce::Gtc,
            None,
            4_000,
        )
        .response
        .order_id
        .unwrap();
    assert_eq!(h.state.orders[&id].state, OrderState::Pending);
    assert!(!h.state.orders[&id].triggered);
    // Trigger fires but ask is above the limit: rests triggered.
    let triggered = h.quote("1.09000", "1.09010", 5_000);
    assert_eq!(h.state.orders[&id].state, OrderState::Pending);
    assert!(h.state.orders[&id].triggered);
    assert!(h.state.orders[&id].triggered_ts_micros.is_some());
    assert!(!has_event(&triggered, |p| matches!(
        p,
        EventPayload::OrderFilled { .. }
    )));
    assert_indexes(&h.state);
    // Later quote is limit-marketable: fills at side quote.
    let filled = h.quote("1.08400", "1.08450", 6_000);
    assert_eq!(h.state.orders[&id].state, OrderState::Filled);
    assert_eq!(h.state.orders[&id].fill_price, Some(price("1.08450")));
    assert!(has_event(&filled, |p| matches!(
        p,
        EventPayload::OrderFilled { .. }
    )));
    assert_indexes(&h.state);
}

#[test]
fn closed_session_and_frozen_symbol_skip_trigger_evaluation() {
    let calendar = TradingCalendar::new(
        "UTC",
        vec![WeeklySessionWindow {
            open_day: Weekday::Monday,
            open: LocalTime {
                hour: 9,
                minute: 0,
                second: 0,
            },
            close_day: Weekday::Monday,
            close: LocalTime {
                hour: 10,
                minute: 0,
                second: 0,
            },
        }],
        Default::default(),
        None,
    )
    .unwrap();
    let mut h = Harness::new(spec_with(calendar, 0, 0));
    let account_id = h.open_and_deposit("1000000.00");
    // Monday 2024-01-01 09:00 UTC in micros.
    let monday_open = 1_704_099_600_000_000u64;
    let monday_inside = monday_open + 60_000_000;
    let monday_after = monday_open + 3_600_000_000 + 1_000_000;
    h.quote("1.08000", "1.08010", monday_inside);
    let id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.07000"),
            None,
            TimeInForce::Gtc,
            None,
            monday_inside + 1_000_000,
        )
        .response
        .order_id
        .unwrap();
    // After close: trigger skipped, GTC remains pending.
    let after_close_quote = h.quote("1.06000", "1.06010", monday_after);
    assert!(after_close_quote.response.is_ok());
    assert_eq!(h.state.orders[&id].state, OrderState::Pending);
    assert_indexes(&h.state);
    // Next week Monday 09:00 UTC: quote is in session and triggers fill.
    let next_monday = monday_open + 7 * 86_400_000_000;
    let outcome = h.apply(
        Command::RecordQuote {
            symbol_id: SYMBOL,
            bid: price("1.06000"),
            ask: price("1.06010"),
            quote_seq: 99,
            source_ts_micros: next_monday + 60_000_000,
            accepted: true,
        },
        "",
        None,
        next_monday + 60_000_000,
    );
    assert!(outcome.response.is_ok());
    assert_eq!(h.state.orders[&id].state, OrderState::Filled);

    // Frozen symbol: freeze and try to trigger another pending order.
    let monday2 = next_monday + 86_400_000_000; // Tuesday -> closed, so use same Monday? place another at open
    let _ = monday2;
    let open_time = next_monday + 60_500_000;
    let id2 = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.05000"),
            None,
            TimeInForce::Gtc,
            None,
            open_time,
        )
        .response
        .order_id
        .unwrap();
    let freeze = h.apply(
        Command::FreezeSymbol {
            symbol_id: SYMBOL,
            frozen: true,
            reason: "test".into(),
        },
        "freeze-1",
        Some(account_id),
        open_time + 1_000,
    );
    assert!(freeze.response.is_ok());
    h.quote("1.04000", "1.04010", open_time + 2_000);
    assert_eq!(h.state.orders[&id2].state, OrderState::Pending);
    let unfreeze = h.apply(
        Command::FreezeSymbol {
            symbol_id: SYMBOL,
            frozen: false,
            reason: "test".into(),
        },
        "unfreeze-1",
        Some(account_id),
        open_time + 3_000,
    );
    assert!(unfreeze.response.is_ok());
    h.quote("1.04000", "1.04010", open_time + 4_000);
    assert_eq!(h.state.orders[&id2].state, OrderState::Filled);
}

#[test]
fn day_gtc_max_age_and_gtd_expiry_ordering_and_idempotent_duplicate() {
    let mut spec = default_spec();
    spec.calendar.gtc_max_age_days = Some(2);
    let mut h = Harness::new(spec);
    let account_id = h.open_and_deposit("1000000.00");
    h.quote("1.08421", "1.08433", 3_000);
    let day_expiry = h.state.symbols[&SYMBOL]
        .calendar
        .next_close(Timestamp::from_micros(4_000))
        .unwrap()
        .as_micros();
    let day_id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.06000"),
            None,
            TimeInForce::Day,
            None,
            4_000,
        )
        .response
        .order_id
        .unwrap();
    assert_eq!(
        h.state.orders[&day_id].expires_at_micros,
        Some(Timestamp::from_micros(day_expiry))
    );
    let gtc_id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.06000"),
            None,
            TimeInForce::Gtc,
            None,
            4_100,
        )
        .response
        .order_id
        .unwrap();
    let gtc_expiry = 4_100 + 2 * 86_400_000_000;
    assert_eq!(
        h.state.orders[&gtc_id].expires_at_micros,
        Some(Timestamp::from_micros(gtc_expiry))
    );
    let gtd_id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.06000"),
            None,
            TimeInForce::Gtd,
            Some(170_000_000_000),
            4_500,
        )
        .response
        .order_id
        .unwrap();
    assert_indexes(&h.state);
    // Expiry sweep before dispatch at exact expiry: order expires and does not fill on crossing quote.
    let outcome = h.quote("1.07000", "1.07010", day_expiry);
    assert!(outcome.response.is_ok());
    assert_eq!(h.state.orders[&day_id].state, OrderState::Expired);
    let expired_idx = outcome.events.iter().position(|e| matches!(e.payload, EventPayload::OrderExpired { order_id, .. } if order_id == day_id)).unwrap();
    let quote_idx = outcome
        .events
        .iter()
        .position(|e| matches!(e.payload, EventPayload::QuoteRecorded { .. }))
        .unwrap();
    assert!(
        expired_idx < quote_idx,
        "expiry event must precede command events"
    );
    assert_indexes(&h.state);
    // Idempotent duplicate of a prior deposited command does not sweep expiry.
    let deposit_key = "idem-deposit";
    let original_deposit = h.apply(
        Command::Deposit {
            amount: Money::parse("1.00", MONEY_SCALE).unwrap(),
            currency: "USD".into(),
            reference: "idem".into(),
        },
        deposit_key,
        Some(account_id),
        100,
    );
    assert!(original_deposit.response.is_ok());
    let seq_before = h.state.last_seq;
    let duplicate = h.apply(
        Command::Deposit {
            amount: Money::parse("1.00", MONEY_SCALE).unwrap(),
            currency: "USD".into(),
            reference: "idem".into(),
        },
        deposit_key,
        Some(account_id),
        gtd_id_expiry(&h, gtd_id),
    );
    assert!(duplicate.response.idempotent_replay);
    assert!(duplicate.events.is_empty());
    assert_eq!(h.state.orders[&gtd_id].state, OrderState::Pending);
    assert_eq!(h.state.last_seq, seq_before);
    // Any non-duplicate command sweeps GTD at expiry.
    let key_1 = h.next_key("sweep");
    let sweep = h.apply(
        Command::Deposit {
            amount: Money::parse("1.00", MONEY_SCALE).unwrap(),
            currency: "USD".into(),
            reference: "sweep".into(),
        },
        &key_1,
        Some(account_id),
        gtd_id_expiry(&h, gtd_id),
    );
    assert_eq!(h.state.orders[&gtd_id].state, OrderState::Expired);
    assert!(has_event(
        &sweep,
        |p| matches!(p, EventPayload::OrderExpired { order_id, .. } if *order_id == gtd_id)
    ));
    // GTC max age expires at its computed timestamp.
    let gtc_sweep = h.quote("1.08421", "1.08433", gtc_expiry);
    assert_eq!(h.state.orders[&gtc_id].state, OrderState::Expired);
    assert!(has_event(
        &gtc_sweep,
        |p| matches!(p, EventPayload::OrderExpired { order_id, .. } if *order_id == gtc_id)
    ));
    assert_indexes(&h.state);
}

fn gtd_id_expiry(h: &Harness, id: OrderId) -> u64 {
    h.state.orders[&id].expires_at_micros.unwrap().as_micros()
}

#[test]
fn modify_rules_triggered_stop_limit_stops_freeze_and_cancel() {
    let mut h = Harness::new(spec_with(TradingCalendar::daily_utc_247(), 10, 5));
    let account_id = h.open_and_deposit("1000000.00");
    h.quote("1.08421", "1.08433", 3_000);
    // Reference too close to side price: buy limit within 10 ticks of ask is rejected.
    let too_close = h.place(
        account_id,
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08430"),
        None,
        TimeInForce::Gtc,
        None,
        4_000,
    );
    assert_eq!(too_close.response.code, Some(ErrorCode::OrderTooClose));
    // Safely away from ask (> 10 ticks): 1.08000.
    let id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.08000"),
            None,
            TimeInForce::Gtc,
            None,
            4_100,
        )
        .response
        .order_id
        .unwrap();
    // Empty modify rejected.
    let key_2 = h.next_key("mod-empty");

    let empty = h.apply(
        Command::ModifyOrder {
            order_id: id,
            qty: None,
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
        },
        &key_2,
        Some(account_id),
        4_200,
    );
    assert_eq!(empty.response.code, Some(ErrorCode::InvalidArgument));
    // Wrong owner/tenant.
    let key_3 = h.next_key("mod-owner");

    let wrong_owner = h.apply(
        Command::ModifyOrder {
            order_id: id,
            qty: Some(qty("2.00")),
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
        },
        &key_3,
        Some(AccountId::new(999)),
        4_201,
    );
    assert_eq!(wrong_owner.response.code, Some(ErrorCode::OrderNotFound));
    // Modify qty keeps expiry and updates timestamp, emits OrderModified.
    let key_4 = h.next_key("mod-qty");

    let modified = h.apply(
        Command::ModifyOrder {
            order_id: id,
            qty: Some(qty("2.00")),
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
        },
        &key_4,
        Some(account_id),
        4_300,
    );
    assert!(modified.response.is_ok(), "{:?}", modified.response);
    assert_eq!(h.state.orders[&id].qty, qty("2.00"));
    assert_eq!(
        h.state.orders[&id].updated_ts_micros,
        Some(Timestamp::from_micros(4_300))
    );
    assert!(has_event(
        &modified,
        |p| matches!(p, EventPayload::OrderModified { order_id, .. } if *order_id == id)
    ));
    assert_indexes(&h.state);
    // Modify price to marketable re-evaluates and fills immediately with OrderModified before OrderFilled.
    let key_5 = h.next_key("mod-price");

    let marketable = h.apply(
        Command::ModifyOrder {
            order_id: id,
            qty: None,
            limit_price: Some(price("1.08500")),
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
        },
        &key_5,
        Some(account_id),
        4_400,
    );
    assert!(marketable.response.is_ok(), "{:?}", marketable.response);
    assert_eq!(h.state.orders[&id].state, OrderState::Filled);
    let modified_idx = marketable
        .events
        .iter()
        .position(|e| matches!(e.payload, EventPayload::OrderModified { .. }))
        .unwrap();
    let filled_idx = marketable
        .events
        .iter()
        .position(|e| matches!(e.payload, EventPayload::OrderFilled { .. }))
        .unwrap();
    assert!(modified_idx < filled_idx);
    // Terminal modify rejected.
    let key_6 = h.next_key("mod-terminal");

    let terminal = h.apply(
        Command::ModifyOrder {
            order_id: id,
            qty: Some(qty("1.00")),
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
        },
        &key_6,
        Some(account_id),
        4_500,
    );
    assert_eq!(terminal.response.code, Some(ErrorCode::OrderNotCancellable));

    // Stop-limit triggered; stop price cannot change, limit can.
    h.quote("1.10000", "1.10010", 5_000);
    let sl_id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::StopLimit,
            "1.00",
            Some("1.09500"),
            Some("1.10000"),
            TimeInForce::Gtc,
            None,
            5_100,
        )
        .response
        .order_id
        .unwrap();
    // Quote above stop but above limit: rests triggered.
    h.quote("1.10000", "1.10010", 5_200);
    assert!(h.state.orders[&sl_id].triggered);
    assert_eq!(h.state.orders[&sl_id].state, OrderState::Pending);
    let key_7 = h.next_key("mod-stop");

    let stop_change = h.apply(
        Command::ModifyOrder {
            order_id: sl_id,
            qty: None,
            limit_price: None,
            stop_price: Some(price("1.11000")),
            time_in_force: None,
            expires_at_micros: None,
        },
        &key_7,
        Some(account_id),
        5_300,
    );
    assert_eq!(stop_change.response.code, Some(ErrorCode::InvalidArgument));
    let key_8 = h.next_key("mod-limit");

    let limit_change = h.apply(
        Command::ModifyOrder {
            order_id: sl_id,
            qty: None,
            limit_price: Some(price("1.10020")),
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
        },
        &key_8,
        Some(account_id),
        5_400,
    );
    assert!(limit_change.response.is_ok(), "{:?}", limit_change.response);
    assert_eq!(h.state.orders[&sl_id].state, OrderState::Filled);

    // Freeze level rejects modify and cancel within 5 ticks of reference.
    h.quote("1.10000", "1.10010", 6_000);
    let freeze_id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.09900"),
            None,
            TimeInForce::Gtc,
            None,
            6_100,
        )
        .response
        .order_id
        .unwrap();
    // Move ask within 5 ticks above the 1.09900 limit without making it marketable.
    h.quote("1.09896", "1.09902", 6_200);
    let key_9 = h.next_key("mod-frozen");

    let frozen_modify = h.apply(
        Command::ModifyOrder {
            order_id: freeze_id,
            qty: Some(qty("2.00")),
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
        },
        &key_9,
        Some(account_id),
        6_300,
    );
    assert_eq!(frozen_modify.response.code, Some(ErrorCode::OrderFrozen));
    let key_10 = h.next_key("cancel-frozen");

    let frozen_cancel = h.apply(
        Command::CancelOrder {
            order_id: freeze_id,
        },
        &key_10,
        Some(account_id),
        6_400,
    );
    assert_eq!(frozen_cancel.response.code, Some(ErrorCode::OrderFrozen));
    // Move price away above the limit and cancel succeeds.
    h.quote("1.10500", "1.10510", 6_500);
    let key_11 = h.next_key("cancel-ok");

    let cancelled = h.apply(
        Command::CancelOrder {
            order_id: freeze_id,
        },
        &key_11,
        Some(account_id),
        6_600,
    );
    assert!(cancelled.response.is_ok(), "{:?}", cancelled.response);
    assert_eq!(h.state.orders[&freeze_id].state, OrderState::Cancelled);
    assert_indexes(&h.state);
    // Terminal cancel rejected.
    let key_12 = h.next_key("cancel-terminal");

    let cancel_terminal = h.apply(
        Command::CancelOrder { order_id: id },
        &key_12,
        Some(account_id),
        6_700,
    );
    assert_eq!(
        cancel_terminal.response.code,
        Some(ErrorCode::OrderNotCancellable)
    );
}

#[test]
fn modify_tif_recomputes_expiry_and_idempotency_conflicts() {
    let mut h = Harness::default_harness();
    let account_id = h.open_and_deposit("1000000.00");
    h.quote("1.08421", "1.08433", 3_000);
    let id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.08000"),
            None,
            TimeInForce::Gtc,
            None,
            4_000,
        )
        .response
        .order_id
        .unwrap();
    assert_eq!(h.state.orders[&id].expires_at_micros, None);
    let day_expiry = h.state.symbols[&SYMBOL]
        .calendar
        .next_close(Timestamp::from_micros(5_000))
        .unwrap();
    let modify = Command::ModifyOrder {
        order_id: id,
        qty: None,
        limit_price: None,
        stop_price: None,
        time_in_force: Some(TimeInForce::Day),
        expires_at_micros: None,
    };
    let first = h.apply(modify.clone(), "mod-day-1", Some(account_id), 5_000);
    assert!(first.response.is_ok(), "{:?}", first.response);
    assert_eq!(h.state.orders[&id].time_in_force, TimeInForce::Day);
    assert_eq!(h.state.orders[&id].expires_at_micros, Some(day_expiry));
    // Duplicate returns original response with no new events.
    let seq_before = h.state.last_seq;
    let duplicate = h.apply(modify, "mod-day-1", Some(account_id), 5_500);
    assert!(duplicate.response.idempotent_replay);
    assert!(duplicate.events.is_empty());
    assert_eq!(h.state.last_seq, seq_before);
    // Same key different command conflicts.
    let conflict = h.apply(
        Command::ModifyOrder {
            order_id: id,
            qty: Some(qty("2.00")),
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
        },
        "mod-day-1",
        Some(account_id),
        5_600,
    );
    assert_eq!(conflict.response.code, Some(ErrorCode::IdempotencyConflict));
    // Modify expiry for Day is forbidden.
    let bad = h.apply(
        Command::ModifyOrder {
            order_id: id,
            qty: None,
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: Some(9_000),
        },
        "mod-day-expiry",
        Some(account_id),
        5_700,
    );
    assert_eq!(bad.response.code, Some(ErrorCode::InvalidArgument));
    assert_indexes(&h.state);
}

#[test]
fn trigger_margin_failure_rejects_with_no_money_and_inactive_account_cancels_pending() {
    let mut spec = default_spec();
    spec.contract_size = 1;
    let mut h = Harness::new(spec);
    let account_id = h.open_and_deposit("20.00");
    h.quote("10.00", "10.01", 3_000);
    // Pending buy limit 1.00 at 10.00 requires 10/100 = 0.10 margin? leverage 100 => 0.10.
    // Use qty 50 so margin 5.00 at 10.00.
    let _pending_id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "50.00",
            Some("10.00"),
            None,
            TimeInForce::Gtc,
            None,
            4_000,
        )
        .response
        .order_id
        .unwrap();
    // Consume almost all free margin with a market order 100 qty at ask 10.01 -> margin 10.01.
    let market = h.place(
        account_id,
        Side::Buy,
        OrderType::Market,
        "100.00",
        None,
        None,
        TimeInForce::Gtc,
        None,
        4_100,
    );
    assert!(market.response.is_ok(), "{:?}", market.response);
    // Free margin now ~9.90? Original 20 - 10.01 = 9.99. Pending 50 at 10.00 needs 5.00 => still fits.
    // Consume more via second market order 50 -> margin 5.00; free ~4.99 < 5.00.
    let market2 = h.place(
        account_id,
        Side::Buy,
        OrderType::Market,
        "50.00",
        None,
        None,
        TimeInForce::Gtc,
        None,
        4_200,
    );
    assert!(market2.response.is_ok(), "{:?}", market2.response);
    let pending = h.state.pending_by_symbol[&SYMBOL]
        .iter()
        .copied()
        .next()
        .unwrap();
    let quote = h.quote("9.99", "10.00", 5_000);
    assert_eq!(h.state.orders[&pending].state, OrderState::Rejected);
    assert_eq!(
        h.state.orders[&pending].reject_code,
        Some(ErrorCode::NoMoney)
    );
    assert!(has_event(
        &quote,
        |p| matches!(p, EventPayload::OrderRejected { reason_code, .. } if *reason_code == ErrorCode::NoMoney)
    ));
    assert_indexes(&h.state);

    // Challenge failure suspends account and cancels its pending orders.
    let mut h = Harness::new(spec_with(TradingCalendar::daily_utc_247(), 0, 0));
    let account_id = h.open_and_deposit("100000.00");
    h.quote("1.10000", "1.10010", 3_000);
    let start = h.apply(
        Command::StartChallenge {
            rules: ChallengeRules {
                profit_target: Money::parse("1000000.00", 2).unwrap(),
                max_daily_loss: Money::parse("50.00", 2).unwrap(),
                max_total_drawdown: Money::parse("1000000.00", 2).unwrap(),
                min_trading_days: 0,
                max_consistency_bps: None,
            },
        },
        "challenge-start",
        Some(account_id),
        3_100,
    );
    assert!(start.response.is_ok(), "{:?}", start.response);
    let pending_id = h
        .place(
            account_id,
            Side::Buy,
            OrderType::Limit,
            "1.00",
            Some("1.00000"),
            None,
            TimeInForce::Gtc,
            None,
            3_200,
        )
        .response
        .order_id
        .unwrap();
    let market = h.place(
        account_id,
        Side::Buy,
        OrderType::Market,
        "1.00",
        None,
        None,
        TimeInForce::Gtc,
        None,
        3_300,
    );
    assert!(market.response.is_ok(), "{:?}", market.response);
    // Quote drops and loses more than 1.00 daily loss limit -> challenge failed -> account suspended.
    let losing = h.quote("1.09900", "1.09910", 4_000);
    assert_eq!(
        h.state.accounts[&account_id].status,
        AccountStatus::Suspended
    );
    assert_eq!(h.state.orders[&pending_id].state, OrderState::Cancelled);
    assert!(has_event(
        &losing,
        |p| matches!(p, EventPayload::OrderCancelled { order_id, .. } if *order_id == pending_id)
    ));
    assert_indexes(&h.state);
}
