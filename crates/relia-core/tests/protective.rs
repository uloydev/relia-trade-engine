use relia_core::{
    apply_command, AccountStatus, ChallengeRules, Command, CommandEnvelope, EventPayload,
    OrderState, OrderType, Side, State, SymbolSpec, TimeInForce, TradingCalendar, COMMAND_VERSION,
    MONEY_SCALE,
};
use relia_types::{
    AccountId, ErrorCode, GroupId, Money, OrderId, Price, Qty, ShardId, SymbolId, TenantId,
    Timestamp,
};

const SYMBOL: SymbolId = SymbolId::new(1001);
const SHARD: ShardId = ShardId::new(0);
const TS: u64 = 1_000_000;

fn price(value: &str) -> Price {
    Price::parse(value, 5).unwrap()
}
fn qty(value: &str) -> Qty {
    Qty::parse(value, 2).unwrap()
}

fn spec_with(stops_level_ticks: u32) -> SymbolSpec {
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
        stops_level_ticks,
        freeze_level_ticks: 0,
        asset_class: relia_core::AssetClass::Fx,
        spread_markup_bps: 0,
        price_rounding: relia_core::PriceRounding::HalfEven,
        execution_profile: relia_core::ExecutionProfile::Market,
        spike_filter: relia_core::SpikeFilterConfig::default(),
        version: 1,
    }
}

fn envelope(command: Command, key: &str, account: Option<AccountId>, ts: u64) -> CommandEnvelope {
    CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: format!("cmd-{key}-{ts}"),
        idempotency_key: key.into(),
        tenant_id: TenantId::new(1),
        shard_id: SHARD,
        account_id: account,
        issued_at_micros: ts,
        payload: command,
    }
}

struct Harness {
    state: State,
    account_id: AccountId,
    symbol_id: SymbolId,
    key_seq: u64,
}

impl Harness {
    fn new(spec: SymbolSpec) -> Self {
        let mut state = State::new(SHARD);
        let symbol_id = spec.symbol_id;
        assert!(state.add_symbol(spec));
        let account_id = Self::funded_account(&mut state, "first");
        let mut h = Self {
            state,
            account_id,
            symbol_id,
            key_seq: 0,
        };
        h.quote("1.08421", "1.08433", TS);
        h
    }

    fn funded_account(state: &mut State, key: &str) -> AccountId {
        let open = envelope(
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
            &format!("open-{key}"),
            None,
            TS,
        );
        let out = apply_command(state, &open, Timestamp::from_micros(TS), 1);
        let account_id = out.response.account_id.unwrap();
        let deposit = envelope(
            Command::Deposit {
                amount: Money::parse("1000000.00", MONEY_SCALE).unwrap(),
                currency: "USD".into(),
                reference: "seed".into(),
            },
            &format!("deposit-{key}"),
            Some(account_id),
            TS,
        );
        assert!(
            apply_command(state, &deposit, Timestamp::from_micros(TS), 1)
                .response
                .is_ok()
        );
        account_id
    }

    fn next_key(&mut self, prefix: &str) -> String {
        self.key_seq += 1;
        format!("{prefix}-{}", self.key_seq)
    }

    fn apply(&mut self, command: Command, key: &str, ts: u64) -> relia_core::ApplyOutcome {
        let env = envelope(command, key, Some(self.account_id), ts);
        apply_command(&mut self.state, &env, Timestamp::from_micros(ts), 1)
    }

    fn quote(&mut self, bid: &str, ask: &str, ts: u64) -> relia_core::ApplyOutcome {
        let env = envelope(
            Command::RecordQuote {
                symbol_id: self.symbol_id,
                bid: price(bid),
                ask: price(ask),
                quote_seq: ts,
                source_ts_micros: ts,
                accepted: true,
            },
            "",
            None,
            ts,
        );
        apply_command(&mut self.state, &env, Timestamp::from_micros(ts), 1)
    }

    #[allow(clippy::too_many_arguments)]
    fn place_v2(
        &mut self,
        side: Side,
        order_type: OrderType,
        qty_value: &str,
        limit: Option<&str>,
        stop: Option<&str>,
        sl: Option<&str>,
        tp: Option<&str>,
        tif: TimeInForce,
        ts: u64,
    ) -> relia_core::ApplyOutcome {
        let key = self.next_key("place");
        self.apply(
            Command::PlaceOrderV2 {
                client_order_id: key.clone(),
                symbol_id: self.symbol_id,
                side,
                order_type,
                qty: qty(qty_value),
                limit_price: limit.map(price),
                stop_price: stop.map(price),
                sl: sl.map(price),
                tp: tp.map(price),
                time_in_force: tif,
                expires_at_micros: None,
            },
            &key,
            ts,
        )
    }
}

fn active_protective_ids(state: &State, account_id: AccountId) -> Vec<OrderId> {
    state
        .orders
        .values()
        .filter(|o| {
            o.account_id == account_id
                && o.parent_order_id.is_some()
                && o.state == OrderState::Active
        })
        .map(|o| o.id)
        .collect()
}

fn assert_indexes(state: &State) {
    let mut pending: std::collections::BTreeMap<SymbolId, std::collections::BTreeSet<OrderId>> =
        Default::default();
    let mut expiry: std::collections::BTreeMap<Timestamp, std::collections::BTreeSet<OrderId>> =
        Default::default();
    for order in state.orders.values() {
        if matches!(order.state, OrderState::Pending | OrderState::Active) {
            pending.entry(order.symbol_id).or_default().insert(order.id);
            if order.state == OrderState::Pending {
                if let Some(expires) = order.expires_at_micros {
                    expiry.entry(expires).or_default().insert(order.id);
                }
            }
        }
    }
    assert_eq!(state.pending_by_symbol, pending);
    assert_eq!(state.expiry_schedule, expiry);
}

#[test]
fn market_buy_attaches_sl_tp_protective_orders_and_sl_oco_closes_position() {
    let mut h = Harness::new(spec_with(0));
    let placed = h.place_v2(
        Side::Buy,
        OrderType::Market,
        "1.00",
        None,
        None,
        Some("1.08000"),
        Some("1.09500"),
        TimeInForce::Gtc,
        TS + 1_000,
    );
    assert!(placed.response.is_ok(), "{:?}", placed.response);
    let entry_id = placed.response.order_id.unwrap();
    let entry = &h.state.orders[&entry_id];
    assert_eq!(entry.state, OrderState::Filled);
    assert_eq!(entry.sl, Some(price("1.08000")));
    assert_eq!(entry.tp, Some(price("1.09500")));
    assert_eq!(entry.parent_order_id, None);
    let active = active_protective_ids(&h.state, h.account_id);
    assert_eq!(active, vec![OrderId::new(2), OrderId::new(3)]);
    let sl = &h.state.orders[&OrderId::new(2)];
    let tp = &h.state.orders[&OrderId::new(3)];
    assert_eq!(sl.order_type, OrderType::Stop);
    assert_eq!(sl.side, Side::Sell);
    assert_eq!(sl.stop_price, Some(price("1.08000")));
    assert_eq!(sl.qty, qty("1.00"));
    assert_eq!(sl.parent_order_id, Some(entry_id));
    assert_eq!(tp.order_type, OrderType::Limit);
    assert_eq!(tp.side, Side::Sell);
    assert_eq!(tp.limit_price, Some(price("1.09500")));
    assert_eq!(tp.qty, qty("1.00"));
    assert_eq!(tp.parent_order_id, Some(entry_id));
    assert_eq!(
        h.state.accounts[&h.account_id].positions[&SYMBOL].qty,
        qty("1.00")
    );
    assert_indexes(&h.state);

    // Gap through SL: fills at current bid, requested stop and slippage recorded.
    let trigger = h.quote("1.07990", "1.08000", TS + 10_000);
    assert!(trigger.response.is_ok());
    assert_eq!(h.state.orders[&OrderId::new(2)].state, OrderState::Filled);
    assert_eq!(
        h.state.orders[&OrderId::new(2)].fill_price,
        Some(price("1.07990"))
    );
    assert_eq!(
        h.state.orders[&OrderId::new(3)].state,
        OrderState::Cancelled
    );
    assert!(trigger.events.iter().any(|e| matches!(
        e.payload,
        EventPayload::OrderCancelled { order_id, ref reason }
            if order_id == OrderId::new(3) && reason == "oco_sibling"
    )));
    let deal = &h.state.deals[&h.state.orders[&OrderId::new(2)].deal_id.unwrap()];
    assert_eq!(deal.qty, qty("1.00"));
    assert_eq!(deal.requested_price, Some(price("1.08000")));
    assert_eq!(deal.slippage, Some(price("0.00010")));
    assert!(h.state.accounts[&h.account_id].positions.is_empty());
    assert_indexes(&h.state);
}

#[test]
fn market_sell_attaches_buy_protection_and_tp_oco_closes_short() {
    let mut h = Harness::new(spec_with(0));
    let placed = h.place_v2(
        Side::Sell,
        OrderType::Market,
        "2.00",
        None,
        None,
        Some("1.09000"),
        Some("1.07000"),
        TimeInForce::Gtc,
        TS + 1_000,
    );
    assert!(placed.response.is_ok(), "{:?}", placed.response);
    let entry_id = placed.response.order_id.unwrap();
    let active = active_protective_ids(&h.state, h.account_id);
    assert_eq!(active.len(), 2);
    let sl = &h.state.orders[&active[0]];
    let tp = &h.state.orders[&active[1]];
    assert_eq!(sl.side, Side::Buy);
    assert_eq!(sl.order_type, OrderType::Stop);
    assert_eq!(sl.stop_price, Some(price("1.09000")));
    assert_eq!(sl.qty, qty("2.00"));
    assert_eq!(sl.parent_order_id, Some(entry_id));
    assert_eq!(tp.side, Side::Buy);
    assert_eq!(tp.order_type, OrderType::Limit);
    assert_eq!(tp.limit_price, Some(price("1.07000")));
    // Quote drops to ask 1.06990: TP buy limit fills at ask, SL cancelled.
    let trigger = h.quote("1.06980", "1.06990", TS + 10_000);
    assert!(trigger.response.is_ok());
    assert_eq!(h.state.orders[&active[1]].state, OrderState::Filled);
    assert_eq!(
        h.state.orders[&active[1]].fill_price,
        Some(price("1.06990"))
    );
    assert_eq!(h.state.orders[&active[0]].state, OrderState::Cancelled);
    assert!(h.state.accounts[&h.account_id].positions.is_empty());
    assert_indexes(&h.state);
}

#[test]
fn pending_limit_with_sl_tp_creates_protection_only_after_fill() {
    let mut h = Harness::new(spec_with(0));
    let placed = h.place_v2(
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        None,
        Some("1.07500"),
        Some("1.09000"),
        TimeInForce::Gtc,
        TS + 1_000,
    );
    assert!(placed.response.is_ok(), "{:?}", placed.response);
    let entry_id = placed.response.order_id.unwrap();
    assert_eq!(h.state.orders[&entry_id].state, OrderState::Pending);
    assert!(active_protective_ids(&h.state, h.account_id).is_empty());
    // Quote asks 1.07990: pending buy limit fills at ask and attaches protection.
    let filled = h.quote("1.07980", "1.07990", TS + 5_000);
    assert!(filled.response.is_ok());
    assert_eq!(h.state.orders[&entry_id].state, OrderState::Filled);
    let active = active_protective_ids(&h.state, h.account_id);
    assert_eq!(active.len(), 2);
    assert_eq!(
        h.state.orders[&active[0]].stop_price,
        Some(price("1.07500"))
    );
    assert_eq!(
        h.state.orders[&active[1]].limit_price,
        Some(price("1.09000"))
    );
    assert_eq!(
        h.state.accounts[&h.account_id].positions[&SYMBOL].qty,
        qty("1.00")
    );
    assert_indexes(&h.state);
}

#[test]
fn cancel_one_protective_cancels_sibling_and_partial_close_adjusts_remaining() {
    let mut h = Harness::new(spec_with(0));
    let placed = h.place_v2(
        Side::Buy,
        OrderType::Market,
        "2.00",
        None,
        None,
        Some("1.00000"),
        Some("1.20000"),
        TimeInForce::Gtc,
        TS + 1_000,
    );
    let entry_id = placed.response.order_id.unwrap();
    let active = active_protective_ids(&h.state, h.account_id);
    assert_eq!(active.len(), 2);
    // Cancel TP => SL also cancelled (OCO); position remains open.
    let cancel_key = h.next_key("cancel-tp");
    let cancel = h.apply(
        Command::CancelOrder {
            order_id: active[1],
        },
        &cancel_key,
        TS + 2_000,
    );
    assert!(cancel.response.is_ok(), "{:?}", cancel.response);
    assert_eq!(h.state.orders[&active[0]].state, OrderState::Cancelled);
    assert_eq!(h.state.orders[&active[1]].state, OrderState::Cancelled);
    assert!(h.state.accounts[&h.account_id]
        .positions
        .contains_key(&SYMBOL));
    assert_indexes(&h.state);

    // New entry with protection, then partial close.
    let second = h.place_v2(
        Side::Buy,
        OrderType::Market,
        "2.00",
        None,
        None,
        Some("1.00000"),
        Some("1.20000"),
        TimeInForce::Gtc,
        TS + 3_000,
    );
    let second_id = second.response.order_id.unwrap();
    assert!(second.response.is_ok(), "{:?}", second.response);
    // Position now 4.00 long? first entry was 2.00 long, second adds 2.00 => 4.00; protection replaced to 4.00 qty.
    assert_eq!(h.state.orders[&second_id].state, OrderState::Filled);
    let active = active_protective_ids(&h.state, h.account_id);
    assert_eq!(active.len(), 2);
    assert_eq!(h.state.orders[&active[0]].qty, qty("4.00"));
    assert_eq!(h.state.orders[&active[1]].qty, qty("4.00"));

    h.quote("1.08000", "1.08010", TS + 10_000);
    let partial_key = h.next_key("partial-close");
    let partial = h.apply(
        Command::ClosePosition {
            symbol_id: SYMBOL,
            qty: Some(qty("1.00")),
        },
        &partial_key,
        TS + 11_000,
    );
    assert!(partial.response.is_ok(), "{:?}", partial.response);
    assert_eq!(
        h.state.accounts[&h.account_id].positions[&SYMBOL].qty,
        qty("3.00")
    );
    assert_eq!(
        partial.response.realized_pnl,
        Some(Money::parse("-433.00", 2).unwrap())
    );
    let active = active_protective_ids(&h.state, h.account_id);
    assert_eq!(active.len(), 2);
    assert_eq!(h.state.orders[&active[0]].qty, qty("3.00"));
    assert_eq!(h.state.orders[&active[1]].qty, qty("3.00"));
    assert!(partial.events.iter().any(|e| matches!(
        e.payload,
        EventPayload::OrderModified { order_id, .. } if order_id == active[0]
    )));
    assert_indexes(&h.state);

    // Full manual close cancels both remaining protective orders.
    let key = h.next_key("full-close");
    let full = h.apply(
        Command::ClosePosition {
            symbol_id: SYMBOL,
            qty: None,
        },
        &key,
        TS + 12_000,
    );
    assert!(full.response.is_ok(), "{:?}", full.response);
    assert!(!h.state.accounts[&h.account_id]
        .positions
        .contains_key(&SYMBOL));
    assert!(active_protective_ids(&h.state, h.account_id).is_empty());
    assert_eq!(h.state.orders[&active[0]].state, OrderState::Cancelled);
    assert_eq!(h.state.orders[&active[1]].state, OrderState::Cancelled);
    assert_indexes(&h.state);
    let _ = entry_id;
}

#[test]
fn protection_changes_stay_with_the_position_and_preserve_pending_fifo() {
    for closed_limits in [0, 64] {
        check_protection_changes(closed_limits);
    }
}

fn check_protection_changes(closed_limits: usize) {
    let mut h = Harness::new(spec_with(0));
    for i in 0..closed_limits {
        let order_id = h
            .place_v2(
                Side::Buy,
                OrderType::Limit,
                "0.01",
                Some("1.00000"),
                None,
                None,
                None,
                TimeInForce::Gtc,
                TS,
            )
            .response
            .order_id
            .unwrap();
        assert!(h
            .apply(
                Command::CancelOrder { order_id },
                &format!("history-cancel-{i}"),
                TS
            )
            .response
            .is_ok());
    }
    let target = h.account_id;
    let other = Harness::funded_account(&mut h.state, "other");
    let other_symbol = SymbolId::new(1002);
    assert!(h.state.add_symbol(SymbolSpec {
        symbol_id: other_symbol,
        symbol: "GBPUSD".into(),
        display_name: "GBP/USD".into(),
        ..spec_with(0)
    }));

    let bracket = |h: &mut Harness, size, stop, ts| {
        let out = h.place_v2(
            Side::Buy,
            OrderType::Market,
            size,
            None,
            None,
            Some(stop),
            Some("1.10000"),
            TimeInForce::Gtc,
            ts,
        );
        let parent = out.response.order_id.unwrap();
        let legs: Vec<_> = active_protective_ids(&h.state, h.account_id)
            .into_iter()
            .filter(|id| h.state.orders[id].parent_order_id == Some(parent))
            .collect();
        let pair: [OrderId; 2] = legs.try_into().unwrap();
        (out, pair)
    };
    h.account_id = other;
    let (_, other_account_legs) = bracket(&mut h, "4.00", "1.05000", TS + 1);
    h.account_id = target;
    h.symbol_id = other_symbol;
    assert!(h.quote("1.08421", "1.08433", TS + 2).response.is_ok());
    let (_, other_symbol_legs) = bracket(&mut h, "5.00", "1.08000", TS + 3);
    let unrelated: Vec<_> = other_account_legs
        .into_iter()
        .chain(other_symbol_legs)
        .map(|id| h.state.orders[&id].clone())
        .collect();

    h.symbol_id = SYMBOL;
    let (_, old) = bracket(&mut h, "1.00", "1.08000", TS + 4);
    let (replace, [sl, tp]) = bracket(&mut h, "2.00", "1.08000", TS + 5);
    let cancelled: Vec<_> = replace
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::OrderCancelled { order_id, reason } => Some((*order_id, reason.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(cancelled, old.map(|id| (id, "replaced")));
    let history = old.map(|id| h.state.orders[&id].clone());
    let pending = [TS + 6, TS + 7].map(|ts| {
        h.place_v2(
            Side::Buy,
            OrderType::Limit,
            "0.25",
            Some("1.08000"),
            None,
            None,
            None,
            TimeInForce::Gtc,
            ts,
        )
        .response
        .order_id
        .unwrap()
    });

    let partial = h.apply(
        Command::ClosePosition {
            symbol_id: SYMBOL,
            qty: Some(qty("1.00")),
        },
        "partial",
        TS + 8,
    );
    let modified: Vec<_> = partial
        .events
        .iter()
        .filter_map(|e| match e.payload {
            EventPayload::OrderModified { order_id, qty, .. } => Some((order_id, qty)),
            _ => None,
        })
        .collect();
    assert_eq!(modified, [sl, tp].map(|id| (id, qty("2.00"))));
    for id in [sl, tp] {
        assert_eq!(h.state.orders[&id].qty, qty("2.00"));
    }
    assert_indexes(&h.state);

    // The stop and both ordinary limits cross on the same quote.
    let tick = h.quote("1.07980", "1.07990", TS + 9);
    let actions: Vec<_> = tick
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::OrderFilled { order_id, .. } => Some((*order_id, "filled")),
            EventPayload::OrderCancelled { order_id, reason } => Some((*order_id, reason.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(
        actions,
        [
            (sl, "filled"),
            (tp, "oco_sibling"),
            (pending[0], "filled"),
            (pending[1], "filled")
        ]
    );
    assert_eq!(h.state.orders[&tp].state, OrderState::Cancelled);
    assert_eq!(
        h.state.accounts[&target].positions[&SYMBOL].qty,
        qty("0.50")
    );
    for order in unrelated.into_iter().chain(history) {
        assert_eq!(h.state.orders[&order.id], order);
    }
    assert_indexes(&h.state);
}

#[test]
fn protective_validation_and_modify_v2_sl_tp_update_clear() {
    let mut h = Harness::new(spec_with(0));
    // Invalid sides: buy SL must be below reference ask; TP above.
    let bad_sl = h.place_v2(
        Side::Buy,
        OrderType::Market,
        "1.00",
        None,
        None,
        Some("1.09000"),
        None,
        TimeInForce::Gtc,
        TS + 1_000,
    );
    assert_eq!(bad_sl.response.code, Some(ErrorCode::InvalidArgument));
    let bad_tp = h.place_v2(
        Side::Buy,
        OrderType::Market,
        "1.00",
        None,
        None,
        None,
        Some("1.08000"),
        TimeInForce::Gtc,
        TS + 1_001,
    );
    assert_eq!(bad_tp.response.code, Some(ErrorCode::InvalidArgument));
    let bad_scale_key = h.next_key("bad-scale");
    let bad_scale = h.apply(
        Command::PlaceOrderV2 {
            client_order_id: bad_scale_key.clone(),
            symbol_id: SYMBOL,
            side: Side::Buy,
            order_type: OrderType::Market,
            qty: qty("1.00"),
            limit_price: None,
            stop_price: None,
            sl: Some(Price::parse("1.0800", 4).unwrap()),
            tp: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
        },
        &bad_scale_key,
        TS + 1_002,
    );
    assert_eq!(bad_scale.response.code, Some(ErrorCode::InvalidArgument));
    // Sell side reversed.
    let bad_sell_sl = h.place_v2(
        Side::Sell,
        OrderType::Market,
        "1.00",
        None,
        None,
        Some("1.08000"),
        None,
        TimeInForce::Gtc,
        TS + 1_003,
    );
    assert_eq!(bad_sell_sl.response.code, Some(ErrorCode::InvalidArgument));
    assert_eq!(h.state.orders.len(), 0);

    // Pending order can set/update/clear SL/T if not filled.
    let placed = h.place_v2(
        Side::Buy,
        OrderType::Limit,
        "1.00",
        Some("1.08000"),
        None,
        None,
        None,
        TimeInForce::Gtc,
        TS + 2_000,
    );
    let order_id = placed.response.order_id.unwrap();
    let key = h.next_key("mod-sl");
    let modified = h.apply(
        Command::ModifyOrderV2 {
            order_id,
            qty: None,
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
            sl: Some(price("1.07500")),
            tp: Some(price("1.09500")),
            clear_sl: false,
            clear_tp: false,
        },
        &key,
        TS + 3_000,
    );
    assert!(modified.response.is_ok(), "{:?}", modified.response);
    assert_eq!(h.state.orders[&order_id].sl, Some(price("1.07500")));
    assert_eq!(h.state.orders[&order_id].tp, Some(price("1.09500")));
    // Invalid modify value rejected.
    let key = h.next_key("mod-bad");
    let bad_mod = h.apply(
        Command::ModifyOrderV2 {
            order_id,
            qty: None,
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
            sl: Some(price("1.09000")),
            tp: None,
            clear_sl: false,
            clear_tp: false,
        },
        &key,
        TS + 4_000,
    );
    assert_eq!(bad_mod.response.code, Some(ErrorCode::InvalidArgument));
    // Clear both.
    let key = h.next_key("mod-clear");
    let cleared = h.apply(
        Command::ModifyOrderV2 {
            order_id,
            qty: None,
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
            sl: None,
            tp: None,
            clear_sl: true,
            clear_tp: true,
        },
        &key,
        TS + 5_000,
    );
    assert!(cleared.response.is_ok(), "{:?}", cleared.response);
    assert_eq!(h.state.orders[&order_id].sl, None);
    assert_eq!(h.state.orders[&order_id].tp, None);
    // Clearing and updating same field conflicts.
    let key = h.next_key("mod-conflict");
    let conflict = h.apply(
        Command::ModifyOrderV2 {
            order_id,
            qty: None,
            limit_price: None,
            stop_price: None,
            time_in_force: None,
            expires_at_micros: None,
            sl: Some(price("1.07500")),
            tp: None,
            clear_sl: true,
            clear_tp: false,
        },
        &key,
        TS + 6_000,
    );
    assert_eq!(conflict.response.code, Some(ErrorCode::InvalidArgument));
    assert_indexes(&h.state);
}

#[test]
fn stops_level_applies_to_sl_tp_and_account_inactive_cancels_active_protection() {
    let mut h = Harness::new(spec_with(10));
    // SL one tick below ask (too close) rejected.
    let too_close = h.place_v2(
        Side::Buy,
        OrderType::Market,
        "1.00",
        None,
        None,
        Some("1.08430"),
        Some("1.08500"),
        TimeInForce::Gtc,
        TS + 1_000,
    );
    assert_eq!(too_close.response.code, Some(ErrorCode::OrderTooClose));

    // Fresh harness without stops level for challenge cancellation check.
    let mut h = Harness::new(spec_with(0));
    let start_key = h.next_key("challenge");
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
        &start_key,
        TS + 2_000,
    );
    assert!(start.response.is_ok(), "{:?}", start.response);
    let placed = h.place_v2(
        Side::Buy,
        OrderType::Market,
        "1.00",
        None,
        None,
        Some("1.00000"),
        Some("1.20000"),
        TimeInForce::Gtc,
        TS + 3_000,
    );
    assert!(placed.response.is_ok(), "{:?}", placed.response);
    let active = active_protective_ids(&h.state, h.account_id);
    assert_eq!(active.len(), 2);
    // Drop quote so challenge daily loss fails and account becomes suspended.
    let losing = h.quote("1.08000", "1.08010", TS + 4_000);
    assert_eq!(
        h.state.accounts[&h.account_id].status,
        AccountStatus::Suspended
    );
    assert_eq!(h.state.orders[&active[0]].state, OrderState::Cancelled);
    assert_eq!(h.state.orders[&active[1]].state, OrderState::Cancelled);
    assert!(losing.events.iter().any(|e| matches!(
        e.payload,
        EventPayload::OrderCancelled { ref reason, .. } if reason == "account_suspended"
    )));
    assert_indexes(&h.state);
}
