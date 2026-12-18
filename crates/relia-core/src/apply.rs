//! Pure command application: `apply_command(state, command) -> events + response`.

use std::collections::BTreeSet;

use relia_types::{
    AccountId, ChallengeId, DealId, ErrorCode, Money, OrderId, Price, Qty, Seq, SymbolId, TicketId,
    Timestamp, TxnId, TypeError,
};

use crate::calendar::TradingCalendar;
use crate::command::{Command, CommandEnvelope, CommandResponse, COMMAND_VERSION};
use crate::event::{EventEnvelope, EventPayload, EVENT_VERSION};
use crate::risk::{convert_money, round_div, unrealized_pnl, FixedLeverage, MarginModel};
use crate::state::{
    Account, AccountStatus, Bar, BreakerState, Challenge, ChallengePhase, ConversionLeg,
    ConversionRate, Deal, HedgeTicket, IdempotencyRecord, LedgerAccount, LedgerTransaction, Order,
    OrderState, OrderType, OverrideConfig, Position, PositionMode, PositionModeScope, Posting,
    PriceRounding, QuoteState, RuleCode, Side, State, SymbolSpec, TimeInForce, BAR_INTERVAL_MICROS,
    FX_STALE_AFTER_MICROS, MONEY_SCALE, STALE_AFTER_MICROS,
};

/// Result of applying one command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyOutcome {
    pub response: CommandResponse,
    pub events: Vec<EventEnvelope>,
}

fn next_seq(state: &mut State) -> Seq {
    let seq = state.last_seq.next().unwrap_or_else(|_| Seq::new(u64::MAX));
    state.last_seq = seq;
    seq
}

fn emit(
    state: &mut State,
    term: u64,
    ts: Timestamp,
    causation_id: &str,
    payload: EventPayload,
) -> EventEnvelope {
    let seq = next_seq(state);
    EventEnvelope {
        v: EVENT_VERSION,
        seq,
        shard_id: state.shard_id,
        term,
        ts_micros: ts,
        causation_id: causation_id.to_string(),
        payload,
    }
}

fn reject_event(
    state: &mut State,
    term: u64,
    ts: Timestamp,
    envelope: &CommandEnvelope,
    code: ErrorCode,
) -> EventEnvelope {
    emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::CommandRejected {
            command_id: envelope.command_id.clone(),
            account_id: envelope.account_id,
            code,
        },
    )
}

fn order_rejected(
    state: &mut State,
    term: u64,
    ts: Timestamp,
    envelope: &CommandEnvelope,
    client_order_id: &str,
    symbol_id: Option<SymbolId>,
    code: ErrorCode,
) -> EventEnvelope {
    emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::OrderRejected {
            client_order_id: client_order_id.to_string(),
            account_id: envelope.account_id,
            symbol_id,
            reason_code: code,
        },
    )
}

fn divide_half_even(numerator: i128, denominator: i128) -> i128 {
    if numerator == 0 {
        return 0;
    }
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

fn weighted_entry_price(
    old_price: Price,
    old_abs_qty: i64,
    fill_price: Price,
    fill_abs_qty: i64,
) -> Result<Price, TypeError> {
    let total = i128::from(old_abs_qty)
        .checked_add(i128::from(fill_abs_qty))
        .ok_or(TypeError::Overflow)?;
    if total <= 0 {
        return Err(TypeError::DivisionByZero);
    }
    let numerator = i128::from(old_price.minor())
        .checked_mul(i128::from(old_abs_qty))
        .and_then(|v| {
            v.checked_add(i128::from(fill_price.minor()).checked_mul(i128::from(fill_abs_qty))?)
        })
        .ok_or(TypeError::Overflow)?;
    let weighted = divide_half_even(numerator, total);
    Price::try_new(
        i64::try_from(weighted).map_err(|_| TypeError::Overflow)?,
        old_price.scale(),
    )
}

fn checked_qty_minor(qty: Qty, multiplier: i64) -> Result<Qty, TypeError> {
    let minor = qty
        .minor()
        .checked_mul(multiplier)
        .ok_or(TypeError::Overflow)?;
    Qty::try_new(minor, qty.scale())
}

fn mark_price(side_qty: Qty, quote: &QuoteState) -> Price {
    if side_qty.is_negative() {
        quote.ask
    } else {
        quote.bid
    }
}

fn refresh_position(
    position: &mut Position,
    spec: &SymbolSpec,
    quote: &QuoteState,
    leverage: u32,
    profit_rate: Option<Price>,
    margin_rate: Option<Price>,
) -> Result<(), ErrorCode> {
    let mark = mark_price(position.qty, quote);
    let pnl_base = unrealized_pnl(
        position.entry_price,
        mark,
        position.qty,
        spec.contract_size,
        MONEY_SCALE,
    )
    .map_err(|_| ErrorCode::Internal)?;
    let pnl = match profit_rate {
        Some(rate) => {
            convert_money(pnl_base, rate, MONEY_SCALE).map_err(|_| ErrorCode::Internal)?
        }
        None => pnl_base,
    };
    let margin_base = FixedLeverage
        .required_margin(
            mark,
            position.qty,
            spec.contract_size,
            leverage,
            MONEY_SCALE,
        )
        .map_err(|_| ErrorCode::Internal)?;
    let margin = match margin_rate {
        Some(rate) => {
            convert_money(margin_base, rate, MONEY_SCALE).map_err(|_| ErrorCode::Internal)?
        }
        None => margin_base,
    };
    position.last_price = mark;
    position.unrealized_pnl = pnl;
    position.required_margin = margin;
    Ok(())
}

fn conversion_key(base: &str, quote: &str) -> String {
    format!(
        "{}/{}",
        base.to_ascii_uppercase(),
        quote.to_ascii_uppercase()
    )
}

/// Return `(rate, stale_age_ms)` or `None` for same-currency conversion.
fn conversion_rate(
    state: &State,
    from: &str,
    to: &str,
    ts: Timestamp,
) -> Result<(Option<Price>, Option<u64>), ErrorCode> {
    if from.eq_ignore_ascii_case(to) {
        return Ok((None, None));
    }
    let key = conversion_key(from, to);
    let Some(record) = state.conversion_rates.get(&key) else {
        return Err(ErrorCode::NoRate);
    };
    let age = ts
        .as_micros()
        .saturating_sub(record.last_update_micros.as_micros());
    let stale = (age > FX_STALE_AFTER_MICROS).then_some(age / 1_000);
    Ok((Some(record.rate), stale))
}

fn converted_margin(
    state: &State,
    spec: &SymbolSpec,
    price: Price,
    qty: Qty,
    leverage: u32,
    account_currency: &str,
    ts: Timestamp,
) -> Result<Money, ErrorCode> {
    let base = FixedLeverage
        .required_margin(price, qty, spec.contract_size, leverage, MONEY_SCALE)
        .map_err(|_| ErrorCode::Internal)?;
    let (rate, _) = conversion_rate(state, &spec.margin_currency, account_currency, ts)?;
    match rate {
        Some(rate) => convert_money(base, rate, MONEY_SCALE).map_err(|_| ErrorCode::Internal),
        None => Ok(base),
    }
}

fn effective_spread_markup_bps(state: &State, account_id: AccountId, spec: &SymbolSpec) -> u32 {
    if state.account_overrides.is_empty()
        && state.groups.is_empty()
        && state.broker_overrides.spread_markup_bps.is_none()
    {
        return spec.spread_markup_bps;
    }
    if let Some(value) = state
        .account_overrides
        .get(&account_id)
        .and_then(|cfg| cfg.spread_markup_bps)
    {
        return value;
    }
    if let Some(group_id) = state.accounts.get(&account_id).map(|acc| acc.group_id) {
        if let Some(value) = state
            .groups
            .get(&group_id)
            .and_then(|cfg| cfg.spread_markup_bps)
        {
            return value;
        }
    }
    state
        .broker_overrides
        .spread_markup_bps
        .unwrap_or(spec.spread_markup_bps)
}

fn effective_price_rounding(
    state: &State,
    account_id: AccountId,
    spec: &SymbolSpec,
) -> PriceRounding {
    if state.account_overrides.is_empty()
        && state.groups.is_empty()
        && state.broker_overrides.price_rounding.is_none()
    {
        return spec.price_rounding;
    }
    if let Some(value) = state
        .account_overrides
        .get(&account_id)
        .and_then(|cfg| cfg.price_rounding)
    {
        return value;
    }
    if let Some(group_id) = state.accounts.get(&account_id).map(|acc| acc.group_id) {
        if let Some(value) = state
            .groups
            .get(&group_id)
            .and_then(|cfg| cfg.price_rounding)
        {
            return value;
        }
    }
    state
        .broker_overrides
        .price_rounding
        .unwrap_or(spec.price_rounding)
}

fn execution_price(
    state: &State,
    account_id: AccountId,
    spec: &SymbolSpec,
    quote: &QuoteState,
    side: Side,
) -> Price {
    let raw = side_quote_price(side, quote);
    let markup_bps = effective_spread_markup_bps(state, account_id, spec);
    if markup_bps == 0 {
        return raw;
    }
    let mode = effective_price_rounding(state, account_id, spec);
    let delta = round_div(
        i128::from(raw.minor()) * i128::from(markup_bps),
        10_000,
        mode,
    );
    let adjusted = if side == Side::Buy {
        i128::from(raw.minor()) + delta
    } else {
        i128::from(raw.minor()) - delta
    };
    let tick = i128::from(spec.tick_size.minor().max(1));
    let minor = if adjusted < tick { tick } else { adjusted };
    i64::try_from(minor)
        .ok()
        .and_then(|m| Price::try_new(m, raw.scale()).ok())
        .unwrap_or(raw)
}

fn effective_calendar<'a>(
    state: &'a State,
    account_id: AccountId,
    spec: &'a SymbolSpec,
) -> &'a TradingCalendar {
    if state.account_overrides.is_empty()
        && state.groups.is_empty()
        && state.broker_overrides.calendar.is_none()
    {
        return &spec.calendar;
    }
    if let Some(calendar) = state
        .account_overrides
        .get(&account_id)
        .and_then(|cfg| cfg.calendar.as_ref())
    {
        return calendar;
    }
    if let Some(group_id) = state.accounts.get(&account_id).map(|acc| acc.group_id) {
        if let Some(calendar) = state
            .groups
            .get(&group_id)
            .and_then(|cfg| cfg.calendar.as_ref())
        {
            return calendar;
        }
    }
    if let Some(calendar) = state.broker_overrides.calendar.as_ref() {
        return calendar;
    }
    &spec.calendar
}

fn effective_gtc_max_age_days(
    state: &State,
    account_id: AccountId,
    spec: &SymbolSpec,
) -> Option<u32> {
    if let Some(days) = state
        .account_overrides
        .get(&account_id)
        .and_then(|cfg| cfg.gtc_max_age_days)
    {
        return Some(days);
    }
    if let Some(group_id) = state.accounts.get(&account_id).map(|acc| acc.group_id) {
        if let Some(days) = state
            .groups
            .get(&group_id)
            .and_then(|cfg| cfg.gtc_max_age_days)
        {
            return Some(days);
        }
    }
    if let Some(days) = state.broker_overrides.gtc_max_age_days {
        return Some(days);
    }
    effective_calendar(state, account_id, spec).gtc_max_age_days
}

fn position_conversion_rates(
    state: &State,
    spec: &SymbolSpec,
    account_currency: &str,
    ts: Timestamp,
) -> Result<(Option<Price>, Option<Price>), ErrorCode> {
    let (profit_rate, _) = conversion_rate(state, &spec.profit_currency, account_currency, ts)?;
    let (margin_rate, _) = conversion_rate(state, &spec.margin_currency, account_currency, ts)?;
    Ok((profit_rate, margin_rate))
}

fn post_ledger(
    state: &mut State,
    account_id: AccountId,
    ts: Timestamp,
    postings: Vec<Posting>,
) -> Result<TxnId, TypeError> {
    let mut sum: i128 = 0;
    for posting in &postings {
        sum = sum
            .checked_add(i128::from(posting.amount.minor()))
            .ok_or(TypeError::Overflow)?;
    }
    if sum != 0 {
        return Err(TypeError::Overflow);
    }
    Ok(append_ledger(state, account_id, ts, postings))
}

fn append_ledger(
    state: &mut State,
    account_id: AccountId,
    ts: Timestamp,
    postings: Vec<Posting>,
) -> TxnId {
    let seq = state.last_seq.next().unwrap_or_else(|_| Seq::new(u64::MAX));
    let txn_id = TxnId::from_shard_seq(state.shard_id, seq);
    state.ledger.push(LedgerTransaction {
        txn_id,
        account_id,
        ts_micros: ts,
        postings,
    });
    txn_id
}

pub(crate) fn zero_money() -> Money {
    Money::try_new(0, MONEY_SCALE).unwrap_or_else(|_| {
        Money::try_new(0, 2).unwrap_or_else(|_| unreachable!("scale 2 is valid"))
    })
}

fn apply_open_account(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::OpenAccount {
        currency,
        leverage,
        group_id,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    if currency.is_empty()
        || currency.len() > 8
        || *leverage == 0
        || *leverage > state.risk.max_leverage
    {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    }
    let account_id = AccountId::new(state.next_account_id);
    state.next_account_id = state.next_account_id.saturating_add(1);
    let zero = zero_money();
    let account = Account {
        id: account_id,
        tenant_id: envelope.tenant_id,
        group_id: *group_id,
        currency: currency.clone(),
        leverage: *leverage,
        status: AccountStatus::Active,
        balance: zero,
        credit: zero,
        floating_pnl: zero,
        used_margin: zero,
        equity: zero,
        free_margin: zero,
        margin_level_bps: None,
        positions: Default::default(),
    };
    state.accounts.insert(account_id, account);
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::AccountOpened {
            account_id,
            tenant_id: envelope.tenant_id,
            group_id: *group_id,
            currency: currency.clone(),
            leverage: *leverage,
            balance: zero,
        },
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.balance = Some(zero);
    response.equity = Some(zero);
    (response, vec![event])
}

fn apply_deposit(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::Deposit {
        amount,
        currency,
        reference,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(account_id) = envelope.account_id else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    if account.status != AccountStatus::Active {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountInactive);
        return (
            CommandResponse::rejected(ErrorCode::AccountInactive),
            vec![event],
        );
    }
    if !amount.is_positive() || amount.scale() != MONEY_SCALE {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    }
    let (rate_opt, stale) = match conversion_rate(state, currency, &account.currency, ts) {
        Ok(value) => value,
        Err(code) => {
            let event = reject_event(state, term, ts, envelope, code);
            return (CommandResponse::rejected(code), vec![event]);
        }
    };
    let credited = match rate_opt {
        Some(rate) => match convert_money(*amount, rate, MONEY_SCALE) {
            Ok(value) => value,
            Err(_) => {
                let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
                return (
                    CommandResponse::rejected(ErrorCode::InvalidArgument),
                    vec![event],
                );
            }
        },
        None => *amount,
    };
    let new_balance = match account.balance.checked_add(credited) {
        Ok(v) => v,
        Err(_) => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
    };
    let Ok(neg_amount) = credited.checked_neg() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    };
    let postings = vec![
        Posting {
            account: LedgerAccount::ClientCash,
            amount: credited,
        },
        Posting {
            account: LedgerAccount::External,
            amount: neg_amount,
        },
    ];
    let Ok(txn_id) = post_ledger(state, account_id, ts, postings) else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    };
    if let Some(rate) = rate_opt {
        state.fx_conversions.insert(
            txn_id.as_bytes(),
            ConversionLeg {
                txn_id,
                account_id,
                from_currency: currency.clone(),
                to_currency: account.currency.clone(),
                from_amount: *amount,
                to_amount: credited,
                rate,
            },
        );
    }
    if let Some(acc) = state.accounts.get_mut(&account_id) {
        acc.balance = new_balance;
    }
    state.recompute_account(account_id);
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::Deposited {
            txn_id,
            account_id,
            currency: account.currency.clone(),
            amount: credited,
            balance_after: new_balance,
            reference: reference.clone(),
        },
    );
    let mut events = vec![event];
    if let (Some(rate), Some(age_ms)) = (rate_opt, stale) {
        let leg = emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::ConversionApplied {
                txn_id,
                account_id,
                from_currency: currency.clone(),
                to_currency: account.currency.clone(),
                from_amount: *amount,
                to_amount: credited,
                rate,
            },
        );
        events.push(leg);
        events.push(emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::ConversionRateStale {
                base_currency: currency.clone(),
                quote_currency: account.currency.clone(),
                age_ms,
            },
        ));
    }
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.balance = Some(new_balance);
    response.equity = state.accounts.get(&account_id).map(|a| a.equity);
    response.margin_level_bps = state
        .accounts
        .get(&account_id)
        .and_then(|a| a.margin_level_bps);
    (response, events)
}

fn apply_withdraw(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::Withdraw {
        amount,
        currency,
        reference,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(account_id) = envelope.account_id else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    if !amount.is_positive() || amount.scale() != MONEY_SCALE {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    }
    if account.status == AccountStatus::Suspended || account.status == AccountStatus::Closed {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountInactive);
        return (
            CommandResponse::rejected(ErrorCode::AccountInactive),
            vec![event],
        );
    }
    let (rate_opt, stale) = match conversion_rate(state, currency, &account.currency, ts) {
        Ok(value) => value,
        Err(code) => {
            let event = reject_event(state, term, ts, envelope, code);
            return (CommandResponse::rejected(code), vec![event]);
        }
    };
    let debited = match rate_opt {
        Some(rate) => match convert_money(*amount, rate, MONEY_SCALE) {
            Ok(value) => value,
            Err(_) => {
                let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
                return (
                    CommandResponse::rejected(ErrorCode::InvalidArgument),
                    vec![event],
                );
            }
        },
        None => *amount,
    };
    if account.balance < debited || account.free_margin < debited {
        let event = reject_event(state, term, ts, envelope, ErrorCode::NoMoney);
        return (CommandResponse::rejected(ErrorCode::NoMoney), vec![event]);
    }
    let new_balance = match account.balance.checked_sub(debited) {
        Ok(v) => v,
        Err(_) => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
    };
    let Ok(neg_amount) = debited.checked_neg() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    };
    let postings = vec![
        Posting {
            account: LedgerAccount::External,
            amount: debited,
        },
        Posting {
            account: LedgerAccount::ClientCash,
            amount: neg_amount,
        },
    ];
    let Ok(txn_id) = post_ledger(state, account_id, ts, postings) else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    };
    if let Some(rate) = rate_opt {
        state.fx_conversions.insert(
            txn_id.as_bytes(),
            ConversionLeg {
                txn_id,
                account_id,
                from_currency: currency.clone(),
                to_currency: account.currency.clone(),
                from_amount: *amount,
                to_amount: debited,
                rate,
            },
        );
    }
    if let Some(acc) = state.accounts.get_mut(&account_id) {
        acc.balance = new_balance;
    }
    state.recompute_account(account_id);
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::Withdrawn {
            txn_id,
            account_id,
            currency: account.currency.clone(),
            amount: debited,
            balance_after: new_balance,
            reference: reference.clone(),
        },
    );
    let mut events = vec![event];
    if let (Some(rate), Some(age_ms)) = (rate_opt, stale) {
        events.push(emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::ConversionApplied {
                txn_id,
                account_id,
                from_currency: currency.clone(),
                to_currency: account.currency.clone(),
                from_amount: *amount,
                to_amount: debited,
                rate,
            },
        ));
        events.push(emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::ConversionRateStale {
                base_currency: currency.clone(),
                quote_currency: account.currency.clone(),
                age_ms,
            },
        ));
    }
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.balance = Some(new_balance);
    response.equity = state.accounts.get(&account_id).map(|a| a.equity);
    (response, events)
}

fn apply_adjust(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::AdjustBalance { amount, reason } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(account_id) = envelope.account_id else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    if amount.is_zero() || amount.scale() != MONEY_SCALE {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    }
    let new_balance = match account.balance.checked_add(*amount) {
        Ok(v) if !v.is_negative() => v,
        _ => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::NoMoney);
            return (CommandResponse::rejected(ErrorCode::NoMoney), vec![event]);
        }
    };
    let Ok(neg_amount) = amount.checked_neg() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    };
    let postings = vec![
        Posting {
            account: LedgerAccount::ClientCash,
            amount: *amount,
        },
        Posting {
            account: LedgerAccount::Adjustment,
            amount: neg_amount,
        },
    ];
    let Ok(txn_id) = post_ledger(state, account_id, ts, postings) else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    };
    if let Some(acc) = state.accounts.get_mut(&account_id) {
        acc.balance = new_balance;
    }
    state.recompute_account(account_id);
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::Adjusted {
            txn_id,
            account_id,
            amount: *amount,
            reason: reason.clone(),
            balance_after: new_balance,
        },
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.balance = Some(new_balance);
    response.equity = state.accounts.get(&account_id).map(|a| a.equity);
    (response, vec![event])
}

fn apply_set_leverage(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::SetLeverage { leverage } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(account_id) = envelope.account_id else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    if *leverage == 0 || *leverage > state.risk.max_leverage {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    }
    let old_leverage = account.leverage;
    let netting = account.positions.into_values().map(|pos| (None, pos));
    let hedging = state
        .hedge_by_account
        .get(&account_id)
        .into_iter()
        .flatten()
        .filter_map(|id| {
            state
                .hedge_tickets
                .get(id)
                .map(|ticket| (Some(*id), ticket.position.clone()))
        });
    let mut refreshed = Vec::new();
    for (ticket_id, mut pos) in netting.chain(hedging) {
        let symbol_id = pos.symbol_id;
        if let (Some(spec), Some(quote)) = (
            state.symbols.get(&symbol_id).cloned(),
            state.quotes.get(&symbol_id).cloned(),
        ) {
            let Ok((profit_rate, margin_rate)) =
                position_conversion_rates(state, &spec, &account.currency, ts)
            else {
                let code = ErrorCode::NoRate;
                let event = reject_event(state, term, ts, envelope, code);
                return (CommandResponse::rejected(code), vec![event]);
            };
            if refresh_position(&mut pos, &spec, &quote, *leverage, profit_rate, margin_rate)
                .is_err()
            {
                let code = ErrorCode::Internal;
                let event = reject_event(state, term, ts, envelope, code);
                return (CommandResponse::rejected(code), vec![event]);
            }
        }
        refreshed.push((ticket_id, pos));
    }
    if let Some(acc) = state.accounts.get_mut(&account_id) {
        acc.leverage = *leverage;
        for (ticket_id, pos) in refreshed {
            if let Some(ticket_id) = ticket_id {
                if let Some(ticket) = state.hedge_tickets.get_mut(&ticket_id) {
                    ticket.position = pos;
                }
            } else {
                acc.positions.insert(pos.symbol_id, pos);
            }
        }
    }
    state.recompute_account(account_id);
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::LeverageChanged {
            account_id,
            old_leverage,
            new_leverage: *leverage,
        },
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.margin_level_bps = state
        .accounts
        .get(&account_id)
        .and_then(|a| a.margin_level_bps);
    (response, vec![event])
}

#[allow(clippy::too_many_arguments)]
fn execute_fill(
    state: &mut State,
    account_id: AccountId,
    symbol_id: SymbolId,
    side: Side,
    qty: Qty,
    fill_price: Price,
    deal_order_id: Option<OrderId>,
    requested_price: Option<Price>,
    slippage: Option<Price>,
    sl: Option<Price>,
    tp: Option<Price>,
    ts: Timestamp,
    term: u64,
    command_id: &str,
) -> Result<(Deal, Vec<EventEnvelope>), ErrorCode> {
    let (spec, quote, account) = {
        let Some(spec) = state.symbols.get(&symbol_id).cloned() else {
            return Err(ErrorCode::SymbolUnknown);
        };
        let Some(quote) = state.quotes.get(&symbol_id).cloned() else {
            return Err(ErrorCode::SymbolStale);
        };
        let Some(account) = state.accounts.get(&account_id).cloned() else {
            return Err(ErrorCode::AccountNotFound);
        };
        (spec, quote, account)
    };
    let (profit_rate, profit_stale) =
        conversion_rate(state, &spec.profit_currency, &account.currency, ts)?;
    let (margin_rate, margin_stale) =
        conversion_rate(state, &spec.margin_currency, &account.currency, ts)?;
    let convert_realized = |value: Money| -> Result<Money, ErrorCode> {
        match profit_rate {
            Some(rate) => convert_money(value, rate, MONEY_SCALE).map_err(|_| ErrorCode::Internal),
            None => Ok(value),
        }
    };
    if state.effective_position_mode(account_id) == PositionMode::Hedging {
        return execute_fill_hedge(
            state,
            account_id,
            symbol_id,
            side,
            qty,
            fill_price,
            deal_order_id,
            requested_price,
            slippage,
            sl,
            tp,
            ts,
            term,
            command_id,
            &spec,
            &quote,
            &account,
            profit_rate,
            profit_stale,
            margin_rate,
            margin_stale,
        );
    }
    let signed_fill =
        checked_qty_minor(qty, side.sign()).map_err(|_| ErrorCode::InvalidArgument)?;
    let fill_abs = qty
        .minor()
        .checked_abs()
        .ok_or(ErrorCode::InvalidArgument)?;
    let current = account.positions.get(&symbol_id).cloned();
    let mut events = Vec::new();
    let mut realized = zero_money();

    let (position_after, position_event) = match current {
        Some(pos) if !pos.qty.is_zero() => {
            let old_qty_minor = pos.qty.minor();
            let old_abs = old_qty_minor
                .checked_abs()
                .ok_or(ErrorCode::InvalidArgument)?;
            let same_direction = (old_qty_minor > 0 && signed_fill.minor() > 0)
                || (old_qty_minor < 0 && signed_fill.minor() < 0);
            if same_direction {
                let new_qty_minor = old_qty_minor
                    .checked_add(signed_fill.minor())
                    .ok_or(ErrorCode::InvalidArgument)?;
                let new_qty = Qty::try_new(new_qty_minor, pos.qty.scale())
                    .map_err(|_| ErrorCode::InvalidArgument)?;
                let new_entry =
                    weighted_entry_price(pos.entry_price, old_abs, fill_price, fill_abs)
                        .map_err(|_| ErrorCode::InvalidArgument)?;
                let mut next = pos.clone();
                next.qty = new_qty;
                next.entry_price = new_entry;
                refresh_position(
                    &mut next,
                    &spec,
                    &quote,
                    account.leverage,
                    profit_rate,
                    margin_rate,
                )?;
                let event = EventPayload::PositionIncreased {
                    account_id,
                    symbol_id,
                    qty: signed_fill,
                    new_qty,
                    new_entry_price: new_entry,
                };
                (Some(next), event)
            } else {
                let close_abs = old_abs.min(fill_abs);
                let close_signed_minor = if old_qty_minor > 0 {
                    close_abs
                } else {
                    -close_abs
                };
                let closed_qty = Qty::try_new(close_signed_minor, pos.qty.scale())
                    .map_err(|_| ErrorCode::InvalidArgument)?;
                let realized_base = unrealized_pnl(
                    pos.entry_price,
                    fill_price,
                    closed_qty,
                    spec.contract_size,
                    MONEY_SCALE,
                )
                .map_err(|_| ErrorCode::InvalidArgument)?;
                realized = convert_realized(realized_base)?;
                let remaining = old_qty_minor
                    .checked_add(signed_fill.minor())
                    .ok_or(ErrorCode::InvalidArgument)?;
                if remaining == 0 {
                    let event = EventPayload::PositionClosed {
                        account_id,
                        symbol_id,
                        qty: closed_qty,
                        realized_pnl: realized,
                    };
                    (None, event)
                } else if (old_qty_minor > 0 && remaining > 0)
                    || (old_qty_minor < 0 && remaining < 0)
                {
                    // Partial reduction in the same direction.
                    let mut next = pos.clone();
                    next.qty = Qty::try_new(remaining, pos.qty.scale())
                        .map_err(|_| ErrorCode::InvalidArgument)?;
                    refresh_position(
                        &mut next,
                        &spec,
                        &quote,
                        account.leverage,
                        profit_rate,
                        margin_rate,
                    )?;
                    let event = EventPayload::PositionReduced {
                        account_id,
                        symbol_id,
                        qty: closed_qty,
                        new_qty: next.qty,
                        realized_pnl: realized,
                    };
                    (Some(next), event)
                } else {
                    // Overshoot: close old and open remainder in the fill direction.
                    let new_qty = Qty::try_new(remaining, pos.qty.scale())
                        .map_err(|_| ErrorCode::InvalidArgument)?;
                    let mut next = Position {
                        account_id,
                        symbol_id,
                        qty: new_qty,
                        entry_price: fill_price,
                        last_price: fill_price,
                        unrealized_pnl: zero_money(),
                        required_margin: zero_money(),
                    };
                    refresh_position(
                        &mut next,
                        &spec,
                        &quote,
                        account.leverage,
                        profit_rate,
                        margin_rate,
                    )?;
                    let event = EventPayload::PositionFlipped {
                        account_id,
                        symbol_id,
                        closed_qty,
                        new_qty,
                        new_entry_price: fill_price,
                        realized_pnl: realized,
                    };
                    (Some(next), event)
                }
            }
        }
        _ => {
            let mut next = Position {
                account_id,
                symbol_id,
                qty: signed_fill,
                entry_price: fill_price,
                last_price: fill_price,
                unrealized_pnl: zero_money(),
                required_margin: zero_money(),
            };
            refresh_position(
                &mut next,
                &spec,
                &quote,
                account.leverage,
                profit_rate,
                margin_rate,
            )?;
            let event = EventPayload::PositionOpened {
                account_id,
                symbol_id,
                qty: signed_fill,
                entry_price: fill_price,
                deal_id: DealId::new(0),
            };
            (Some(next), event)
        }
    };

    let balance = account
        .balance
        .checked_add(realized)
        .map_err(|_| ErrorCode::InvalidArgument)?;
    let neg = realized
        .checked_neg()
        .map_err(|_| ErrorCode::InvalidArgument)?;
    let deal_id = DealId::new(state.next_deal_id);
    let next_deal_id = state
        .next_deal_id
        .checked_add(1)
        .ok_or(ErrorCode::Internal)?;
    // For the opened-position event, ensure the deal id matches the allocated deal.
    let position_event = match position_event {
        EventPayload::PositionOpened {
            account_id: a,
            symbol_id: s,
            qty: q,
            entry_price: p,
            ..
        } => EventPayload::PositionOpened {
            account_id: a,
            symbol_id: s,
            qty: q,
            entry_price: p,
            deal_id,
        },
        other => other,
    };

    let commission = zero_money();
    // Ledger posting for realized P/L.
    if !realized.is_zero() {
        let postings = vec![
            Posting {
                account: LedgerAccount::ClientCash,
                amount: realized,
            },
            Posting {
                account: LedgerAccount::PositionPnl,
                amount: neg,
            },
        ];
        append_ledger(state, account_id, ts, postings);
    }
    state.next_deal_id = next_deal_id;
    if let Some(acc) = state.accounts.get_mut(&account_id) {
        acc.balance = balance;
        match position_after {
            Some(pos) => {
                acc.positions.insert(symbol_id, pos);
            }
            None => {
                acc.positions.remove(&symbol_id);
            }
        }
    }
    sync_position_holder(state, account_id, symbol_id);
    state.recompute_account(account_id);

    let deal = Deal {
        id: deal_id,
        order_id: deal_order_id,
        account_id,
        symbol_id,
        side,
        qty,
        price: fill_price,
        commission,
        realized_pnl: realized,
        ts_micros: ts,
        requested_price,
        slippage,
    };
    state.deals.insert(deal_id, deal.clone());

    if let Some(age_ms) = profit_stale {
        events.push(emit(
            state,
            term,
            ts,
            command_id,
            EventPayload::ConversionRateStale {
                base_currency: spec.profit_currency.clone(),
                quote_currency: account.currency.clone(),
                age_ms,
            },
        ));
    }
    if let Some(age_ms) = margin_stale {
        if !spec
            .margin_currency
            .eq_ignore_ascii_case(&spec.profit_currency)
        {
            events.push(emit(
                state,
                term,
                ts,
                command_id,
                EventPayload::ConversionRateStale {
                    base_currency: spec.margin_currency.clone(),
                    quote_currency: account.currency.clone(),
                    age_ms,
                },
            ));
        }
    }
    let fill_event = emit(
        state,
        term,
        ts,
        command_id,
        EventPayload::OrderFilled {
            order_id: deal_order_id.unwrap_or_else(|| OrderId::new(0)),
            deal_id,
            account_id,
            symbol_id,
            side,
            qty,
            price: fill_price,
            commission,
            realized_pnl: realized,
        },
    );
    events.push(fill_event);
    events.push(emit(state, term, ts, command_id, position_event));
    if let Some(order_id) = deal_order_id {
        apply_fill_protection_effects(state, order_id, ts, term, command_id, &mut events);
    }
    enforce_exposure_limit(state, symbol_id, ts, term, command_id, &mut events);
    Ok((deal, events))
}

#[allow(clippy::too_many_arguments)]
fn execute_fill_hedge(
    state: &mut State,
    account_id: AccountId,
    symbol_id: SymbolId,
    side: Side,
    qty: Qty,
    fill_price: Price,
    deal_order_id: Option<OrderId>,
    requested_price: Option<Price>,
    slippage: Option<Price>,
    sl: Option<Price>,
    tp: Option<Price>,
    ts: Timestamp,
    term: u64,
    command_id: &str,
    spec: &SymbolSpec,
    quote: &QuoteState,
    account: &Account,
    profit_rate: Option<Price>,
    profit_stale: Option<u64>,
    margin_rate: Option<Price>,
    margin_stale: Option<u64>,
) -> Result<(Deal, Vec<EventEnvelope>), ErrorCode> {
    let signed_fill =
        checked_qty_minor(qty, side.sign()).map_err(|_| ErrorCode::InvalidArgument)?;
    let mut position = Position {
        account_id,
        symbol_id,
        qty: signed_fill,
        entry_price: fill_price,
        last_price: fill_price,
        unrealized_pnl: zero_money(),
        required_margin: zero_money(),
    };
    refresh_position(
        &mut position,
        spec,
        quote,
        account.leverage,
        profit_rate,
        margin_rate,
    )?;
    let ticket_id = TicketId::new(state.next_ticket_id);
    let next_ticket_id = state
        .next_ticket_id
        .checked_add(1)
        .ok_or(ErrorCode::Internal)?;
    let deal_id = DealId::new(state.next_deal_id);
    let next_deal_id = state
        .next_deal_id
        .checked_add(1)
        .ok_or(ErrorCode::Internal)?;
    state.next_ticket_id = next_ticket_id;
    state.next_deal_id = next_deal_id;
    state.hedge_tickets.insert(
        ticket_id,
        HedgeTicket {
            id: ticket_id,
            account_id,
            symbol_id,
            position,
            opened_ts_micros: ts,
            sl,
            tp,
        },
    );
    state
        .hedge_by_account
        .entry(account_id)
        .or_default()
        .insert(ticket_id);
    sync_position_holder(state, account_id, symbol_id);
    state.recompute_account(account_id);
    let deal = Deal {
        id: deal_id,
        order_id: deal_order_id,
        account_id,
        symbol_id,
        side,
        qty,
        price: fill_price,
        commission: zero_money(),
        realized_pnl: zero_money(),
        ts_micros: ts,
        requested_price,
        slippage,
    };
    state.deals.insert(deal_id, deal.clone());
    let mut events = Vec::new();
    if let Some(age_ms) = profit_stale {
        events.push(emit(
            state,
            term,
            ts,
            command_id,
            EventPayload::ConversionRateStale {
                base_currency: spec.profit_currency.clone(),
                quote_currency: account.currency.clone(),
                age_ms,
            },
        ));
    }
    if let Some(age_ms) = margin_stale {
        if !spec
            .margin_currency
            .eq_ignore_ascii_case(&spec.profit_currency)
        {
            events.push(emit(
                state,
                term,
                ts,
                command_id,
                EventPayload::ConversionRateStale {
                    base_currency: spec.margin_currency.clone(),
                    quote_currency: account.currency.clone(),
                    age_ms,
                },
            ));
        }
    }
    events.push(emit(
        state,
        term,
        ts,
        command_id,
        EventPayload::OrderFilled {
            order_id: deal_order_id.unwrap_or_else(|| OrderId::new(0)),
            deal_id,
            account_id,
            symbol_id,
            side,
            qty,
            price: fill_price,
            commission: zero_money(),
            realized_pnl: zero_money(),
        },
    ));
    events.push(emit(
        state,
        term,
        ts,
        command_id,
        EventPayload::TicketOpened {
            ticket_id,
            account_id,
            symbol_id,
            qty: signed_fill,
            entry_price: fill_price,
            sl,
            tp,
        },
    ));
    enforce_exposure_limit(state, symbol_id, ts, term, command_id, &mut events);
    Ok((deal, events))
}

fn apply_place_order(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::PlaceOrder {
        client_order_id,
        symbol_id,
        side,
        order_type,
        qty,
        limit_price,
        stop_price,
        sl,
        tp,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let reject = |state: &mut State, code: ErrorCode| {
        let event = order_rejected(
            state,
            term,
            ts,
            envelope,
            client_order_id,
            Some(*symbol_id),
            code,
        );
        (CommandResponse::rejected(code), vec![event])
    };
    let Some(account_id) = envelope.account_id else {
        return reject(state, ErrorCode::AccountNotFound);
    };
    let Some(account) = state.accounts.get(&account_id) else {
        return reject(state, ErrorCode::AccountNotFound);
    };
    let account_status = account.status;
    let account_leverage = account.leverage;
    let account_free_margin = account.free_margin;
    let account_currency = account.currency.clone();
    if *order_type != OrderType::Market {
        return reject(state, ErrorCode::UnsupportedOrderType);
    }
    if account_status != AccountStatus::Active {
        return reject(state, ErrorCode::AccountInactive);
    }
    if has_client_order(state, account_id, client_order_id) {
        return reject(state, ErrorCode::DuplicateOrderId);
    }
    let Some(spec) = state.symbols.get(symbol_id).cloned() else {
        return reject(state, ErrorCode::SymbolUnknown);
    };
    if !effective_calendar(state, account_id, &spec).is_open(ts) {
        return reject(state, ErrorCode::MarketClosed);
    }
    if spec.frozen {
        return reject(state, ErrorCode::SymbolFrozen);
    }
    if state
        .market_states
        .get(symbol_id)
        .map(|m| m.quarantined)
        .unwrap_or(false)
    {
        return reject(state, ErrorCode::SymbolStale);
    }
    if trading_breaker_active(state, *symbol_id) {
        return reject(state, ErrorCode::SymbolFrozen);
    }
    let Some(quote) = state.quotes.get(symbol_id).cloned() else {
        return reject(state, ErrorCode::SymbolStale);
    };
    if quote.last_update_micros.as_micros() > ts.as_micros()
        || ts.as_micros() - quote.last_update_micros.as_micros() > STALE_AFTER_MICROS
    {
        return reject(state, ErrorCode::SymbolStale);
    }
    if qty.minor() <= 0 {
        return reject(state, ErrorCode::VolumeBelowMin);
    }
    if *qty < spec.min_qty {
        return reject(state, ErrorCode::VolumeBelowMin);
    }
    if *qty > spec.max_qty {
        return reject(state, ErrorCode::VolumeAboveMax);
    }
    if qty.scale() != spec.qty_scale || !is_on_step(*qty, spec.qty_step) {
        return reject(state, ErrorCode::VolumeStep);
    }
    let fill_price = execution_price(state, account_id, &spec, &quote, *side);
    if let Err(code) = validate_protective_prices(
        &spec,
        *side,
        *sl,
        *tp,
        fill_price,
        side_quote_price(*side, &quote),
    ) {
        return reject(state, code);
    }
    let margin = match converted_margin(
        state,
        &spec,
        fill_price,
        *qty,
        account_leverage,
        &account_currency,
        ts,
    ) {
        Ok(margin) => margin,
        Err(code) => return reject(state, code),
    };
    if margin > account_free_margin {
        return reject(state, ErrorCode::NoMoney);
    }

    let order_id = OrderId::new(state.next_order_id);
    state.next_order_id = state.next_order_id.saturating_add(1);
    let order = Order {
        id: order_id,
        account_id,
        symbol_id: *symbol_id,
        client_order_id: client_order_id.clone(),
        side: *side,
        order_type: *order_type,
        qty: *qty,
        limit_price: *limit_price,
        stop_price: *stop_price,
        state: OrderState::Accepted,
        fill_price: Some(fill_price),
        deal_id: None,
        reject_code: None,
        created_ts_micros: ts,
        time_in_force: TimeInForce::Gtc,
        expires_at_micros: None,
        triggered: false,
        triggered_ts_micros: None,
        updated_ts_micros: None,
        sl: *sl,
        tp: *tp,
        parent_order_id: None,
    };
    insert_order(state, order);
    let accepted = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::OrderAccepted {
            order_id,
            account_id,
            symbol_id: *symbol_id,
            client_order_id: client_order_id.clone(),
            side: *side,
            order_type: *order_type,
            qty: *qty,
            limit_price: *limit_price,
            stop_price: *stop_price,
        },
    );
    let (deal, fill_events) = match execute_fill(
        state,
        account_id,
        *symbol_id,
        *side,
        *qty,
        fill_price,
        Some(order_id),
        None,
        None,
        *sl,
        *tp,
        ts,
        term,
        &envelope.command_id,
    ) {
        Ok(v) => v,
        Err(code) => return reject(state, code),
    };
    if let Some(order) = state.orders.get_mut(&order_id) {
        order.state = OrderState::Filled;
        order.deal_id = Some(deal.id);
        order.fill_price = Some(deal.price);
        order.updated_ts_micros = Some(ts);
    }
    let mut events = Vec::with_capacity(1 + fill_events.len());
    events.push(accepted);
    events.extend(fill_events);
    maybe_nbp(
        state,
        account_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    evaluate_challenges_for_account(
        state,
        account_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.order_id = Some(order_id);
    response.deal_id = Some(deal.id);
    response.fill_price = Some(deal.price);
    response.filled_qty = Some(*qty);
    response.realized_pnl = Some(deal.realized_pnl);
    if let Some(acc) = state.accounts.get(&account_id) {
        response.balance = Some(acc.balance);
        response.equity = Some(acc.equity);
        response.margin_level_bps = acc.margin_level_bps;
    }
    (response, events)
}

fn is_on_step(qty: Qty, step: Qty) -> bool {
    if step.minor() <= 0 {
        return false;
    }
    qty.minor() % step.minor() == 0
}

fn side_quote_price(side: Side, quote: &QuoteState) -> Price {
    match side {
        Side::Buy => quote.ask,
        Side::Sell => quote.bid,
    }
}

fn valid_price(price: Price, spec: &SymbolSpec) -> bool {
    price.is_positive()
        && price.scale() == spec.price_scale
        && spec.tick_size.minor() > 0
        && price.minor() % spec.tick_size.minor() == 0
}

fn validate_order_prices(
    order_type: OrderType,
    limit_price: Option<Price>,
    stop_price: Option<Price>,
    spec: &SymbolSpec,
) -> Result<(), ErrorCode> {
    let valid_limit = |limit: Option<Price>| match limit {
        Some(price) if valid_price(price, spec) => Ok(()),
        _ => Err(ErrorCode::InvalidArgument),
    };
    let valid_stop = |stop: Option<Price>| match stop {
        Some(price) if valid_price(price, spec) => Ok(()),
        _ => Err(ErrorCode::InvalidArgument),
    };
    match order_type {
        OrderType::Market => {
            if limit_price.is_some() || stop_price.is_some() {
                return Err(ErrorCode::InvalidArgument);
            }
            Ok(())
        }
        OrderType::Limit => {
            if stop_price.is_some() {
                return Err(ErrorCode::InvalidArgument);
            }
            valid_limit(limit_price)
        }
        OrderType::Stop => {
            if limit_price.is_some() {
                return Err(ErrorCode::InvalidArgument);
            }
            valid_stop(stop_price)
        }
        OrderType::StopLimit => {
            valid_limit(limit_price)?;
            valid_stop(stop_price)
        }
    }
}

fn reference_price(
    limit_price: Option<Price>,
    stop_price: Option<Price>,
    side: Side,
    quote: &QuoteState,
) -> Price {
    if let Some(limit) = limit_price {
        return limit;
    }
    let current = side_quote_price(side, quote);
    match stop_price {
        Some(stop) if stop.minor() > current.minor() => stop,
        _ => current,
    }
}

fn price_too_close(price: Price, current: Price, spec: &SymbolSpec) -> bool {
    if spec.stops_level_ticks == 0 {
        return false;
    }
    if spec.tick_size.minor() <= 0 {
        return true;
    }
    let distance = i128::from(price.minor()) - i128::from(current.minor());
    let distance = distance.abs();
    distance < i128::from(spec.stops_level_ticks) * i128::from(spec.tick_size.minor())
}

fn check_stops_level(
    spec: &SymbolSpec,
    side: Side,
    order_type: OrderType,
    limit_price: Option<Price>,
    stop_price: Option<Price>,
    quote: &QuoteState,
) -> Result<(), ErrorCode> {
    if spec.stops_level_ticks == 0 {
        return Ok(());
    }
    let current = side_quote_price(side, quote);
    let check = |price: Option<Price>| -> Result<(), ErrorCode> {
        match price {
            Some(price) if price_too_close(price, current, spec) => Err(ErrorCode::OrderTooClose),
            _ => Ok(()),
        }
    };
    match order_type {
        OrderType::Market => Ok(()),
        OrderType::Limit => check(limit_price),
        OrderType::Stop => check(stop_price),
        OrderType::StopLimit => {
            check(stop_price)?;
            check(limit_price)
        }
    }
}

fn check_freeze_level(state: &State, order: &Order, quote: &QuoteState) -> Result<(), ErrorCode> {
    let Some(spec) = state.symbols.get(&order.symbol_id) else {
        return Ok(());
    };
    if spec.freeze_level_ticks == 0 || spec.tick_size.minor() <= 0 {
        return Ok(());
    }
    let Some(reference) = order.limit_price.or(order.stop_price) else {
        return Ok(());
    };
    let current = side_quote_price(order.side, quote);
    let distance = (i128::from(reference.minor()) - i128::from(current.minor())).abs();
    if distance <= i128::from(spec.freeze_level_ticks) * i128::from(spec.tick_size.minor()) {
        return Err(ErrorCode::OrderFrozen);
    }
    Ok(())
}

fn resolve_expiry(
    state: &State,
    spec: &SymbolSpec,
    account_id: AccountId,
    time_in_force: TimeInForce,
    expires_at_micros: Option<u64>,
    ts: Timestamp,
) -> Result<Option<Timestamp>, ErrorCode> {
    match time_in_force {
        TimeInForce::Gtc => {
            if expires_at_micros.is_some() {
                return Err(ErrorCode::InvalidArgument);
            }
            match effective_gtc_max_age_days(state, account_id, spec) {
                Some(days) => {
                    let micros = u64::from(days)
                        .checked_mul(86_400_000_000)
                        .ok_or(ErrorCode::InvalidArgument)?;
                    let expires = ts
                        .checked_add_micros(micros)
                        .map_err(|_| ErrorCode::InvalidArgument)?;
                    Ok(Some(expires))
                }
                None => Ok(None),
            }
        }
        TimeInForce::Day => {
            if expires_at_micros.is_some() {
                return Err(ErrorCode::InvalidArgument);
            }
            let close = effective_calendar(state, account_id, spec)
                .next_close(ts)
                .ok_or(ErrorCode::MarketClosed)?;
            Ok(Some(close))
        }
        TimeInForce::Gtd => {
            let raw = expires_at_micros.ok_or(ErrorCode::InvalidArgument)?;
            if raw <= ts.as_micros() {
                return Err(ErrorCode::InvalidArgument);
            }
            Ok(Some(Timestamp::from_micros(raw)))
        }
    }
}

fn insert_order(state: &mut State, order: Order) {
    state
        .client_orders
        .entry(order.account_id)
        .or_default()
        .insert(order.client_order_id.clone(), order.id);
    state.orders.insert(order.id, order);
}

fn remove_order(state: &mut State, order_id: OrderId) {
    if let Some(order) = state.orders.remove(&order_id) {
        if let Some(orders) = state.client_orders.get_mut(&order.account_id) {
            orders.remove(&order.client_order_id);
            if orders.is_empty() {
                state.client_orders.remove(&order.account_id);
            }
        }
    }
}

fn has_client_order(state: &State, account_id: AccountId, client_order_id: &str) -> bool {
    state
        .client_orders
        .get(&account_id)
        .map(|orders| orders.contains_key(client_order_id))
        .unwrap_or(false)
}

fn add_pending_index(state: &mut State, order: &Order) {
    if !matches!(order.state, OrderState::Pending | OrderState::Active) {
        return;
    }
    state
        .pending_by_symbol
        .entry(order.symbol_id)
        .or_default()
        .insert(order.id);
    if let Some(expires) = order.expires_at_micros {
        state
            .expiry_schedule
            .entry(expires)
            .or_default()
            .insert(order.id);
    }
}

fn remove_pending_index(
    state: &mut State,
    order_id: OrderId,
    symbol_id: SymbolId,
    expires_at: Option<Timestamp>,
) {
    if let Some(orders) = state.pending_by_symbol.get_mut(&symbol_id) {
        orders.remove(&order_id);
        if orders.is_empty() {
            state.pending_by_symbol.remove(&symbol_id);
        }
    }
    if let Some(expires) = expires_at {
        if let Some(orders) = state.expiry_schedule.get_mut(&expires) {
            orders.remove(&order_id);
            if orders.is_empty() {
                state.expiry_schedule.remove(&expires);
            }
        }
    }
}

fn sweep_expired(
    state: &mut State,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let Some((first_key, _)) = state.expiry_schedule.first_key_value() else {
        return;
    };
    if *first_key > ts {
        return;
    }
    let mut due_ids = BTreeSet::new();
    for (_, orders) in state.expiry_schedule.range(..=ts) {
        due_ids.extend(orders.iter().copied());
    }
    for order_id in due_ids {
        let Some(order) = state.orders.get(&order_id).cloned() else {
            continue;
        };
        if order.state != OrderState::Pending {
            remove_pending_index(state, order.id, order.symbol_id, order.expires_at_micros);
            continue;
        }
        let Some(expires) = order.expires_at_micros else {
            continue;
        };
        if expires > ts {
            continue;
        }
        remove_pending_index(state, order.id, order.symbol_id, order.expires_at_micros);
        if let Some(stored) = state.orders.get_mut(&order_id) {
            stored.state = OrderState::Expired;
            stored.updated_ts_micros = Some(ts);
        }
        events.push(emit(
            state,
            term,
            ts,
            causation_id,
            EventPayload::OrderExpired {
                order_id,
                reason: "expired".into(),
            },
        ));
    }
}

fn cancel_pending_for_inactive_accounts(
    state: &mut State,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    if state.pending_by_symbol.is_empty() {
        return;
    }
    if !state.accounts.values().any(|account| {
        matches!(
            account.status,
            AccountStatus::StopOut | AccountStatus::Suspended | AccountStatus::Closed
        )
    }) {
        return;
    }
    let mut to_cancel = BTreeSet::new();
    for orders in state.pending_by_symbol.values() {
        for order_id in orders {
            let Some(order) = state.orders.get(order_id) else {
                continue;
            };
            let inactive = state
                .accounts
                .get(&order.account_id)
                .map(|account| {
                    matches!(
                        account.status,
                        AccountStatus::StopOut | AccountStatus::Suspended | AccountStatus::Closed
                    )
                })
                .unwrap_or(true);
            if inactive {
                to_cancel.insert(order.id);
            }
        }
    }
    for order_id in to_cancel {
        let Some(order) = state.orders.get(&order_id).cloned() else {
            continue;
        };
        let reason = state
            .accounts
            .get(&order.account_id)
            .map(|account| match account.status {
                AccountStatus::StopOut => "account_stopout",
                AccountStatus::Suspended => "account_suspended",
                AccountStatus::Closed => "account_closed",
                _ => "account_inactive",
            })
            .unwrap_or("account_inactive");
        remove_pending_index(state, order.id, order.symbol_id, order.expires_at_micros);
        if let Some(stored) = state.orders.get_mut(&order_id) {
            stored.state = OrderState::Cancelled;
            stored.updated_ts_micros = Some(ts);
        }
        events.push(emit(
            state,
            term,
            ts,
            causation_id,
            EventPayload::OrderCancelled {
                order_id,
                reason: reason.into(),
            },
        ));
    }
}

fn stop_triggered(side: Side, quote: &QuoteState, stop: Price) -> bool {
    match side {
        Side::Buy => quote.ask.minor() >= stop.minor(),
        Side::Sell => quote.bid.minor() <= stop.minor(),
    }
}

fn limit_fillable(side: Side, quote: &QuoteState, limit: Price) -> bool {
    match side {
        Side::Buy => quote.ask.minor() <= limit.minor(),
        Side::Sell => quote.bid.minor() >= limit.minor(),
    }
}

fn adverse_slippage(side: Side, requested: Price, fill: Price) -> Price {
    let diff = match side {
        Side::Buy => fill.minor().saturating_sub(requested.minor()).max(0),
        Side::Sell => requested.minor().saturating_sub(fill.minor()).max(0),
    };
    Price::try_new(diff, requested.scale())
        .unwrap_or_else(|_| Price::try_new(0, requested.scale()).unwrap_or(requested))
}

#[allow(clippy::too_many_arguments)]
fn validate_protective_prices(
    spec: &SymbolSpec,
    side: Side,
    sl: Option<Price>,
    tp: Option<Price>,
    reference: Price,
    current: Price,
) -> Result<(), ErrorCode> {
    for price in [sl, tp].into_iter().flatten() {
        if !valid_price(price, spec) {
            return Err(ErrorCode::InvalidArgument);
        }
    }
    match side {
        Side::Buy => {
            if let Some(stop) = sl {
                if stop.minor() >= reference.minor() {
                    return Err(ErrorCode::InvalidArgument);
                }
            }
            if let Some(limit) = tp {
                if limit.minor() <= reference.minor() {
                    return Err(ErrorCode::InvalidArgument);
                }
            }
        }
        Side::Sell => {
            if let Some(stop) = sl {
                if stop.minor() <= reference.minor() {
                    return Err(ErrorCode::InvalidArgument);
                }
            }
            if let Some(limit) = tp {
                if limit.minor() >= reference.minor() {
                    return Err(ErrorCode::InvalidArgument);
                }
            }
        }
    }
    if spec.stops_level_ticks > 0 {
        for price in [sl, tp].into_iter().flatten() {
            if price_too_close(price, current, spec) {
                return Err(ErrorCode::OrderTooClose);
            }
        }
    }
    Ok(())
}

fn cancel_order_internal(
    state: &mut State,
    order_id: OrderId,
    reason: &str,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) -> bool {
    let Some(order) = state.orders.get(&order_id).cloned() else {
        return false;
    };
    if !matches!(order.state, OrderState::Pending | OrderState::Active) {
        return false;
    }
    remove_pending_index(state, order.id, order.symbol_id, order.expires_at_micros);
    if let Some(stored) = state.orders.get_mut(&order_id) {
        stored.state = OrderState::Cancelled;
        stored.updated_ts_micros = Some(ts);
    }
    events.push(emit(
        state,
        term,
        ts,
        causation_id,
        EventPayload::OrderCancelled {
            order_id,
            reason: reason.into(),
        },
    ));
    true
}

fn protective_order_ids(
    state: &State,
    account_id: AccountId,
    symbol_id: SymbolId,
    exclude: Option<OrderId>,
    eligible: impl Fn(&Order) -> bool,
) -> Vec<OrderId> {
    let Some(live) = state.pending_by_symbol.get(&symbol_id) else {
        return Vec::new();
    };
    let select = |order: &Order| {
        (order.account_id == account_id
            && order.symbol_id == symbol_id
            && order.parent_order_id.is_some()
            && Some(order.id) != exclude
            && eligible(order))
        .then_some(order.id)
    };
    // For dense buckets a sequential walk beats a tree lookup per live ID. Both visit IDs in order.
    if live.len() > state.orders.len() / 4 {
        state.orders.values().filter_map(select).collect()
    } else {
        live.iter()
            .filter_map(|id| state.orders.get(id))
            .filter_map(select)
            .collect()
    }
}

#[allow(clippy::too_many_arguments)]
fn cancel_oco_siblings(
    state: &mut State,
    exclude_order_id: OrderId,
    parent_order_id: Option<OrderId>,
    account_id: AccountId,
    symbol_id: SymbolId,
    reason: &str,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let Some(parent) = parent_order_id else {
        return;
    };
    let sibling_ids =
        protective_order_ids(state, account_id, symbol_id, Some(exclude_order_id), |o| {
            o.parent_order_id == Some(parent)
                && matches!(o.state, OrderState::Pending | OrderState::Active)
        });
    for sibling_id in sibling_ids {
        cancel_order_internal(state, sibling_id, reason, ts, term, causation_id, events);
    }
}

#[allow(clippy::too_many_arguments)]
fn cancel_all_protective(
    state: &mut State,
    account_id: AccountId,
    symbol_id: SymbolId,
    exclude_order_id: Option<OrderId>,
    reason: &str,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let ids = protective_order_ids(state, account_id, symbol_id, exclude_order_id, |o| {
        o.state == OrderState::Active
    });
    for id in ids {
        cancel_order_internal(state, id, reason, ts, term, causation_id, events);
    }
}

#[allow(clippy::too_many_arguments)]
fn create_protective_orders(
    state: &mut State,
    account_id: AccountId,
    symbol_id: SymbolId,
    parent_order_id: OrderId,
    position: &Position,
    sl: Option<Price>,
    tp: Option<Price>,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let Some(abs_minor) = position.qty.minor().checked_abs() else {
        return;
    };
    if abs_minor == 0 {
        return;
    }
    let Ok(qty) = Qty::try_new(abs_minor, position.qty.scale()) else {
        return;
    };
    let opposite_side = if position.qty.minor() > 0 {
        Side::Sell
    } else {
        Side::Buy
    };
    if let Some(stop_price) = sl {
        let order_id = OrderId::new(state.next_order_id);
        state.next_order_id = state.next_order_id.saturating_add(1);
        let client_order_id = format!("sl-{order_id}");
        let order = Order {
            id: order_id,
            account_id,
            symbol_id,
            client_order_id: client_order_id.clone(),
            side: opposite_side,
            order_type: OrderType::Stop,
            qty,
            limit_price: None,
            stop_price: Some(stop_price),
            state: OrderState::Active,
            fill_price: None,
            deal_id: None,
            reject_code: None,
            created_ts_micros: ts,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
            triggered: false,
            triggered_ts_micros: None,
            updated_ts_micros: None,
            sl: None,
            tp: None,
            parent_order_id: Some(parent_order_id),
        };
        insert_order(state, order);
        if let Some(stored) = state.orders.get(&order_id).cloned() {
            add_pending_index(state, &stored);
        }
        events.push(emit(
            state,
            term,
            ts,
            causation_id,
            EventPayload::OrderAccepted {
                order_id,
                account_id,
                symbol_id,
                client_order_id,
                side: opposite_side,
                order_type: OrderType::Stop,
                qty,
                limit_price: None,
                stop_price: Some(stop_price),
            },
        ));
    }
    if let Some(limit_price) = tp {
        let order_id = OrderId::new(state.next_order_id);
        state.next_order_id = state.next_order_id.saturating_add(1);
        let client_order_id = format!("tp-{order_id}");
        let order = Order {
            id: order_id,
            account_id,
            symbol_id,
            client_order_id: client_order_id.clone(),
            side: opposite_side,
            order_type: OrderType::Limit,
            qty,
            limit_price: Some(limit_price),
            stop_price: None,
            state: OrderState::Active,
            fill_price: None,
            deal_id: None,
            reject_code: None,
            created_ts_micros: ts,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
            triggered: false,
            triggered_ts_micros: None,
            updated_ts_micros: None,
            sl: None,
            tp: None,
            parent_order_id: Some(parent_order_id),
        };
        insert_order(state, order);
        if let Some(stored) = state.orders.get(&order_id).cloned() {
            add_pending_index(state, &stored);
        }
        events.push(emit(
            state,
            term,
            ts,
            causation_id,
            EventPayload::OrderAccepted {
                order_id,
                account_id,
                symbol_id,
                client_order_id,
                side: opposite_side,
                order_type: OrderType::Limit,
                qty,
                limit_price: Some(limit_price),
                stop_price: None,
            },
        ));
    }
}

#[allow(clippy::too_many_arguments)]
fn sync_existing_protective(
    state: &mut State,
    account_id: AccountId,
    symbol_id: SymbolId,
    position: Option<&Position>,
    exclude_order_id: Option<OrderId>,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let active_orders = protective_order_ids(state, account_id, symbol_id, exclude_order_id, |o| {
        o.state == OrderState::Active
    });
    if active_orders.is_empty() {
        return;
    }
    let Some(position) = position.filter(|pos| !pos.qty.is_zero()) else {
        for id in active_orders {
            cancel_order_internal(state, id, "position_closed", ts, term, causation_id, events);
        }
        return;
    };
    let Some(abs_minor) = position.qty.minor().checked_abs() else {
        return;
    };
    let Ok(target_qty) = Qty::try_new(abs_minor, position.qty.scale()) else {
        return;
    };
    let expected_side = if position.qty.minor() > 0 {
        Side::Sell
    } else {
        Side::Buy
    };
    for id in active_orders {
        let Some(order) = state.orders.get(&id) else {
            continue;
        };
        if order.side != expected_side {
            cancel_order_internal(
                state,
                id,
                "position_flipped",
                ts,
                term,
                causation_id,
                events,
            );
            continue;
        }
        if order.qty != target_qty {
            if let Some(stored) = state.orders.get_mut(&id) {
                stored.qty = target_qty;
                stored.updated_ts_micros = Some(ts);
            }
            if let Some(updated) = state.orders.get(&id).cloned() {
                events.push(emit(
                    state,
                    term,
                    ts,
                    causation_id,
                    EventPayload::OrderModified {
                        order_id: updated.id,
                        qty: target_qty,
                        limit_price: updated.limit_price,
                        stop_price: updated.stop_price,
                        time_in_force: updated.time_in_force,
                        expires_at_micros: updated.expires_at_micros.map(|value| value.as_micros()),
                        triggered: updated.triggered,
                    },
                ));
            }
        }
    }
}

fn apply_fill_protection_effects(
    state: &mut State,
    order_id: OrderId,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let Some(order) = state.orders.get(&order_id).cloned() else {
        return;
    };
    if state.effective_position_mode(order.account_id) == PositionMode::Hedging {
        return;
    }
    if order.parent_order_id.is_some() {
        cancel_oco_siblings(
            state,
            order.id,
            order.parent_order_id,
            order.account_id,
            order.symbol_id,
            "oco_sibling",
            ts,
            term,
            causation_id,
            events,
        );
    }
    let position = state
        .accounts
        .get(&order.account_id)
        .and_then(|account| account.positions.get(&order.symbol_id))
        .cloned();
    if order.parent_order_id.is_none() && (order.sl.is_some() || order.tp.is_some()) {
        cancel_all_protective(
            state,
            order.account_id,
            order.symbol_id,
            Some(order.id),
            "replaced",
            ts,
            term,
            causation_id,
            events,
        );
        if let Some(position) = position.as_ref().filter(|pos| !pos.qty.is_zero()) {
            create_protective_orders(
                state,
                order.account_id,
                order.symbol_id,
                order.id,
                position,
                order.sl,
                order.tp,
                ts,
                term,
                causation_id,
                events,
            );
        }
    } else {
        sync_existing_protective(
            state,
            order.account_id,
            order.symbol_id,
            position.as_ref(),
            Some(order.id),
            ts,
            term,
            causation_id,
            events,
        );
    }
}

fn mark_order_triggered(state: &mut State, order_id: OrderId, ts: Timestamp) {
    if let Some(order) = state.orders.get_mut(&order_id) {
        if !order.triggered {
            order.triggered = true;
            order.triggered_ts_micros = Some(ts);
            order.updated_ts_micros = Some(ts);
        }
    }
}

fn reject_pending_order(
    state: &mut State,
    order: &Order,
    code: ErrorCode,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    remove_pending_index(state, order.id, order.symbol_id, order.expires_at_micros);
    if let Some(stored) = state.orders.get_mut(&order.id) {
        stored.state = OrderState::Rejected;
        stored.reject_code = Some(code);
        stored.updated_ts_micros = Some(ts);
    }
    events.push(emit(
        state,
        term,
        ts,
        causation_id,
        EventPayload::OrderRejected {
            client_order_id: order.client_order_id.clone(),
            account_id: Some(order.account_id),
            symbol_id: Some(order.symbol_id),
            reason_code: code,
        },
    ));
    if order.parent_order_id.is_some() {
        cancel_oco_siblings(
            state,
            order.id,
            order.parent_order_id,
            order.account_id,
            order.symbol_id,
            "oco_sibling",
            ts,
            term,
            causation_id,
            events,
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingEval {
    Pending,
    Filled,
    Rejected(ErrorCode),
}

fn evaluate_pending_order(
    state: &mut State,
    order_id: OrderId,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    check_calendar: bool,
    events: &mut Vec<EventEnvelope>,
) -> PendingEval {
    let Some(order) = state.orders.get(&order_id).cloned() else {
        return PendingEval::Pending;
    };
    if !matches!(order.state, OrderState::Pending | OrderState::Active) {
        return PendingEval::Pending;
    }
    // A fill earlier in the same quote can trip the breaker. Protection only reduces risk.
    if order.parent_order_id.is_none() && trading_breaker_active(state, order.symbol_id) {
        return PendingEval::Pending;
    }
    let Some(spec) = state.symbols.get(&order.symbol_id).cloned() else {
        return PendingEval::Pending;
    };
    let Some(quote) = state.quotes.get(&order.symbol_id).cloned() else {
        return PendingEval::Pending;
    };
    if check_calendar && !effective_calendar(state, order.account_id, &spec).is_open(ts) {
        return PendingEval::Pending;
    }
    let mut fillable = false;
    let mut requested_price: Option<Price> = None;
    let mut slippage: Option<Price> = None;
    let mut side_price: Option<Price> = None;
    match order.order_type {
        OrderType::Market => {
            fillable = true;
        }
        OrderType::Limit => {
            if let Some(limit) = order.limit_price {
                fillable = limit_fillable(order.side, &quote, limit);
            }
        }
        OrderType::Stop => {
            if let Some(stop) = order.stop_price {
                if stop_triggered(order.side, &quote, stop) {
                    mark_order_triggered(state, order_id, ts);
                    fillable = true;
                    requested_price = Some(stop);
                    let price = execution_price(state, order.account_id, &spec, &quote, order.side);
                    side_price = Some(price);
                    slippage = Some(adverse_slippage(order.side, stop, price));
                }
            }
        }
        OrderType::StopLimit => {
            let mut triggered = order.triggered;
            if let Some(stop) = order.stop_price {
                if !triggered && stop_triggered(order.side, &quote, stop) {
                    mark_order_triggered(state, order_id, ts);
                    triggered = true;
                }
                if triggered {
                    if let Some(limit) = order.limit_price {
                        if limit_fillable(order.side, &quote, limit) {
                            fillable = true;
                            requested_price = Some(stop);
                            let price =
                                execution_price(state, order.account_id, &spec, &quote, order.side);
                            side_price = Some(price);
                            slippage = Some(adverse_slippage(order.side, stop, price));
                        }
                    }
                }
            }
        }
    }
    if !fillable {
        return PendingEval::Pending;
    }
    let side_price = side_price
        .unwrap_or_else(|| execution_price(state, order.account_id, &spec, &quote, order.side));
    let fill_qty = if order.parent_order_id.is_some() {
        let Some(position) = state
            .accounts
            .get(&order.account_id)
            .and_then(|account| account.positions.get(&order.symbol_id))
            .cloned()
        else {
            cancel_order_internal(
                state,
                order.id,
                "position_closed",
                ts,
                term,
                causation_id,
                events,
            );
            return PendingEval::Pending;
        };
        let expected_side = if position.qty.minor() > 0 {
            Side::Sell
        } else {
            Side::Buy
        };
        if position.qty.is_zero() || order.side != expected_side {
            cancel_order_internal(
                state,
                order.id,
                "position_closed",
                ts,
                term,
                causation_id,
                events,
            );
            return PendingEval::Pending;
        }
        let Some(pos_abs) = position.qty.minor().checked_abs() else {
            return PendingEval::Pending;
        };
        let qty_minor = order.qty.minor().min(pos_abs);
        match Qty::try_new(qty_minor, order.qty.scale()) {
            Ok(qty) => qty,
            Err(_) => return PendingEval::Pending,
        }
    } else {
        order.qty
    };
    let Some(account) = state.accounts.get(&order.account_id).cloned() else {
        reject_pending_order(
            state,
            &order,
            ErrorCode::AccountNotFound,
            ts,
            term,
            causation_id,
            events,
        );
        return PendingEval::Rejected(ErrorCode::AccountNotFound);
    };
    if account.status != AccountStatus::Active {
        reject_pending_order(
            state,
            &order,
            ErrorCode::AccountInactive,
            ts,
            term,
            causation_id,
            events,
        );
        return PendingEval::Rejected(ErrorCode::AccountInactive);
    }
    if order.parent_order_id.is_none() {
        let required = match converted_margin(
            state,
            &spec,
            side_price,
            order.qty,
            account.leverage,
            &account.currency,
            ts,
        ) {
            Ok(required) => required,
            Err(code) => {
                reject_pending_order(state, &order, code, ts, term, causation_id, events);
                return PendingEval::Rejected(code);
            }
        };
        if required > account.free_margin {
            reject_pending_order(
                state,
                &order,
                ErrorCode::NoMoney,
                ts,
                term,
                causation_id,
                events,
            );
            return PendingEval::Rejected(ErrorCode::NoMoney);
        }
    }
    match execute_fill(
        state,
        order.account_id,
        order.symbol_id,
        order.side,
        fill_qty,
        side_price,
        Some(order.id),
        requested_price,
        slippage,
        order.sl,
        order.tp,
        ts,
        term,
        causation_id,
    ) {
        Ok((deal, fill_events)) => {
            remove_pending_index(state, order.id, order.symbol_id, order.expires_at_micros);
            if let Some(stored) = state.orders.get_mut(&order.id) {
                stored.state = OrderState::Filled;
                stored.qty = fill_qty;
                stored.deal_id = Some(deal.id);
                stored.fill_price = Some(deal.price);
                stored.updated_ts_micros = Some(ts);
            }
            events.extend(fill_events);
            PendingEval::Filled
        }
        Err(code) => {
            reject_pending_order(state, &order, code, ts, term, causation_id, events);
            PendingEval::Rejected(code)
        }
    }
}

fn maybe_nbp(
    state: &mut State,
    account_id: AccountId,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let Some(acc) = state.accounts.get(&account_id).cloned() else {
        return;
    };
    if !state.risk.nbp_enabled || !acc.equity.is_negative() {
        return;
    }
    let Ok(amount) = acc.equity.checked_neg() else {
        return;
    };
    let Ok(neg_amount) = amount.checked_neg() else {
        return;
    };
    let Ok(balance) = acc.balance.checked_add(amount) else {
        return;
    };
    let postings = vec![
        Posting {
            account: LedgerAccount::ClientCash,
            amount,
        },
        Posting {
            account: LedgerAccount::NbpWriteoff,
            amount: neg_amount,
        },
    ];
    let Ok(txn_id) = post_ledger(state, account_id, ts, postings) else {
        return;
    };
    if let Some(a) = state.accounts.get_mut(&account_id) {
        a.balance = balance;
    }
    state.recompute_account(account_id);
    let equity_after = state
        .accounts
        .get(&account_id)
        .map(|a| a.equity)
        .unwrap_or(acc.equity);
    let event = emit(
        state,
        term,
        ts,
        causation_id,
        EventPayload::NbpWriteOff {
            txn_id,
            account_id,
            amount,
            equity_after,
        },
    );
    events.push(event);
}

fn close_position_internal(
    state: &mut State,
    account_id: AccountId,
    symbol_id: SymbolId,
    close_qty: Qty,
    command_id: &str,
    ts: Timestamp,
    term: u64,
) -> Result<(OrderId, Deal, Vec<EventEnvelope>), ErrorCode> {
    let pos = state
        .accounts
        .get(&account_id)
        .and_then(|a| a.positions.get(&symbol_id))
        .cloned()
        .ok_or(ErrorCode::PositionNotFound)?;
    let quote = state
        .quotes
        .get(&symbol_id)
        .cloned()
        .ok_or(ErrorCode::SymbolStale)?;
    let Some(spec) = state.symbols.get(&symbol_id).cloned() else {
        return Err(ErrorCode::SymbolUnknown);
    };
    if state
        .market_states
        .get(&symbol_id)
        .map(|m| m.quarantined)
        .unwrap_or(false)
    {
        return Err(ErrorCode::SymbolStale);
    }
    let close_side = if pos.qty.is_negative() {
        Side::Buy
    } else {
        Side::Sell
    };
    let fill_price = execution_price(state, account_id, &spec, &quote, close_side);
    let order_id = OrderId::new(state.next_order_id);
    state.next_order_id = state
        .next_order_id
        .checked_add(1)
        .ok_or(ErrorCode::Internal)?;
    let client_order_id = format!("close-{order_id}");
    let order = Order {
        id: order_id,
        account_id,
        symbol_id,
        client_order_id: client_order_id.clone(),
        side: close_side,
        order_type: OrderType::Market,
        qty: close_qty,
        limit_price: None,
        stop_price: None,
        state: OrderState::Accepted,
        fill_price: Some(fill_price),
        deal_id: None,
        reject_code: None,
        created_ts_micros: ts,
        time_in_force: TimeInForce::Gtc,
        expires_at_micros: None,
        triggered: false,
        triggered_ts_micros: None,
        updated_ts_micros: None,
        sl: None,
        tp: None,
        parent_order_id: None,
    };
    insert_order(state, order);
    let last_seq = state.last_seq;
    let accepted = emit(
        state,
        term,
        ts,
        command_id,
        EventPayload::OrderAccepted {
            order_id,
            account_id,
            symbol_id,
            client_order_id,
            side: close_side,
            order_type: OrderType::Market,
            qty: close_qty,
            limit_price: None,
            stop_price: None,
        },
    );
    let fill = execute_fill(
        state,
        account_id,
        symbol_id,
        close_side,
        close_qty,
        fill_price,
        Some(order_id),
        None,
        None,
        None,
        None,
        ts,
        term,
        command_id,
    );
    let (deal, fill_events) = match fill {
        Ok(v) => v,
        Err(code) => {
            remove_order(state, order_id);
            state.next_order_id = order_id.get();
            state.last_seq = last_seq;
            return Err(code);
        }
    };
    if let Some(order) = state.orders.get_mut(&order_id) {
        order.state = OrderState::Filled;
        order.deal_id = Some(deal.id);
        order.fill_price = Some(deal.price);
        order.updated_ts_micros = Some(ts);
    }
    let mut events = Vec::with_capacity(1 + fill_events.len());
    events.push(accepted);
    events.extend(fill_events);
    Ok((order_id, deal, events))
}

fn evaluate_account_risk(
    state: &mut State,
    account_id: AccountId,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let Some((positions_len, level, status, equity, used_margin)) =
        state.accounts.get(&account_id).map(|acc| {
            let ticket_count = state
                .hedge_by_account
                .get(&account_id)
                .map(|ids| ids.len())
                .unwrap_or(0);
            (
                acc.positions.len().saturating_add(ticket_count),
                acc.margin_level_bps,
                acc.status,
                acc.equity,
                acc.used_margin,
            )
        })
    else {
        return;
    };
    if positions_len == 0 {
        return;
    }
    let Some(level) = level else {
        return;
    };
    if level <= state.risk.margin_call_bps && status == AccountStatus::Active {
        if let Some(a) = state.accounts.get_mut(&account_id) {
            a.status = AccountStatus::MarginCall;
        }
        events.push(emit(
            state,
            term,
            ts,
            causation_id,
            EventPayload::MarginCallTriggered {
                account_id,
                equity,
                used_margin,
                margin_level_bps: level,
            },
        ));
    }
    if level > state.risk.stop_out_bps {
        return;
    }
    let max_iters = positions_len.saturating_add(1);
    let mut closed_symbols = Vec::new();
    let mut realized_total = zero_money();
    for _ in 0..max_iters {
        let Some(acc_now) = state.accounts.get(&account_id).cloned() else {
            break;
        };
        let Some(level_now) = acc_now.margin_level_bps else {
            break;
        };
        if level_now > state.risk.stop_out_target_bps {
            break;
        }
        if state.effective_position_mode(account_id) == PositionMode::Hedging {
            let ticket_ids: Vec<TicketId> = state
                .hedge_by_account
                .get(&account_id)
                .map(|ids| ids.iter().copied().collect())
                .unwrap_or_default();
            let Some((ticket_id, symbol_id)) = ticket_ids
                .iter()
                .filter_map(|ticket_id| {
                    state.hedge_tickets.get(ticket_id).map(|ticket| {
                        (
                            *ticket_id,
                            ticket.symbol_id,
                            ticket.position.unrealized_pnl.minor(),
                        )
                    })
                })
                .min_by_key(|(id, _, pnl)| (*pnl, id.get()))
                .map(|(id, symbol, _)| (id, symbol))
            else {
                break;
            };
            match close_hedge_ticket_internal(
                state,
                ticket_id,
                None,
                "stop_out",
                ts,
                term,
                causation_id,
            ) {
                Ok((deal, close_events)) => {
                    closed_symbols.push(symbol_id);
                    if let Ok(sum) = realized_total.checked_add(deal.realized_pnl) {
                        realized_total = sum;
                    }
                    events.extend(close_events);
                }
                Err(_) => break,
            }
            continue;
        }
        if acc_now.positions.is_empty() {
            break;
        }
        let Some((symbol_id, pos)) = acc_now
            .positions
            .iter()
            .min_by_key(|(sid, p)| (p.unrealized_pnl.minor(), sid.get()))
            .map(|(sid, pos)| (*sid, pos.clone()))
        else {
            break;
        };
        let Some(abs_minor) = pos.qty.minor().checked_abs() else {
            break;
        };
        let Ok(close_qty) = Qty::try_new(abs_minor, pos.qty.scale()) else {
            break;
        };
        match close_position_internal(
            state,
            account_id,
            symbol_id,
            close_qty,
            causation_id,
            ts,
            term,
        ) {
            Ok((_order_id, deal, close_events)) => {
                closed_symbols.push(symbol_id);
                if let Ok(sum) = realized_total.checked_add(deal.realized_pnl) {
                    realized_total = sum;
                }
                events.extend(close_events);
            }
            Err(_) => break,
        }
    }
    if closed_symbols.is_empty() {
        return;
    }
    maybe_nbp(state, account_id, ts, term, causation_id, events);
    if let Some(a) = state.accounts.get_mut(&account_id) {
        a.status = AccountStatus::StopOut;
    }
    let margin_level_after_bps = state
        .accounts
        .get(&account_id)
        .and_then(|a| a.margin_level_bps);
    events.push(emit(
        state,
        term,
        ts,
        causation_id,
        EventPayload::StopOutExecuted {
            account_id,
            closed_symbols,
            realized_pnl: realized_total,
            margin_level_after_bps,
        },
    ));
}

fn apply_close_position(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ClosePosition { symbol_id, qty } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(account_id) = envelope.account_id else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    if account.tenant_id != envelope.tenant_id {
        let event = reject_event(state, term, ts, envelope, ErrorCode::TenantMismatch);
        return (
            CommandResponse::rejected(ErrorCode::TenantMismatch),
            vec![event],
        );
    }
    if state.effective_position_mode(account_id) == PositionMode::Hedging {
        let event = reject_event(state, term, ts, envelope, ErrorCode::UnsupportedOrderType);
        return (
            CommandResponse::rejected(ErrorCode::UnsupportedOrderType),
            vec![event],
        );
    }
    let Some(pos) = account.positions.get(symbol_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::PositionNotFound);
        return (
            CommandResponse::rejected(ErrorCode::PositionNotFound),
            vec![event],
        );
    };
    let Some(quote) = state.quotes.get(symbol_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::SymbolStale);
        return (
            CommandResponse::rejected(ErrorCode::SymbolStale),
            vec![event],
        );
    };
    if quote.last_update_micros.as_micros() > ts.as_micros()
        || ts.as_micros() - quote.last_update_micros.as_micros() > STALE_AFTER_MICROS
    {
        let event = reject_event(state, term, ts, envelope, ErrorCode::SymbolStale);
        return (
            CommandResponse::rejected(ErrorCode::SymbolStale),
            vec![event],
        );
    }
    let pos_abs = match pos.qty.minor().checked_abs() {
        Some(v) => v,
        None => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
    };
    let requested_abs = match qty {
        None => pos_abs,
        Some(q) => {
            if q.minor() <= 0 || q.scale() != pos.qty.scale() {
                let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
                return (
                    CommandResponse::rejected(ErrorCode::InvalidArgument),
                    vec![event],
                );
            }
            if q.minor() > pos_abs {
                let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
                return (
                    CommandResponse::rejected(ErrorCode::InvalidArgument),
                    vec![event],
                );
            }
            q.minor()
        }
    };
    let close_qty = match Qty::try_new(requested_abs, pos.qty.scale()) {
        Ok(v) => v,
        Err(_) => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
    };
    let (order_id, deal, mut events) = match close_position_internal(
        state,
        account_id,
        *symbol_id,
        close_qty,
        &envelope.command_id,
        ts,
        term,
    ) {
        Ok(v) => v,
        Err(code) => {
            let event = reject_event(state, term, ts, envelope, code);
            return (CommandResponse::rejected(code), vec![event]);
        }
    };
    maybe_nbp(
        state,
        account_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    evaluate_challenges_for_account(
        state,
        account_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.order_id = Some(order_id);
    response.deal_id = Some(deal.id);
    response.fill_price = Some(deal.price);
    response.filled_qty = Some(close_qty);
    response.realized_pnl = Some(deal.realized_pnl);
    if let Some(acc) = state.accounts.get(&account_id) {
        response.balance = Some(acc.balance);
        response.equity = Some(acc.equity);
        response.margin_level_bps = acc.margin_level_bps;
    }
    (response, events)
}

fn apply_freeze_symbol(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::FreezeSymbol {
        symbol_id,
        frozen,
        reason,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(spec) = state.symbols.get_mut(symbol_id) else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::SymbolUnknown);
        return (
            CommandResponse::rejected(ErrorCode::SymbolUnknown),
            vec![event],
        );
    };
    spec.frozen = *frozen;
    let payload = if *frozen {
        EventPayload::SymbolTradingHalted {
            symbol_id: *symbol_id,
            reason: reason.clone(),
        }
    } else {
        EventPayload::SymbolTradingResumed {
            symbol_id: *symbol_id,
        }
    };
    let event = emit(state, term, ts, &envelope.command_id, payload);
    (CommandResponse::accepted(), vec![event])
}

fn validate_symbol_spec(spec: &SymbolSpec) -> Result<(), ErrorCode> {
    let valid = !spec.symbol.trim().is_empty()
        && !spec.display_name.trim().is_empty()
        && spec.price_scale <= 8
        && spec.qty_scale <= 8
        && spec.tick_size.is_positive()
        && spec.tick_size.scale() == spec.price_scale
        && spec.contract_size > 0
        && spec.min_qty.minor() > 0
        && spec.min_qty <= spec.max_qty
        && spec.qty_step.minor() > 0
        && spec.min_qty.scale() == spec.qty_scale
        && spec.max_qty.scale() == spec.qty_scale
        && spec.qty_step.scale() == spec.qty_scale
        && spec.min_qty.minor() % spec.qty_step.minor() == 0
        && spec.max_qty.minor() % spec.qty_step.minor() == 0
        && spec.profit_currency.len() == 3
        && spec.margin_currency.len() == 3
        && spec.spread_markup_bps <= 10_000
        && spec.calendar.validate().is_ok();
    if valid {
        Ok(())
    } else {
        Err(ErrorCode::InvalidArgument)
    }
}

fn validate_override_config(config: &OverrideConfig) -> Result<(), ErrorCode> {
    if let Some(bps) = config.spread_markup_bps {
        if bps > 10_000 {
            return Err(ErrorCode::InvalidArgument);
        }
    }
    if let Some(calendar) = &config.calendar {
        if calendar.validate().is_err() {
            return Err(ErrorCode::InvalidArgument);
        }
    }
    Ok(())
}

fn apply_record_conversion_rate(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::RecordConversionRate {
        base_currency,
        quote_currency,
        rate,
        rate_seq,
        source_ts_micros,
        accepted,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let valid = *accepted
        && rate.is_positive()
        && !base_currency.trim().is_empty()
        && !quote_currency.trim().is_empty()
        && !base_currency.eq_ignore_ascii_case(quote_currency);
    if valid {
        let key = conversion_key(base_currency, quote_currency);
        state.conversion_rates.insert(
            key,
            ConversionRate {
                base_currency: base_currency.clone(),
                quote_currency: quote_currency.clone(),
                rate: *rate,
                rate_seq: *rate_seq,
                source_ts_micros: Timestamp::from_micros(*source_ts_micros),
                last_update_micros: ts,
            },
        );
    }
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::ConversionRateRecorded {
            base_currency: base_currency.clone(),
            quote_currency: quote_currency.clone(),
            rate: *rate,
            rate_seq: *rate_seq,
            source_ts_micros: Timestamp::from_micros(*source_ts_micros),
            accepted: valid,
        },
    );
    (CommandResponse::accepted(), vec![event])
}

fn apply_configure_symbol(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ConfigureSymbol { spec, reason } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    if let Err(code) = validate_symbol_spec(spec) {
        let event = reject_event(state, term, ts, envelope, code);
        return (CommandResponse::rejected(code), vec![event]);
    }
    let mut next = spec.clone();
    next.version = state
        .symbols
        .get(&spec.symbol_id)
        .map(|old| old.version.saturating_add(1))
        .unwrap_or(1);
    let symbol_id = next.symbol_id;
    let symbol = next.symbol.clone();
    let version = next.version;
    state.symbols.insert(symbol_id, next);
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::SymbolConfigured {
            symbol_id,
            symbol,
            version,
            reason: reason.clone(),
        },
    );
    (CommandResponse::accepted(), vec![event])
}

fn apply_configure_group(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ConfigureGroup {
        group_id,
        config,
        reason,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    if let Err(code) = validate_override_config(config) {
        let event = reject_event(state, term, ts, envelope, code);
        return (CommandResponse::rejected(code), vec![event]);
    }
    state.groups.insert(*group_id, config.clone());
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::GroupConfigured {
            group_id: *group_id,
            reason: reason.clone(),
        },
    );
    (CommandResponse::accepted(), vec![event])
}

fn apply_configure_broker(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ConfigureBroker { config, reason } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    if let Err(code) = validate_override_config(config) {
        let event = reject_event(state, term, ts, envelope, code);
        return (CommandResponse::rejected(code), vec![event]);
    }
    state.broker_overrides = config.clone();
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::BrokerConfigured {
            reason: reason.clone(),
        },
    );
    (CommandResponse::accepted(), vec![event])
}

fn apply_configure_account_overrides(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ConfigureAccountOverrides {
        account_id,
        config,
        reason,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    if let Err(code) = validate_override_config(config) {
        let event = reject_event(state, term, ts, envelope, code);
        return (CommandResponse::rejected(code), vec![event]);
    }
    let Some(account) = state.accounts.get(account_id) else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    if account.tenant_id != envelope.tenant_id {
        let event = reject_event(state, term, ts, envelope, ErrorCode::TenantMismatch);
        return (
            CommandResponse::rejected(ErrorCode::TenantMismatch),
            vec![event],
        );
    }
    state.account_overrides.insert(*account_id, config.clone());
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::AccountOverridesConfigured {
            account_id: *account_id,
            reason: reason.clone(),
        },
    );
    (CommandResponse::accepted(), vec![event])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpikeDecision {
    Accept { recovered: bool },
    Held { quarantined_now: bool },
}

fn evaluate_spike_filter(
    state: &mut State,
    symbol_id: SymbolId,
    spec: &SymbolSpec,
    quote: &QuoteState,
    ts: Timestamp,
) -> SpikeDecision {
    let filter = spec.spike_filter;
    let previous = state.quotes.get(&symbol_id).cloned();
    let market = state.market_states.entry(symbol_id).or_default();
    if filter.max_jump_ticks == 0 || previous.is_none() {
        market.held_quote = None;
        market.held_confirmations = 0;
        market.consecutive_rejects = 0;
        let recovered = market.quarantined;
        market.quarantined = false;
        return SpikeDecision::Accept { recovered };
    }
    let prev = previous.expect("checked above");
    let tick = spec.tick_size.minor();
    let ticks_between = |a: Price, b: Price| -> u64 {
        if tick <= 0 {
            return 0;
        }
        let raw = (i128::from(a.minor()) - i128::from(b.minor())).unsigned_abs();
        u64::try_from(raw / u128::from(tick.unsigned_abs())).unwrap_or(u64::MAX)
    };
    let jump = ticks_between(quote.bid, prev.bid).max(ticks_between(quote.ask, prev.ask));
    let within_window = ts
        .as_micros()
        .saturating_sub(prev.last_update_micros.as_micros())
        <= filter.jump_window_micros;
    let big_jump = within_window && jump > u64::from(filter.max_jump_ticks);
    if !big_jump {
        market.held_quote = None;
        market.held_confirmations = 0;
        market.consecutive_rejects = 0;
        let recovered = market.quarantined;
        market.quarantined = false;
        return SpikeDecision::Accept { recovered };
    }
    if filter.min_confirm == 0 {
        market.held_quote = None;
        market.held_confirmations = 0;
        market.consecutive_rejects = 0;
        let recovered = market.quarantined;
        market.quarantined = false;
        return SpikeDecision::Accept { recovered };
    }
    market.rejected_ticks = market.rejected_ticks.saturating_add(1);
    market.consecutive_rejects = market.consecutive_rejects.saturating_add(1);
    let confirms = market
        .held_quote
        .as_ref()
        .map(|held| {
            ticks_between(quote.bid, held.bid).max(ticks_between(quote.ask, held.ask))
                <= u64::from(filter.max_jump_ticks)
        })
        .unwrap_or(false);
    if confirms {
        market.held_confirmations = market.held_confirmations.saturating_add(1);
    } else {
        market.held_confirmations = 1;
    }
    market.held_quote = Some(quote.clone());
    if market.held_confirmations >= filter.min_confirm {
        market.held_quote = None;
        market.held_confirmations = 0;
        market.consecutive_rejects = 0;
        let recovered = market.quarantined;
        market.quarantined = false;
        return SpikeDecision::Accept { recovered };
    }
    let mut quarantined_now = false;
    if filter.freeze_after > 0
        && market.consecutive_rejects >= filter.freeze_after
        && !market.quarantined
    {
        market.quarantined = true;
        quarantined_now = true;
    }
    SpikeDecision::Held { quarantined_now }
}

fn update_bar(
    state: &mut State,
    symbol_id: SymbolId,
    quote: &QuoteState,
    ts: Timestamp,
    term: u64,
    command_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let bucket_start = ts.as_micros() / BAR_INTERVAL_MICROS * BAR_INTERVAL_MICROS;
    let start = Timestamp::from_micros(bucket_start);
    let price = quote.bid;
    let mut closed: Option<Bar> = None;
    {
        let market = state.market_states.entry(symbol_id).or_default();
        match &mut market.current_bar {
            Some(bar) if bar.start_micros == start => {
                if price.minor() > bar.high.minor() {
                    bar.high = price;
                }
                if price.minor() < bar.low.minor() {
                    bar.low = price;
                }
                bar.close = price;
                bar.volume = bar.volume.saturating_add(1);
            }
            Some(bar) if bar.start_micros.as_micros() < bucket_start => {
                closed = Some(bar.clone());
                market.current_bar = Some(Bar {
                    symbol_id,
                    start_micros: start,
                    open: price,
                    high: price,
                    low: price,
                    close: price,
                    volume: 1,
                });
            }
            Some(_) => {}
            None => {
                market.current_bar = Some(Bar {
                    symbol_id,
                    start_micros: start,
                    open: price,
                    high: price,
                    low: price,
                    close: price,
                    volume: 1,
                });
            }
        }
    }
    if let Some(bar) = closed {
        state
            .bars
            .entry(symbol_id)
            .or_default()
            .insert(bar.start_micros, bar.clone());
        events.push(emit(
            state,
            term,
            ts,
            command_id,
            EventPayload::BarClosed {
                symbol_id,
                start_micros: bar.start_micros,
                open: bar.open,
                high: bar.high,
                low: bar.low,
                close: bar.close,
                volume: bar.volume,
            },
        ));
    }
}

fn trading_breaker_active(state: &State, symbol_id: SymbolId) -> bool {
    state.trading_halted.is_some() || state.symbol_breakers.contains_key(&symbol_id)
}

fn enforce_exposure_limit(
    state: &mut State,
    symbol_id: SymbolId,
    ts: Timestamp,
    term: u64,
    command_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    let Some(limit) = state.exposure_limits.get(&symbol_id).copied() else {
        return;
    };
    if state.symbol_breakers.contains_key(&symbol_id) {
        return;
    }
    let (long, short, _) = crate::dealing::exposure_quantities(state, symbol_id);
    let net = long - short;
    if net.abs() > i128::from(limit) {
        let reason = format!("exposure_limit:|{net}|>{limit}");
        state.symbol_breakers.insert(
            symbol_id,
            BreakerState {
                reason: reason.clone(),
                set_at_micros: ts,
            },
        );
        events.push(emit(
            state,
            term,
            ts,
            command_id,
            EventPayload::ExposureLimitBreached {
                symbol_id,
                net_qty_minor: net.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64,
                limit_minor: limit,
            },
        ));
        events.push(emit(
            state,
            term,
            ts,
            command_id,
            EventPayload::TradingBreakerChanged {
                symbol_id: Some(symbol_id),
                active: true,
                reason,
            },
        ));
    }
}

fn sync_position_holder(state: &mut State, account_id: AccountId, symbol_id: SymbolId) {
    let has_position = state
        .accounts
        .get(&account_id)
        .and_then(|account| account.positions.get(&symbol_id))
        .map(|position| !position.qty.is_zero())
        .unwrap_or(false);
    let has_ticket = state
        .hedge_by_account
        .get(&account_id)
        .map(|tickets| {
            tickets.iter().any(|ticket_id| {
                state
                    .hedge_tickets
                    .get(ticket_id)
                    .map(|ticket| ticket.symbol_id == symbol_id && !ticket.position.qty.is_zero())
                    .unwrap_or(false)
            })
        })
        .unwrap_or(false);
    if has_position || has_ticket {
        state
            .position_holders
            .entry(symbol_id)
            .or_default()
            .insert(account_id);
    } else if let Some(holders) = state.position_holders.get_mut(&symbol_id) {
        holders.remove(&account_id);
        if holders.is_empty() {
            state.position_holders.remove(&symbol_id);
        }
    }
}

fn remove_hedge_ticket(state: &mut State, ticket_id: TicketId) {
    if let Some(ticket) = state.hedge_tickets.remove(&ticket_id) {
        if let Some(tickets) = state.hedge_by_account.get_mut(&ticket.account_id) {
            tickets.remove(&ticket_id);
            if tickets.is_empty() {
                state.hedge_by_account.remove(&ticket.account_id);
            }
        }
        sync_position_holder(state, ticket.account_id, ticket.symbol_id);
    }
}

fn ticket_exit_reason(ticket: &HedgeTicket, quote: &QuoteState) -> Option<&'static str> {
    let qty = ticket.position.qty.minor();
    if qty > 0 {
        if let Some(sl) = ticket.sl {
            if quote.bid.minor() <= sl.minor() {
                return Some("sl");
            }
        }
        if let Some(tp) = ticket.tp {
            if quote.bid.minor() >= tp.minor() {
                return Some("tp");
            }
        }
    } else if qty < 0 {
        if let Some(sl) = ticket.sl {
            if quote.ask.minor() >= sl.minor() {
                return Some("sl");
            }
        }
        if let Some(tp) = ticket.tp {
            if quote.ask.minor() <= tp.minor() {
                return Some("tp");
            }
        }
    }
    None
}

struct PreparedTicketClose {
    ticket_id: TicketId,
    remaining: Option<Position>,
    deal: Deal,
    contra: Money,
    stale_rates: [Option<(String, String, u64)>; 2],
}

fn prepare_ticket_close(
    state: &State,
    ticket: &HedgeTicket,
    requested: Option<Qty>,
    paired_price: Option<Price>,
    ts: Timestamp,
) -> Result<PreparedTicketClose, ErrorCode> {
    if ticket.position.qty.is_zero() {
        return Err(ErrorCode::PositionNotFound);
    }
    let account_id = ticket.account_id;
    let symbol_id = ticket.symbol_id;
    let Some(account) = state.accounts.get(&account_id) else {
        return Err(ErrorCode::AccountNotFound);
    };
    let Some(quote) = state.quotes.get(&symbol_id) else {
        return Err(ErrorCode::SymbolStale);
    };
    if quote.last_update_micros.as_micros() > ts.as_micros()
        || ts.as_micros() - quote.last_update_micros.as_micros() > STALE_AFTER_MICROS
    {
        return Err(ErrorCode::SymbolStale);
    }
    let Some(spec) = state.symbols.get(&symbol_id) else {
        return Err(ErrorCode::SymbolUnknown);
    };
    if state
        .market_states
        .get(&symbol_id)
        .map(|market| market.quarantined)
        .unwrap_or(false)
    {
        return Err(ErrorCode::SymbolStale);
    }
    let position_abs = ticket
        .position
        .qty
        .minor()
        .checked_abs()
        .ok_or(ErrorCode::InvalidArgument)?;
    let close_abs = match requested {
        None => position_abs,
        Some(qty) => {
            if qty.scale() != ticket.position.qty.scale()
                || qty.minor() <= 0
                || qty.minor() > position_abs
                || (paired_price.is_none()
                    && qty.minor() != position_abs
                    && !is_on_step(qty, spec.qty_step))
            {
                return Err(ErrorCode::InvalidArgument);
            }
            qty.minor()
        }
    };
    let scale = ticket.position.qty.scale();
    let close_abs_qty = Qty::try_new(close_abs, scale).map_err(|_| ErrorCode::InvalidArgument)?;
    let close_signed_minor = if ticket.position.qty.minor() > 0 {
        close_abs
    } else {
        -close_abs
    };
    let close_signed =
        Qty::try_new(close_signed_minor, scale).map_err(|_| ErrorCode::InvalidArgument)?;
    let close_side = if ticket.position.qty.minor() > 0 {
        Side::Sell
    } else {
        Side::Buy
    };
    let fill_price =
        paired_price.unwrap_or_else(|| execution_price(state, account_id, spec, quote, close_side));
    let (profit_rate, profit_stale) =
        conversion_rate(state, &spec.profit_currency, &account.currency, ts)?;
    let realized_base = unrealized_pnl(
        ticket.position.entry_price,
        fill_price,
        close_signed,
        spec.contract_size,
        MONEY_SCALE,
    )
    .map_err(|_| ErrorCode::InvalidArgument)?;
    let realized = match profit_rate {
        Some(rate) => {
            convert_money(realized_base, rate, MONEY_SCALE).map_err(|_| ErrorCode::Internal)?
        }
        None => realized_base,
    };
    let contra = realized
        .checked_neg()
        .map_err(|_| ErrorCode::InvalidArgument)?;
    let remaining_minor = ticket.position.qty.minor() - close_signed_minor;
    let (remaining, margin_stale) = if remaining_minor == 0 {
        (None, None)
    } else {
        let (margin_rate, margin_stale) =
            conversion_rate(state, &spec.margin_currency, &account.currency, ts)?;
        let mut updated = ticket.position.clone();
        updated.qty =
            Qty::try_new(remaining_minor, scale).map_err(|_| ErrorCode::InvalidArgument)?;
        refresh_position(
            &mut updated,
            spec,
            quote,
            account.leverage,
            profit_rate,
            margin_rate,
        )?;
        (
            Some(updated),
            margin_stale.filter(|_| {
                !spec
                    .margin_currency
                    .eq_ignore_ascii_case(&spec.profit_currency)
            }),
        )
    };
    let deal = Deal {
        id: DealId::new(0),
        order_id: None,
        account_id,
        symbol_id,
        side: close_side,
        qty: close_abs_qty,
        price: fill_price,
        commission: zero_money(),
        realized_pnl: realized,
        ts_micros: ts,
        requested_price: None,
        slippage: None,
    };
    Ok(PreparedTicketClose {
        ticket_id: ticket.id,
        remaining,
        deal,
        contra,
        stale_rates: [
            profit_stale.map(|age| (spec.profit_currency.clone(), account.currency.clone(), age)),
            margin_stale.map(|age| (spec.margin_currency.clone(), account.currency.clone(), age)),
        ],
    })
}

/// Validate the final book before either leg can post cash, change holdings, or emit events.
fn settle_ticket_closes(
    state: &mut State,
    closes: &mut [PreparedTicketClose],
    reason: &str,
    ts: Timestamp,
    term: u64,
    command_id: &str,
) -> Result<(Money, Vec<EventEnvelope>), ErrorCode> {
    let first = closes.first().ok_or(ErrorCode::Internal)?;
    let (account_id, symbol_id) = (first.deal.account_id, first.deal.symbol_id);
    let account = state
        .accounts
        .get(&account_id)
        .ok_or(ErrorCode::AccountNotFound)?;
    let invalid = |_| ErrorCode::InvalidArgument;
    let realized = closes
        .iter()
        .try_fold(zero_money(), |sum, close| {
            sum.checked_add(close.deal.realized_pnl)
        })
        .map_err(invalid)?;
    let balance = account.balance.checked_add(realized).map_err(invalid)?;
    let (floating, used) = crate::state::position_totals(
        account.positions.values().chain(
            state
                .hedge_by_account
                .get(&account_id)
                .into_iter()
                .flatten()
                .filter_map(
                    |id| match closes.iter().find(|close| close.ticket_id == *id) {
                        Some(close) => close.remaining.as_ref(),
                        None => state.hedge_tickets.get(id).map(|ticket| &ticket.position),
                    },
                ),
        ),
    )
    .ok_or(ErrorCode::InvalidArgument)?;
    let equity = balance
        .checked_add(account.credit)
        .and_then(|cash| cash.checked_add(floating))
        .map_err(invalid)?;
    let free = equity.checked_sub(used).map_err(invalid)?;
    state
        .next_deal_id
        .checked_add(closes.len() as u64)
        .ok_or(ErrorCode::Internal)?;

    if let Some(account) = state.accounts.get_mut(&account_id) {
        account.balance = balance;
        account.floating_pnl = floating;
        account.used_margin = used;
        account.equity = equity;
        account.free_margin = free;
        account.margin_level_bps = crate::state::margin_level_bps(equity, used);
    }
    let mut events = Vec::new();
    for close in closes {
        for (base_currency, quote_currency, age_ms) in
            close.stale_rates.iter_mut().filter_map(Option::take)
        {
            events.push(emit(
                state,
                term,
                ts,
                command_id,
                EventPayload::ConversionRateStale {
                    base_currency,
                    quote_currency,
                    age_ms,
                },
            ));
        }
        let deal = &mut close.deal;
        deal.id = DealId::new(state.next_deal_id);
        state.next_deal_id += 1;
        if !deal.realized_pnl.is_zero() {
            append_ledger(
                state,
                account_id,
                ts,
                vec![
                    Posting {
                        account: LedgerAccount::ClientCash,
                        amount: deal.realized_pnl,
                    },
                    Posting {
                        account: LedgerAccount::PositionPnl,
                        amount: close.contra,
                    },
                ],
            );
        }
        if let Some(remaining) = close.remaining.take() {
            if let Some(ticket) = state.hedge_tickets.get_mut(&close.ticket_id) {
                ticket.position = remaining;
            }
        } else {
            remove_hedge_ticket(state, close.ticket_id);
        }
        state.deals.insert(deal.id, deal.clone());
        events.push(emit(
            state,
            term,
            ts,
            command_id,
            EventPayload::TicketClosed {
                ticket_id: close.ticket_id,
                deal_id: deal.id,
                account_id,
                symbol_id,
                qty: deal.qty,
                realized_pnl: deal.realized_pnl,
                reason: reason.into(),
            },
        ));
    }
    enforce_exposure_limit(state, symbol_id, ts, term, command_id, &mut events);
    Ok((realized, events))
}

fn close_hedge_ticket_internal(
    state: &mut State,
    ticket_id: TicketId,
    requested: Option<Qty>,
    reason: &str,
    ts: Timestamp,
    term: u64,
    command_id: &str,
) -> Result<(Deal, Vec<EventEnvelope>), ErrorCode> {
    let ticket = state
        .hedge_tickets
        .get(&ticket_id)
        .ok_or(ErrorCode::PositionNotFound)?;
    let mut close = prepare_ticket_close(state, ticket, requested, None, ts)?;
    let (_, events) = settle_ticket_closes(
        state,
        std::slice::from_mut(&mut close),
        reason,
        ts,
        term,
        command_id,
    )?;
    let deal = close.deal;
    Ok((deal, events))
}

fn apply_set_trading_breaker(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::SetTradingBreaker {
        symbol_id,
        active,
        reason,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    if envelope.account_id.is_some() {
        let event = reject_event(state, term, ts, envelope, ErrorCode::Forbidden);
        return (CommandResponse::rejected(ErrorCode::Forbidden), vec![event]);
    }
    if let Some(symbol_id) = symbol_id {
        if !state.symbols.contains_key(symbol_id) {
            let event = reject_event(state, term, ts, envelope, ErrorCode::SymbolUnknown);
            return (
                CommandResponse::rejected(ErrorCode::SymbolUnknown),
                vec![event],
            );
        }
    }
    if *active {
        let breaker = BreakerState {
            reason: reason.clone(),
            set_at_micros: ts,
        };
        match symbol_id {
            Some(symbol_id) => {
                state.symbol_breakers.insert(*symbol_id, breaker);
            }
            None => state.trading_halted = Some(breaker),
        }
    } else {
        match symbol_id {
            Some(symbol_id) => {
                state.symbol_breakers.remove(symbol_id);
            }
            None => state.trading_halted = None,
        }
    }
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::TradingBreakerChanged {
            symbol_id: *symbol_id,
            active: *active,
            reason: reason.clone(),
        },
    );
    let mut events = vec![event];
    if let (Some(symbol_id), false) = (symbol_id, active) {
        enforce_exposure_limit(
            state,
            *symbol_id,
            ts,
            term,
            &envelope.command_id,
            &mut events,
        );
    }
    (CommandResponse::accepted(), events)
}

fn apply_set_exposure_limit(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::SetExposureLimit {
        symbol_id,
        max_net_qty_minor,
        reason,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    if envelope.account_id.is_some() {
        let event = reject_event(state, term, ts, envelope, ErrorCode::Forbidden);
        return (CommandResponse::rejected(ErrorCode::Forbidden), vec![event]);
    }
    if !state.symbols.contains_key(symbol_id) {
        let event = reject_event(state, term, ts, envelope, ErrorCode::SymbolUnknown);
        return (
            CommandResponse::rejected(ErrorCode::SymbolUnknown),
            vec![event],
        );
    }
    if let Some(limit) = max_net_qty_minor {
        if *limit <= 0 {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
        state.exposure_limits.insert(*symbol_id, *limit);
    } else {
        state.exposure_limits.remove(symbol_id);
    }
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::ExposureLimitChanged {
            symbol_id: *symbol_id,
            max_net_qty_minor: *max_net_qty_minor,
            reason: reason.clone(),
        },
    );
    let mut events = vec![event];
    enforce_exposure_limit(
        state,
        *symbol_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    (CommandResponse::accepted(), events)
}

fn position_mode_change_blocked(state: &State, account: &Account, mode: PositionMode) -> bool {
    state.effective_position_mode(account.id) != mode
        && (account
            .positions
            .values()
            .any(|position| !position.qty.is_zero())
            || state
                .hedge_by_account
                .get(&account.id)
                .is_some_and(|tickets| !tickets.is_empty())
            || state.pending_by_symbol.values().flatten().any(|id| {
                state
                    .orders
                    .get(id)
                    .is_some_and(|order| order.account_id == account.id)
            }))
}

fn apply_configure_position_mode(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ConfigurePositionMode {
        scope,
        mode,
        reason,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let reject = |state: &mut State, code: ErrorCode| {
        let event = reject_event(state, term, ts, envelope, code);
        (CommandResponse::rejected(code), vec![event])
    };
    match scope {
        PositionModeScope::Account(account_id) => {
            let Some(account) = state.accounts.get(account_id) else {
                return reject(state, ErrorCode::AccountNotFound);
            };
            if envelope.account_id.is_some_and(|id| id != *account_id) {
                return reject(state, ErrorCode::AccountNotFound);
            }
            if account.tenant_id != envelope.tenant_id {
                return reject(state, ErrorCode::TenantMismatch);
            }
            if position_mode_change_blocked(state, account, *mode) {
                return reject(state, ErrorCode::InvalidArgument);
            }
            state.position_modes.insert(*account_id, *mode);
        }
        PositionModeScope::Group(group_id) => {
            if envelope.account_id.is_some() {
                return reject(state, ErrorCode::Forbidden);
            }
            let members = state
                .accounts
                .values()
                .filter(|account| account.group_id == *group_id);
            if members
                .clone()
                .any(|account| account.tenant_id != envelope.tenant_id)
            {
                return reject(state, ErrorCode::TenantMismatch);
            }
            if members
                .filter(|account| !state.position_modes.contains_key(&account.id))
                .any(|account| position_mode_change_blocked(state, account, *mode))
            {
                return reject(state, ErrorCode::InvalidArgument);
            }
            state.group_position_modes.insert(*group_id, *mode);
        }
    }
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::PositionModeConfigured {
            scope: *scope,
            mode: *mode,
            reason: reason.clone(),
        },
    );
    (CommandResponse::accepted(), vec![event])
}

fn apply_close_ticket(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::CloseTicket { ticket_id, qty } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let reject = |state: &mut State, code: ErrorCode| {
        let event = reject_event(state, term, ts, envelope, code);
        (CommandResponse::rejected(code), vec![event])
    };
    let account_id = match owned_ticket(state, envelope, *ticket_id) {
        Ok(ticket) => ticket.account_id,
        Err(code) => return reject(state, code),
    };
    let (deal, mut events) = match close_hedge_ticket_internal(
        state,
        *ticket_id,
        *qty,
        "close_ticket",
        ts,
        term,
        &envelope.command_id,
    ) {
        Ok(value) => value,
        Err(code) => return reject(state, code),
    };
    maybe_nbp(
        state,
        account_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    evaluate_challenges_for_account(
        state,
        account_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.deal_id = Some(deal.id);
    response.fill_price = Some(deal.price);
    response.filled_qty = Some(deal.qty);
    response.realized_pnl = Some(deal.realized_pnl);
    fill_response_account_fields(state, account_id, &mut response);
    (response, events)
}

fn owned_ticket<'a>(
    state: &'a State,
    envelope: &CommandEnvelope,
    id: TicketId,
) -> Result<&'a HedgeTicket, ErrorCode> {
    let ticket = state
        .hedge_tickets
        .get(&id)
        .filter(|ticket| Some(ticket.account_id) == envelope.account_id)
        .ok_or(ErrorCode::PositionNotFound)?;
    let account = state
        .accounts
        .get(&ticket.account_id)
        .ok_or(ErrorCode::AccountNotFound)?;
    if account.tenant_id != envelope.tenant_id {
        return Err(ErrorCode::TenantMismatch);
    }
    Ok(ticket)
}

fn apply_close_by(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::CloseBy { ticket_a, ticket_b } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let reject = |state: &mut State, code: ErrorCode| {
        let event = reject_event(state, term, ts, envelope, code);
        (CommandResponse::rejected(code), vec![event])
    };
    if ticket_a == ticket_b {
        return reject(state, ErrorCode::InvalidArgument);
    }
    let (a, b) = match owned_ticket(state, envelope, *ticket_a)
        .and_then(|a| owned_ticket(state, envelope, *ticket_b).map(|b| (a, b)))
    {
        Ok(pair) => pair,
        Err(code) => return reject(state, code),
    };
    if a.symbol_id != b.symbol_id
        || a.position.qty.scale() != b.position.qty.scale()
        || a.position.qty.minor().signum() * b.position.qty.minor().signum() != -1
    {
        return reject(state, ErrorCode::InvalidArgument);
    }
    let pair_abs = a
        .position
        .qty
        .minor()
        .checked_abs()
        .unwrap_or(0)
        .min(b.position.qty.minor().checked_abs().unwrap_or(0));
    let Ok(pair_qty) = Qty::try_new(pair_abs, a.position.qty.scale()) else {
        return reject(state, ErrorCode::InvalidArgument);
    };
    let (account_id, symbol_id) = (a.account_id, a.symbol_id);
    // Both legs settle at the second ticket's entry. The offset pays no market spread.
    let price = Some(b.position.entry_price);
    let mut closes =
        match prepare_ticket_close(state, a, Some(pair_qty), price, ts).and_then(|close_a| {
            prepare_ticket_close(state, b, Some(pair_qty), price, ts)
                .map(|close_b| [close_a, close_b])
        }) {
            Ok(closes) => closes,
            Err(code) => return reject(state, code),
        };
    let (realized_total, mut events) = match settle_ticket_closes(
        state,
        &mut closes,
        "close_by",
        ts,
        term,
        &envelope.command_id,
    ) {
        Ok(value) => value,
        Err(code) => return reject(state, code),
    };
    events.push(emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::TicketsClosedBy {
            ticket_a: *ticket_a,
            ticket_b: *ticket_b,
            account_id,
            symbol_id,
            realized_pnl: realized_total,
        },
    ));
    maybe_nbp(
        state,
        account_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    evaluate_challenges_for_account(
        state,
        account_id,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.filled_qty = Some(pair_qty);
    response.realized_pnl = Some(realized_total);
    fill_response_account_fields(state, account_id, &mut response);
    (response, events)
}

fn apply_modify_ticket(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ModifyTicket {
        ticket_id,
        sl,
        tp,
        clear_sl,
        clear_tp,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let reject = |state: &mut State, code: ErrorCode| {
        let event = reject_event(state, term, ts, envelope, code);
        (CommandResponse::rejected(code), vec![event])
    };
    let ticket = match owned_ticket(state, envelope, *ticket_id) {
        Ok(ticket) => ticket,
        Err(code) => return reject(state, code),
    };
    if (*clear_sl && sl.is_some())
        || (*clear_tp && tp.is_some())
        || (sl.is_none() && tp.is_none() && !clear_sl && !clear_tp)
    {
        return reject(state, ErrorCode::InvalidArgument);
    }
    if sl.is_some() || tp.is_some() {
        let Some(spec) = state.symbols.get(&ticket.symbol_id) else {
            return reject(state, ErrorCode::SymbolUnknown);
        };
        let Some(quote) = state.quotes.get(&ticket.symbol_id) else {
            return reject(state, ErrorCode::SymbolStale);
        };
        if quote.last_update_micros > ts
            || ts.as_micros() - quote.last_update_micros.as_micros() > STALE_AFTER_MICROS
            || state
                .market_states
                .get(&ticket.symbol_id)
                .is_some_and(|market| market.quarantined)
        {
            return reject(state, ErrorCode::SymbolStale);
        }
        let side = if ticket.position.qty.minor() > 0 {
            Side::Buy
        } else {
            Side::Sell
        };
        let mark = mark_price(ticket.position.qty, quote);
        if let Err(code) = validate_protective_prices(spec, side, *sl, *tp, mark, mark) {
            return reject(state, code);
        }
    }
    let Some(ticket) = state.hedge_tickets.get_mut(ticket_id) else {
        return reject(state, ErrorCode::PositionNotFound);
    };
    if *clear_sl {
        ticket.sl = None;
    } else if sl.is_some() {
        ticket.sl = *sl;
    }
    if *clear_tp {
        ticket.tp = None;
    } else if tp.is_some() {
        ticket.tp = *tp;
    }
    let new_sl = ticket.sl;
    let new_tp = ticket.tp;
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::TicketProtectionModified {
            ticket_id: *ticket_id,
            sl: new_sl,
            tp: new_tp,
        },
    );
    (CommandResponse::accepted(), vec![event])
}

fn apply_record_quote(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::RecordQuote {
        symbol_id,
        bid,
        ask,
        quote_seq,
        source_ts_micros,
        accepted,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(spec) = state.symbols.get(symbol_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::SymbolUnknown);
        return (
            CommandResponse::rejected(ErrorCode::SymbolUnknown),
            vec![event],
        );
    };
    let valid = *accepted
        && bid.is_positive()
        && ask.is_positive()
        && bid.scale() == spec.price_scale
        && ask.scale() == spec.price_scale
        && bid <= ask;
    if !valid {
        let mut events = vec![emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::QuoteRecorded {
                symbol_id: *symbol_id,
                quote_seq: *quote_seq,
                bid: *bid,
                ask: *ask,
                source_ts_micros: Timestamp::from_micros(*source_ts_micros),
                accepted: false,
            },
        )];
        events.push(emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::TickRejected {
                symbol_id: *symbol_id,
                quote_seq: *quote_seq,
                reason: "invalid_quote".into(),
            },
        ));
        return (CommandResponse::accepted(), events);
    }
    let quote = QuoteState {
        symbol_id: *symbol_id,
        bid: *bid,
        ask: *ask,
        quote_seq: *quote_seq,
        source_ts_micros: Timestamp::from_micros(*source_ts_micros),
        last_update_micros: ts,
    };
    let spike = evaluate_spike_filter(state, *symbol_id, &spec, &quote, ts);
    if let SpikeDecision::Held { quarantined_now } = spike {
        let mut events = vec![emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::QuoteRecorded {
                symbol_id: *symbol_id,
                quote_seq: *quote_seq,
                bid: *bid,
                ask: *ask,
                source_ts_micros: Timestamp::from_micros(*source_ts_micros),
                accepted: false,
            },
        )];
        events.push(emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::TickRejected {
                symbol_id: *symbol_id,
                quote_seq: *quote_seq,
                reason: "spike_held".into(),
            },
        ));
        if quarantined_now {
            events.push(emit(
                state,
                term,
                ts,
                &envelope.command_id,
                EventPayload::SymbolTradingHalted {
                    symbol_id: *symbol_id,
                    reason: "spike_quarantine".into(),
                },
            ));
        }
        return (CommandResponse::accepted(), events);
    }
    state.quotes.insert(*symbol_id, quote.clone());
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::QuoteRecorded {
            symbol_id: *symbol_id,
            quote_seq: *quote_seq,
            bid: *bid,
            ask: *ask,
            source_ts_micros: Timestamp::from_micros(*source_ts_micros),
            accepted: true,
        },
    );
    let mut events = vec![event];
    if let SpikeDecision::Accept { recovered: true } = spike {
        events.push(emit(
            state,
            term,
            ts,
            &envelope.command_id,
            EventPayload::SymbolTradingResumed {
                symbol_id: *symbol_id,
            },
        ));
    }
    update_bar(
        state,
        *symbol_id,
        &quote,
        ts,
        term,
        &envelope.command_id,
        &mut events,
    );
    let mut affected: BTreeSet<AccountId> = BTreeSet::new();

    // Trigger watcher: FIFO by OrderId on accepted quotes for open, unfrozen symbols.
    let quarantined = state
        .market_states
        .get(symbol_id)
        .map(|market| market.quarantined)
        .unwrap_or(false);
    let calendar_overrides = !state.account_overrides.is_empty()
        || state.groups.values().any(|group| group.calendar.is_some())
        || state.broker_overrides.calendar.is_some();
    let session_open = spec.calendar.is_open(ts);
    if !spec.frozen && !quarantined && (session_open || calendar_overrides) {
        let order_ids: Vec<OrderId> = state
            .pending_by_symbol
            .get(symbol_id)
            .map(|orders| orders.iter().copied().collect())
            .unwrap_or_default();
        for order_id in order_ids {
            let Some(order) = state.orders.get(&order_id).cloned() else {
                continue;
            };
            let outcome = evaluate_pending_order(
                state,
                order_id,
                ts,
                term,
                &envelope.command_id,
                calendar_overrides,
                &mut events,
            );
            if matches!(outcome, PendingEval::Filled | PendingEval::Rejected(_)) {
                affected.insert(order.account_id);
            }
        }
    }

    if let Some(holders) = state.position_holders.get(symbol_id) {
        affected.extend(holders.iter().copied());
    }
    // Step 6: revalue affected accounts, recompute, evaluate risk and challenges.
    for account_id in affected {
        let account_info = state
            .accounts
            .get(&account_id)
            .map(|account| (account.leverage, account.currency.clone()));
        if let Some((leverage, currency)) = account_info {
            if let Ok((profit_rate, margin_rate)) =
                position_conversion_rates(state, &spec, &currency, ts)
            {
                if let Some(ids) = state.hedge_by_account.get(&account_id) {
                    let protection_open = !spec.frozen
                        && !quarantined
                        && effective_calendar(state, account_id, &spec).is_open(ts);
                    let mut exits = Vec::new();
                    for ticket_id in ids {
                        if let Some(ticket) = state
                            .hedge_tickets
                            .get_mut(ticket_id)
                            .filter(|ticket| ticket.symbol_id == *symbol_id)
                        {
                            let _ = refresh_position(
                                &mut ticket.position,
                                &spec,
                                &quote,
                                leverage,
                                profit_rate,
                                margin_rate,
                            );
                            if protection_open {
                                if let Some(reason) = ticket_exit_reason(ticket, &quote) {
                                    exits.push((*ticket_id, reason));
                                }
                            }
                        }
                    }
                    let mut closed = false;
                    for (ticket_id, reason) in exits {
                        if let Ok((_deal, close_events)) = close_hedge_ticket_internal(
                            state,
                            ticket_id,
                            None,
                            reason,
                            ts,
                            term,
                            &envelope.command_id,
                        ) {
                            closed = true;
                            events.extend(close_events);
                        }
                    }
                    if closed {
                        maybe_nbp(
                            state,
                            account_id,
                            ts,
                            term,
                            &envelope.command_id,
                            &mut events,
                        );
                    }
                }
                if let Some(account) = state.accounts.get_mut(&account_id) {
                    if let Some(position) = account.positions.get_mut(symbol_id) {
                        let _ = refresh_position(
                            position,
                            &spec,
                            &quote,
                            leverage,
                            profit_rate,
                            margin_rate,
                        );
                    }
                }
            }
        }
        state.recompute_account(account_id);
        evaluate_account_risk(
            state,
            account_id,
            ts,
            term,
            &envelope.command_id,
            &mut events,
        );
        evaluate_challenges_for_account(
            state,
            account_id,
            ts,
            term,
            &envelope.command_id,
            &mut events,
        );
    }
    (CommandResponse::accepted(), events)
}

fn evaluate_challenges_for_account(
    state: &mut State,
    account_id: AccountId,
    ts: Timestamp,
    term: u64,
    causation_id: &str,
    events: &mut Vec<EventEnvelope>,
) {
    if state.challenges.is_empty() {
        return;
    }
    let challenge_ids: Vec<ChallengeId> = state
        .challenges
        .iter()
        .filter(|(_, c)| c.account_id == account_id && !c.passed && !c.failed)
        .map(|(id, _)| *id)
        .collect();
    if challenge_ids.is_empty() {
        return;
    }
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        return;
    };
    for challenge_id in challenge_ids {
        let Some(challenge) = state.challenges.get(&challenge_id).cloned() else {
            continue;
        };
        let day = ts.as_micros() / 86_400_000_000;
        let mut updated = challenge.clone();
        if day > updated.current_day {
            updated.trading_days = updated.trading_days.saturating_add(1);
            updated.current_day = day;
            updated.day_start_equity = account.equity;
        }
        if account.equity > updated.peak_equity {
            updated.peak_equity = account.equity;
        }
        if let Ok(day_profit) = account.equity.checked_sub(updated.day_start_equity) {
            if day_profit > updated.best_day_profit {
                updated.best_day_profit = day_profit;
            }
        }

        let mut failed_code: Option<RuleCode> = None;
        let mut fail_observed = zero_money();
        let mut fail_limit = zero_money();

        // Max daily loss.
        if !fail_observed.is_positive() {
            if let Ok(observed) = updated.day_start_equity.checked_sub(account.equity) {
                if observed >= updated.rules.max_daily_loss && observed.is_positive() {
                    failed_code = Some(RuleCode::MaxDailyLoss);
                    fail_observed = observed;
                    fail_limit = updated.rules.max_daily_loss;
                }
            }
        }
        // Max total drawdown from peak equity.
        if failed_code.is_none() {
            if let Ok(observed) = updated.peak_equity.checked_sub(account.equity) {
                if observed >= updated.rules.max_total_drawdown && observed.is_positive() {
                    failed_code = Some(RuleCode::MaxTotalDrawdown);
                    fail_observed = observed;
                    fail_limit = updated.rules.max_total_drawdown;
                }
            }
        }

        if let Some(rule_code) = failed_code {
            if !updated.violated.contains(&rule_code) {
                updated.violated.push(rule_code);
            }
            updated.failed = true;
            updated.reason = Some(format!("rule violated: {rule_code:?}"));
            let challenge_label = updated.id;
            state.challenges.insert(challenge_id, updated);
            if let Some(acc) = state.accounts.get_mut(&account_id) {
                acc.status = AccountStatus::Suspended;
            }
            events.push(emit(
                state,
                term,
                ts,
                causation_id,
                EventPayload::RuleViolated {
                    challenge_id: challenge_label,
                    rule_code,
                    observed: fail_observed,
                    limit: fail_limit,
                },
            ));
            events.push(emit(
                state,
                term,
                ts,
                causation_id,
                EventPayload::ChallengeFailed {
                    challenge_id: challenge_label,
                    reason: format!("rule violated: {rule_code:?}"),
                },
            ));
            continue;
        }

        // Profit target and phase progression.
        let Some(target_profit) = account.equity.checked_sub(updated.start_balance).ok() else {
            state.challenges.insert(challenge_id, updated);
            continue;
        };
        if target_profit >= updated.rules.profit_target && target_profit.is_positive() {
            if updated.trading_days < updated.rules.min_trading_days {
                // Not enough trading days yet: keep the phase and wait.
                state.challenges.insert(challenge_id, updated);
                continue;
            }
            let mut consistency_ok = true;
            if let Some(max_bps) = updated.rules.max_consistency_bps {
                if target_profit.is_positive() {
                    let ratio_bps = divide_half_even(
                        i128::from(updated.best_day_profit.minor()) * 10_000,
                        i128::from(target_profit.minor()),
                    );
                    if ratio_bps > i128::from(max_bps) {
                        consistency_ok = false;
                        if !updated.violated.contains(&RuleCode::Consistency) {
                            updated.violated.push(RuleCode::Consistency);
                        }
                        let limit = Money::try_new(max_bps, 2).unwrap_or(zero_money());
                        let observed =
                            Money::try_new(i64::try_from(ratio_bps).unwrap_or(i64::MAX), 2)
                                .unwrap_or(zero_money());
                        let challenge_label = updated.id;
                        events.push(emit(
                            state,
                            term,
                            ts,
                            causation_id,
                            EventPayload::RuleViolated {
                                challenge_id: challenge_label,
                                rule_code: RuleCode::Consistency,
                                observed,
                                limit,
                            },
                        ));
                    }
                }
            }
            if consistency_ok {
                let from_phase = updated.phase;
                match from_phase {
                    ChallengePhase::Phase1 => {
                        updated.phase = ChallengePhase::Phase2;
                        updated.start_balance = account.equity;
                        updated.peak_equity = account.equity;
                        updated.day_start_equity = account.equity;
                        updated.best_day_profit = zero_money();
                        let challenge_label = updated.id;
                        state.challenges.insert(challenge_id, updated);
                        events.push(emit(
                            state,
                            term,
                            ts,
                            causation_id,
                            EventPayload::PhaseAdvanced {
                                challenge_id: challenge_label,
                                from_phase,
                                to_phase: ChallengePhase::Phase2,
                            },
                        ));
                    }
                    ChallengePhase::Phase2 => {
                        updated.phase = ChallengePhase::Funded;
                        updated.passed = true;
                        updated.reason = Some("profit target reached".into());
                        let challenge_label = updated.id;
                        state.challenges.insert(challenge_id, updated);
                        events.push(emit(
                            state,
                            term,
                            ts,
                            causation_id,
                            EventPayload::ChallengePassed {
                                challenge_id: challenge_label,
                                reason: "profit target reached".into(),
                            },
                        ));
                    }
                    ChallengePhase::Funded => {
                        state.challenges.insert(challenge_id, updated);
                    }
                }
                continue;
            }
        }
        state.challenges.insert(challenge_id, updated);
    }
}

fn apply_start_challenge(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::StartChallenge { rules } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(account_id) = envelope.account_id else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::AccountNotFound);
        return (
            CommandResponse::rejected(ErrorCode::AccountNotFound),
            vec![event],
        );
    };
    let challenge_id = ChallengeId::new(state.next_challenge_id);
    state.next_challenge_id = state.next_challenge_id.saturating_add(1);
    let challenge = Challenge {
        id: challenge_id,
        account_id,
        phase: ChallengePhase::Phase1,
        rules: rules.clone(),
        started_ts_micros: ts,
        start_balance: account.balance,
        peak_equity: account.equity,
        day_start_equity: account.equity,
        current_day: ts.as_micros() / 86_400_000_000,
        trading_days: 1,
        best_day_profit: zero_money(),
        violated: Vec::new(),
        passed: false,
        failed: false,
        reason: None,
    };
    state.challenges.insert(challenge_id, challenge);
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::ChallengeStarted {
            challenge_id,
            account_id,
            phase: ChallengePhase::Phase1,
            rules: rules.clone(),
        },
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.challenge_id = Some(challenge_id);
    (response, vec![event])
}

fn apply_reset_challenge(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ResetChallenge { challenge_id } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(challenge) = state.challenges.get_mut(challenge_id) else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return (
            CommandResponse::rejected(ErrorCode::InvalidArgument),
            vec![event],
        );
    };
    let account_id = challenge.account_id;
    challenge.phase = ChallengePhase::Phase1;
    challenge.trading_days = 1;
    challenge.current_day = ts.as_micros() / 86_400_000_000;
    challenge.best_day_profit = zero_money();
    challenge.violated.clear();
    challenge.passed = false;
    challenge.failed = false;
    challenge.reason = None;
    challenge.started_ts_micros = ts;
    if let Some(account) = state.accounts.get(&account_id) {
        challenge.start_balance = account.balance;
        challenge.peak_equity = account.equity;
        challenge.day_start_equity = account.equity;
    }
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::ChallengeReset {
            challenge_id: *challenge_id,
            new_phase: ChallengePhase::Phase1,
        },
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.challenge_id = Some(*challenge_id);
    (response, vec![event])
}

fn apply_place_order_v2(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::PlaceOrderV2 {
        client_order_id,
        symbol_id,
        side,
        order_type,
        qty,
        limit_price,
        stop_price,
        sl,
        tp,
        time_in_force,
        expires_at_micros,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let reject = |state: &mut State, code: ErrorCode| {
        let event = order_rejected(
            state,
            term,
            ts,
            envelope,
            client_order_id,
            Some(*symbol_id),
            code,
        );
        (CommandResponse::rejected(code), vec![event])
    };
    let Some(account_id) = envelope.account_id else {
        return reject(state, ErrorCode::AccountNotFound);
    };
    let Some(account) = state.accounts.get(&account_id) else {
        return reject(state, ErrorCode::AccountNotFound);
    };
    let account_status = account.status;
    let account_leverage = account.leverage;
    let account_free_margin = account.free_margin;
    let account_currency = account.currency.clone();
    if account_status != AccountStatus::Active {
        return reject(state, ErrorCode::AccountInactive);
    }
    if has_client_order(state, account_id, client_order_id) {
        return reject(state, ErrorCode::DuplicateOrderId);
    }
    let Some(spec) = state.symbols.get(symbol_id).cloned() else {
        return reject(state, ErrorCode::SymbolUnknown);
    };
    if let Err(code) = validate_order_prices(*order_type, *limit_price, *stop_price, &spec) {
        return reject(state, code);
    }
    if !effective_calendar(state, account_id, &spec).is_open(ts) {
        return reject(state, ErrorCode::MarketClosed);
    }
    if spec.frozen {
        return reject(state, ErrorCode::SymbolFrozen);
    }
    if state
        .market_states
        .get(symbol_id)
        .map(|m| m.quarantined)
        .unwrap_or(false)
    {
        return reject(state, ErrorCode::SymbolStale);
    }
    if trading_breaker_active(state, *symbol_id) {
        return reject(state, ErrorCode::SymbolFrozen);
    }
    let Some(quote) = state.quotes.get(symbol_id).cloned() else {
        return reject(state, ErrorCode::SymbolStale);
    };
    if quote.last_update_micros.as_micros() > ts.as_micros()
        || ts.as_micros() - quote.last_update_micros.as_micros() > STALE_AFTER_MICROS
    {
        return reject(state, ErrorCode::SymbolStale);
    }
    if qty.minor() <= 0 {
        return reject(state, ErrorCode::VolumeBelowMin);
    }
    if *qty < spec.min_qty {
        return reject(state, ErrorCode::VolumeBelowMin);
    }
    if *qty > spec.max_qty {
        return reject(state, ErrorCode::VolumeAboveMax);
    }
    if qty.scale() != spec.qty_scale || !is_on_step(*qty, spec.qty_step) {
        return reject(state, ErrorCode::VolumeStep);
    }
    let expires = match resolve_expiry(
        state,
        &spec,
        account_id,
        *time_in_force,
        *expires_at_micros,
        ts,
    ) {
        Ok(expires) => expires,
        Err(code) => return reject(state, code),
    };
    if *order_type != OrderType::Market {
        if let Err(code) =
            check_stops_level(&spec, *side, *order_type, *limit_price, *stop_price, &quote)
        {
            return reject(state, code);
        }
    }
    let reference = reference_price(*limit_price, *stop_price, *side, &quote);
    if let Err(code) = validate_protective_prices(
        &spec,
        *side,
        *sl,
        *tp,
        reference,
        side_quote_price(*side, &quote),
    ) {
        return reject(state, code);
    }
    let margin = match converted_margin(
        state,
        &spec,
        reference,
        *qty,
        account_leverage,
        &account_currency,
        ts,
    ) {
        Ok(margin) => margin,
        Err(code) => return reject(state, code),
    };
    if margin > account_free_margin {
        return reject(state, ErrorCode::NoMoney);
    }

    let order_id = OrderId::new(state.next_order_id);
    state.next_order_id = state.next_order_id.saturating_add(1);
    let initial_state = if *order_type == OrderType::Market {
        OrderState::Accepted
    } else {
        OrderState::Pending
    };
    let order = Order {
        id: order_id,
        account_id,
        symbol_id: *symbol_id,
        client_order_id: client_order_id.clone(),
        side: *side,
        order_type: *order_type,
        qty: *qty,
        limit_price: *limit_price,
        stop_price: *stop_price,
        state: initial_state,
        fill_price: None,
        deal_id: None,
        reject_code: None,
        created_ts_micros: ts,
        time_in_force: *time_in_force,
        expires_at_micros: expires,
        triggered: false,
        triggered_ts_micros: None,
        updated_ts_micros: None,
        sl: *sl,
        tp: *tp,
        parent_order_id: None,
    };
    insert_order(state, order);
    let accepted = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::OrderAccepted {
            order_id,
            account_id,
            symbol_id: *symbol_id,
            client_order_id: client_order_id.clone(),
            side: *side,
            order_type: *order_type,
            qty: *qty,
            limit_price: *limit_price,
            stop_price: *stop_price,
        },
    );
    let mut events = vec![accepted];

    if *order_type == OrderType::Market {
        let fill_price = execution_price(state, account_id, &spec, &quote, *side);
        match execute_fill(
            state,
            account_id,
            *symbol_id,
            *side,
            *qty,
            fill_price,
            Some(order_id),
            None,
            None,
            *sl,
            *tp,
            ts,
            term,
            &envelope.command_id,
        ) {
            Ok((deal, fill_events)) => {
                if let Some(stored) = state.orders.get_mut(&order_id) {
                    stored.state = OrderState::Filled;
                    stored.deal_id = Some(deal.id);
                    stored.fill_price = Some(deal.price);
                    stored.updated_ts_micros = Some(ts);
                }
                events.extend(fill_events);
                maybe_nbp(
                    state,
                    account_id,
                    ts,
                    term,
                    &envelope.command_id,
                    &mut events,
                );
                evaluate_challenges_for_account(
                    state,
                    account_id,
                    ts,
                    term,
                    &envelope.command_id,
                    &mut events,
                );
                let mut response = CommandResponse::accepted();
                response.account_id = Some(account_id);
                response.order_id = Some(order_id);
                response.deal_id = Some(deal.id);
                response.fill_price = Some(deal.price);
                response.filled_qty = Some(*qty);
                response.realized_pnl = Some(deal.realized_pnl);
                fill_response_account_fields(state, account_id, &mut response);
                return (response, events);
            }
            Err(code) => {
                if let Some(stored) = state.orders.get_mut(&order_id) {
                    stored.state = OrderState::Rejected;
                    stored.reject_code = Some(code);
                    stored.updated_ts_micros = Some(ts);
                }
                events.push(order_rejected_event_for(
                    state,
                    term,
                    ts,
                    envelope,
                    client_order_id,
                    Some(*symbol_id),
                    code,
                ));
                return (CommandResponse::rejected(code), events);
            }
        }
    }

    let outcome = evaluate_pending_order(
        state,
        order_id,
        ts,
        term,
        &envelope.command_id,
        true,
        &mut events,
    );
    if outcome == PendingEval::Pending {
        if let Some(stored) = state.orders.get(&order_id).cloned() {
            add_pending_index(state, &stored);
        }
    }
    if outcome == PendingEval::Filled {
        maybe_nbp(
            state,
            account_id,
            ts,
            term,
            &envelope.command_id,
            &mut events,
        );
        evaluate_challenges_for_account(
            state,
            account_id,
            ts,
            term,
            &envelope.command_id,
            &mut events,
        );
    }
    let mut response = match outcome {
        PendingEval::Rejected(code) => CommandResponse::rejected(code),
        _ => CommandResponse::accepted(),
    };
    response.account_id = Some(account_id);
    response.order_id = Some(order_id);
    if outcome == PendingEval::Filled {
        populate_fill_response_fields(state, order_id, account_id, &mut response);
    } else {
        fill_response_account_fields(state, account_id, &mut response);
    }
    (response, events)
}

fn order_rejected_event_for(
    state: &mut State,
    term: u64,
    ts: Timestamp,
    envelope: &CommandEnvelope,
    client_order_id: &str,
    symbol_id: Option<SymbolId>,
    code: ErrorCode,
) -> EventEnvelope {
    order_rejected(state, term, ts, envelope, client_order_id, symbol_id, code)
}

fn fill_response_account_fields(
    state: &State,
    account_id: AccountId,
    response: &mut CommandResponse,
) {
    if let Some(acc) = state.accounts.get(&account_id) {
        response.balance = Some(acc.balance);
        response.equity = Some(acc.equity);
        response.margin_level_bps = acc.margin_level_bps;
    }
}

fn populate_fill_response_fields(
    state: &State,
    order_id: OrderId,
    account_id: AccountId,
    response: &mut CommandResponse,
) {
    if let Some(order) = state.orders.get(&order_id) {
        response.order_id = Some(order_id);
        response.fill_price = order.fill_price;
        response.filled_qty = Some(order.qty);
        response.deal_id = order.deal_id;
        if let Some(deal_id) = order.deal_id {
            if let Some(deal) = state.deals.get(&deal_id) {
                response.fill_price = Some(deal.price);
                response.realized_pnl = Some(deal.realized_pnl);
            }
        }
    }
    fill_response_account_fields(state, account_id, response);
}

fn apply_modify_order(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ModifyOrder {
        order_id,
        qty,
        limit_price,
        stop_price,
        time_in_force,
        expires_at_micros,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    apply_modify_order_inner(
        state,
        envelope,
        ts,
        term,
        *order_id,
        *qty,
        *limit_price,
        *stop_price,
        *time_in_force,
        *expires_at_micros,
        None,
        None,
        false,
        false,
    )
}

fn apply_modify_order_v2(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::ModifyOrderV2 {
        order_id,
        qty,
        limit_price,
        stop_price,
        time_in_force,
        expires_at_micros,
        sl,
        tp,
        clear_sl,
        clear_tp,
    } = &envelope.payload
    else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    apply_modify_order_inner(
        state,
        envelope,
        ts,
        term,
        *order_id,
        *qty,
        *limit_price,
        *stop_price,
        *time_in_force,
        *expires_at_micros,
        *sl,
        *tp,
        *clear_sl,
        *clear_tp,
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_modify_order_inner(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
    order_id: OrderId,
    qty: Option<Qty>,
    limit_price: Option<Price>,
    stop_price: Option<Price>,
    time_in_force: Option<TimeInForce>,
    expires_at_micros: Option<u64>,
    sl_update: Option<Price>,
    tp_update: Option<Price>,
    clear_sl: bool,
    clear_tp: bool,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let reject = |state: &mut State, code: ErrorCode| {
        let event = reject_event(state, term, ts, envelope, code);
        (CommandResponse::rejected(code), vec![event])
    };
    let Some(order) = state.orders.get(&order_id).cloned() else {
        return reject(state, ErrorCode::OrderNotFound);
    };
    if order.account_id != envelope.account_id.unwrap_or_default() {
        return reject(state, ErrorCode::OrderNotFound);
    }
    let Some(account) = state.accounts.get(&order.account_id).cloned() else {
        return reject(state, ErrorCode::AccountNotFound);
    };
    if account.tenant_id != envelope.tenant_id {
        return reject(state, ErrorCode::TenantMismatch);
    }
    if order.state != OrderState::Pending {
        return reject(state, ErrorCode::OrderNotCancellable);
    }
    if qty.is_none()
        && limit_price.is_none()
        && stop_price.is_none()
        && time_in_force.is_none()
        && expires_at_micros.is_none()
        && sl_update.is_none()
        && tp_update.is_none()
        && !clear_sl
        && !clear_tp
    {
        return reject(state, ErrorCode::InvalidArgument);
    }
    if (clear_sl && sl_update.is_some()) || (clear_tp && tp_update.is_some()) {
        return reject(state, ErrorCode::InvalidArgument);
    }
    let Some(spec) = state.symbols.get(&order.symbol_id).cloned() else {
        return reject(state, ErrorCode::SymbolUnknown);
    };
    let Some(quote) = state.quotes.get(&order.symbol_id).cloned() else {
        return reject(state, ErrorCode::SymbolStale);
    };
    if quote.last_update_micros.as_micros() > ts.as_micros()
        || ts.as_micros() - quote.last_update_micros.as_micros() > STALE_AFTER_MICROS
    {
        return reject(state, ErrorCode::SymbolStale);
    }
    if let Err(code) = check_freeze_level(state, &order, &quote) {
        return reject(state, code);
    }
    if trading_breaker_active(state, order.symbol_id) {
        return reject(state, ErrorCode::SymbolFrozen);
    }
    let new_qty = qty.unwrap_or(order.qty);
    if new_qty.minor() <= 0 {
        return reject(state, ErrorCode::VolumeBelowMin);
    }
    if new_qty < spec.min_qty {
        return reject(state, ErrorCode::VolumeBelowMin);
    }
    if new_qty > spec.max_qty {
        return reject(state, ErrorCode::VolumeAboveMax);
    }
    if new_qty.scale() != spec.qty_scale || !is_on_step(new_qty, spec.qty_step) {
        return reject(state, ErrorCode::VolumeStep);
    }
    if order.triggered && order.order_type == OrderType::StopLimit {
        if let Some(provided_stop) = stop_price {
            if Some(provided_stop) != order.stop_price {
                return reject(state, ErrorCode::InvalidArgument);
            }
        }
    }
    let new_limit = limit_price.or(order.limit_price);
    let new_stop = stop_price.or(order.stop_price);
    if let Err(code) = validate_order_prices(order.order_type, new_limit, new_stop, &spec) {
        return reject(state, code);
    }
    if spec.stops_level_ticks > 0 {
        let current = side_quote_price(order.side, &quote);
        let mut references = Vec::new();
        if let Some(price) = limit_price {
            references.push(price);
        }
        if let Some(price) = stop_price {
            references.push(price);
        }
        for reference in references {
            if price_too_close(reference, current, &spec) {
                return reject(state, ErrorCode::OrderTooClose);
            }
        }
    }
    let (new_tif, new_expiry) = if time_in_force.is_some() || expires_at_micros.is_some() {
        let tif = time_in_force.unwrap_or(order.time_in_force);
        let expiry = if tif == TimeInForce::Gtd
            && expires_at_micros.is_none()
            && order.time_in_force == TimeInForce::Gtd
        {
            match order.expires_at_micros {
                Some(existing) if existing.as_micros() > ts.as_micros() => Some(existing),
                _ => return reject(state, ErrorCode::InvalidArgument),
            }
        } else {
            match resolve_expiry(state, &spec, order.account_id, tif, expires_at_micros, ts) {
                Ok(expiry) => expiry,
                Err(code) => return reject(state, code),
            }
        };
        (tif, expiry)
    } else {
        (order.time_in_force, order.expires_at_micros)
    };
    let reference = reference_price(new_limit, new_stop, order.side, &quote);
    let new_sl = if clear_sl {
        None
    } else {
        sl_update.or(order.sl)
    };
    let new_tp = if clear_tp {
        None
    } else {
        tp_update.or(order.tp)
    };
    if let Err(code) = validate_protective_prices(
        &spec,
        order.side,
        new_sl,
        new_tp,
        reference,
        side_quote_price(order.side, &quote),
    ) {
        return reject(state, code);
    }
    let margin = match converted_margin(
        state,
        &spec,
        reference,
        new_qty,
        account.leverage,
        &account.currency,
        ts,
    ) {
        Ok(margin) => margin,
        Err(code) => return reject(state, code),
    };
    if margin > account.free_margin {
        return reject(state, ErrorCode::NoMoney);
    }
    remove_pending_index(state, order.id, order.symbol_id, order.expires_at_micros);
    if let Some(stored) = state.orders.get_mut(&order_id) {
        stored.qty = new_qty;
        stored.limit_price = new_limit;
        stored.stop_price = new_stop;
        stored.time_in_force = new_tif;
        stored.expires_at_micros = new_expiry;
        stored.updated_ts_micros = Some(ts);
        stored.sl = new_sl;
        stored.tp = new_tp;
    }
    let modified_event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::OrderModified {
            order_id,
            qty: new_qty,
            limit_price: new_limit,
            stop_price: new_stop,
            time_in_force: new_tif,
            expires_at_micros: new_expiry.map(|value| value.as_micros()),
            triggered: order.triggered,
        },
    );
    let mut events = vec![modified_event];
    let outcome = evaluate_pending_order(
        state,
        order_id,
        ts,
        term,
        &envelope.command_id,
        true,
        &mut events,
    );
    if outcome == PendingEval::Pending {
        if let Some(stored) = state.orders.get(&order_id).cloned() {
            add_pending_index(state, &stored);
        }
    }
    if outcome == PendingEval::Filled {
        maybe_nbp(
            state,
            order.account_id,
            ts,
            term,
            &envelope.command_id,
            &mut events,
        );
        evaluate_challenges_for_account(
            state,
            order.account_id,
            ts,
            term,
            &envelope.command_id,
            &mut events,
        );
    }
    let mut response = match outcome {
        PendingEval::Rejected(code) => CommandResponse::rejected(code),
        _ => CommandResponse::accepted(),
    };
    response.account_id = Some(order.account_id);
    response.order_id = Some(order_id);
    if outcome == PendingEval::Filled {
        populate_fill_response_fields(state, order_id, order.account_id, &mut response);
    } else {
        fill_response_account_fields(state, order.account_id, &mut response);
    }
    (response, events)
}

fn apply_cancel_order(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::CancelOrder { order_id } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let reject = |state: &mut State, code: ErrorCode| {
        let event = reject_event(state, term, ts, envelope, code);
        (CommandResponse::rejected(code), vec![event])
    };
    let Some(order) = state.orders.get(order_id).cloned() else {
        return reject(state, ErrorCode::OrderNotFound);
    };
    if order.account_id != envelope.account_id.unwrap_or_default() {
        return reject(state, ErrorCode::OrderNotFound);
    }
    let Some(account) = state.accounts.get(&order.account_id) else {
        return reject(state, ErrorCode::AccountNotFound);
    };
    if account.tenant_id != envelope.tenant_id {
        return reject(state, ErrorCode::TenantMismatch);
    }
    if !matches!(
        order.state,
        OrderState::Pending | OrderState::Active | OrderState::Accepted
    ) {
        return reject(state, ErrorCode::OrderNotCancellable);
    }
    if matches!(order.state, OrderState::Pending | OrderState::Active) {
        if let Some(quote) = state.quotes.get(&order.symbol_id).cloned() {
            if let Err(code) = check_freeze_level(state, &order, &quote) {
                return reject(state, code);
            }
        }
        remove_pending_index(state, order.id, order.symbol_id, order.expires_at_micros);
    }
    if let Some(stored) = state.orders.get_mut(order_id) {
        stored.state = OrderState::Cancelled;
        stored.updated_ts_micros = Some(ts);
    }
    let event = emit(
        state,
        term,
        ts,
        &envelope.command_id,
        EventPayload::OrderCancelled {
            order_id: *order_id,
            reason: "cancelled".into(),
        },
    );
    let mut events = vec![event];
    if order.parent_order_id.is_some() {
        cancel_oco_siblings(
            state,
            order.id,
            order.parent_order_id,
            order.account_id,
            order.symbol_id,
            "oco_sibling",
            ts,
            term,
            &envelope.command_id,
            &mut events,
        );
    }
    let mut response = CommandResponse::accepted();
    response.account_id = Some(order.account_id);
    response.order_id = Some(*order_id);
    (response, events)
}

/// Apply one command to state. Pure: all inputs are explicit; no I/O, clock, or RNG.
pub fn apply_command(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> ApplyOutcome {
    if envelope.v != COMMAND_VERSION {
        let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
        return ApplyOutcome {
            response: CommandResponse::rejected(ErrorCode::InvalidArgument),
            events: vec![event],
        };
    }
    if envelope.shard_id != state.shard_id {
        let event = reject_event(state, term, ts, envelope, ErrorCode::ShardUnavailable);
        return ApplyOutcome {
            response: CommandResponse::rejected(ErrorCode::ShardUnavailable),
            events: vec![event],
        };
    }
    let mutating = !matches!(
        envelope.payload,
        Command::RecordQuote { .. } | Command::RecordConversionRate { .. }
    );
    let command_fingerprint = mutating.then(|| envelope.payload.fingerprint());
    if mutating {
        if envelope.idempotency_key.is_empty() || envelope.idempotency_key.len() > 128 {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return ApplyOutcome {
                response: CommandResponse::rejected(ErrorCode::InvalidArgument),
                events: vec![event],
            };
        }
        let fingerprint = command_fingerprint.expect("mutating command fingerprint");
        if let Some(existing) = state.idempotency.get(&envelope.idempotency_key) {
            if existing.tenant_id == envelope.tenant_id
                && existing.account_id == envelope.account_id
                && existing.command_fingerprint == fingerprint
            {
                let mut response = existing.response.clone();
                response.idempotent_replay = true;
                return ApplyOutcome {
                    response,
                    events: Vec::new(),
                };
            }
            let event = reject_event(state, term, ts, envelope, ErrorCode::IdempotencyConflict);
            return ApplyOutcome {
                response: CommandResponse::rejected(ErrorCode::IdempotencyConflict),
                events: vec![event],
            };
        }
    }
    let mut events = Vec::new();
    sweep_expired(state, ts, term, &envelope.command_id, &mut events);
    let (response, mut command_events) = match &envelope.payload {
        Command::OpenAccount { .. } => apply_open_account(state, envelope, ts, term),
        Command::Deposit { .. } => apply_deposit(state, envelope, ts, term),
        Command::Withdraw { .. } => apply_withdraw(state, envelope, ts, term),
        Command::AdjustBalance { .. } => apply_adjust(state, envelope, ts, term),
        Command::SetLeverage { .. } => apply_set_leverage(state, envelope, ts, term),
        Command::PlaceOrder { .. } => apply_place_order(state, envelope, ts, term),
        Command::PlaceOrderV2 { .. } => apply_place_order_v2(state, envelope, ts, term),
        Command::ModifyOrder { .. } => apply_modify_order(state, envelope, ts, term),
        Command::ModifyOrderV2 { .. } => apply_modify_order_v2(state, envelope, ts, term),
        Command::CancelOrder { .. } => apply_cancel_order(state, envelope, ts, term),
        Command::ClosePosition { .. } => apply_close_position(state, envelope, ts, term),
        Command::FreezeSymbol { .. } => apply_freeze_symbol(state, envelope, ts, term),
        Command::StartChallenge { .. } => apply_start_challenge(state, envelope, ts, term),
        Command::ResetChallenge { .. } => apply_reset_challenge(state, envelope, ts, term),
        Command::RecordQuote { .. } => apply_record_quote(state, envelope, ts, term),
        Command::RecordConversionRate { .. } => {
            apply_record_conversion_rate(state, envelope, ts, term)
        }
        Command::ConfigureSymbol { .. } => apply_configure_symbol(state, envelope, ts, term),
        Command::ConfigureGroup { .. } => apply_configure_group(state, envelope, ts, term),
        Command::ConfigureBroker { .. } => apply_configure_broker(state, envelope, ts, term),
        Command::ConfigureAccountOverrides { .. } => {
            apply_configure_account_overrides(state, envelope, ts, term)
        }
        Command::SetTradingBreaker { .. } => apply_set_trading_breaker(state, envelope, ts, term),
        Command::SetExposureLimit { .. } => apply_set_exposure_limit(state, envelope, ts, term),
        Command::ConfigurePositionMode { .. } => {
            apply_configure_position_mode(state, envelope, ts, term)
        }
        Command::CloseTicket { .. } => apply_close_ticket(state, envelope, ts, term),
        Command::CloseBy { .. } => apply_close_by(state, envelope, ts, term),
        Command::ModifyTicket { .. } => apply_modify_ticket(state, envelope, ts, term),
    };
    events.append(&mut command_events);
    cancel_pending_for_inactive_accounts(state, ts, term, &envelope.command_id, &mut events);
    if mutating {
        state.idempotency.insert(
            envelope.idempotency_key.clone(),
            IdempotencyRecord {
                tenant_id: envelope.tenant_id,
                account_id: envelope.account_id,
                command_fingerprint: command_fingerprint.expect("mutating command fingerprint"),
                response: response.clone(),
            },
        );
    }
    ApplyOutcome { response, events }
}
