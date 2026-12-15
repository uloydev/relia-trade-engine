//! Pure command application: `apply_command(state, command) -> events + response`.

use relia_types::{
    AccountId, ChallengeId, DealId, ErrorCode, Money, OrderId, Price, Qty, Seq, SymbolId,
    Timestamp, TxnId, TypeError,
};

use crate::command::{Command, CommandEnvelope, CommandResponse, COMMAND_VERSION};
use crate::event::{EventEnvelope, EventPayload, EVENT_VERSION};
use crate::risk::{unrealized_pnl, FixedLeverage, MarginModel};
use crate::state::{
    Account, AccountStatus, Challenge, ChallengePhase, Deal, IdempotencyRecord, LedgerAccount,
    LedgerTransaction, Order, OrderState, OrderType, Position, Posting, QuoteState, RuleCode, Side,
    State, SymbolSpec, MONEY_SCALE, STALE_AFTER_MICROS,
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

fn refresh_position(position: &mut Position, spec: &SymbolSpec, quote: &QuoteState, leverage: u32) {
    let mark = mark_price(position.qty, quote);
    position.last_price = mark;
    if let Ok(pnl) = unrealized_pnl(
        position.entry_price,
        mark,
        position.qty,
        spec.contract_size,
        MONEY_SCALE,
    ) {
        position.unrealized_pnl = pnl;
    }
    if let Ok(margin) = FixedLeverage.required_margin(
        mark,
        position.qty,
        spec.contract_size,
        leverage,
        MONEY_SCALE,
    ) {
        position.required_margin = margin;
    }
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
    let seq = state.last_seq.next().unwrap_or_else(|_| Seq::new(u64::MAX));
    let txn_id = TxnId::from_shard_seq(state.shard_id, seq);
    state.ledger.push(LedgerTransaction {
        txn_id,
        account_id,
        ts_micros: ts,
        postings,
    });
    Ok(txn_id)
}

fn zero_money() -> Money {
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
    let invalid = !amount.is_positive()
        || amount.scale() != MONEY_SCALE
        || account.currency != *currency
        || account.status != AccountStatus::Active;
    if invalid {
        let code = if account.currency != *currency || !amount.is_positive() {
            ErrorCode::InvalidArgument
        } else {
            ErrorCode::AccountInactive
        };
        let event = reject_event(state, term, ts, envelope, code);
        return (CommandResponse::rejected(code), vec![event]);
    }
    let new_balance = match account.balance.checked_add(*amount) {
        Ok(v) => v,
        Err(_) => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
    };
    let neg_amount = match amount.checked_neg() {
        Ok(v) => v,
        Err(_) => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
    };
    let postings = vec![
        Posting {
            account: LedgerAccount::ClientCash,
            amount: *amount,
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
            currency: currency.clone(),
            amount: *amount,
            balance_after: new_balance,
            reference: reference.clone(),
        },
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.balance = Some(new_balance);
    response.equity = state.accounts.get(&account_id).map(|a| a.equity);
    response.margin_level_bps = state
        .accounts
        .get(&account_id)
        .and_then(|a| a.margin_level_bps);
    (response, vec![event])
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
    if !amount.is_positive() || amount.scale() != MONEY_SCALE || account.currency != *currency {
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
    if account.balance < *amount || account.free_margin < *amount {
        let event = reject_event(state, term, ts, envelope, ErrorCode::NoMoney);
        return (CommandResponse::rejected(ErrorCode::NoMoney), vec![event]);
    }
    let new_balance = match account.balance.checked_sub(*amount) {
        Ok(v) => v,
        Err(_) => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
    };
    let neg_amount = match amount.checked_neg() {
        Ok(v) => v,
        Err(_) => {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return (
                CommandResponse::rejected(ErrorCode::InvalidArgument),
                vec![event],
            );
        }
    };
    let postings = vec![
        Posting {
            account: LedgerAccount::External,
            amount: *amount,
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
            currency: currency.clone(),
            amount: *amount,
            balance_after: new_balance,
            reference: reference.clone(),
        },
    );
    let mut response = CommandResponse::accepted();
    response.account_id = Some(account_id);
    response.balance = Some(new_balance);
    response.equity = state.accounts.get(&account_id).map(|a| a.equity);
    (response, vec![event])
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
    // Refresh margin requirements of every open position for this account.
    let position_keys: Vec<(SymbolId, Position)> = state
        .accounts
        .get(&account_id)
        .map(|acc| acc.positions.iter().map(|(k, v)| (*k, v.clone())).collect())
        .unwrap_or_default();
    let mut refreshed = Vec::with_capacity(position_keys.len());
    for (symbol_id, mut pos) in position_keys {
        if let (Some(spec), Some(quote)) = (
            state.symbols.get(&symbol_id).cloned(),
            state.quotes.get(&symbol_id).cloned(),
        ) {
            refresh_position(&mut pos, &spec, &quote, *leverage);
        }
        refreshed.push((symbol_id, pos));
    }
    if let Some(acc) = state.accounts.get_mut(&account_id) {
        acc.leverage = *leverage;
        for (symbol_id, pos) in refreshed {
            acc.positions.insert(symbol_id, pos);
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
                refresh_position(&mut next, &spec, &quote, account.leverage);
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
                realized = unrealized_pnl(
                    pos.entry_price,
                    fill_price,
                    closed_qty,
                    spec.contract_size,
                    MONEY_SCALE,
                )
                .map_err(|_| ErrorCode::InvalidArgument)?;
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
                    refresh_position(&mut next, &spec, &quote, account.leverage);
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
                    refresh_position(&mut next, &spec, &quote, account.leverage);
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
            refresh_position(&mut next, &spec, &quote, account.leverage);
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

    let deal_id = DealId::new(state.next_deal_id);
    state.next_deal_id = state.next_deal_id.saturating_add(1);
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
        let neg = realized
            .checked_neg()
            .map_err(|_| ErrorCode::InvalidArgument)?;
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
        let _ = post_ledger(state, account_id, ts, postings).map_err(|_| ErrorCode::Internal)?;
    }
    if let Some(acc) = state.accounts.get_mut(&account_id) {
        acc.balance = acc
            .balance
            .checked_add(realized)
            .map_err(|_| ErrorCode::InvalidArgument)?;
        match position_after {
            Some(pos) => {
                acc.positions.insert(symbol_id, pos);
            }
            None => {
                acc.positions.remove(&symbol_id);
            }
        }
    }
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
    };
    state.deals.insert(deal_id, deal.clone());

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
        ..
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
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        return reject(state, ErrorCode::AccountNotFound);
    };
    if *order_type != OrderType::Market {
        return reject(state, ErrorCode::UnsupportedOrderType);
    }
    if account.status != AccountStatus::Active {
        return reject(state, ErrorCode::AccountInactive);
    }
    if state
        .orders
        .values()
        .any(|o| o.account_id == account_id && o.client_order_id == *client_order_id)
    {
        return reject(state, ErrorCode::DuplicateOrderId);
    }
    let Some(spec) = state.symbols.get(symbol_id).cloned() else {
        return reject(state, ErrorCode::SymbolUnknown);
    };
    if !spec.trading_open {
        return reject(state, ErrorCode::MarketClosed);
    }
    if spec.frozen {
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
    let fill_price = if *side == Side::Buy {
        quote.ask
    } else {
        quote.bid
    };
    let Ok(margin) = FixedLeverage.required_margin(
        fill_price,
        *qty,
        spec.contract_size,
        account.leverage,
        MONEY_SCALE,
    ) else {
        return reject(state, ErrorCode::Internal);
    };
    if margin > account.free_margin {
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
    };
    state.orders.insert(order_id, order);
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
        if let Ok(balance) = a.balance.checked_add(amount) {
            a.balance = balance;
        }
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
    let close_side = if pos.qty.is_negative() {
        Side::Buy
    } else {
        Side::Sell
    };
    let fill_price = if close_side == Side::Buy {
        quote.ask
    } else {
        quote.bid
    };
    let order_id = OrderId::new(state.next_order_id);
    state.next_order_id = state.next_order_id.saturating_add(1);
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
    };
    state.orders.insert(order_id, order);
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
        ts,
        term,
        command_id,
    );
    let (deal, fill_events) = match fill {
        Ok(v) => v,
        Err(code) => {
            state.orders.remove(&order_id);
            return Err(code);
        }
    };
    if let Some(order) = state.orders.get_mut(&order_id) {
        order.state = OrderState::Filled;
        order.deal_id = Some(deal.id);
        order.fill_price = Some(deal.price);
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
    let Some(acc) = state.accounts.get(&account_id).cloned() else {
        return;
    };
    if acc.positions.is_empty() {
        return;
    }
    let Some(level) = acc.margin_level_bps else {
        return;
    };
    if level <= state.risk.margin_call_bps && acc.status == AccountStatus::Active {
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
                equity: acc.equity,
                used_margin: acc.used_margin,
                margin_level_bps: level,
            },
        ));
    }
    if level > state.risk.stop_out_bps {
        return;
    }
    let max_iters = acc.positions.len().saturating_add(1);
    let mut closed_symbols = Vec::new();
    let mut realized_total = zero_money();
    for _ in 0..max_iters {
        let Some(acc_now) = state.accounts.get(&account_id).cloned() else {
            break;
        };
        let Some(level_now) = acc_now.margin_level_bps else {
            break;
        };
        if acc_now.positions.is_empty() || level_now > state.risk.stop_out_target_bps {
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
            if q.minor() <= 0 {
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
    if !state.symbols.contains_key(symbol_id) {
        let event = reject_event(state, term, ts, envelope, ErrorCode::SymbolUnknown);
        return (
            CommandResponse::rejected(ErrorCode::SymbolUnknown),
            vec![event],
        );
    }
    let valid = *accepted
        && bid.is_positive()
        && ask.is_positive()
        && bid.scale() == ask.scale()
        && bid <= ask;
    if !valid {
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
                accepted: false,
            },
        );
        return (CommandResponse::accepted(), vec![event]);
    }
    let quote = QuoteState {
        symbol_id: *symbol_id,
        bid: *bid,
        ask: *ask,
        quote_seq: *quote_seq,
        source_ts_micros: Timestamp::from_micros(*source_ts_micros),
        last_update_micros: ts,
    };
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
    // Revalue positions in this symbol only.
    let account_ids: Vec<AccountId> = state
        .accounts
        .iter()
        .filter(|(_, acc)| acc.positions.contains_key(symbol_id))
        .map(|(id, _)| *id)
        .collect();
    if let Some(spec) = state.symbols.get(symbol_id).cloned() {
        for account_id in account_ids {
            let leverage = state
                .accounts
                .get(&account_id)
                .map(|a| a.leverage)
                .unwrap_or(1);
            if let Some(acc) = state.accounts.get_mut(&account_id) {
                if let Some(pos) = acc.positions.get_mut(symbol_id) {
                    refresh_position(pos, &spec, &quote, leverage);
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
    let Some(account) = state.accounts.get(&account_id).cloned() else {
        return;
    };
    let challenge_ids: Vec<ChallengeId> = state
        .challenges
        .iter()
        .filter(|(_, c)| c.account_id == account_id && !c.passed && !c.failed)
        .map(|(id, _)| *id)
        .collect();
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

fn apply_cancel_order(
    state: &mut State,
    envelope: &CommandEnvelope,
    ts: Timestamp,
    term: u64,
) -> (CommandResponse, Vec<EventEnvelope>) {
    let Command::CancelOrder { order_id } = &envelope.payload else {
        return (CommandResponse::rejected(ErrorCode::Internal), Vec::new());
    };
    let Some(order) = state.orders.get(order_id).cloned() else {
        let event = reject_event(state, term, ts, envelope, ErrorCode::OrderNotFound);
        return (
            CommandResponse::rejected(ErrorCode::OrderNotFound),
            vec![event],
        );
    };
    if order.account_id != envelope.account_id.unwrap_or_default() {
        let event = reject_event(state, term, ts, envelope, ErrorCode::OrderNotFound);
        return (
            CommandResponse::rejected(ErrorCode::OrderNotFound),
            vec![event],
        );
    }
    if order.state != OrderState::Accepted {
        let event = reject_event(state, term, ts, envelope, ErrorCode::OrderNotCancellable);
        return (
            CommandResponse::rejected(ErrorCode::OrderNotCancellable),
            vec![event],
        );
    }
    if let Some(o) = state.orders.get_mut(order_id) {
        o.state = OrderState::Cancelled;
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
    let mut response = CommandResponse::accepted();
    response.order_id = Some(*order_id);
    (response, vec![event])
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
    let mutating = !matches!(envelope.payload, Command::RecordQuote { .. });
    if mutating {
        if envelope.idempotency_key.is_empty() || envelope.idempotency_key.len() > 128 {
            let event = reject_event(state, term, ts, envelope, ErrorCode::InvalidArgument);
            return ApplyOutcome {
                response: CommandResponse::rejected(ErrorCode::InvalidArgument),
                events: vec![event],
            };
        }
        if let Some(existing) = state.idempotency.get(&envelope.idempotency_key) {
            if existing.tenant_id == envelope.tenant_id
                && existing.account_id == envelope.account_id
                && existing.command == envelope.payload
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
    let (response, events) = match &envelope.payload {
        Command::OpenAccount { .. } => apply_open_account(state, envelope, ts, term),
        Command::Deposit { .. } => apply_deposit(state, envelope, ts, term),
        Command::Withdraw { .. } => apply_withdraw(state, envelope, ts, term),
        Command::AdjustBalance { .. } => apply_adjust(state, envelope, ts, term),
        Command::SetLeverage { .. } => apply_set_leverage(state, envelope, ts, term),
        Command::PlaceOrder { .. } => apply_place_order(state, envelope, ts, term),
        Command::CancelOrder { .. } => apply_cancel_order(state, envelope, ts, term),
        Command::ClosePosition { .. } => apply_close_position(state, envelope, ts, term),
        Command::FreezeSymbol { .. } => apply_freeze_symbol(state, envelope, ts, term),
        Command::StartChallenge { .. } => apply_start_challenge(state, envelope, ts, term),
        Command::ResetChallenge { .. } => apply_reset_challenge(state, envelope, ts, term),
        Command::RecordQuote { .. } => apply_record_quote(state, envelope, ts, term),
    };
    if mutating {
        state.idempotency.insert(
            envelope.idempotency_key.clone(),
            IdempotencyRecord {
                tenant_id: envelope.tenant_id,
                account_id: envelope.account_id,
                command: envelope.payload.clone(),
                response: response.clone(),
            },
        );
    }
    ApplyOutcome { response, events }
}
