//! Derived dealing-desk views: broker exposure matrix and ranked dealer queue.

use relia_types::{AccountId, Money, OrderId, Price, Qty, SymbolId, Timestamp};

use crate::risk::unrealized_pnl;
use crate::state::{OrderState, OrderType, Side, State, MONEY_SCALE};

/// Per-symbol derived net/long/short exposure across netting and hedging positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolExposure {
    pub symbol_id: SymbolId,
    pub symbol: String,
    pub net_qty_minor: i64,
    pub long_qty_minor: i64,
    pub short_qty_minor: i64,
    pub net_notional: Money,
    pub accounts_open: u32,
    pub pending_orders: u32,
    pub breaker_active: bool,
    pub breaker_reason: Option<String>,
}

/// Ranked pending order for the dealer queue (oldest first).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DealerQueueItem {
    pub rank: u32,
    pub order_id: OrderId,
    pub account_id: AccountId,
    pub symbol_id: SymbolId,
    pub side: Side,
    pub order_type: OrderType,
    pub qty: Qty,
    pub limit_price: Option<Price>,
    pub stop_price: Option<Price>,
    pub created_ts_micros: Timestamp,
}

pub(crate) fn exposure_quantities(state: &State, symbol_id: SymbolId) -> (i128, i128, usize) {
    let (mut long, mut short, mut accounts) = (0, 0, 0);
    for account_id in state.position_holders.get(&symbol_id).into_iter().flatten() {
        let netting = state
            .accounts
            .get(account_id)
            .and_then(|account| account.positions.get(&symbol_id));
        let hedging = state
            .hedge_by_account
            .get(account_id)
            .into_iter()
            .flatten()
            .filter_map(|id| state.hedge_tickets.get(id))
            .filter(|ticket| ticket.symbol_id == symbol_id)
            .map(|ticket| &ticket.position);
        let mut open = false;
        for position in netting.into_iter().chain(hedging) {
            let qty = i128::from(position.qty.minor());
            long += qty.max(0);
            short += (-qty).max(0);
            open |= qty != 0;
        }
        accounts += usize::from(open);
    }
    (long, short, accounts)
}

/// Derive the broker exposure matrix from live positions/tickets and quotes.
pub fn exposure_matrix(state: &State) -> Vec<SymbolExposure> {
    state
        .symbols
        .values()
        .map(|spec| {
            let symbol_id = spec.symbol_id;
            let (long, short, accounts) = exposure_quantities(state, symbol_id);
            let net_qty_minor =
                (long - short).clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
            let mut net_notional = crate::apply::zero_money();
            if let (Ok(zero_price), Some(quote)) = (
                Price::try_new(0, spec.price_scale),
                state.quotes.get(&symbol_id),
            ) {
                if let Ok(qty) = Qty::try_new(net_qty_minor, spec.qty_scale) {
                    if let Ok(notional) =
                        unrealized_pnl(zero_price, quote.bid, qty, spec.contract_size, MONEY_SCALE)
                    {
                        net_notional = notional;
                    }
                }
            }
            let pending_orders = state
                .orders
                .values()
                .filter(|order| order.symbol_id == symbol_id && order.state == OrderState::Pending)
                .count() as u32;
            let breaker_reason = state
                .trading_halted
                .as_ref()
                .map(|breaker| breaker.reason.clone())
                .or_else(|| {
                    state
                        .symbol_breakers
                        .get(&symbol_id)
                        .map(|breaker| breaker.reason.clone())
                });
            SymbolExposure {
                symbol_id,
                symbol: spec.symbol.clone(),
                net_qty_minor,
                long_qty_minor: long.min(i128::from(i64::MAX)) as i64,
                short_qty_minor: short.min(i128::from(i64::MAX)) as i64,
                net_notional,
                accounts_open: accounts as u32,
                pending_orders,
                breaker_active: breaker_reason.is_some(),
                breaker_reason,
            }
        })
        .collect()
}

/// Pending orders ranked deterministically by creation timestamp and order id.
pub fn dealer_queue(state: &State) -> Vec<DealerQueueItem> {
    let mut pending: Vec<_> = state
        .orders
        .values()
        .filter(|order| order.state == OrderState::Pending)
        .collect();
    pending.sort_by_key(|order| (order.created_ts_micros, order.id.get()));
    pending
        .into_iter()
        .enumerate()
        .map(|(index, order)| DealerQueueItem {
            rank: (index as u32).saturating_add(1),
            order_id: order.id,
            account_id: order.account_id,
            symbol_id: order.symbol_id,
            side: order.side,
            order_type: order.order_type,
            qty: order.qty,
            limit_price: order.limit_price,
            stop_price: order.stop_price,
            created_ts_micros: order.created_ts_micros,
        })
        .collect()
}
