use std::collections::BTreeMap;

use relia_core::{
    AccountStatus, Command, Deal, LedgerAccount, LedgerTransaction, Order, OrderState, OrderType,
    PositionMode, Side, State, TimeInForce,
};
use relia_types::{AccountId, Money, Price, Qty, SymbolId};

use super::Step;

const EURUSD: SymbolId = SymbolId::new(1001);
const BID: i64 = 108_421;
const ASK: i64 = 108_433;
const LIMIT: i64 = 108_409;
const SL: i64 = 108_395;
const TP: i64 = 108_445;

fn price(ticks: i64) -> Price {
    Price::try_new(ticks, 5).unwrap()
}

fn qty(lots: i64) -> Qty {
    Qty::try_new(lots * 100, 2).unwrap()
}

fn usd(cents: i64) -> Money {
    Money::try_new(cents, 2).unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Case {
    RestingLimit,
    FullTp,
    FullSl,
    PartialClose,
    MarginCall,
    AverageDown,
}

impl Case {
    pub(super) const ALL: [Self; 6] = [
        Self::RestingLimit,
        Self::FullTp,
        Self::FullSl,
        Self::PartialClose,
        Self::MarginCall,
        Self::AverageDown,
    ];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::RestingLimit => "resting_limit_fill",
            Self::FullTp => "full_tp",
            Self::FullSl => "full_sl",
            Self::PartialClose => "partial_close",
            Self::MarginCall => "margin_call",
            Self::AverageDown => "average_down",
        }
    }

    pub(super) fn funding(self) -> Money {
        usd(if self == Self::MarginCall {
            110_000
        } else {
            1_000_000
        })
    }

    pub(super) const fn leverage(self) -> u32 {
        100
    }

    fn protected(self) -> bool {
        matches!(self, Self::FullTp | Self::FullSl | Self::PartialClose)
    }

    pub(super) fn steps(
        self,
        account: AccountId,
        cycle: usize,
        seq: &mut u64,
        ts: u64,
    ) -> Vec<Step> {
        let entry = |lots, second| Step {
            cmd: Command::PlaceOrderV2 {
                client_order_id: format!("bench-{account}-{cycle}-{}", if second { 2 } else { 1 }),
                symbol_id: EURUSD,
                side: Side::Buy,
                order_type: if self == Self::RestingLimit {
                    OrderType::Limit
                } else {
                    OrderType::Market
                },
                qty: qty(lots),
                limit_price: (self == Self::RestingLimit).then(|| price(LIMIT)),
                stop_price: None,
                sl: self.protected().then(|| price(SL)),
                tp: self.protected().then(|| price(TP)),
                time_in_force: TimeInForce::Gtc,
                expires_at_micros: None,
            },
            outcome: second,
        };
        let mut quote = |offset, outcome| {
            *seq = seq.checked_add(1).unwrap();
            Step {
                cmd: Command::RecordQuote {
                    symbol_id: EURUSD,
                    bid: price(BID + offset),
                    ask: price(ASK + offset),
                    quote_seq: *seq,
                    source_ts_micros: ts,
                    accepted: true,
                },
                outcome,
            }
        };
        let close = |lots: Option<i64>| Step {
            cmd: Command::ClosePosition {
                symbol_id: EURUSD,
                qty: lots.map(qty),
            },
            outcome: lots.is_some(),
        };
        match self {
            Self::RestingLimit => vec![
                entry(1, false),
                quote(-30, true),
                quote(0, false),
                close(None),
            ],
            Self::FullTp => vec![entry(1, false), quote(30, true), quote(0, false)],
            Self::FullSl => vec![entry(1, false), quote(-30, true), quote(0, false)],
            Self::PartialClose => vec![
                entry(3, false),
                quote(18, false),
                close(Some(1)),
                quote(0, false),
                close(None),
            ],
            Self::MarginCall => vec![
                entry(1, false),
                quote(-30, true),
                close(None),
                quote(0, false),
            ],
            Self::AverageDown => vec![
                entry(1, false),
                quote(-30, false),
                entry(2, true),
                quote(0, false),
                close(None),
            ],
        }
    }

    // In deal-ID order: index into this account's orders, signed whole lots, fill ticks, realized cents.
    fn fills(self) -> &'static [(usize, i64, i64, i64)] {
        match self {
            Self::RestingLimit => &[(0, 1, 108_403, 0), (1, -1, 108_421, 1800)],
            Self::FullTp => &[(0, 1, 108_433, 0), (2, -1, 108_451, 1800)],
            Self::FullSl => &[(0, 1, 108_433, 0), (1, -1, 108_391, -4200)],
            Self::PartialClose => &[
                (0, 3, 108_433, 0),
                (3, -1, 108_439, 600),
                (4, -2, 108_421, -2400),
            ],
            Self::MarginCall => &[(0, 1, 108_433, 0), (1, -1, 108_391, -4200)],
            Self::AverageDown => &[
                (0, 1, 108_433, 0),
                (1, 2, 108_403, 0),
                (2, -3, 108_421, 2400),
            ],
        }
    }

    /// Called after each committed command only in the single-account correctness fixture.
    pub(super) fn verify_step(self, state: &State, account: AccountId, step: usize) {
        // Expected deal count, bid, remaining lots, VWAP. A zero VWAP means no position exists.
        let (fills, bid, lots, vwap) = match (self, step) {
            (Self::RestingLimit, 0) => (0, BID, 0, 0),
            (Self::RestingLimit, 1) => (1, 108_391, 1, 108_403),
            (Self::RestingLimit, 2) => (1, BID, 1, 108_403),
            (Self::FullTp | Self::FullSl | Self::MarginCall | Self::AverageDown, 0) => {
                (1, BID, 1, 108_433)
            }
            (Self::FullTp, 1) => (2, 108_451, 0, 0),
            (Self::FullSl, 1) | (Self::MarginCall, 2) => (2, 108_391, 0, 0),
            (Self::MarginCall | Self::AverageDown, 1) => (1, 108_391, 1, 108_433),
            (Self::PartialClose, 0) => (1, BID, 3, 108_433),
            (Self::PartialClose, 1) => (1, 108_439, 3, 108_433),
            (Self::PartialClose, 2) => (2, 108_439, 2, 108_433),
            (Self::PartialClose, 3) => (2, BID, 2, 108_433),
            (Self::AverageDown, 2) => (2, 108_391, 3, 108_413),
            (Self::AverageDown, 3) => (2, BID, 3, 108_413),
            (Self::RestingLimit | Self::MarginCall, 3)
            | (Self::FullTp | Self::FullSl, 2)
            | (Self::PartialClose | Self::AverageDown, 4) => (self.fills().len(), BID, 0, 0),
            _ => panic!("unexpected {self:?} step {step}"),
        };
        self.verify_accounts(state, &[account], fills, bid, lots, vwap);
    }

    pub(super) fn verify_final(self, state: &State, accounts: &[AccountId]) {
        self.verify_accounts(state, accounts, self.fills().len(), BID, 0, 0);
        assert!(state
            .position_holders
            .get(&EURUSD)
            .is_none_or(|holders| holders.is_empty()));
        assert!(state
            .pending_by_symbol
            .get(&EURUSD)
            .is_none_or(|orders| orders.is_empty()));
    }

    /// Scan each table once; retain per-account slices in execution order (order/deal IDs increase).
    fn verify_accounts(
        self,
        state: &State,
        accounts: &[AccountId],
        n_fills: usize,
        bid: i64,
        lots: i64,
        vwap: i64,
    ) {
        #[derive(Default)]
        struct Rows<'a> {
            orders: Vec<&'a Order>,
            deals: Vec<&'a Deal>,
            ledger: Vec<&'a LedgerTransaction>,
        }
        assert!(!accounts.is_empty());
        let quote = &state.quotes[&EURUSD];
        assert_eq!((quote.bid, quote.ask), (price(bid), price(bid + 12)));
        let market = &state.market_states[&EURUSD];
        assert!(!market.quarantined && market.held_quote.is_none());
        assert_eq!(market.rejected_ticks, 0);
        let mut rows: BTreeMap<_, Rows<'_>> =
            accounts.iter().map(|&id| (id, Rows::default())).collect();
        assert_eq!(rows.len(), accounts.len(), "cycle reused account");
        for o in state.orders.values() {
            if let Some(r) = rows.get_mut(&o.account_id) {
                r.orders.push(o);
            }
        }
        for d in state.deals.values() {
            if let Some(r) = rows.get_mut(&d.account_id) {
                r.deals.push(d);
            }
        }
        for tx in &state.ledger {
            if let Some(r) = rows.get_mut(&tx.account_id) {
                r.ledger.push(tx);
            }
        }

        let fills = &self.fills()[..n_fills];
        let n_orders = match self {
            Self::FullTp | Self::FullSl => 3,
            Self::PartialClose => n_fills + 2,
            _ => n_fills.max(1),
        };
        let pnl_postings: Vec<i64> = fills
            .iter()
            .map(|fill| fill.3)
            .filter(|&v| v != 0)
            .collect();
        let funding = self.funding().minor();
        let cash = funding + pnl_postings.iter().sum::<i64>();
        // One tick on one 100,000 EUR lot = $1. At 100:1 one lot's mark in ticks = margin in cents.
        let floating = (bid - vwap) * lots * 100;
        let used = bid * lots;
        let equity = cash + floating;
        for (id, r) in rows {
            let a = &state.accounts[&id];
            assert_eq!(a.currency, "USD");
            assert_eq!(a.leverage, 100);
            assert_eq!(state.effective_position_mode(id), PositionMode::Netting);
            let called = self == Self::MarginCall && (n_fills == 2 || bid != BID);
            assert_eq!(
                a.status,
                if called {
                    AccountStatus::MarginCall
                } else {
                    AccountStatus::Active
                }
            );
            assert_eq!(
                (a.balance, a.credit, a.floating_pnl),
                (usd(cash), usd(0), usd(floating)),
                "account {id}"
            );
            assert_eq!(
                (a.used_margin, a.equity, a.free_margin),
                (usd(used), usd(equity), usd(equity - used))
            );
            assert_eq!(
                a.margin_level_bps,
                (used != 0).then(|| equity * 10_000 / used)
            );
            assert_eq!(a.positions.len(), usize::from(lots != 0));
            assert_eq!(
                state
                    .position_holders
                    .get(&EURUSD)
                    .is_some_and(|ids| ids.contains(&id)),
                lots != 0
            );
            if lots != 0 {
                let p = &a.positions[&EURUSD];
                assert_eq!((p.account_id, p.symbol_id, p.qty), (id, EURUSD, qty(lots)));
                assert_eq!((p.entry_price, p.last_price), (price(vwap), price(bid)));
                assert_eq!(
                    (p.unrealized_pnl, p.required_margin),
                    (usd(floating), usd(used))
                );
            }

            assert_eq!(r.orders.len(), n_orders, "orders on {id}");
            assert_eq!(r.deals.len(), n_fills, "deals on {id}");
            let entry = r.orders[0];
            assert_eq!(
                entry.order_type,
                if self == Self::RestingLimit {
                    OrderType::Limit
                } else {
                    OrderType::Market
                }
            );
            assert_eq!(
                entry.limit_price,
                (self == Self::RestingLimit).then(|| price(LIMIT))
            );
            assert_eq!(
                (entry.sl, entry.tp),
                (
                    self.protected().then(|| price(SL)),
                    self.protected().then(|| price(TP))
                )
            );
            if n_fills == 0 {
                assert_eq!(
                    (entry.state, entry.deal_id, entry.fill_price),
                    (OrderState::Pending, None, None)
                );
                assert_eq!((entry.side, entry.qty), (Side::Buy, qty(1)));
            }
            for (i, order) in r.orders.iter().enumerate() {
                assert_eq!(order.symbol_id, EURUSD);
                assert_eq!(order.reject_code, None);
                let is_child = self.protected() && (1..=2).contains(&i);
                assert_eq!(order.parent_order_id, is_child.then_some(entry.id));
                let indexed = state
                    .pending_by_symbol
                    .get(&EURUSD)
                    .is_some_and(|ids| ids.contains(&order.id));
                assert_eq!(
                    indexed,
                    matches!(order.state, OrderState::Pending | OrderState::Active)
                );
                if !is_child {
                    if i > 0 {
                        assert_eq!(order.order_type, OrderType::Market);
                    }
                    continue;
                }
                let stop = i == 1;
                assert_eq!(
                    order.order_type,
                    if stop {
                        OrderType::Stop
                    } else {
                        OrderType::Limit
                    }
                );
                assert_eq!(order.stop_price, stop.then(|| price(SL)));
                assert_eq!(order.limit_price, (!stop).then(|| price(TP)));
                let child_lots = if self == Self::PartialClose {
                    if n_fills == 1 {
                        3
                    } else {
                        2
                    }
                } else {
                    1
                };
                assert_eq!((order.side, order.qty), (Side::Sell, qty(child_lots)));
                let filled = fills.iter().any(|f| f.0 == i);
                let expected = if filled {
                    OrderState::Filled
                } else if lots == 0 {
                    OrderState::Cancelled
                } else {
                    OrderState::Active
                };
                assert_eq!(order.state, expected);
                if !filled {
                    assert_eq!((order.deal_id, order.fill_price), (None, None));
                }
            }
            for (d, &(order_index, signed, ticks, pnl)) in r.deals.iter().zip(fills) {
                let o = r.orders[order_index];
                let side = if signed > 0 { Side::Buy } else { Side::Sell };
                assert_eq!(
                    (o.state, o.side, o.qty),
                    (OrderState::Filled, side, qty(signed.abs()))
                );
                assert_eq!((o.deal_id, o.fill_price), (Some(d.id), Some(price(ticks))));
                assert_eq!((d.order_id, d.symbol_id), (Some(o.id), EURUSD));
                assert_eq!(
                    (d.side, d.qty, d.price),
                    (side, qty(signed.abs()), price(ticks))
                );
                assert_eq!((d.realized_pnl, d.commission), (usd(pnl), usd(0)));
                let slipped = self == Self::FullSl && order_index == 1;
                assert_eq!(
                    (d.requested_price, d.slippage),
                    (slipped.then(|| price(SL)), slipped.then(|| price(4)))
                );
            }
            assert_eq!(r.ledger.len(), 1 + pnl_postings.len(), "ledger on {id}");
            for (tx, (counter, amount)) in r.ledger.iter().zip(
                std::iter::once((LedgerAccount::External, funding)).chain(
                    pnl_postings
                        .iter()
                        .map(|&pnl| (LedgerAccount::PositionPnl, pnl)),
                ),
            ) {
                assert_eq!(tx.postings.len(), 2);
                for (account, cents) in [(LedgerAccount::ClientCash, amount), (counter, -amount)] {
                    assert!(
                        tx.postings
                            .iter()
                            .any(|p| p.account == account && p.amount == usd(cents)),
                        "ledger mismatch on {id}: {tx:?}"
                    );
                }
            }
        }
    }
}
