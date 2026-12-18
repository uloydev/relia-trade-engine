use super::*;
use relia_core::{LedgerAccount, LedgerTransaction, PositionMode};
use relia_types::{Money, SymbolId};

pub const EUR: SymbolId = SymbolId::new(1001);
fn cents(v: Money) -> Result<i128> {
    require!(v.scale() == 2, "currency scale mismatch");
    Ok(i128::from(v.minor()))
}

fn even(n: i128, d: i128) -> i128 {
    // All ratios here are nonnegative; compare against d-r to avoid doubling the remainder.
    let (q, r) = (n / d, n % d);
    q + i128::from(r > d - r || (r == d - r && q % 2 == 1))
}
fn transaction(
    t: Option<&LedgerTransaction>,
    account: AccountId,
    other: LedgerAccount,
    amount: i128,
    ts: Option<u64>,
    ids: &mut BTreeSet<[u8; 16]>,
) -> Result<()> {
    let t = t.ok_or("missing expected ledger transaction")?;
    require!(
        t.account_id == account
            && ids.insert(t.txn_id.as_bytes())
            && ts.is_none_or(|ts| ts == t.ts_micros.as_micros()),
        "wrong ledger transaction account/timestamp or duplicate ID"
    );
    let [cash, contra] = t.postings.as_slice() else {
        return Err("expected exactly two postings per transaction".into());
    };
    require!(
        cash.account == LedgerAccount::ClientCash
            && contra.account == other
            && cents(cash.amount)? == amount
            && cents(contra.amount)? == -amount,
        "wrong double entry at {}",
        t.txn_id
    );
    Ok(())
}

pub fn verify(s: &State, aid: AccountId, funding: i64) -> Result<Value> {
    let a = s.accounts.get(&aid).ok_or("missing funded account")?;
    let spec = s.symbols.get(&EUR).ok_or("missing EURUSD spec")?;
    require!(
        s.accounts.len() == 1
            && a.id == aid
            && a.currency == "USD"
            && a.leverage == 100
            && spec.symbol == "EURUSD"
            && spec.symbol_id == EUR
            && (spec.price_scale, spec.qty_scale, spec.contract_size) == (5, 2, 100_000)
            && spec.profit_currency == "USD"
            && spec.margin_currency == "USD",
        "unsupported account or contract (requires demo USD, leverage 100, EURUSD 100k)"
    );
    require!(
        s.effective_position_mode(aid) == PositionMode::Netting
            && s.hedge_tickets.is_empty()
            && s.hedge_by_account.is_empty()
            && s.next_ticket_id == 1,
        "unexpected hedge tickets/mode/counter"
    );
    let (mut net, mut entry, mut balance) = (0_i128, 0_i128, i128::from(funding));
    let mut tx = s.ledger.iter();
    let mut ids = BTreeSet::new();
    transaction(
        tx.next(),
        aid,
        LedgerAccount::External,
        balance,
        None,
        &mut ids,
    )?;
    for (i, (key, d)) in s.deals.iter().enumerate() {
        require!(
            key.get() == i as u64 + 1
                && *key == d.id
                && d.symbol_id == EUR
                && d.account_id == aid
                && d.qty.scale() == 2
                && d.qty.minor() == 1
                && d.price.scale() == 5
                && d.price.minor() > 0
                && cents(d.commission)? == 0,
            "unsupported/malformed fresh deal {key}"
        );
        let px = i128::from(d.price.minor());
        let step = i128::from(d.side.sign());
        // price in 1e-5 USD, quantity in 0.01 lots, 100000 units/lot: one tick * one unit is one cent.
        let realized = if net != 0 && net.signum() != step {
            (px - entry) * net.signum()
        } else {
            0
        };
        require!(
            cents(d.realized_pnl)? == realized,
            "deal {key}: expected realized {realized} cents"
        );
        if realized != 0 {
            transaction(
                tx.next(),
                aid,
                LedgerAccount::PositionPnl,
                realized,
                Some(d.ts_micros.as_micros()),
                &mut ids,
            )?;
        }
        balance = balance.checked_add(realized).ok_or("balance overflow")?;
        if net == 0 {
            entry = px;
        } else if net.signum() == step {
            // Every term fits i128: <=200000 one-unit fills, i64 prices.
            entry = even(entry * net.abs() + px, net.abs() + 1);
        }
        net += step;
        if net == 0 {
            entry = 0;
        }
    }
    require!(tx.next().is_none(), "unexplained extra ledger transaction");
    require!(
        a.positions.len() == usize::from(net != 0),
        "net position count differs"
    );
    let (mark, floating, margin) = if net == 0 {
        (0, 0, 0)
    } else {
        let quote = s.quotes.get(&EUR).ok_or("missing valuation quote")?;
        let mark = if net > 0 { quote.bid } else { quote.ask };
        require!(mark.scale() == 5 && mark.minor() > 0, "invalid mark price");
        let mark = i128::from(mark.minor());
        let pnl = (mark - entry) * net;
        let margin = even(mark * net.abs(), i128::from(a.leverage));
        let p = a.positions.get(&EUR).ok_or("missing EURUSD position")?;
        require!(
            p.account_id == aid
                && p.symbol_id == EUR
                && p.qty.scale() == 2
                && i128::from(p.qty.minor()) == net
                && p.entry_price.scale() == 5
                && i128::from(p.entry_price.minor()) == entry
                && p.last_price.scale() == 5
                && i128::from(p.last_price.minor()) == mark
                && cents(p.unrealized_pnl)? == pnl
                && cents(p.required_margin)? == margin,
            "net quantity/entry/mark/PnL/margin mismatch"
        );
        (mark, pnl, margin)
    };
    let holders: Vec<_> = s
        .position_holders
        .iter()
        .flat_map(|(sid, aids)| aids.iter().map(move |a| (*sid, *a)))
        .collect();
    require!(
        holders == if net != 0 { vec![(EUR, aid)] } else { vec![] },
        "position holder index mismatch"
    );
    let equity = balance + floating;
    let free = equity - margin;
    let level = if margin == 0 {
        None
    } else {
        Some(equity * 10000 / margin)
    };
    require!((cents(a.balance)?,cents(a.credit)?,cents(a.floating_pnl)?,cents(a.used_margin)?,cents(a.equity)?,cents(a.free_margin)?,a.margin_level_bps.map(i128::from))==(balance,0,floating,margin,equity,free,level),"funded account cash/valuation mismatch: expected balance={balance} equity={equity} used_margin={margin} cents");
    Ok(
        json!({"account":aid.get(),"money_scale":2,"initial_funding_minor":funding,"balance_minor":balance.to_string(),"floating_pnl_minor":floating.to_string(),"equity_minor":equity.to_string(),"used_margin_minor":margin.to_string(),"free_margin_minor":free.to_string(),"position_qty_minor":net.to_string(),"position_qty_scale":2,"entry_price_minor":(net!=0).then(||entry.to_string()),"mark_price_minor":(net!=0).then(||mark.to_string()),"price_scale":5,"positions":a.positions.len(),"tickets":s.hedge_tickets.len(),"ledger_transactions":ids.len()}),
    )
}
