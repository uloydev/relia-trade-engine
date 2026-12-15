//! Lightweight performance smoke: core market-order apply latency percentiles.

use std::error::Error;
use std::time::Instant;

use relia_core::{
    apply_command, Command, CommandEnvelope, OrderType, Side, State, COMMAND_VERSION,
};
use relia_node::seed::{demo_symbols, quote_bases, synthetic_quote};
use relia_types::{
    AccountId, GroupId, Money, Price, Qty, Seq, ShardId, SymbolId, TenantId, Timestamp,
};

fn percentile(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) as f64 * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn main() -> Result<(), Box<dyn Error>> {
    let shard = ShardId::new(0);
    let mut state = State::new(shard);
    for spec in demo_symbols() {
        if !state.add_symbol(spec) {
            return Err("duplicate symbol".into());
        }
    }
    let tenant = TenantId::new(1);
    let ts = 1_000_000_000u64;
    let mut seq = Seq::ZERO;
    let mut envelope = |payload: Command, key: &str, account: Option<AccountId>, at: u64| {
        seq = seq.next().unwrap_or(Seq::new(u64::MAX));
        CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: format!("perf-{}", seq.get()),
            idempotency_key: key.into(),
            tenant_id: tenant,
            shard_id: shard,
            account_id: account,
            issued_at_micros: at,
            payload,
        }
    };
    let open = envelope(
        Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(1),
        },
        "perf:open",
        None,
        ts,
    );
    let opened = apply_command(&mut state, &open, Timestamp::from_micros(ts), 1);
    let account = opened.response.account_id.ok_or("account open rejected")?;
    let deposit = envelope(
        Command::Deposit {
            amount: Money::parse("1000000.00", 2)?,
            currency: "USD".into(),
            reference: "perf".into(),
        },
        "perf:deposit",
        Some(account),
        ts,
    );
    apply_command(&mut state, &deposit, Timestamp::from_micros(ts), 1);

    let quote_base = quote_bases()
        .into_iter()
        .find(|b| b.symbol_id == SymbolId::new(1001))
        .ok_or("missing EURUSD")?;
    let (bid, ask, source_ts) = synthetic_quote(&quote_base, 1, ts);
    let quote = envelope(
        Command::RecordQuote {
            symbol_id: SymbolId::new(1001),
            bid,
            ask,
            quote_seq: 1,
            source_ts_micros: source_ts,
            accepted: true,
        },
        "",
        None,
        ts,
    );
    apply_command(&mut state, &quote, Timestamp::from_micros(ts), 1);

    let qty = Qty::parse("0.10", 2)?;
    let mut durations = Vec::with_capacity(1000);
    let mut at = ts;
    for index in 0..1000u64 {
        at += 1_000;
        let side = if index % 2 == 0 {
            Side::Sell
        } else {
            Side::Buy
        };
        let order = envelope(
            Command::PlaceOrder {
                client_order_id: format!("perf-{index}"),
                symbol_id: SymbolId::new(1001),
                side,
                order_type: OrderType::Market,
                qty,
                limit_price: None,
                stop_price: None,
                sl: None,
                tp: None,
            },
            &format!("perf:order:{index}"),
            Some(account),
            at,
        );
        let started = Instant::now();
        let outcome = apply_command(&mut state, &order, Timestamp::from_micros(at), 1);
        durations.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
        if let Some(code) = outcome.response.code {
            return Err(format!("order {index} rejected: {code}").into());
        }
    }
    let _ = Price::parse("1.0", 1);
    durations.sort_unstable();
    let p50 = percentile(&durations, 0.50);
    let p99 = percentile(&durations, 0.99);
    let p999 = percentile(&durations, 0.999);
    let max = durations.last().copied().unwrap_or(0);
    println!(
        "{{\"suite\":\"orders\",\"count\":1000,\"p50_us\":{p50},\"p99_us\":{p99},\"p999_us\":{p999},\"max_us\":{max}}}"
    );
    Ok(())
}
