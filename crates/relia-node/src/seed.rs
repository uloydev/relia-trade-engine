//! Demo seed file and seeded symbol specifications.

use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use relia_core::{
    AssetClass, ExecutionProfile, PriceRounding, Side, SpikeFilterConfig, SymbolSpec,
    TradingCalendar,
};
use relia_types::{Money, Price, Qty, ShardId, SymbolId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::NodeError;

/// Local demo credentials loaded from a runtime seed file, never committed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DemoSeed {
    pub email: String,
    pub password: String,
    pub tenant_id: u32,
}

/// Load the seed file or create a local one with a generated password.
pub fn load_or_create_seed(
    path: &Path,
    password_override: Option<&str>,
) -> Result<DemoSeed, NodeError> {
    if let Ok(bytes) = fs::read(path) {
        let mut seed: DemoSeed = serde_json::from_slice(&bytes)
            .map_err(|e| NodeError::Seed(format!("seed file decode: {e}")))?;
        if let Some(password) = password_override {
            if !password.is_empty() && seed.password != password {
                seed.password = password.to_string();
                write_seed(path, &seed)?;
            }
        }
        return Ok(seed);
    }
    let email = std::env::var("RELIA_DEMO_EMAIL")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "trader@relia.local".into());
    let password = match password_override {
        Some(value) if !value.is_empty() => value.to_string(),
        _ => generated_password(path),
    };
    let seed = DemoSeed {
        email,
        password,
        tenant_id: 1,
    };
    write_seed(path, &seed)?;
    Ok(seed)
}

fn generated_password(path: &Path) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut hasher = Sha256::new();
    hasher.update(nanos.to_le_bytes());
    hasher.update(std::process::id().to_le_bytes());
    hasher.update(path.as_os_str().to_string_lossy().as_bytes());
    let digest = hasher.finalize();
    hex_string(&digest[..10])
}

fn write_seed(path: &Path, seed: &DemoSeed) -> Result<(), NodeError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let bytes = serde_json::to_vec_pretty(seed)
        .map_err(|e| NodeError::Seed(format!("seed encode: {e}")))?;
    fs::write(path, bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

pub fn hex_string(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Six seeded demo symbols from `docs/30` section 7.
pub fn demo_symbols() -> Vec<SymbolSpec> {
    vec![
        spec(
            1001, "EURUSD", "EUR/USD", 5, "0.00001", 2, "0.01", "100.00", "0.01", 100_000,
        ),
        spec(
            1002, "GBPUSD", "GBP/USD", 5, "0.00001", 2, "0.01", "100.00", "0.01", 100_000,
        ),
        spec(
            1003, "USDJPY", "USD/JPY", 3, "0.001", 2, "0.01", "100.00", "0.01", 100_000,
        ),
        spec(
            1004, "XAUUSD", "Gold", 2, "0.01", 2, "0.01", "100.00", "0.01", 100,
        ),
        spec(
            1005, "US500", "US 500", 2, "0.01", 2, "0.01", "1000.00", "0.01", 1,
        ),
        spec(
            1006, "BTCUSD", "Bitcoin", 2, "0.01", 4, "0.0100", "100.0000", "0.0100", 1,
        ),
    ]
}

#[allow(clippy::too_many_arguments)]
fn spec(
    id: u32,
    symbol: &str,
    display_name: &str,
    price_scale: u8,
    tick: &str,
    qty_scale: u8,
    min_qty: &str,
    max_qty: &str,
    step: &str,
    contract_size: i64,
) -> SymbolSpec {
    let asset_class = match id {
        1004 => AssetClass::Commodity,
        1005 => AssetClass::Index,
        1006 => AssetClass::Crypto,
        _ => AssetClass::Fx,
    };
    SymbolSpec {
        symbol_id: SymbolId::new(id),
        symbol: symbol.into(),
        display_name: display_name.into(),
        price_scale,
        tick_size: Price::parse(tick, price_scale).unwrap_or_else(|_| {
            Price::try_new(1, price_scale)
                .unwrap_or_else(|_| Price::try_new(0, 0).unwrap_or_else(|_| unreachable!()))
        }),
        qty_scale,
        min_qty: Qty::parse(min_qty, qty_scale).unwrap_or_else(|_| {
            Qty::try_new(1, qty_scale)
                .unwrap_or_else(|_| Qty::try_new(0, 0).unwrap_or_else(|_| unreachable!()))
        }),
        max_qty: Qty::parse(max_qty, qty_scale).unwrap_or_else(|_| {
            Qty::try_new(1, qty_scale)
                .unwrap_or_else(|_| Qty::try_new(0, 0).unwrap_or_else(|_| unreachable!()))
        }),
        qty_step: Qty::parse(step, qty_scale).unwrap_or_else(|_| {
            Qty::try_new(1, qty_scale)
                .unwrap_or_else(|_| Qty::try_new(0, 0).unwrap_or_else(|_| unreachable!()))
        }),
        contract_size,
        profit_currency: "USD".into(),
        margin_currency: "USD".into(),
        calendar: TradingCalendar::daily_utc_247(),
        frozen: false,
        stops_level_ticks: 0,
        freeze_level_ticks: 0,
        asset_class,
        spread_markup_bps: 0,
        price_rounding: PriceRounding::HalfEven,
        execution_profile: ExecutionProfile::Market,
        spike_filter: SpikeFilterConfig::standard(),
        version: 1,
    }
}

/// Seed quote baseline per symbol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuoteBase {
    pub symbol_id: SymbolId,
    pub base_bid: Price,
    pub base_ask: Price,
    pub tick: Price,
    pub seed: i64,
}

/// Deterministic demo quote baselines matching the design seed.
pub fn quote_bases() -> Vec<QuoteBase> {
    vec![
        quote_base(1001, 1001, "1.08421", "1.08433", "0.00001", 3),
        quote_base(1002, 1002, "1.27104", "1.27116", "0.00001", 7),
        quote_base(1003, 1003, "149.512", "149.524", "0.001", 11),
        quote_base(1004, 1004, "2350.20", "2350.50", "0.01", 13),
        quote_base(1005, 1005, "5412.25", "5412.50", "0.01", 17),
        quote_base(1006, 1006, "67250.00", "67255.00", "0.01", 19),
    ]
}

fn quote_base(
    symbol_id: u32,
    _raw_id: u32,
    bid: &str,
    ask: &str,
    tick: &str,
    seed: i64,
) -> QuoteBase {
    let id = SymbolId::new(symbol_id);
    let scale = match symbol_id {
        1001 | 1002 => 5,
        1003 => 3,
        _ => 2,
    };
    QuoteBase {
        symbol_id: id,
        base_bid: Price::parse(bid, scale)
            .unwrap_or_else(|_| Price::try_new(1, scale).unwrap_or_else(|_| unreachable!())),
        base_ask: Price::parse(ask, scale)
            .unwrap_or_else(|_| Price::try_new(2, scale).unwrap_or_else(|_| unreachable!())),
        tick: Price::parse(tick, scale)
            .unwrap_or_else(|_| Price::try_new(1, scale).unwrap_or_else(|_| unreachable!())),
        seed,
    }
}

/// Fixed synthetic quote generation: deterministic integer triangle wave.
pub fn synthetic_quote(base: &QuoteBase, quote_seq: u64, ts_micros: u64) -> (Price, Price, u64) {
    let scale = base.base_bid.scale();
    if quote_seq <= 1 {
        return (base.base_bid, base.base_ask, ts_micros);
    }
    let phase = ((quote_seq as i64).wrapping_mul(7).wrapping_add(base.seed)) % 41;
    let offset_ticks = phase - 20;
    let delta = offset_ticks.saturating_mul(base.tick.minor());
    let bid_minor = base.base_bid.minor().saturating_add(delta);
    let bid_minor = if bid_minor <= 0 {
        base.base_bid.minor()
    } else {
        bid_minor
    };
    let spread = base
        .base_ask
        .minor()
        .saturating_sub(base.base_bid.minor())
        .max(base.tick.minor());
    let bid = Price::try_new(bid_minor, scale).unwrap_or_else(|_| {
        Price::try_new(base.base_bid.minor(), scale).unwrap_or_else(|_| unreachable!())
    });
    let ask = Price::try_new(bid_minor.saturating_add(spread), scale).unwrap_or_else(|_| {
        Price::try_new(base.base_ask.minor(), scale).unwrap_or_else(|_| unreachable!())
    });
    (bid, ask, ts_micros)
}

/// Human-readable success copy mirroring design/copy.md.
pub fn order_filled_message(side: Side, qty: &Qty, symbol: &str, price: &Price) -> String {
    let verb = match side {
        Side::Buy => "Bought",
        Side::Sell => "Sold",
    };
    format!("{verb} {qty} {symbol} at {price}.")
}

/// Demo deposit amount.
pub fn demo_initial_deposit() -> Money {
    Money::parse("100000.00", 2)
        .unwrap_or_else(|_| Money::try_new(10_000_000, 2).unwrap_or_else(|_| unreachable!()))
}

/// Demo shard id.
pub fn demo_shard() -> ShardId {
    ShardId::new(0)
}
