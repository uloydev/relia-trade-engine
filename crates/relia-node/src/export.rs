//! Snapshot CDC for docs/22. Run on a blocking worker, never on the trade acknowledgement path.

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::ops::Bound::{Excluded, Unbounded};
use std::path::{Path, PathBuf};

use relia_core::{Account, LedgerAccount, LedgerTransaction, OrderState, OrderType, Side, State};
use relia_types::{AccountId, DealId, Seq, ShardId, Timestamp, TxnId};
use serde::{Deserialize, Serialize};

use crate::error::NodeError;

/// Cursor for one shard and one destination. Never reuse it with a fresh destination.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExportCheckpoint {
    shard_id: Option<ShardId>,
    pub last_seq: u64,
    last_deal_id: u64,
    ledger_txns: usize,
    ledger_postings: u64,
}

/// One atomic and replayable Postgres transaction, including the SQL-side watermark.
#[derive(Debug)]
pub struct SqlBatch {
    pub shard_id: ShardId,
    pub last_seq: u64,
    pub sql: String,
}

/// Return success only after durable commit or durable publication for delivery. A retry can
/// repeat a batch or overlap it when the source advanced after an ambiguous failure.
pub trait SqlSink {
    fn apply(&mut self, batch: &SqlBatch) -> Result<(), NodeError>;
}

/// Offline spool. Replay `.sql` files in sequence order per shard, stopping on the first error.
/// Local checkpoint means spooled, not applied in Postgres.
#[derive(Debug)]
pub struct FileSqlSink {
    dir: PathBuf,
    last_path: PathBuf,
}

impl FileSqlSink {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, NodeError> {
        let dir = dir.as_ref();
        ensure_dir(dir)?;
        Ok(Self {
            dir: dir.to_owned(),
            last_path: dir.to_owned(),
        })
    }

    /// Path of the last successfully published batch, or the spool directory before any batch.
    pub fn path(&self) -> &Path {
        &self.last_path
    }
}

impl SqlSink for FileSqlSink {
    fn apply(&mut self, batch: &SqlBatch) -> Result<(), NodeError> {
        let path = self.dir.join(format!(
            "{:010}-{:020}.sql",
            batch.shard_id.get(),
            batch.last_seq
        ));
        match fs::read(&path) {
            Ok(bytes) if bytes == batch.sql.as_bytes() => File::open(&self.dir)?.sync_all()?,
            Ok(_) => return Err(invalid("conflicting batch already exists in spool")),
            Err(err) if err.kind() == ErrorKind::NotFound => {
                durable_replace(&path, batch.sql.as_bytes())?;
            }
            Err(err) => return Err(err.into()),
        }
        self.last_path = path;
        Ok(())
    }
}

/// One writer per checkpoint directory. The input must be a committed immutable snapshot.
#[derive(Debug)]
pub struct ProjectionExporter {
    checkpoint_path: PathBuf,
    checkpoint: ExportCheckpoint,
}

impl ProjectionExporter {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, NodeError> {
        let dir = dir.as_ref();
        ensure_dir(dir)?;
        // The draft UUID-derived cursor skipped rows; it cannot safely seed this projection.
        let checkpoint_path = dir.join("export-v2.checkpoint");
        let checkpoint = match fs::read(&checkpoint_path) {
            Ok(bytes) => postcard::from_bytes(&bytes)
                .map_err(|err| invalid(format!("checkpoint decode: {err}")))?,
            Err(err) if err.kind() == ErrorKind::NotFound => ExportCheckpoint::default(),
            Err(err) => return Err(err.into()),
        };
        Ok(Self {
            checkpoint_path,
            checkpoint,
        })
    }

    pub fn checkpoint(&self) -> &ExportCheckpoint {
        &self.checkpoint
    }

    /// Deliver changes and persist the cursor only after sink success.
    pub fn export(&mut self, state: &State, sink: &mut dyn SqlSink) -> Result<usize, NodeError> {
        let prev = &self.checkpoint;
        let seq = state.last_seq.get();
        if prev.shard_id.is_some_and(|id| id != state.shard_id) {
            return Err(invalid("checkpoint belongs to another shard"));
        }
        if seq <= prev.last_seq {
            return Ok(0);
        }
        let (batch, next, count) = project(state, prev)?;
        let bytes = postcard::to_allocvec(&next)
            .map_err(|err| invalid(format!("checkpoint encode: {err}")))?;
        sink.apply(&batch)?;
        durable_replace(&self.checkpoint_path, &bytes)?;
        self.checkpoint = next;
        Ok(count)
    }

    pub fn lag(&self, state: &State) -> u64 {
        state
            .last_seq
            .get()
            .saturating_sub(self.checkpoint.last_seq)
    }
}

fn project(
    state: &State,
    prev: &ExportCheckpoint,
) -> Result<(SqlBatch, ExportCheckpoint, usize), NodeError> {
    let shard = state.shard_id.get();
    let seq = pg_bigint(state.last_seq.get())?;
    let from = prev.last_seq;
    let projection = format!("trading:{shard}");
    let mut sql = format!(
        "BEGIN;\nSET LOCAL search_path TO pg_catalog, public, pg_temp;\nSET LOCAL synchronous_commit TO on;\n\
         DO $relia_export$\nDECLARE applied bigint;\nBEGIN\n\
         INSERT INTO projection_state (projection, last_seq) VALUES ('{projection}', 0) ON CONFLICT DO NOTHING;\n\
         SELECT last_seq INTO STRICT applied FROM projection_state WHERE projection = '{projection}' FOR UPDATE;\n\
         IF applied >= {seq} THEN RETURN; END IF;\n\
         IF applied < {from} THEN RAISE EXCEPTION 'missing projection batch: expected at least %, got %', {from}, applied; END IF;\n"
    );
    let ledger = state
        .ledger
        .get(prev.ledger_txns..)
        .ok_or_else(|| invalid("committed ledger is shorter than the checkpoint"))?;
    let last_deal_id = state.deals.last_key_value().map_or(0, |(id, _)| id.get());
    if last_deal_id < prev.last_deal_id {
        return Err(invalid("committed deals are behind the checkpoint"));
    }
    let mut count = 0;
    let mut ledger_postings = prev.ledger_postings;
    let mut previous_ledger_seq = from;
    for txn in ledger {
        let identity = identity(state, account(state, txn.account_id)?)?;
        let ts = timestamp(txn.ts_micros);
        // UUIDv8 stores seq big-endian, with the top two bits used for its variant.
        let mut bytes = txn.txn_id.as_bytes();
        bytes[8] &= 0x3f;
        let engine_seq = u128::from_be_bytes(bytes) as u64;
        if engine_seq <= previous_ledger_seq
            || engine_seq > state.last_seq.get()
            || txn.txn_id != TxnId::from_shard_seq(state.shard_id, Seq::new(engine_seq))
        {
            return Err(invalid(
                "ledger transaction sequence does not match committed snapshot",
            ));
        }
        previous_ledger_seq = engine_seq;
        let txn_id = txn.txn_id;
        let entry_type = ledger_entry_type(txn);
        for (index, posting) in txn.postings.iter().enumerate() {
            let amount = posting.amount.minor();
            if amount == 0 {
                continue;
            }
            let credit = amount
                .min(0)
                .checked_neg()
                .ok_or_else(|| invalid("ledger credit out of BIGINT range"))?;
            ledger_postings = ledger_postings
                .checked_add(1)
                .ok_or_else(|| invalid("ledger posting cursor overflow"))?;
            let debit = amount.max(0);
            pg_bigint(ledger_postings)?;
            let ledger_account = ledger_account_text(posting.account);
            line(&mut sql, format_args!(
                "INSERT INTO ledger_entries (shard_id, ledger_id, txn_id, posting_index, tenant_id, account_id, entry_type, ledger_account, currency, debit_minor, credit_minor, idempotency_key, engine_seq, created_at) \
                 SELECT {shard}, {ledger_postings}, '{txn_id}', {index}, tenant_id, account_id, '{entry_type}', '{ledger_account}', currency, {debit}, {credit}, '{txn_id}:{index}', {engine_seq}, {ts} FROM {identity} \
                 ON CONFLICT (shard_id, ledger_id) DO NOTHING;"
            ));
            count += 1;
        }
    }

    for order in state.orders.values() {
        let identity = identity(state, account(state, order.account_id)?)?;
        let id = pg_bigint(order.id.get())?;
        let client_id = sql_text(&order.client_order_id);
        let symbol = order.symbol_id.get();
        let side = side_text(order.side);
        let kind = match order.order_type {
            OrderType::Market => "market",
            OrderType::Limit => "limit",
            OrderType::Stop => "stop",
            OrderType::StopLimit => "stop_limit",
        };
        let qty = order.qty.minor();
        let limit = nullable(order.limit_price.map(|price| price.minor()));
        let stop = nullable(order.stop_price.map(|price| price.minor()));
        let status = order_state_text(order.state);
        let filled_qty = order
            .deal_id
            .map(|id| {
                state
                    .deals
                    .get(&id)
                    .map(|deal| deal.qty.minor())
                    .ok_or_else(|| invalid("order references a missing deal"))
            })
            .transpose()?
            .unwrap_or(0);
        let fill = nullable(order.fill_price.map(|price| price.minor()));
        let reason = order
            .reject_code
            .map(|code| sql_text(&code.to_string()))
            .unwrap_or_else(|| "NULL".into());
        let created = timestamp(order.created_ts_micros);
        let updated = timestamp(order.updated_ts_micros.unwrap_or(order.created_ts_micros));
        line(&mut sql, format_args!(
            "INSERT INTO orders (shard_id, order_id, tenant_id, account_id, symbol_id, client_order_id, side, order_type, qty_minor, limit_price_minor, stop_price_minor, state, filled_qty_minor, avg_fill_price_minor, reject_reason, as_of_seq, created_at, updated_at) \
             SELECT {shard}, {id}, tenant_id, account_id, {symbol}, {client_id}, '{side}', '{kind}', {qty}, {limit}, {stop}, '{status}', {filled_qty}, {fill}, {reason}, {seq}, {created}, {updated} FROM {identity} \
             ON CONFLICT (shard_id, order_id) DO UPDATE SET qty_minor = EXCLUDED.qty_minor, limit_price_minor = EXCLUDED.limit_price_minor, stop_price_minor = EXCLUDED.stop_price_minor, \
             state = EXCLUDED.state, filled_qty_minor = EXCLUDED.filled_qty_minor, avg_fill_price_minor = EXCLUDED.avg_fill_price_minor, reject_reason = EXCLUDED.reject_reason, as_of_seq = EXCLUDED.as_of_seq, updated_at = EXCLUDED.updated_at;"
        ));
        count += 1;
    }

    for (_, deal) in state
        .deals
        .range((Excluded(DealId::new(prev.last_deal_id)), Unbounded))
    {
        let identity = identity(state, account(state, deal.account_id)?)?;
        let id = pg_bigint(deal.id.get())?;
        let order_id = nullable(deal.order_id.map(|id| pg_bigint(id.get())).transpose()?);
        let symbol = deal.symbol_id.get();
        let side = side_text(deal.side);
        let ts = timestamp(deal.ts_micros);
        line(&mut sql, format_args!(
            "INSERT INTO deals (shard_id, deal_id, order_id, tenant_id, account_id, symbol_id, side, qty_minor, price_minor, commission_minor, realized_pnl_minor, executed_at) \
             SELECT {shard}, {id}, {order_id}, tenant_id, account_id, {symbol}, '{side}', {}, {}, {}, {}, {ts} FROM {identity} \
             ON CONFLICT (shard_id, deal_id) DO NOTHING;",
            deal.qty.minor(), deal.price.minor(), deal.commission.minor(), deal.realized_pnl.minor()
        ));
        count += 1;
    }

    for account in state
        .accounts
        .values()
        .filter(|account| !account.positions.is_empty())
    {
        let identity = identity(state, account)?;
        for (symbol, pos) in &account.positions {
            if pos.qty.is_zero() {
                continue;
            }
            let qty = pos.qty.minor();
            let entry = pos.entry_price.minor();
            let pnl = pos.unrealized_pnl.minor();
            line(&mut sql, format_args!(
                "INSERT INTO positions (shard_id, tenant_id, account_id, symbol_id, qty_minor, entry_price_minor, unrealized_pnl_minor, as_of_seq) \
                 SELECT {shard}, tenant_id, account_id, {symbol}, {qty}, {entry}, {pnl}, {seq} FROM {identity} \
                 ON CONFLICT (shard_id, account_id, symbol_id) DO UPDATE SET qty_minor = EXCLUDED.qty_minor, entry_price_minor = EXCLUDED.entry_price_minor, unrealized_pnl_minor = EXCLUDED.unrealized_pnl_minor, as_of_seq = EXCLUDED.as_of_seq;"
            ));
            count += 1;
        }
    }
    line(&mut sql, format_args!(
        "DELETE FROM positions WHERE shard_id = {shard} AND as_of_seq < {seq};\n\
         UPDATE projection_state SET last_seq = {seq}, updated_at = statement_timestamp() WHERE projection = '{projection}';\n\
         END;\n$relia_export$;\nCOMMIT;"
    ));

    Ok((
        SqlBatch {
            shard_id: state.shard_id,
            last_seq: state.last_seq.get(),
            sql,
        },
        ExportCheckpoint {
            shard_id: Some(state.shard_id),
            last_seq: state.last_seq.get(),
            last_deal_id,
            ledger_txns: state.ledger.len(),
            ledger_postings,
        },
        count + 2,
    ))
}

fn invalid(message: impl Into<String>) -> NodeError {
    NodeError::Serialization(message.into())
}

fn ensure_dir(path: &Path) -> Result<(), NodeError> {
    if !path.is_dir() {
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            ensure_dir(parent)?;
        }
        fs::create_dir_all(path)?;
    }
    File::open(parent_dir(path))?.sync_all()?;
    Ok(())
}

fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn durable_replace(path: &Path, bytes: &[u8]) -> Result<(), NodeError> {
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(tmp, path)?;
    File::open(parent_dir(path))?.sync_all()?;
    Ok(())
}

fn account(state: &State, id: AccountId) -> Result<&Account, NodeError> {
    state
        .accounts
        .get(&id)
        .ok_or_else(|| invalid(format!("missing projection account {id}")))
}

fn identity(state: &State, account: &Account) -> Result<String, NodeError> {
    let currency = account.currency.to_ascii_uppercase();
    if currency.len() != 3 || !currency.bytes().all(|byte| byte.is_ascii_uppercase()) {
        return Err(invalid("account currency is not a three-letter code"));
    }
    Ok(format!(
        "projection_account({}, {}, {}, '{currency}')",
        state.shard_id.get(),
        pg_bigint(account.id.get())?,
        account.tenant_id.get(),
    ))
}

fn pg_bigint(value: u64) -> Result<i64, NodeError> {
    i64::try_from(value).map_err(|_| invalid("projection id or sequence out of BIGINT range"))
}

fn line(sql: &mut String, args: std::fmt::Arguments<'_>) {
    writeln!(sql, "{args}").expect("writing to String cannot fail");
}

fn sql_text(value: &str) -> String {
    // Hex keeps untrusted text outside both SQL quoting and the DO block's dollar delimiter.
    let mut hex = String::with_capacity(value.len() * 2);
    for byte in value.bytes() {
        write!(hex, "{byte:02x}").expect("writing to String cannot fail");
    }
    format!("convert_from(decode('{hex}', 'hex'), 'UTF8')")
}

fn nullable(value: Option<i64>) -> String {
    value.map_or_else(|| "NULL".into(), |value| value.to_string())
}

fn timestamp(ts: Timestamp) -> String {
    let seconds = ts.as_micros() / 1_000_000;
    let micros = ts.as_micros() % 1_000_000;
    format!("(TIMESTAMPTZ 'epoch' + INTERVAL '{seconds}.{micros:06} seconds')")
}

fn side_text(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

fn order_state_text(state: OrderState) -> &'static str {
    match state {
        OrderState::Accepted => "accepted",
        OrderState::Pending => "pending",
        OrderState::Active => "active",
        OrderState::PartiallyFilled => "partially_filled",
        OrderState::Filled => "filled",
        OrderState::Cancelled => "cancelled",
        OrderState::Expired => "expired",
        OrderState::Rejected => "rejected",
    }
}

fn ledger_entry_type(txn: &LedgerTransaction) -> &'static str {
    txn.postings
        .iter()
        .find_map(|posting| match posting.account {
            LedgerAccount::ClientCash | LedgerAccount::ClientCredit => None,
            LedgerAccount::External if posting.amount.is_positive() => Some("withdrawal"),
            LedgerAccount::External => Some("deposit"),
            account => Some(ledger_account_text(account)),
        })
        .unwrap_or("adjustment")
}

fn ledger_account_text(account: LedgerAccount) -> &'static str {
    match account {
        LedgerAccount::ClientCash => "client_cash",
        LedgerAccount::ClientCredit => "client_credit",
        LedgerAccount::PositionPnl => "realized_pnl",
        LedgerAccount::Commission => "commission",
        LedgerAccount::Swap => "swap",
        LedgerAccount::Adjustment => "adjustment",
        LedgerAccount::NbpWriteoff => "nbp_writeoff",
        LedgerAccount::IbRebate => "ib_rebate",
        LedgerAccount::External => "external",
    }
}
