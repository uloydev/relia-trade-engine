use std::path::{Path, PathBuf};
use std::process::{Command as Process, Output};

use relia_core::{
    apply_command, Command, CommandEnvelope, OrderType, Side, State, TimeInForce, COMMAND_VERSION,
};
use relia_node::error::NodeError;
use relia_node::export::{FileSqlSink, ProjectionExporter, SqlBatch, SqlSink};
use relia_node::seed::demo_symbols;
use relia_types::{
    AccountId, GroupId, Money, Price, Qty, Seq, ShardId, SymbolId, TenantId, Timestamp,
};

fn command(state: &mut State, tenant: u32, account_id: Option<u64>, id: &str, payload: Command) {
    let ts = Timestamp::from_micros(1_735_000_000_000_001 + state.last_seq.get());
    let result = apply_command(
        state,
        &CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: id.into(),
            idempotency_key: id.into(),
            tenant_id: TenantId::new(tenant),
            shard_id: ShardId::new(3),
            account_id: account_id.map(AccountId::new),
            issued_at_micros: ts.as_micros(),
            payload,
        },
        ts,
        1,
    );
    assert!(result.response.code.is_none(), "{:?}", result.response);
}

fn deposit(state: &mut State, tenant: u32, account: u64, id: &str, currency: &str, amount: i64) {
    command(
        state,
        tenant,
        Some(account),
        id,
        Command::Deposit {
            amount: Money::try_new(amount, 2).unwrap(),
            currency: currency.into(),
            reference: id.into(),
        },
    );
}

fn accounts() -> State {
    let mut state = State::new(ShardId::new(3));
    for (tenant, currency, id) in [(4, "USD", "open-usd"), (5, "EUR", "open-eur")] {
        command(
            &mut state,
            tenant,
            None,
            id,
            Command::OpenAccount {
                currency: currency.into(),
                group_id: GroupId::new(1),
                leverage: 100,
            },
        );
    }
    state
}

#[test]
fn ledger_cursor_survives_uuid_byte_rollover_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = accounts();
    let cursor = dir.path().join("cursor");
    let mut sink = FileSqlSink::open(dir.path().join("spool")).unwrap();
    state.last_seq = Seq::new(254);
    deposit(&mut state, 4, 1, "deposit-usd", "USD", 123);
    ProjectionExporter::open(&cursor)
        .unwrap()
        .export(&state, &mut sink)
        .unwrap();
    let first = std::fs::read_to_string(sink.path()).unwrap();
    assert_eq!(first.matches("INSERT INTO ledger_entries").count(), 2);

    deposit(&mut state, 5, 2, "deposit-eur", "EUR", 456);
    let mut exporter = ProjectionExporter::open(&cursor).unwrap();
    exporter.export(&state, &mut sink).unwrap();
    let second = std::fs::read_to_string(sink.path()).unwrap();
    assert_eq!(second.matches("INSERT INTO ledger_entries").count(), 2);
    assert!(second.contains("'EUR'"));
    assert!(second.contains("456"));
    assert_eq!(exporter.checkpoint().last_seq, 256);
    assert_eq!(exporter.export(&state, &mut sink).unwrap(), 0);
}

struct AmbiguousFailure(FileSqlSink);

impl SqlSink for AmbiguousFailure {
    fn apply(&mut self, batch: &SqlBatch) -> Result<(), NodeError> {
        self.0.apply(batch)?;
        Err(std::io::Error::other("lost sink acknowledgement").into())
    }
}

#[test]
fn retries_durable_batch_when_sink_ack_or_checkpoint_is_lost() {
    let dir = tempfile::tempdir().unwrap();
    let cursor = dir.path().join("cursor");
    let spool = dir.path().join("spool");
    let mut state = accounts();
    deposit(&mut state, 4, 1, "deposit", "USD", 123);
    let mut exporter = ProjectionExporter::open(&cursor).unwrap();
    let mut ambiguous = AmbiguousFailure(FileSqlSink::open(&spool).unwrap());
    assert!(exporter.export(&state, &mut ambiguous).is_err());
    assert_eq!(exporter.checkpoint().last_seq, 0);
    assert_eq!(
        ProjectionExporter::open(&cursor)
            .unwrap()
            .checkpoint()
            .last_seq,
        0
    );
    let path = ambiguous.0.path().to_owned();
    let published = std::fs::read(&path).unwrap();

    let mut sink = FileSqlSink::open(&spool).unwrap();
    let blocked_tmp = cursor.join("export-v2.tmp");
    std::fs::create_dir(&blocked_tmp).unwrap();
    assert!(exporter.export(&state, &mut sink).is_err());
    assert_eq!(exporter.checkpoint().last_seq, 0);
    std::fs::remove_dir(&blocked_tmp).unwrap();

    let mut exporter = ProjectionExporter::open(&cursor).unwrap();
    assert!(exporter.export(&state, &mut sink).unwrap() > 0);
    assert_eq!(exporter.lag(&state), 0);
    assert_eq!(sink.path(), path);
    assert_eq!(std::fs::read(path).unwrap(), published);
    assert_eq!(std::fs::read_dir(spool).unwrap().count(), 1);
    assert_eq!(exporter.export(&accounts(), &mut sink).unwrap(), 0);
}

const INITIAL_IDENTITIES: &str = "
INSERT INTO tenants (id, engine_tenant_id, code, name) VALUES
 ('40000000-0000-0000-0000-000000000004', 4, 'usd', 'USD tenant'),
 ('50000000-0000-0000-0000-000000000005', 5, 'eur', 'EUR tenant');
INSERT INTO client_groups (id, tenant_id, name, leverage) VALUES
 ('40000000-0000-0000-0000-000000000014', '40000000-0000-0000-0000-000000000004', 'Demo', 100),
 ('50000000-0000-0000-0000-000000000015', '50000000-0000-0000-0000-000000000005', 'Demo', 100);
INSERT INTO accounts (id, tenant_id, group_id, currency, leverage) VALUES
 ('40000000-0000-0000-0000-000000000024', '40000000-0000-0000-0000-000000000004', '40000000-0000-0000-0000-000000000014', 'USD', 100),
 ('50000000-0000-0000-0000-000000000025', '50000000-0000-0000-0000-000000000005', '50000000-0000-0000-0000-000000000015', 'EUR', 100);
";

const TRADING_SNAPSHOT: &str = "SELECT jsonb_build_array(
    (SELECT jsonb_agg(to_jsonb(o) ORDER BY order_id) FROM orders o),
    (SELECT jsonb_agg(to_jsonb(d) ORDER BY deal_id) FROM deals d),
    (SELECT jsonb_agg(to_jsonb(p) ORDER BY account_id, symbol_id) FROM positions p),
    (SELECT jsonb_agg(to_jsonb(l) ORDER BY ledger_id) FROM ledger_entries l),
    (SELECT last_seq FROM projection_state WHERE projection = 'trading:3'))";

#[test]
#[ignore = "requires local PostgreSQL binaries; starts a private socket-only server and temporary database"]
fn postgres_replay_matches_rebuild_and_rolls_back_bad_batches() {
    let sandbox = tempfile::tempdir().unwrap();
    let pg = Postgres::start(sandbox.path());
    for db in ["incremental", "rebuilt"] {
        pg.exec("postgres", &format!("CREATE DATABASE {db}"));
        pg.file(
            db,
            Path::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../migrations/0001_trading_projection.sql"
            )),
        );
        pg.exec(db, INITIAL_IDENTITIES);
    }
    let mapping = "INSERT INTO account_engine_map VALUES ('40000000-0000-0000-0000-000000000024',3,1), ('50000000-0000-0000-0000-000000000025',3,2)";
    pg.exec("rebuilt", mapping);
    pg.exec(
        "incremental",
        "INSERT INTO account_engine_map VALUES ('40000000-0000-0000-0000-000000000024',3,1)",
    );

    let mut state = accounts();
    let spec = demo_symbols().remove(0);
    let symbol_id = spec.symbol_id;
    state.symbols.insert(symbol_id, spec);
    deposit(&mut state, 4, 1, "deposit-usd", "USD", 100_000);
    deposit(&mut state, 5, 2, "deposit-eur", "EUR", 456);
    command(
        &mut state,
        4,
        None,
        "quote",
        Command::RecordQuote {
            symbol_id,
            bid: Price::try_new(110_000, 5).unwrap(),
            ask: Price::try_new(110_002, 5).unwrap(),
            quote_seq: 1,
            source_ts_micros: 1_735_000_000_000_000,
            accepted: true,
        },
    );
    let client_order_id = "order'\\ $relia_export$ \u{00e9}";
    place(
        &mut state,
        symbol_id,
        client_order_id,
        OrderType::Market,
        None,
    );
    place(
        &mut state,
        symbol_id,
        "pending",
        OrderType::Limit,
        Some(105_000),
    );

    let mut sink = FileSqlSink::open(sandbox.path().join("spool")).unwrap();
    let mut exporter = ProjectionExporter::open(sandbox.path().join("cursor")).unwrap();
    let first_seq = state.last_seq.get().to_string();
    exporter.export(&state, &mut sink).unwrap();
    let first = sink.path().to_owned();
    let rejected = pg
        .psql("incremental")
        .arg("-f")
        .arg(&first)
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("unmapped projection identity"));
    assert_eq!(
        pg.exec("incremental", "SELECT count(*) FROM ledger_entries"),
        "0"
    );
    assert_eq!(
        pg.exec("incremental", "SELECT count(*) FROM projection_state"),
        "0"
    );
    pg.exec(
        "incremental",
        "INSERT INTO account_engine_map VALUES ('50000000-0000-0000-0000-000000000025',3,2)",
    );
    pg.file("incremental", &first);
    pg.file("incremental", &first);
    assert_eq!(
        pg.exec("incremental", "SELECT last_seq FROM projection_state"),
        first_seq
    );
    assert_eq!(
        pg.exec("incremental", "SELECT count(*) FROM positions"),
        "1"
    );
    assert_eq!(
        pg.exec(
            "incremental",
            "SELECT client_order_id FROM orders WHERE state = 'filled'"
        ),
        client_order_id
    );
    assert_eq!(
        pg.exec(
            "incremental",
            "SELECT state, filled_qty_minor FROM orders WHERE client_order_id = 'pending'"
        ),
        "pending|0"
    );
    assert_eq!(pg.exec("incremental", "SELECT to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') FROM ledger_entries WHERE ledger_id = 1"), "2024-12-24 00:26:40.000003");
    assert_eq!(pg.exec("incremental", "SELECT count(*), sum(debit_minor - credit_minor) FROM ledger_entries WHERE currency = 'EUR' AND tenant_id = '50000000-0000-0000-0000-000000000005' AND account_id = '50000000-0000-0000-0000-000000000025'"), "2|0");

    command(
        &mut state,
        4,
        Some(1),
        "close",
        Command::ClosePosition {
            symbol_id,
            qty: None,
        },
    );
    exporter.export(&state, &mut sink).unwrap();
    let close = sink.path().to_owned();
    let gap = pg.psql("rebuilt").arg("-f").arg(&close).output().unwrap();
    assert!(!gap.status.success());
    assert!(String::from_utf8_lossy(&gap.stderr).contains("missing projection batch"));
    pg.file("incremental", &close);
    pg.file("incremental", &first);
    assert_eq!(
        pg.exec("incremental", "SELECT count(*) FROM positions"),
        "0"
    );
    assert_eq!(
        pg.exec(
            "incremental",
            "SELECT count(*) FROM deals JOIN orders USING (shard_id, order_id) WHERE deals.side = 'sell' AND orders.state = 'filled'"
        ),
        "1"
    );
    assert_eq!(pg.exec("incremental", "SELECT count(*) FROM (SELECT txn_id, currency FROM ledger_entries GROUP BY txn_id, currency HAVING sum(debit_minor - credit_minor) <> 0) unbalanced"), "0");
    assert_eq!(
        pg.exec("incremental", "SELECT last_seq FROM projection_state"),
        state.last_seq.get().to_string()
    );

    let mut rebuild = ProjectionExporter::open(sandbox.path().join("fresh-cursor")).unwrap();
    let mut rebuilt = FileSqlSink::open(sandbox.path().join("fresh-spool")).unwrap();
    rebuild.export(&state, &mut rebuilt).unwrap();
    pg.file("rebuilt", rebuilt.path());
    assert_eq!(
        pg.exec("incremental", TRADING_SNAPSHOT),
        pg.exec("rebuilt", TRADING_SNAPSHOT)
    );
}

fn place(
    state: &mut State,
    symbol_id: SymbolId,
    client_order_id: &str,
    order_type: OrderType,
    limit: Option<i64>,
) {
    command(
        state,
        4,
        Some(1),
        client_order_id,
        Command::PlaceOrderV2 {
            client_order_id: client_order_id.into(),
            symbol_id,
            side: Side::Buy,
            order_type,
            qty: Qty::try_new(1, 2).unwrap(),
            limit_price: limit.map(|price| Price::try_new(price, 5).unwrap()),
            stop_price: None,
            time_in_force: TimeInForce::Gtc,
            expires_at_micros: None,
            sl: None,
            tp: None,
        },
    );
}

struct Postgres {
    bin: PathBuf,
    data: PathBuf,
    socket: PathBuf,
}

impl Postgres {
    fn start(dir: &Path) -> Self {
        let bin = checked(Process::new("pg_config").arg("--bindir").output().unwrap());
        let pg = Self {
            bin: bin.into(),
            data: dir.join("pg"),
            socket: dir.join("socket"),
        };
        std::fs::create_dir(&pg.socket).unwrap();
        checked(
            Process::new(pg.bin.join("initdb"))
                .arg("-D")
                .arg(&pg.data)
                .args([
                    "--no-locale",
                    "--encoding=UTF8",
                    "--auth=trust",
                    "-U",
                    "relia_test",
                ])
                .output()
                .unwrap(),
        );
        let socket = pg.socket.display().to_string().replace('\'', "'\"'\"'");
        checked(
            Process::new(pg.bin.join("pg_ctl"))
                .arg("-D")
                .arg(&pg.data)
                .arg("-l")
                .arg(dir.join("postgres.log"))
                .arg("-o")
                .arg(format!(
                    "-c listen_addresses='' -k '{socket}' -c unix_socket_permissions=0700"
                ))
                .args(["-w", "start"])
                .output()
                .unwrap(),
        );
        pg
    }

    fn psql(&self, db: &str) -> Process {
        let mut process = Process::new(self.bin.join("psql"));
        process
            .env_clear()
            .args([
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "relia_test",
                "-p",
                "5432",
                "-d",
                db,
                "-h",
            ])
            .arg(&self.socket);
        process
    }

    fn exec(&self, db: &str, sql: &str) -> String {
        checked(self.psql(db).arg("-c").arg(sql).output().unwrap())
    }

    fn file(&self, db: &str, file: &Path) {
        checked(self.psql(db).arg("-f").arg(file).output().unwrap());
    }
}

impl Drop for Postgres {
    fn drop(&mut self) {
        let _ = Process::new(self.bin.join("pg_ctl"))
            .arg("-D")
            .arg(&self.data)
            .args(["-m", "immediate", "-w", "stop"])
            .output();
    }
}

fn checked(output: Output) -> String {
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}
