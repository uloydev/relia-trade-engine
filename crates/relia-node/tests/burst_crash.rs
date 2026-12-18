//! Single-voter process death, not a throughput benchmark or a power-loss test.
#![cfg(target_os = "linux")]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::io::{BufRead, BufReader};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command as Process, Stdio};
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::{Duration, Instant};

use openraft::{storage::StorageHelper, Config, Raft};
use relia_api::{Backend, LoginRequest, PlaceOrderRequest, Session};
use relia_core::{
    apply_command, Command, CommandEnvelope, CommandResponse, FixedClock, OrderState, OrderType,
    PositionMode, PositionModeScope, Side, State, COMMAND_VERSION,
};
use relia_node::network::TcpRaftNetworkFactory;
use relia_node::seed::{demo_initial_deposit, demo_shard};
use relia_node::{demo_symbols, DemoSeed, NodeConfig, NodeService};
use relia_store::{
    decode_wal_bytes, CoreStateMachine, DecodedWal, LogBatchItem, LogCommand, LogPayload,
    MetaStore, RecordType, WalEntry, WalLogStore,
};
use relia_testkit::{snapshot_bytes, state_hash};
use relia_types::{AccountId, DealId, GroupId, OrderId, Price, Qty, SymbolId, TenantId, Timestamp};

const TS: u64 = 1_000_000_000;
const BURST: usize = 960;
const HEDGE: AccountId = AccountId::new(1);
const NET: AccountId = AccountId::new(2);
const EUR: SymbolId = SymbolId::new(1001);
const CHILD: &str = "RELIA_BURST_CRASH_CHILD";
const TEST: &str = "sigkill_mid_burst_matches_full_replay";

fn genesis() -> State {
    let mut state = State::new(demo_shard());
    for symbol in demo_symbols() {
        state.add_symbol(symbol);
    }
    state
}

// The public trade API has no hedge-mode switch. Commit setup through an actual Raft voter,
// then open NodeService on that WAL. Never synthesize a snapshot or edit WAL/meta on disk.
async fn seed(dir: &Path) {
    let sm = CoreStateMachine::open(dir, demo_shard().get(), genesis(), None).unwrap();
    let logs = WalLogStore::open_for_core(dir, demo_shard().get(), &sm).unwrap();
    let raft = Raft::new(
        1,
        Arc::new(Config::default().validate().unwrap()),
        TcpRaftNetworkFactory::default(),
        logs.clone(),
        sm.with_snapshot_replay(logs, genesis()),
    )
    .await
    .unwrap();
    raft.initialize(BTreeSet::from([1])).await.unwrap();
    raft.wait(Some(Duration::from_secs(10)))
        .current_leader(1, "fixture election")
        .await
        .unwrap();
    let account = || Command::OpenAccount {
        currency: "USD".into(),
        leverage: 100,
        group_id: GroupId::new(1),
    };
    let fund = || Command::Deposit {
        amount: demo_initial_deposit(),
        currency: "USD".into(),
        reference: "fixture".into(),
    };
    let trade = |id: &str, side, lots| Command::PlaceOrder {
        client_order_id: id.into(),
        symbol_id: EUR,
        side,
        order_type: OrderType::Market,
        qty: Qty::try_new(lots, 2).unwrap(),
        limit_price: None,
        stop_price: None,
        sl: None,
        tp: None,
    };
    let commands = [
        (None, account()),
        (None, account()),
        (Some(HEDGE), fund()),
        (Some(NET), fund()),
        (
            Some(HEDGE),
            Command::ConfigurePositionMode {
                scope: PositionModeScope::Account(HEDGE),
                mode: PositionMode::Hedging,
                reason: "fixture".into(),
            },
        ),
        (
            None,
            Command::RecordQuote {
                symbol_id: EUR,
                bid: Price::try_new(108421, 5).unwrap(),
                ask: Price::try_new(108433, 5).unwrap(),
                quote_seq: 1,
                source_ts_micros: TS,
                accepted: true,
            },
        ),
        (Some(NET), trade("net-buy", Side::Buy, 3)),
        (Some(NET), trade("net-sell", Side::Sell, 1)),
    ];
    for (i, (account_id, payload)) in commands.into_iter().enumerate() {
        let key = format!("setup-{i}");
        let envelope = CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: key.clone(),
            idempotency_key: key,
            tenant_id: TenantId::new(1),
            shard_id: demo_shard(),
            account_id,
            issued_at_micros: TS,
            payload,
        };
        let record = LogCommand::new(TS, raft.metrics().borrow().current_term, envelope);
        let reply = raft.client_write(record.encode().unwrap()).await.unwrap();
        let response: CommandResponse = postcard::from_bytes(&reply.data).unwrap();
        assert!(response.is_ok(), "setup command {i}: {response:?}");
    }
    raft.shutdown().await.unwrap();
}

async fn open(dir: &Path) -> (Arc<NodeService>, Session) {
    let mut config = NodeConfig::new(dir);
    config.snapshot_every_entries = 1_000_000;
    config.compaction_keep_entries = 1;
    config.snapshot_interval_micros = 0;
    let login = LoginRequest {
        email: "drill@relia.local".into(),
        password: "fixture".into(),
    };
    let seed = DemoSeed {
        email: login.email.clone(),
        password: login.password.clone(),
        tenant_id: 1,
    };
    let node = NodeService::open(config, seed, Arc::new(FixedClock::new(TS)))
        .await
        .unwrap();
    let session = node
        .authenticate(&node.login(&login).await.unwrap().token)
        .await
        .unwrap();
    assert_eq!(session.account_ids, [HEDGE]);
    (node, session)
}

fn request(slot: usize) -> PlaceOrderRequest {
    PlaceOrderRequest {
        symbol: "EURUSD".into(),
        side: if slot % 2 == 0 { "buy" } else { "sell" }.into(),
        qty: "0.01".into(),
        order_type: "market".into(),
        limit_price: None,
        stop_price: None,
        time_in_force: None,
        expires_at_micros: None,
        sl: None,
        tp: None,
    }
}

fn key(slot: usize) -> String {
    format!("burst-{slot}")
}

fn wal(path: &Path) -> DecodedWal {
    decode_wal_bytes(&fs::read(path).unwrap(), demo_shard().get()).unwrap()
}

async fn writer_child() {
    let dir = Path::new("node");
    fs::create_dir(dir).expect("child requires a fresh working directory");
    seed(dir).await;
    let (node, session) = open(dir).await;
    node.place_order(&session, request(0), "first-ticket")
        .await
        .unwrap();
    let file = dir.join("wal.log");
    fs::copy(&file, "before-purge.wal").unwrap();
    fs::File::open("before-purge.wal")
        .unwrap()
        .sync_all()
        .unwrap();
    node.trigger_snapshot().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while MetaStore::new(dir.join("wal.meta"))
            .load()
            .unwrap()
            .last_purged()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("setup prefix was not purged");

    // Current-thread runtime: poll each producer through enqueue, without letting the writer
    // drain first. Confirm actual queue depth before the first await that yields to the writer.
    let keys: Vec<_> = (0..BURST).map(key).collect();
    let mut pending = Vec::new();
    for (slot, key) in keys.iter().enumerate() {
        let mut order = Box::pin(tokio::task::unconstrained(node.place_order(
            &session,
            request(slot),
            key,
        )));
        assert!(order
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        pending.push(order);
    }
    assert!(
        node.metrics()
            .await
            .lines()
            .any(|line| line == format!("command_queue_depth {BURST}")),
        "not all burst commands reached the writer queue"
    );
    println!("WITNESS queued {BURST}");
    // Leave slot 0's reply unobserved: at least one uncertain request must already be
    // committed when its batch-mates reply. Other replies race the signal normally.
    for (slot, order) in pending.into_iter().enumerate().skip(1) {
        let order = order.await.unwrap().order;
        println!(
            "WITNESS ack {slot} {} {}",
            order.order_id,
            order.deal_id.expect("not filled")
        );
    }
    panic!("parent missed active writer; burst drained");
}

struct Reap(Child);
impl Drop for Reap {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn kill_during_writes(root: &Path) -> BTreeMap<usize, (OrderId, DealId)> {
    let mut child = Reap(
        Process::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", TEST, "--nocapture"])
            .current_dir(root)
            .env(CHILD, "1")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::sync_channel(BURST + 16);
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if let Some((_, row)) = line.split_once("WITNESS ") {
                if tx.send(row.to_owned()).is_err() {
                    break;
                }
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut acks = BTreeMap::new();
    let mut queued = false;
    loop {
        let row = match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(row) => row,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(e) => panic!("child witness timeout ({e}); acked={}", acks.len()),
        };
        let fields = row.split_whitespace().collect::<Vec<_>>();
        match fields.as_slice() {
            ["queued", n] => {
                assert!(!queued);
                assert_eq!(n.parse::<usize>().unwrap(), BURST);
                queued = true;
            }
            ["ack", slot, order, deal] if queued => {
                let slot: usize = slot.parse().unwrap();
                assert!(slot < BURST);
                assert!(
                    acks.insert(
                        slot,
                        (
                            OrderId::new(order.parse().unwrap()),
                            DealId::new(deal.parse().unwrap())
                        )
                    )
                    .is_none(),
                    "duplicate reply for {slot}"
                );
                if acks.len() == 3 {
                    child.0.kill().expect("SIGKILL spawned writer");
                }
            }
            _ => panic!("invalid child witness {row:?}"),
        }
    }
    reader.join().unwrap();
    let status = child.0.wait().unwrap();
    assert_eq!(
        status.signal(),
        Some(9),
        "writer exited without SIGKILL: {status}"
    );
    assert!(
        queued && (3..BURST).contains(&acks.len()),
        "burst not in flight"
    );
    acks
}

fn full_replay(entries: &[WalEntry]) -> State {
    let mut state = genesis();
    for (index, entry) in entries.iter().enumerate() {
        assert_eq!(index as u64, entry.seq.get(), "gap in reference WAL");
        if entry.record_type != RecordType::Command {
            continue;
        }
        let items = match LogPayload::decode(&entry.payload).unwrap() {
            LogPayload::V1(r) => vec![LogBatchItem {
                ts_micros: r.ts_micros,
                command: r.command,
            }],
            LogPayload::V2(b) => b.items,
        };
        for item in items {
            let r = apply_command(
                &mut state,
                &item.command,
                Timestamp::from_micros(item.ts_micros),
                entry.term,
            )
            .response;
            assert!(
                r.is_ok() && !r.idempotent_replay,
                "unexpected reject/duplicate at {index}, key {}: {r:?}",
                item.command.idempotency_key
            );
        }
    }
    state
}

fn assert_same(actual: &State, expected: &State, at: &str) {
    let a = snapshot_bytes(actual);
    let b = snapshot_bytes(expected);
    assert!(
        a == b,
        "{at}: actual={} reference={}, lengths {} / {}, first unequal byte {:?}",
        state_hash(actual),
        state_hash(expected),
        a.len(),
        b.len(),
        a.iter().zip(b).position(|(a, b)| *a != b)
    );
}

fn fills(s: &State) -> BTreeMap<usize, (OrderId, DealId)> {
    let mut fills = BTreeMap::new();
    let mut orders = BTreeSet::new();
    let mut deals = BTreeSet::new();
    for slot in 0..BURST {
        if let Some(rec) = s.idempotency.get(&key(slot)) {
            let oid = rec.response.order_id.unwrap();
            let did = rec.response.deal_id.unwrap();
            assert!(
                orders.insert(oid) && deals.insert(did),
                "slot {slot} reused an ID"
            );
            let order = &s.orders[&oid];
            let deal = &s.deals[&did];
            assert_eq!(
                (order.account_id, order.state, order.deal_id),
                (HEDGE, OrderState::Filled, Some(did))
            );
            assert_eq!(deal.order_id, Some(oid));
            assert_eq!(
                deal.side,
                if slot % 2 == 0 { Side::Buy } else { Side::Sell }
            );
            fills.insert(slot, (oid, did));
        }
    }
    assert_eq!(
        (s.orders.len(), s.deals.len(), s.hedge_tickets.len()),
        (fills.len() + 3, fills.len() + 3, fills.len() + 1)
    );
    assert_eq!(s.accounts[&NET].positions[&EUR].qty.minor(), 2);
    assert!(s.accounts[&NET].balance < demo_initial_deposit());
    fills
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "explicit single-voter process SIGKILL drill; disk-backed TMPDIR; never a perf sample"]
async fn sigkill_mid_burst_matches_full_replay() {
    if std::env::var_os(CHILD).is_some() {
        return writer_child().await;
    }
    let root = tempfile::tempdir().unwrap();
    let stat = Process::new("stat")
        .args(["-f", "-c", "%T"])
        .arg(root.path())
        .output()
        .unwrap();
    let fs_type = std::str::from_utf8(&stat.stdout).unwrap().trim();
    assert!(
        stat.status.success() && !matches!(fs_type, "tmpfs" | "ramfs" | "rootfs" | ""),
        "disk-backed TMPDIR required, got {fs_type:?}"
    );
    let acks = kill_during_writes(root.path());
    let dir = root.path().join("node");
    let meta = MetaStore::new(dir.join("wal.meta")).load().unwrap();
    let (cut, term) = meta.committed().expect("missing saved commit");
    let purged = meta.last_purged().expect("missing saved purge").0;
    let mut history = wal(&root.path().join("before-purge.wal")).entries;
    let snapshot = history.last().unwrap().seq.get();
    let tail = wal(&dir.join("wal.log"));
    assert!(
        purged > 0 && purged <= snapshot && snapshot < cut,
        "purged={purged} snapshot={snapshot} commit={cut}"
    );
    assert_eq!(
        tail.entries[0].seq.get(),
        purged + 1,
        "no physical compaction"
    );
    for entry in tail.entries {
        if entry.seq.get() <= snapshot {
            assert_eq!(&history[entry.seq.get() as usize], &entry);
        } else {
            history.push(entry);
        }
    }
    let last = history.last().unwrap().seq.get();
    assert!(cut <= last, "commit {cut} beyond final valid frame {last}");
    let last_committed = &history[cut as usize];
    assert_eq!(
        (
            last_committed.term,
            last_committed.leader_node_id.unwrap_or(1)
        ),
        (term, meta.committed_node.unwrap_or(1))
    );
    let reference = full_replay(&history[..=cut as usize]);

    // This is Raft::new's recovery path, before election can legitimately commit a saved suffix.
    let shard = demo_shard().get();
    let sm = CoreStateMachine::open(&dir, shard, genesis(), None).unwrap();
    let mut logs = WalLogStore::open_for_core(&dir, shard, &sm).unwrap();
    let mut sm = sm.with_snapshot_replay(logs.clone(), genesis());
    assert_eq!(sm.applied().unwrap().0.unwrap().index, snapshot);
    let restored = StorageHelper::new(&mut logs, &mut sm)
        .get_initial_state()
        .await
        .unwrap();
    let id = restored.committed.unwrap();
    assert_eq!(
        (id.index, id.leader_id.term, id.leader_id.node_id),
        (cut, term, 1)
    );
    assert_eq!(sm.applied().unwrap().0, Some(id));
    assert_same(&sm.snapshot_view(), &reference, "persisted commit");
    drop((logs, sm));
    let committed = fills(&reference);
    for (slot, ids) in &acks {
        assert_eq!(
            committed.get(slot),
            Some(ids),
            "lost or changed acknowledged fill {slot}"
        );
    }
    assert!(
        committed.len() < BURST,
        "too late: writer had committed every request"
    );
    let unacked_committed = committed.len() - acks.len();
    assert!(unacked_committed > 0 && committed.contains_key(&0) && !acks.contains_key(&0));

    let (node, session) = open(&dir).await;
    // A single voter can now commit old log entries above the original persisted cut. Fence
    // election with one no-op idempotent retry before observing state, not with an applied gauge.
    let (&first, _) = acks.first_key_value().unwrap();
    node.place_order(&session, request(first), &key(first))
        .await
        .unwrap();
    let live = node.state_snapshot();
    let after_election = full_replay(&history);
    assert_same(&live, &after_election, "post-election WAL suffix");
    let mut identities = fills(&live);
    let promoted = identities.len() - committed.len();
    for slot in 0..BURST {
        let r = node
            .place_order(&session, request(slot), &key(slot))
            .await
            .unwrap()
            .order;
        let ids = (OrderId::new(r.order_id), DealId::new(r.deal_id.unwrap()));
        if let Some(prior) = identities.insert(slot, ids) {
            assert_eq!(ids, prior, "retry changed IDs for {slot}");
        }
    }
    let reconciled = node.state_snapshot();
    assert_eq!(
        fills(&reconciled),
        identities,
        "missing or duplicate execution after retries"
    );
    node.shutdown().await;
    println!("sigkill_parity filesystem={fs_type} signal=9 snapshot={snapshot} purged={purged} cut={id} last_valid={last} torn_tail={} admitted={BURST} acked={} committed_without_ack={unacked_committed} intentionally_unobserved=1 uncommitted_at_cut={} promoted_on_election={promoted} lost_acknowledged_fills=0 duplicate_fills=0 accounts={} orders={} net_positions={} tickets={} canonical_bytes={} cut_hash={}", tail.torn_tail, acks.len(), BURST - committed.len(), reference.accounts.len(), reference.orders.len(), reference.accounts[&NET].positions.len(), reference.hedge_tickets.len(), snapshot_bytes(&reference).len(), state_hash(&reference));
}
