use super::ledger::{Ack, Client, Request};
use super::*;
use relia_core::{apply_command, Command, CommandEnvelope, Side, COMMAND_VERSION};
use relia_store::{LogCommand, PersistedMeta, RecordType, Wal, WalEntry};
use relia_types::{GroupId, Money, Price, Seq, TenantId, Timestamp};

const A: AccountId = AccountId::new(1);
const TS: u64 = 1_000_000;
fn inputs() -> Vec<CommandEnvelope> {
    let commands = [
        (
            "seed:open",
            None,
            Command::OpenAccount {
                currency: "USD".into(),
                leverage: 100,
                group_id: GroupId::new(1),
            },
        ),
        (
            "seed:deposit",
            Some(A),
            Command::Deposit {
                currency: "USD".into(),
                amount: Money::try_new(10_000_000, 2).unwrap(),
                reference: "fixture".into(),
            },
        ),
        (
            "",
            None,
            Command::RecordQuote {
                symbol_id: money::EUR,
                bid: Price::try_new(108421, 5).unwrap(),
                ask: Price::try_new(108433, 5).unwrap(),
                quote_seq: 1,
                source_ts_micros: TS,
                accepted: true,
            },
        ),
    ];
    let mut out = vec![];
    for (key, aid, payload) in commands
        .into_iter()
        .map(|(k, a, p)| (k.to_owned(), a, p))
        .chain([0, 2, 1].map(|i| {
            let key = format!("n-run-{i}");
            let p = ledger::command(
                ledger::client_id(&key),
                if i % 2 == 0 { Side::Buy } else { Side::Sell },
            );
            (key, Some(A), p)
        }))
    {
        out.push(CommandEnvelope {
            v: COMMAND_VERSION,
            command_id: format!("c{}", out.len()),
            idempotency_key: key,
            tenant_id: TenantId::new(1),
            shard_id: demo_shard(),
            account_id: aid,
            issued_at_micros: TS,
            payload,
        });
    }
    out
}
pub(super) fn state() -> State {
    let mut s = genesis();
    for cmd in inputs() {
        assert!(apply_command(&mut s, &cmd, Timestamp::from_micros(TS), 1)
            .response
            .is_ok());
    }
    s
}
fn client(s: &State) -> Client {
    let requests = (0..4)
        .map(|i| {
            let key = format!("n-run-{i}");
            let ack = (i < 2).then(|| {
                let r = &s.idempotency[&key].response;
                let o = &s.orders[&r.order_id.unwrap()];
                let d = &s.deals[&r.deal_id.unwrap()];
                Ack {
                    order: o.id.get(),
                    deal: d.id.get(),
                    digest: ledger::order_hash(o, d).unwrap(),
                }
            });
            Request {
                key,
                side: if i % 2 == 0 { Side::Buy } else { Side::Sell },
                ack,
            }
        })
        .collect();
    Client {
        requests,
        skipped: 1,
        sources: vec![],
    }
}

#[test]
fn independent_money_rejects_changed_deal_postings_balance_and_mark() {
    let s = state();
    let v = money::verify(&s, A, 10000000).unwrap();
    assert_eq!(v["balance_minor"], "9999988");
    assert_eq!(v["equity_minor"], "9999976");
    assert_eq!(v["used_margin_minor"], "1084");
    let mut m = s.clone();
    m.deals.last_entry().unwrap().get_mut().realized_pnl = Money::try_new(0, 2).unwrap();
    assert!(money::verify(&m, A, 10000000).is_err());
    let mut m = s.clone();
    m.ledger.push(m.ledger[1].clone());
    assert!(money::verify(&m, A, 10000000).is_err());
    let mut m = s.clone();
    m.accounts.get_mut(&A).unwrap().balance = Money::try_new(9999999, 2).unwrap();
    assert!(money::verify(&m, A, 10000000).is_err());
    let mut m = s;
    m.accounts
        .get_mut(&A)
        .unwrap()
        .positions
        .get_mut(&money::EUR)
        .unwrap()
        .last_price = Price::try_new(1, 5).unwrap();
    assert!(money::verify(&m, A, 10000000).is_err());
}

#[test]
fn joins_all_ack_identities_without_promoting_unacked_fills() {
    let s = state();
    let mut c = client(&s);
    let empty = BTreeSet::new();
    let rows = c.reconcile(&s, A, &empty).unwrap();
    assert_eq!(rows["successful_acks_verified"], 2);
    assert_eq!(rows["committed_without_validated_ack"], 1);
    assert_eq!(rows["unacked_without_committed_result"], 1);
    assert!(c
        .reconcile(&s, A, &BTreeSet::from(["n-run-1".into()]))
        .is_err());
    c.requests[0].ack.as_mut().unwrap().deal = 2;
    assert!(c.reconcile(&s, A, &empty).is_err());
    let mut m = s.clone();
    m.orders.first_entry().unwrap().get_mut().client_order_id = "wrong".into();
    assert!(client(&s).reconcile(&m, A, &empty).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn retry_receipts_must_match_original_key_and_exact_fill() {
    let s = state();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("D2-retries.json");
    let key = "n-run-2";
    let response = &s.idempotency[key].response;
    let order = &s.orders[&response.order_id.unwrap()];
    let deal = &s.deals[&response.deal_id.unwrap()];
    let mut receipt = json!({"key":key,"request_id":key,"status":200,"prior_identity":null,
        "ident":[order.id,deal.id,ledger::order_hash(order,deal).unwrap()]});
    let mut c = client(&s);
    fs::write(&path, serde_json::to_vec(&[&receipt]).unwrap()).unwrap();
    c.include_retries(std::slice::from_ref(&path)).unwrap();
    assert_eq!(
        c.reconcile(&s, A, &BTreeSet::new()).unwrap()["successful_acks_verified"],
        3
    );
    receipt["ident"][0] = json!(1_000);
    fs::write(&path, serde_json::to_vec(&[&receipt]).unwrap()).unwrap();
    assert!(c.include_retries(std::slice::from_ref(&path)).is_err());
    let mut other = client(&s);
    other.include_retries(std::slice::from_ref(&path)).unwrap();
    assert!(other.reconcile(&s, A, &BTreeSet::new()).is_err());
}

#[test]
fn raw_mode_disallows_ack_classification_and_recovered_disallows_common_cut() {
    let parse = |line: &str| Args::parse(line.split_whitespace().map(str::to_owned));
    assert!(parse("--data fixture --proof raw").is_ok());
    assert!(parse("--data fixture --proof raw --absent-key maybe").is_err());
    assert!(parse("--data fixture --proof raw --ledger slots --slots 1").is_err());
    assert!(parse("--data a --data b --data c --proof recovered --cut-index common").is_err());
    assert!(parse("--data a --data b --data c --proof recovered --quorum-log-id 3:1:4 --ledger slots --slots 1 --account 1 --funding 1").is_ok());
}

#[test]
fn histogram_counts_saved_rejections_not_http_failures() {
    let mut s = state();
    let c = client(&s);
    let mut stale = inputs().pop().unwrap();
    stale.idempotency_key = "n-run-3".into();
    stale.payload = ledger::command(ledger::client_id("n-run-3"), Side::Sell);
    let outcome = apply_command(&mut s, &stale, Timestamp::from_micros(TS + 4_000_000), 1);
    assert_eq!(
        outcome.response.code,
        Some(relia_types::ErrorCode::SymbolStale)
    );
    let rows = c.reconcile(&s, A, &BTreeSet::new()).unwrap();
    assert_eq!(rows["persisted_rejection_codes"], json!({"SYMBOL_STALE":1}));
    assert_eq!(rows["unacked_committed_rejection"], 1);
    assert_eq!(rows["committed_without_validated_ack"], 1);
}

fn meta(last: u64) -> PersistedMeta {
    let mut m = PersistedMeta::default();
    m.set_vote(1, 1, true);
    m.set_committed(last, 1);
    m
}
fn blank(i: u64) -> WalEntry {
    WalEntry::new(Seq::new(i), 1, RecordType::Noop, vec![])
}

#[test]
fn preflight_rejects_interior_gap_missing_prefix_purge_and_conflicting_term() {
    let mut m = meta(3);
    let mut history = prefix::History::new();
    for ids in [vec![0, 2, 3], vec![2, 3], vec![0, 1, 2]] {
        let wal = ids.into_iter().map(blank).collect::<Vec<_>>();
        assert!(prefix::validate(&m, None, 3, &wal, &mut history).is_err());
    }
    let wal = (0..=3).map(blank).collect::<Vec<_>>();
    m.committed_node = Some(2);
    assert!(prefix::validate(&m, None, 3, &wal, &mut history).is_err());
    m = meta(3);
    m.set_last_purged(1, 1);
    assert!(prefix::validate(&m, None, 3, &wal, &mut history).is_err());
    let snap = LogId::new(openraft::CommittedLeaderId::new(1, 1), 1);
    assert!(prefix::validate(&m, Some(snap), 3, &wal[2..], &mut history).is_ok());
    m.last_purged_node = Some(2);
    assert!(prefix::validate(&m, Some(snap), 3, &wal, &mut history).is_err());
}

#[tokio::test]
async fn stopped_files_restore_through_commit_and_check_existing_audit() {
    let src = tempfile::tempdir().unwrap();
    let dir = src.path();
    let s = state();
    let m = meta(6);
    MetaStore::new(dir.join("wal.meta")).store(&m).unwrap();
    {
        let mut wal = Wal::open(dir.join("wal.log"), 0).unwrap();
        wal.append(blank(0)).unwrap();
        for (i, e) in inputs().into_iter().enumerate() {
            wal.append(WalEntry::new(
                Seq::new(i as u64 + 1),
                1,
                RecordType::Command,
                LogCommand::new(TS, 1, e).encode().unwrap(),
            ))
            .unwrap();
        }
        wal.append(blank(7)).unwrap();
    }
    {
        let audit = ComplianceStore::open(dir.join("compliance"), 365).unwrap();
        audit.append_committed_deals(s.deals.values()).unwrap();
    }
    let args = Args {
        dirs: vec![dir.into()],
        workload: Some((A, 10000000)),
        slots: vec![],
        ledgers: vec![],
        retry_acks: vec![],
        absent: BTreeSet::new(),
        cut: None,
        proof: Mode::Legacy,
        copy_to: None,
    };
    let report = verify_copy(
        dir,
        6,
        &args,
        &client(&s),
        &mut prefix::History::new(),
        &mut None,
    )
    .await
    .unwrap();
    assert_eq!(
        report["state_sha256"],
        digest(&postcard::to_allocvec(&s).unwrap())
    );
    assert_eq!(report["audited_deals"], 3);
    assert_eq!(report["last_valid_wal_log_id"]["index"], 7);
    let audit = ComplianceStore::open_existing(dir.join("compliance"), 365).unwrap();
    let mut a = audit.export_audit().unwrap();
    a.records[0].deal.as_mut().unwrap().price = Price::try_new(1, 5).unwrap();
    assert!(ledger::verify_audit(&s, &a).is_err());
    // Compromised or lagging journal fails independently of parsed State and client ledger.
    a.records.remove(0);
    assert!(ledger::verify_audit(&s, &a).is_err());
}
