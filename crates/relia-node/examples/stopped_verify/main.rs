//! S5/D5 stopped-data check for a fresh demo `markets` workload. No node or network.
//! `stopped_verify --data DIR [--data DIR] --ledger client/slot-ledger.jsonl --slots N
//! --funding 10000000 --account 1 [--cut-index common|N] [--absent-key KEY]`
//! Repeat ledger/slots for successive phases; each ledger requires its sibling summary.json.
//! Default compares committed tips; common compares the lowest tip without rewinding a snapshot.
//! Inputs must already be stopped. Source files are never opened for writing.
//! Segmented fixtures require `--proof raw|clean|recovered`. See docs/18-operations.md.

use openraft::{
    storage::{RaftStateMachine, StorageHelper},
    LogId, RaftLogReader,
};
use relia_core::State;
use relia_node::{compliance::ComplianceStore, demo_symbols, seed::demo_shard};
use relia_store::{CoreStateMachine, MetaStore, WalLogStore};
use relia_types::AccountId;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    error::Error,
    fs,
    path::{Path, PathBuf},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
macro_rules! require { ($cond:expr, $($reason:tt)*) => { if !($cond) { return Err(format!($($reason)*).into()); } } }
#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
mod candidate;
#[cfg(all(target_os = "linux", any(feature = "segmented-fixture", test)))]
mod fixture_copy;
mod ledger;
mod money;
mod prefix;
#[cfg(test)]
mod tests;

const MAX_SLOTS: usize = 200_000;
const MIB: u64 = 1024 * 1024;
fn genesis() -> State {
    let mut s = State::new(demo_shard());
    for spec in demo_symbols() {
        s.add_symbol(spec);
    }
    s
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

struct Args {
    dirs: Vec<PathBuf>,
    ledgers: Vec<PathBuf>,
    #[cfg_attr(
        not(all(feature = "segmented-fixture", target_os = "linux")),
        allow(dead_code)
    )]
    retry_acks: Vec<PathBuf>,
    slots: Vec<usize>,
    workload: Option<(AccountId, i64)>,
    absent: BTreeSet<String>,
    cut: Option<String>,
    proof: Mode,
    #[cfg_attr(
        not(all(feature = "segmented-fixture", target_os = "linux")),
        allow(dead_code)
    )]
    copy_to: Option<PathBuf>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Legacy,
    Raw,
    Clean,
    Recovered(LogId<u64>),
}
impl Args {
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Self> {
        let (mut dirs, mut ledgers, mut slots, mut absent) =
            (vec![], vec![], vec![], BTreeSet::new());
        let (mut account, mut funding, mut cut) = (None, None, None);
        let (mut proof, mut quorum_id) = (None, None);
        let mut copy_to = None;
        let mut retry_acks = vec![];
        while let Some(k) = args.next() {
            let v = args.next().ok_or("missing argument value")?;
            match k.as_str() {
                "--data" if dirs.len() < 3 => dirs.push(PathBuf::from(v)),
                "--proof" if proof.is_none() => proof = Some(v),
                "--copy-to" if copy_to.is_none() => copy_to = Some(PathBuf::from(v)),
                "--quorum-log-id" if quorum_id.is_none() => {
                    let mut parts = v.split(':');
                    let mut number = || -> Result<u64> {
                        Ok(parts
                            .next()
                            .ok_or("expected quorum term:node:index")?
                            .parse()?)
                    };
                    quorum_id = Some(LogId::new(
                        openraft::CommittedLeaderId::new(number()?, number()?),
                        number()?,
                    ));
                    require!(parts.next().is_none(), "expected quorum term:node:index");
                }
                "--ledger" if ledgers.len() < 32 => ledgers.push(PathBuf::from(v)),
                "--retry-acks" if retry_acks.len() < 32 => retry_acks.push(PathBuf::from(v)),
                "--slots" if slots.len() < 32 => slots.push(v.parse::<usize>()?),
                "--account" if account.is_none() => account = Some(AccountId::new(v.parse()?)),
                "--funding" if funding.is_none() => funding = Some(v.parse::<i64>()?),
                "--cut-index" if cut.is_none() => cut = Some(v),
                "--absent-key" if absent.len() < 1024 && !v.is_empty() && v.len() <= 128 => {
                    absent.insert(v);
                }
                _ => return Err(format!("unknown, repeated or excessive argument: {k}").into()),
            }
        }
        let proof = match (proof.as_deref(), quorum_id) {
            (None, None) => Mode::Legacy,
            (Some("raw"), None) => Mode::Raw,
            (Some("clean"), None) => Mode::Clean,
            (Some("recovered"), Some(id)) if dirs.len() == 3 => Mode::Recovered(id),
            _ => return Err("invalid proof: recovered requires three copies and --quorum-log-id term:node:index".into()),
        };
        if proof == Mode::Legacy {
            dirs = dirs
                .iter()
                .map(fs::canonicalize)
                .collect::<std::io::Result<_>>()?;
        }
        require!(
            copy_to.is_none() || (proof == Mode::Raw && dirs.len() == 1),
            "--copy-to requires --proof raw and a single source"
        );
        require!(
            proof == Mode::Legacy || cut.is_none(),
            "candidate proof does not accept a comparison cut"
        );
        require!(
            retry_acks.is_empty() || matches!(proof, Mode::Recovered(_) | Mode::Clean),
            "retry receipts require exact candidate proof"
        );
        require!(
            !dirs.is_empty() && dirs.iter().collect::<BTreeSet<_>>().len() == dirs.len(),
            "need 1..3 distinct stopped data directories"
        );
        let workload = if proof == Mode::Raw {
            require!(
                slots.is_empty()
                    && ledgers.is_empty()
                    && account.is_none()
                    && funding.is_none()
                    && absent.is_empty(),
                "raw reports only local frontiers; omit workload and ACK arguments"
            );
            None
        } else {
            require!(
                !slots.is_empty()
                    && slots.len() == ledgers.len()
                    && slots.iter().all(|n| (1..=MAX_SLOTS).contains(n))
                    && slots.iter().sum::<usize>() <= MAX_SLOTS,
                "need paired --ledger/--slots, total 1..=200000"
            );
            let funding = funding.ok_or("need --funding in USD cents")?;
            require!(funding > 0, "expected positive initial funding");
            Some((account.ok_or("need --account")?, funding))
        };
        Ok(Self {
            dirs,
            ledgers,
            retry_acks,
            slots,
            workload,
            absent,
            cut,
            proof,
            copy_to,
        })
    }
}

fn bounded_file(path: &Path, max: u64) -> Result<u64> {
    let m = fs::symlink_metadata(path)?;
    require!(
        m.is_file() && m.len() <= max,
        "not a regular file or above {max} bytes: {}",
        path.display()
    );
    Ok(m.len())
}

fn working_copy(source: &Path) -> Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix("relia-stopped-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    let out = builder.tempdir()?;
    fs::create_dir(out.path().join("compliance"))?;
    require!(
        fs::symlink_metadata(source.join("compliance"))?.is_dir(),
        "invalid compliance directory"
    );
    for (name, max) in [
        ("wal.log", 256 * MIB),
        ("wal.meta", 4096),
        ("snapshot.bin", 256 * MIB),
        ("compliance/audit.log", 512 * MIB),
        ("compliance/audit.head", 4096),
        ("compliance/subjects.json", MIB),
    ] {
        let path = source.join(name);
        if name == "snapshot.bin"
            && fs::symlink_metadata(&path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        {
            continue;
        }
        let size = bounded_file(&path, max)?;
        require!(
            fs::copy(&path, out.path().join(name))? == size,
            "file size changed during copy: {name}"
        );
    }
    Ok(out)
}

fn open_snapshot(dir: &Path) -> Result<CoreStateMachine> {
    let shard = demo_shard().get();
    let sm = CoreStateMachine::open(dir, shard, genesis(), None)?;
    let snapshot = sm.applied()?.0;
    if let Some(m) = sm.snapshot_manifest()? {
        let id = snapshot.ok_or("snapshot has no applied log ID")?;
        require!(
            (id.index, id.leader_id.term) == (m.last_log_index, m.last_log_term),
            "snapshot manifest/body LogId mismatch"
        );
        require!(
            sm.with_state(|s| s.shard_id == demo_shard()
                && m.schema_version == s.schema_version
                && m.last_applied_seq == s.last_seq.get()
                && m.quote_seqs
                    == s.quotes
                        .iter()
                        .map(|(id, q)| (id.get(), q.quote_seq))
                        .collect())?,
            "snapshot shard/schema/sequence/quote watermarks mismatch"
        );
    }
    Ok(sm)
}

async fn verify_copy(
    source: &Path,
    index: u64,
    args: &Args,
    client: &ledger::Client,
    history: &mut prefix::History,
    reference: &mut Option<Vec<u8>>,
) -> Result<Value> {
    let work = working_copy(source)?;
    let dir = work.path();
    let (account, funding) = args.workload.ok_or("missing workload")?;
    let shard = demo_shard().get();
    let mut sm = open_snapshot(dir)?;
    let snapshot = sm.applied()?.0;
    let proof = prefix::preflight(dir, snapshot, index, history)?;
    let mut logs = WalLogStore::open_for_core(dir, shard, &sm)?;
    sm = sm.with_snapshot_replay(logs.clone(), genesis());
    // At a non-tip comparison cut, first apply the same entries through the normal SM adapter.
    if index < proof.commit.index {
        let mut next = snapshot.map_or(0, |id| id.index + 1);
        while next <= index {
            let end = (index + 1).min(next + 64);
            let entries = logs.try_get_log_entries(next..end).await?;
            require!(
                entries.len() as u64 == end - next,
                "short replay interval at {next}"
            );
            sm.apply(entries).await?;
            next = end;
        }
    }
    let recover_tip = |state: &CoreStateMachine| -> Result<()> {
        require!(
            state.applied()?.0 == Some(proof.commit),
            "restore did not reach exact saved commit"
        );
        Ok(())
    };
    if index == proof.commit.index {
        let restored = StorageHelper::new(&mut logs, &mut sm)
            .get_initial_state()
            .await?;
        require!(
            restored.committed == Some(proof.commit),
            "StorageHelper changed committed LogId"
        );
        recover_tip(&sm)?;
    }
    require!(
        sm.applied()?.0 == Some(proof.cut),
        "restore cut LogId mismatch"
    );
    let membership = sm.applied()?.1;
    let bytes = sm.with_state(postcard::to_allocvec)??;
    let (canonical_bytes, state_sha256) = (bytes.len(), digest(&bytes));
    if args.dirs.len() > 1 {
        if let Some(prior) = reference {
            require!(*prior == bytes, "canonical State bytes differ at {index}");
        } else {
            *reference = Some(bytes);
        }
    }
    let (rows, finance) = sm.with_state(|s| -> Result<_> {
        Ok((
            client.reconcile(s, account, &args.absent)?,
            money::verify(s, account, funding)?,
        ))
    })??;

    if index < proof.commit.index {
        let restored = StorageHelper::new(&mut logs, &mut sm)
            .get_initial_state()
            .await?;
        require!(
            restored.committed == Some(proof.commit),
            "StorageHelper changed committed LogId"
        );
        recover_tip(&sm)?;
        sm.with_state(|s| -> Result<()> {
            client.reconcile(s, account, &args.absent)?;
            money::verify(s, account, funding)?;
            Ok(())
        })??;
    }
    let mut report = json!({"source":source,"committed_log_id":proof.commit,"snapshot_log_id":snapshot,"purged_log_id":proof.purged,"cut_log_id":proof.cut,"membership":membership,"last_valid_wal_log_id":proof.last,"wal_torn_tail":proof.torn_tail,"canonical_bytes":canonical_bytes,"state_sha256":state_sha256,"core_verified":true,"rows":rows,"finances_at_cut":finance});
    verify_audit(&dir.join("compliance"), &sm, &mut report)?;
    Ok(report)
}

fn verify_audit(audit_dir: &Path, sm: &CoreStateMachine, report: &mut Value) -> Result<()> {
    let original_head = fs::read(audit_dir.join("audit.head"))?;
    let store = ComplianceStore::open_existing(audit_dir, 365)?;
    require!(
        store.record_count()? <= (MAX_SLOTS + 4096) as u64,
        "audit record cap exceeded"
    );
    let audit = store.export_audit()?;
    let audited = sm.with_state(|s| ledger::verify_audit(s, &audit))??;
    let missing = sm.with_state(|s| s.deals.len() - audited)?;
    report["audit_complete"] = json!(missing == 0);
    report["missing_audit_tail_deals"] = json!(missing);
    report["audited_deals"] = json!(audited);
    report["audit_records"] = json!(audit.record_count);
    report["local_audit_head"] = json!(audit.head_hash);
    report["audit_checkpoint_recovered_on_copy"] =
        json!(original_head != fs::read(audit_dir.join("audit.head"))?);
    Ok(())
}

async fn run(args: Args) -> Result<Value> {
    if args.proof != Mode::Legacy {
        #[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
        return candidate::run(args).await;
        #[cfg(not(all(feature = "segmented-fixture", target_os = "linux")))]
        return Err("candidate proof requires a Linux segmented-fixture build".into());
    }
    for dir in &args.dirs {
        require!(
            fs::symlink_metadata(dir.join("wal.log"))?.is_file(),
            "expected legacy wal.log file; segmented fixtures require --proof raw|clean|recovered"
        );
    }
    let client = ledger::Client::load(&args.ledgers, &args.slots)?;
    let mut tips = vec![];
    for dir in &args.dirs {
        let path = dir.join("wal.meta");
        bounded_file(&path, 4096)?;
        tips.push(
            MetaStore::new(path)
                .load()?
                .committed()
                .ok_or("no persisted commit")?
                .0,
        );
    }
    let cut = match args.cut.as_deref() {
        Some("common") => *tips.iter().min().ok_or("no copies")?,
        Some(s) => s.parse()?,
        None => {
            require!(
                tips.iter().all(|i| *i == tips[0]),
                "unequal committed tips; choose --cut-index common only after last write"
            );
            tips[0]
        }
    };
    let mut copies = vec![];
    let (mut history, mut reference) = (prefix::History::new(), None);
    for dir in &args.dirs {
        copies.push(
            verify_copy(dir, cut, &args, &client, &mut history, &mut reference)
                .await
                .map_err(|e| format!("{}: {e}", dir.display()))?,
        );
    }
    for other in copies.iter().skip(1) {
        for field in [
            "cut_log_id",
            "membership",
            "canonical_bytes",
            "state_sha256",
        ] {
            require!(
                copies[0][field] == other[field],
                "replica mismatch at index {cut}: {field}"
            );
        }
    }
    Ok(
        json!({"schema_version":1,"verified":copies.iter().all(|c|c["audit_complete"]==true),"scope":"stopped committed native EURUSD fresh markets; not throughput or election evidence","ledgers":client.sources,"copies":copies,"replicas_compared":args.dirs.len()>1}),
    )
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let result = match Args::parse(std::env::args().skip(1)) {
        Ok(args) => run(args).await,
        Err(e) => Err(e),
    };
    let report = result.unwrap_or_else(|e| json!({"verified":false,"error":e.to_string()}));
    println!("{report}");
    if report["verified"] != true {
        std::process::exit(1);
    }
}
