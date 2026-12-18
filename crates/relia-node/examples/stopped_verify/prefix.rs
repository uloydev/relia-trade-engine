use super::*;
use openraft::{BasicNode, CommittedLeaderId, Membership};
use relia_store::{decode_wal_bytes, LogPayload, PersistedMeta, RecordType, WalEntry};
use std::collections::BTreeMap;

pub type History = BTreeMap<u64, (LogId<u64>, Option<[u8; 32]>)>;
pub struct Proof {
    pub commit: LogId<u64>,
    pub cut: LogId<u64>,
    pub purged: Option<LogId<u64>>,
    pub last: Option<LogId<u64>>,
    pub torn_tail: bool,
}
fn id(index: u64, term: u64, node: Option<u64>) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(term, node.unwrap_or(1)), index)
}
fn wal_id(e: &WalEntry) -> LogId<u64> {
    id(e.seq.get(), e.term, e.leader_node_id)
}
fn ordered(a: LogId<u64>, b: LogId<u64>) -> bool {
    a.index <= b.index
        && (a == b
            || (a.index < b.index
                && (a.leader_id.term < b.leader_id.term || a.leader_id == b.leader_id)))
}

fn record(history: &mut History, l: LogId<u64>, payload: Option<[u8; 32]>) -> Result<()> {
    let prior = history.entry(l.index).or_insert((l, None));
    require!(
        prior.0 == l && (prior.1.is_none() || payload.is_none() || prior.1 == payload),
        "incompatible persisted log at index {}",
        l.index
    );
    if payload.is_some() {
        prior.1 = payload;
    }
    Ok(())
}

pub fn preflight(
    dir: &Path,
    snapshot: Option<LogId<u64>>,
    index: u64,
    history: &mut History,
) -> Result<Proof> {
    let meta = MetaStore::new(dir.join("wal.meta")).load()?;
    let wal = decode_wal_bytes(&fs::read(dir.join("wal.log"))?, demo_shard().get())?;
    let mut proof = validate(&meta, snapshot, index, &wal.entries, history)?;
    proof.torn_tail = wal.torn_tail;
    Ok(proof)
}

pub fn validate(
    meta: &PersistedMeta,
    snapshot: Option<LogId<u64>>,
    index: u64,
    entries: &[WalEntry],
    history: &mut History,
) -> Result<Proof> {
    let (i, t) = meta.committed().ok_or("no saved commit index/term")?;
    require!(
        meta.last_purged_index.is_some() == meta.last_purged_term.is_some(),
        "incomplete purge pointer"
    );
    let commit = id(i, t, meta.committed_node);
    let purged = meta
        .last_purged()
        .map(|(i, t)| id(i, t, meta.last_purged_node));
    let vote = meta.vote().ok_or("missing saved vote")?;
    require!(
        vote.0 >= commit.leader_id.term && index <= commit.index && commit.index < u64::MAX - 64,
        "incompatible vote/commit/cut"
    );
    require!(
        snapshot.is_none_or(|s| s.index <= index && ordered(s, commit)),
        "snapshot beyond or incompatible with requested cut/commit"
    );
    require!(
        purged.is_none_or(|p| snapshot.is_some_and(|s| ordered(p, s))),
        "purged prefix not covered by snapshot"
    );
    let mut cut = snapshot.filter(|s| s.index == index);
    let first_retained = purged.map_or(0, |p| p.index + 1);
    let mut next = first_retained;
    let mut prev = None;
    for entry in entries {
        let l = wal_id(entry);
        require!(
            prev.is_none_or(
                |p: LogId<u64>| p.index.checked_add(1) == Some(l.index) && ordered(p, l)
            ),
            "gap or incompatible WAL leader/term at {l}"
        );
        prev = Some(l);
        if l.index <= commit.index {
            if l.index >= first_retained {
                require!(l.index == next, "missing retained committed WAL at {next}");
                next += 1;
            }
            for marker in [snapshot, purged, Some(commit)].into_iter().flatten() {
                require!(
                    if l.index <= marker.index {
                        ordered(l, marker)
                    } else {
                        ordered(marker, l)
                    },
                    "WAL/metadata term or leader mismatch: {l}, {marker}"
                );
            }
            match entry.record_type {
                RecordType::Command => {
                    let payload = LogPayload::decode(&entry.payload)?;
                    if l.index > index {
                        let tick = |c: &relia_core::CommandEnvelope| {
                            matches!(
                                c.payload,
                                relia_core::Command::RecordQuote { .. }
                                    | relia_core::Command::RecordConversionRate { .. }
                            )
                        };
                        require!(
                            match payload {
                                LogPayload::V1(v) => tick(&v.command),
                                LogPayload::V2(b) => b.items.iter().all(|r| tick(&r.command)),
                            },
                            "cut precedes committed non-quote command at {l}"
                        );
                    }
                }
                RecordType::Membership => {
                    let _: Membership<u64, BasicNode> = postcard::from_bytes(&entry.payload)?;
                }
                RecordType::Noop => require!(entry.payload.is_empty(), "nonempty no-op at {l}"),
                RecordType::SnapshotMarker => {
                    return Err("unexpected legacy snapshot marker in benchmark WAL".into())
                }
            }
            let mut sha = Sha256::new();
            sha.update([entry.record_type as u8]);
            sha.update(&entry.payload);
            record(history, l, Some(sha.finalize().into()))?;
            if l.index == index {
                cut = Some(l);
            }
        }
    }
    require!(
        next == commit.index + 1,
        "committed prefix incomplete: next expected {next}, saved tip {commit}"
    );
    for marker in [purged, snapshot, Some(commit)].into_iter().flatten() {
        record(history, marker, None)?;
    }
    Ok(Proof {
        commit,
        cut: cut.ok_or("cut not covered by WAL/snapshot")?,
        purged,
        last: prev,
        torn_tail: false,
    })
}
