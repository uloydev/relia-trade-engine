use super::*;
use relia_store::{fixture_replay_entry, SegmentedLogStore};

fn exact_tip(mode: Mode, clean: bool, lower: Option<LogId<u64>>) -> Result<LogId<u64>> {
    require!(clean, "missing validated persisted clean shutdown marker");
    let tip = lower.ok_or("no committed LogId at shutdown")?;
    if let Mode::Recovered(fence) = mode {
        require!(
            tip == fence,
            "local committed LogId {tip} differs from supplied quorum LogId {fence}; do not retry"
        );
    }
    Ok(tip)
}

pub async fn run(args: Args) -> Result<Value> {
    let raw = args.proof == Mode::Raw;
    let client = match args.workload {
        None => None,
        Some((account, funding)) => {
            let mut client = ledger::Client::load(&args.ledgers, &args.slots)?;
            client.include_retries(&args.retry_acks)?;
            Some((client, account, funding))
        }
    };
    let mut seen = BTreeSet::new();
    let mut history = prefix::History::new();
    let mut reference = None;
    let mut copies = Vec::new();
    for source in &args.dirs {
        if let Some(dest) = &args.copy_to {
            fixture_copy::capture(source, dest)?;
        }
        let input = args.copy_to.as_deref().unwrap_or(source);
        let work = fixture_copy::copy(input, &mut seen, &std::env::temp_dir())
            .map_err(|e| format!("{}: {e}", source.display()))?;
        let dir = work.path();
        let mut sm = open_snapshot(dir)?;
        let snapshot = sm.applied()?.0;
        let disk = SegmentedLogStore::inspect_fixture(dir, demo_shard().get(), snapshot)?;
        let lower = disk.committed;
        if !raw {
            exact_tip(args.proof, disk.clean, lower)?;
        }
        if let Some(tip) = lower {
            // Raw replicas may share a committed prefix, but suffixes need not agree.
            let prefix =
                prefix::validate(&disk.meta, snapshot, tip.index, &disk.entries, &mut history)?;
            require!(prefix.commit == tip, "commit pointer/full ID mismatch");
            let mut batch = Vec::new();
            for entry in disk.entries.into_iter().filter(|e| {
                e.seq.get() <= tip.index && snapshot.is_none_or(|s| s.index < e.seq.get())
            }) {
                batch.push(fixture_replay_entry(entry)?);
                if batch.len() == 64 {
                    sm.apply(batch.drain(..)).await?;
                }
            }
            sm.apply(batch).await?;
        }
        let (applied, membership) = sm.applied()?;
        require!(
            applied == lower,
            "replay did not reach the exact validated lower bound"
        );
        let suffix_tip = disk
            .last_log_id
            .filter(|last| lower.is_none_or(|tip| last.index > tip.index));
        let mut report = json!({"source":source,"capture":args.copy_to,"snapshot_log_id":snapshot,"persisted_hint":disk.persisted_hint,
            "proven_committed_lower_bound":lower,"last_local_log_id":disk.last_log_id,"clean_marker_validated":disk.clean,
            "unclassified_suffix":suffix_tip.map(|last|json!({"first_index":lower.map_or(0,|id|id.index+1),"last_log_id":last}))});
        if let Some((client, account, funding)) = &client {
            let bytes = sm.with_state(postcard::to_allocvec)??;
            let (rows, finances) = sm.with_state(|s| -> Result<_> {
                Ok((
                    client.reconcile(s, *account, &args.absent)?,
                    money::verify(s, *account, *funding)?,
                ))
            })??;
            report["committed_log_id"] = json!(applied);
            report["membership"] = json!(membership);
            report["rows"] = rows;
            report["finances_at_tip"] = finances;
            report["state_sha256"] = json!(digest(&bytes));
            report["canonical_bytes"] = json!(bytes.len());
            if let Some((id, prior_membership, prior)) = &reference {
                require!(
                    applied == *id && membership == *prior_membership && &bytes == prior,
                    "copies differ in full committed LogId, membership or canonical State"
                );
            } else {
                reference = Some((applied, membership, bytes));
            }
            verify_audit(&dir.join(fixture_copy::AUDIT), &sm, &mut report)?;
        }
        copies.push(report);
    }
    let verified = !raw && copies.iter().all(|r| r["audit_complete"] == true);
    Ok(
        json!({"schema_version":2,"verified":verified,"proof":match args.proof {Mode::Raw=>"raw",Mode::Clean=>"clean",Mode::Recovered(_)=>"recovered",Mode::Legacy=>unreachable!()},
        "scope":"stopped segmented fixture; no independent observation of quorum or voter provenance",
        "supplied_quorum_log_id":match args.proof { Mode::Recovered(id)=>Some(id), _=>None },
        "ledgers":client.map(|(c,_,_)|c.sources),"copies":copies}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn raw_keeps_audit_ahead_and_client_outcomes_unclassified() {
        use openraft::{
            storage::{RaftLogStorage, RaftLogStorageExt},
            Entry, EntryPayload, Vote,
        };
        use relia_store::SegmentedMode;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let sm = open_snapshot(root).unwrap();
        let logs =
            SegmentedLogStore::open_fixture(root, demo_shard().get(), &sm, SegmentedMode::Strict)
                .unwrap();
        let mut writer = logs.clone();
        let leader = openraft::CommittedLeaderId::new(3, 2);
        let tip = LogId::new(openraft::CommittedLeaderId::default(), 0);
        writer.save_vote(&Vote::new_committed(3, 2)).await.unwrap();
        writer
            .blocking_append(
                [tip, LogId::new(leader, 1)]
                    .into_iter()
                    .map(|log_id| Entry {
                        log_id,
                        payload: EntryPayload::Blank,
                    }),
            )
            .await
            .unwrap();
        writer.save_committed(Some(tip)).await.unwrap();
        logs.shutdown_unclean().await.unwrap();
        drop((writer, logs));
        let audit_dir = root.join(fixture_copy::AUDIT);
        {
            let audit = ComplianceStore::open(&audit_dir, 365).unwrap();
            audit
                .append_committed_deals(super::super::tests::state().deals.values())
                .unwrap();
        }
        let head = fs::read(audit_dir.join("audit.head")).unwrap();
        let args = Args::parse(
            ["--proof", "raw", "--data", root.to_str().unwrap()]
                .into_iter()
                .map(str::to_owned),
        )
        .unwrap();
        let report = run(args).await.unwrap();
        let copy = &report["copies"][0];
        assert_eq!(report["verified"], false);
        assert_eq!(copy["proven_committed_lower_bound"], json!(tip));
        assert_eq!(copy["unclassified_suffix"]["first_index"], 1);
        assert_eq!(
            copy["unclassified_suffix"]["last_log_id"],
            json!(LogId::new(leader, 1))
        );
        assert!(copy.get("rows").is_none() && copy.get("audit_complete").is_none());
        assert_eq!(fs::read(audit_dir.join("audit.head")).unwrap(), head);
    }

    #[test]
    fn tip_needs_clean_marker_and_complete_quorum_identity() {
        let id =
            |term, node, index| LogId::new(openraft::CommittedLeaderId::new(term, node), index);
        let tip = id(2, 3, 10);
        assert!(exact_tip(Mode::Clean, false, Some(tip)).is_err());
        assert!(exact_tip(Mode::Clean, true, None).is_err());
        for wrong in [id(1, 3, 10), id(2, 1, 10), id(2, 3, 9)] {
            assert!(exact_tip(Mode::Recovered(wrong), true, Some(tip)).is_err());
        }
        assert_eq!(
            exact_tip(Mode::Recovered(tip), true, Some(tip)).unwrap(),
            tip
        );
    }
}
