use super::super::journal::Event;
use super::*;
use openraft::{CommittedLeaderId, EntryPayload};
use std::time::Duration;

fn replay_event(state: &mut LogicalState, event: Event<'_>) -> Result<(), StoreError> {
    match event {
        Event::Base(bytes) => state.load_checkpoint(bytes),
        Event::Record(bytes) => state.replay(bytes),
    }
}

fn id(i: u64) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(2, 3), i)
}
fn record(i: u64) -> Record {
    Record::Entry(Entry {
        log_id: id(i),
        payload: EntryPayload::Blank,
    })
}
fn fixture(mode: CommitMode) -> (tempfile::TempDir, Writer) {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::create(dir.path(), 7).unwrap();
    let w = Writer::start(
        journal,
        LogicalState::default(),
        mode,
        File::open(dir.path()).unwrap(),
    )
    .unwrap();
    (dir, w)
}
async fn append_records(w: &Writer, records: Vec<Record>) {
    let bytes = records.iter().map(|r| r.charge().unwrap()).sum();
    let rx = w
        .enqueue(Op::Append(records), bytes, Callback::default())
        .await
        .unwrap();
    w.wait(rx).await.unwrap();
}

#[test]
fn replay_rejects_gaps_regressions_conflicts_and_ambiguous_bytes() {
    let mut s = LogicalState::default();
    for r in [
        Record::Hint(None),
        record(0),
        record(1),
        record(2),
        Record::Hint(Some(id(1))),
    ] {
        s.replay(&r.encode().unwrap()).unwrap();
    }
    let wrong = LogId::new(CommittedLeaderId::new(2, 9), 2);
    for invalid in [
        record(4),
        Record::Hint(Some(wrong)),
        Record::Hint(Some(id(0))),
        Record::Hint(None),
        Record::Hint(Some(id(3))),
        Record::Truncate(id(1)),
        Record::Truncate(wrong),
        Record::Purge {
            boundary: id(2),
            snapshot: id(1),
        },
    ] {
        assert!(s.replay(&invalid.encode().unwrap()).is_err());
    }
    let mut trailing = record(3).encode().unwrap();
    trailing.push(0);
    assert!(s.replay(&trailing).is_err());
    assert!(s.replay(&[2, 0]).is_err());
    assert!(s.protect_snapshot(Some(wrong)).is_err());
    s.protect_snapshot(Some(id(2))).unwrap();
    assert!(s.validate(&Record::Truncate(id(2))).is_err());
    assert_eq!(s.persisted_hint(), Some(id(1)));
}

#[tokio::test]
async fn idle_sync_failure_revokes_all_handles_and_joins_without_shutdown_marker() {
    let (_dir, w) = fixture(CommitMode::Piggyback);
    let other = w.clone();
    let mut failure = w.failure();
    append_records(&w, vec![record(0)]).await;
    w.shared.fail_hint_sync.store(true, Ordering::Release);
    w.hint(Some(id(0))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), failure.wait_for(|v| v.is_some()))
        .await
        .unwrap()
        .unwrap();
    assert!(other.read_entries(..).is_err());
    assert!(other.vote(Vote::new(3, 1)).await.is_err());
    assert!(w.shutdown().await.is_err());
}

#[tokio::test]
async fn replay_counts_hints_without_classifying_durable_suffix_as_committed() {
    for mode in [CommitMode::Strict, CommitMode::Piggyback] {
        let (dir, w) = fixture(mode);
        w.hint(None).await.unwrap();
        w.vote(Vote::new_committed(2, 3)).await.unwrap();
        append_records(&w, vec![record(0), record(1), record(2)]).await;
        w.hint(Some(id(0))).await.unwrap();
        if mode == CommitMode::Strict {
            assert_eq!(w.persisted_hint().unwrap(), Some(id(0)));
        }
        w.hint(Some(id(1))).await.unwrap();
        w.barrier(Some(id(1))).await.unwrap();
        w.truncate(id(2)).await.unwrap();
        let replacement = LogId::new(CommittedLeaderId::new(3, 2), 2);
        append_records(
            &w,
            vec![Record::Entry(Entry {
                log_id: replacement,
                payload: EntryPayload::Normal(vec![1, 2, 3]),
            })],
        )
        .await;
        w.purge(id(0), id(1)).await.unwrap();
        w.shutdown().await.unwrap();
        let mut state = LogicalState::default();
        Journal::inspect(dir.path(), 7, |event| replay_event(&mut state, event)).unwrap();
        assert_eq!(state.persisted_hint(), Some(id(1)));
        assert_eq!(state.read_vote(), Some(Vote::new_committed(2, 3)));
        assert_eq!(state.log_state().last_log_id, Some(replacement));
        assert_eq!(state.log_state().last_purged_log_id, Some(id(0)));
        assert_eq!(state.entries.len(), 2);
    }
}

#[tokio::test]
async fn outstanding_completions_charge_count_and_bytes_even_after_sync() {
    let (_dir, w) = fixture(CommitMode::Piggyback);
    let big = w
        .enqueue(Op::Barrier(None), MAX_RECORD, Callback::default())
        .await
        .unwrap();
    let blocked = w.submit(Op::Barrier(None));
    tokio::pin!(blocked);
    assert!(tokio::time::timeout(Duration::from_millis(5), &mut blocked)
        .await
        .is_err());
    w.wait(big).await.unwrap();
    blocked.await.unwrap();
    let mut outstanding = Vec::new();
    for _ in 0..MAX_OPS {
        outstanding.push(
            w.enqueue(Op::Barrier(None), 64, Callback::default())
                .await
                .unwrap(),
        );
    }
    let vote = w.vote(Vote::new(10, 1));
    tokio::pin!(vote);
    assert!(tokio::time::timeout(Duration::from_millis(5), &mut vote)
        .await
        .is_err());
    drop(outstanding);
    vote.await.unwrap();
    w.shutdown().await.unwrap();
}

#[test]
fn logical_max_payload_round_trip_and_oversize_rejection() {
    let max = crate::wal::MAX_FRAME_PAYLOAD as usize;
    let mut bytes = vec![42; max];
    bytes.push(99);
    let mut r = Record::Entry(Entry {
        log_id: id(0),
        payload: EntryPayload::Normal(bytes),
    });
    assert!(matches!(r.charge(), Err(StoreError::FrameTooLarge(_))));
    if let Record::Entry(Entry {
        payload: EntryPayload::Normal(bytes),
        ..
    }) = &mut r
    {
        bytes.pop();
    }
    assert_eq!(r.charge().unwrap(), MAX_RECORD);
    let encoded = r.encode().unwrap();
    drop(r);
    assert!(encoded.len() > max && encoded.len() <= MAX_RECORD);
    let mut s = LogicalState::default();
    s.replay(&encoded).unwrap();
    assert!(
        matches!(&s.entries[0].payload,EntryPayload::Normal(v) if v.len()==max && v.iter().all(|b|*b==42))
    );
}

#[tokio::test]
async fn worker_panic_fails_empty_append_and_join_without_hanging_waiters() {
    let (_dir, w) = fixture(CommitMode::Strict);
    let other = w.clone();
    tokio::time::timeout(Duration::from_secs(3), async {
        let (crash, empty) =
            tokio::join!(biased; w.submit(Op::Panic),other.submit(Op::Append(vec![])));
        assert!(crash.is_err());
        assert!(empty.is_err());
        assert!(other.read_entries(..).is_err());
        assert!(other.shutdown().await.is_err());
    })
    .await
    .unwrap();
}

fn install(cut: LogId<u64>) -> InstallIntent {
    InstallIntent {
        old: None,
        new: SnapshotStamp {
            cut: Some(cut),
            digest: [42; 32],
        },
    }
}

#[test]
fn install_resolution_orders_controls_and_preserves_only_compatible_suffix() {
    let other = |index| LogId::new(CommittedLeaderId::new(3, 1), index);
    for (cut, known, retain, expected_hint) in [
        (id(2), id(3), 1, id(3)),
        (other(2), id(1), 0, other(2)),
        (other(8), id(1), 0, other(8)),
    ] {
        let mut st = LogicalState::default();
        let vote = Vote::new_committed(4, 1);
        for r in [
            Record::Vote(vote),
            record(0),
            record(1),
            record(2),
            record(3),
            Record::Hint(Some(known)),
        ] {
            st.replay(&r.encode().unwrap()).unwrap();
        }
        assert!(st
            .replay(&Record::InstallResolve(true).encode().unwrap())
            .is_err());
        assert!(st
            .replay(
                &Record::InstallPrepare(install(other(known.index)))
                    .encode()
                    .unwrap()
            )
            .is_err());
        let intent = install(cut);
        let prepare = Record::InstallPrepare(intent).encode().unwrap();
        st.replay(&prepare).unwrap();
        for r in [
            record(4),
            Record::Vote(vote),
            Record::Hint(Some(known)),
            Record::Truncate(id(3)),
            Record::Purge {
                boundary: id(0),
                snapshot: known,
            },
            Record::InstallPrepare(intent),
        ] {
            assert!(st.replay(&r.encode().unwrap()).is_err());
        }
        st.resolve_install_in_memory(false).unwrap();
        assert_eq!(st.entries.len(), 4);
        assert_eq!(st.last_installed(), None);
        st.replay(&prepare).unwrap();
        st.replay(&Record::InstallResolve(true).encode().unwrap())
            .unwrap();
        assert_eq!(st.entries.len(), retain);
        assert_eq!(st.read_vote(), Some(vote));
        assert_eq!(st.known, Some(expected_hint));
        assert_eq!(st.persisted_hint(), st.known);
        assert_eq!(st.log_state().last_purged_log_id, Some(cut));
        assert_eq!(st.last_installed(), Some(intent.new));
        assert_eq!(st.pending_install(), None);
        let mut later = install(other(12));
        assert!(st.validate(&Record::InstallPrepare(later)).is_err());
        later.old = Some(SnapshotStamp {
            digest: [0; 32],
            ..intent.new
        });
        assert!(st.validate(&Record::InstallPrepare(later)).is_err());
        later.old = Some(intent.new);
        st.validate(&Record::InstallPrepare(later)).unwrap();
    }
}

#[tokio::test]
async fn cancelled_install_waiter_cannot_overtake_publication_or_drop_resolve() {
    let (dir, w) = fixture(CommitMode::Piggyback);
    append_records(&w, vec![record(0)]).await;
    w.hint(Some(id(0))).await.unwrap();
    let (ready, entered) = oneshot::channel();
    let (release, gate) = mpsc::sync_channel(1);
    let intent = install(id(5));
    let handle = w.clone();
    let installer = tokio::spawn(async move {
        handle
            .install_snapshot(intent, move || {
                let _ = ready.send(());
                gate.recv_timeout(Duration::from_secs(3))
                    .map_err(|_| bad("publish gate timed out"))?;
                Ok(())
            })
            .await
    });
    entered.await.unwrap();
    installer.abort();
    assert!(installer.await.unwrap_err().is_cancelled());
    assert!(w.log_state().is_err());
    let vote = w.vote(Vote::new(7, 2));
    tokio::pin!(vote);
    assert!(tokio::time::timeout(Duration::from_millis(5), &mut vote)
        .await
        .is_err());
    release.try_send(()).unwrap();
    vote.await.unwrap();
    append_records(&w, vec![record(6)]).await;
    w.shutdown().await.unwrap();
    let mut st = LogicalState::default();
    Journal::inspect(dir.path(), 7, |event| replay_event(&mut st, event)).unwrap();
    assert_eq!(st.last_installed(), Some(intent.new));
    assert_eq!(st.pending_install(), None);
    assert_eq!(st.persisted_hint(), Some(id(5)));
    assert_eq!(st.log_state().last_log_id, Some(id(6)));
}

#[tokio::test]
async fn publication_failure_and_panic_leave_only_prepared_install_for_recovery() {
    for panics in [false, true] {
        let (dir, w) = fixture(CommitMode::Piggyback);
        append_records(&w, vec![record(0)]).await;
        w.hint(Some(id(0))).await.unwrap();
        let intent = install(id(8));
        let result = w
            .install_snapshot(intent, move || {
                if panics {
                    panic!("injected snapshot publisher panic");
                }
                Err(StoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "injected short snapshot write",
                )))
            })
            .await;
        assert!(result.is_err());
        assert!(w.log_state().is_err());
        assert!(w.shutdown().await.is_err());
        let mut st = LogicalState::default();
        let mut j = Journal::recover(dir.path(), 7, |event| replay_event(&mut st, event)).unwrap();
        assert_eq!(st.pending_install(), Some(intent));
        assert_eq!(st.persisted_hint(), Some(id(0)));
        // Recovery policy belongs to the root: model an old file or a published new file.
        st.resolve_install(&mut j, panics).unwrap();
        j.finish().unwrap();
        drop(j);
        let mut checked = LogicalState::default();
        Journal::inspect(dir.path(), 7, |event| replay_event(&mut checked, event)).unwrap();
        assert_eq!(checked.pending_install(), None);
        assert_eq!(checked.last_installed(), panics.then_some(intent.new));
        assert_eq!(
            checked.persisted_hint(),
            Some(if panics { id(8) } else { id(0) })
        );
    }
}

#[tokio::test]
async fn published_snapshot_never_completes_if_failure_precedes_resolve() {
    use std::io::Write;
    let (dir, w) = fixture(CommitMode::Strict);
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("new");
    let body = b"published test snapshot";
    let intent = InstallIntent {
        old: None,
        new: SnapshotStamp::new(Some(id(9)), body),
    };
    let failure = w.shared.failure.clone();
    let mut file = File::create(&path).unwrap();
    let parent_fd = File::open(parent.path()).unwrap();
    assert!(w
        .install_snapshot(intent, move || {
            file.write_all(body)?;
            file.sync_all()?;
            parent_fd.sync_all()?;
            failure.send_replace(Some("allocator failed after publish".into()));
            Ok(())
        })
        .await
        .is_err());
    assert!(w.shutdown().await.is_err());
    let mut st = LogicalState::default();
    let mut j = Journal::recover(dir.path(), 7, |event| replay_event(&mut st, event)).unwrap();
    assert_eq!(st.pending_install(), Some(intent));
    assert_eq!(st.persisted_hint(), None);
    assert_eq!(
        SnapshotStamp::new(Some(id(9)), &std::fs::read(path).unwrap()),
        intent.new
    );
    st.resolve_install(&mut j, true).unwrap();
    j.finish().unwrap();
    drop(j);
    let mut st = LogicalState::default();
    Journal::inspect(dir.path(), 7, |event| replay_event(&mut st, event)).unwrap();
    assert_eq!(st.last_installed(), Some(intent.new));
    assert_eq!(st.persisted_hint(), Some(id(9)));
}

#[tokio::test]
async fn purge_checkpoints_and_reclaims_old_epochs() {
    let (dir, w) = fixture(CommitMode::Piggyback);
    append_records(&w, vec![record(0), record(1), record(2)]).await;
    w.hint(Some(id(2))).await.unwrap();
    w.purge(id(1), id(2)).await.unwrap();
    assert!(dir.path().join("checkpoint").exists());
    assert!(!dir.path().join("epoch-0000000000000001").exists());
    w.shutdown().await.unwrap();
    let mut st = LogicalState::default();
    Journal::inspect(dir.path(), 7, |event| replay_event(&mut st, event)).unwrap();
    assert_eq!(st.persisted_hint(), Some(id(2)));
    assert_eq!(st.log_state().last_purged_log_id, Some(id(1)));
    assert_eq!(st.log_state().last_log_id, Some(id(2)));
    assert_eq!(st.entries.len(), 1);
    assert_eq!(st.entries.front().unwrap().log_id, id(2));
}

#[tokio::test]
async fn purge_reclaims_past_a_pinned_snapshot_and_pin_replay_stays_validated() {
    let (dir, w) = fixture(CommitMode::Piggyback);
    append_records(&w, vec![record(0), record(1), record(2)]).await;
    w.hint(Some(id(2))).await.unwrap();
    let pin = w.pin_snapshot(id(2)).await.unwrap();
    w.purge(id(1), id(2)).await.unwrap();
    assert!(dir.path().join("checkpoint").exists());
    assert!(!dir.path().join("epoch-0000000000000001").exists());
    let mut pinned = LogicalState::default();
    pin.replay(|event| replay_event(&mut pinned, event))
        .unwrap();
    assert_eq!(
        pinned
            .read_entries(..)
            .iter()
            .map(|e| e.log_id)
            .collect::<Vec<_>>(),
        vec![id(0), id(1), id(2)]
    );
    assert_eq!(pinned.persisted_hint(), Some(id(2)));
    w.shutdown().await.unwrap();
    let mut st = LogicalState::default();
    Journal::inspect(dir.path(), 7, |event| replay_event(&mut st, event)).unwrap();
    assert_eq!(st.persisted_hint(), Some(id(2)));
    assert_eq!(st.log_state().last_purged_log_id, Some(id(1)));
    assert_eq!(st.entries.len(), 1);
    assert_eq!(st.entries.front().unwrap().log_id, id(2));
}

#[tokio::test]
async fn piggyback_hint_timeout_persists_without_a_later_append() {
    let (dir, w) = fixture(CommitMode::Piggyback);
    append_records(&w, vec![record(0)]).await;
    w.hint(Some(id(0))).await.unwrap();
    assert_eq!(w.persisted_hint().unwrap(), None);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(w.persisted_hint().unwrap(), Some(id(0)));
    w.shutdown().await.unwrap();
    let mut st = LogicalState::default();
    Journal::inspect(dir.path(), 7, |event| replay_event(&mut st, event)).unwrap();
    assert_eq!(st.persisted_hint(), Some(id(0)));
}
