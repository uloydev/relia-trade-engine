use super::*;
use crate::segmented::{SegmentedLogStore, SegmentedMode};
use crate::{CoreStateMachine, ReliaRaftConfig};
use openraft::storage::{RaftLogStorage, RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{CommittedLeaderId, Entry, EntryPayload, Membership, Vote};
use relia_core::State;
use relia_types::ShardId;
use std::fs;

fn machine(root: &Path) -> CoreStateMachine {
    CoreStateMachine::open(root, 0, State::new(ShardId::new(0)), None).unwrap()
}

fn blank(index: u64) -> Entry<ReliaRaftConfig> {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(3, 1), index),
        payload: EntryPayload::Blank,
    }
}

async fn remote(members: [u64; 2]) -> (SnapshotStamp, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let mut sm = machine(dir.path());
    let mut entry = blank(1);
    entry.payload = EntryPayload::Membership(Membership::new(vec![members.into()], None));
    sm.apply([blank(0), entry]).await.unwrap();
    let snap = sm.build_snapshot().await.unwrap();
    (
        SnapshotStamp::new(snap.meta.last_log_id, &snap.snapshot.into_inner()),
        fs::read(dir.path().join("snapshot.bin")).unwrap(),
    )
}

fn replay(root: &Path) -> LogicalState {
    let mut st = LogicalState::default();
    Journal::inspect(&root.join("wal.log/segments"), 0, |event| match event {
        super::super::journal::Event::Base(bytes) => st.load_checkpoint(bytes),
        super::super::journal::Event::Record(bytes) => st.replay(bytes),
    })
    .unwrap();
    st
}

#[tokio::test]
async fn unresolved_install_uses_only_matching_published_snapshot() {
    let (new, bytes) = remote([1, 2]).await;
    let (other, wrong_bytes) = remote([1, 4]).await;
    assert_eq!(new.cut, other.cut);
    assert_ne!(new.digest, other.digest);
    for image in ["old", "new", "wrong-body", "missing"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut sm = machine(root);
        let mut store =
            SegmentedLogStore::open_fixture(root, 0, &sm, SegmentedMode::Piggyback).unwrap();
        sm = sm
            .with_segmented_snapshot_replay(store.clone(), State::new(ShardId::new(0)))
            .unwrap();
        let base = blank(0);
        let cut = Some(base.log_id);
        store.save_vote(&Vote::new_committed(3, 1)).await.unwrap();
        store.blocking_append([base.clone()]).await.unwrap();
        store.save_committed(cut).await.unwrap();
        sm.apply([base]).await.unwrap();
        sm.build_snapshot().await.unwrap();
        let old = disk_stamp(root, cut).unwrap();
        let intent = InstallIntent { old, new };
        let dest = root.join("snapshot.bin");
        let next = if image == "wrong-body" {
            wrong_bytes.clone()
        } else {
            bytes.clone()
        };
        assert!(store
            .writer
            .install_snapshot(intent, move || {
                match image {
                    "new" | "wrong-body" => crate::meta::atomic_write(&dest, &next)?,
                    "missing" => fs::remove_file(dest)?,
                    _ => (),
                }
                Err(invalid("injected interruption before install resolution"))
            })
            .await
            .is_err());
        assert!(store.shutdown_unclean().await.is_err());
        drop((sm, store));

        assert_eq!(replay(root).pending_install(), Some(intent));
        let mut recovered = machine(root);
        let applied = recovered.applied().unwrap().0;
        let proof = SegmentedLogStore::inspect_fixture(root, 0, applied);
        assert_eq!(
            replay(root).pending_install(),
            Some(intent),
            "stopped reader may not resolve on disk"
        );
        let opened = SegmentedLogStore::open_fixture(root, 0, &recovered, SegmentedMode::Piggyback);
        if matches!(image, "wrong-body" | "missing") {
            assert!(proof.is_err());
            assert!(opened.is_err());
            assert_eq!(replay(root).pending_install(), Some(intent));
            continue;
        }
        let tip = if image == "new" { new.cut } else { cut };
        let proof = proof.unwrap();
        assert!(!proof.clean);
        assert_eq!(proof.committed, tip);
        let mut log = opened.unwrap();
        assert_eq!(log.read_committed().await.unwrap(), tip);
        assert_eq!(
            log.get_log_state().await.unwrap().last_purged_log_id,
            if image == "new" { tip } else { None }
        );
        assert_eq!(recovered.applied_state().await.unwrap().0, tip);
        log.shutdown(tip).await.unwrap();
        let state = replay(root);
        assert!(state.pending_install().is_none());
        assert_eq!(state.last_installed(), (image == "new").then_some(new));
        assert!(
            SegmentedLogStore::inspect_fixture(root, 0, tip)
                .unwrap()
                .clean
        );
    }
}
