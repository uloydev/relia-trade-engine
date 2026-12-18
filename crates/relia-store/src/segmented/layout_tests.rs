use super::*;
use relia_core::State;
use relia_types::ShardId;

fn machine(root: &Path) -> CoreStateMachine {
    CoreStateMachine::open(root, 0, State::new(ShardId::new(0)), None).unwrap()
}

#[test]
fn initialization_never_adopts_nonempty_or_legacy_root() {
    for name in ["wal.log", "wal.meta", "demo-seed.json", "unrecognized"] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(name);
        fs::write(&path, b"sentinel").unwrap();
        let sm = machine(tmp.path());
        assert!(
            SegmentedLogStore::open_fixture(tmp.path(), 0, &sm, SegmentedMode::Strict).is_err()
        );
        assert_eq!(fs::read(path).unwrap(), b"sentinel");
        assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 1);
    }
}

#[tokio::test]
async fn root_lock_arm_identity_and_marker_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let sm = machine(root);
    let open = |mode| SegmentedLogStore::open_fixture(root, 0, &sm, mode);
    let store = open(SegmentedMode::Strict).unwrap();
    assert!(open(SegmentedMode::Strict).is_err());
    assert!(SegmentedLogStore::inspect_fixture(root, 0, None).is_err());
    store.shutdown(None).await.unwrap();
    assert!(
        SegmentedLogStore::inspect_fixture(root, 0, None)
            .unwrap()
            .clean
    );
    assert!(open(SegmentedMode::Piggyback).is_err());
    assert!(SegmentedLogStore::inspect_fixture(root, 1, None).is_err());
    assert!(root.join("wal.log/clean").exists());
    open(SegmentedMode::Strict)
        .unwrap()
        .shutdown_unclean()
        .await
        .unwrap();
    assert!(
        !SegmentedLogStore::inspect_fixture(root, 0, None)
            .unwrap()
            .clean
    );

    fs::write(root.join("wal.meta"), b"mixed").unwrap();
    assert!(open(SegmentedMode::Strict).is_err());
    fs::remove_file(root.join("wal.meta")).unwrap();
    let marker = root.join("wal.log/identity");
    let mut wrong = identity(0, SegmentedMode::Strict);
    wrong[4] = 1;
    let crc = crc32c::crc32c(&wrong[..12]);
    wrong[12..].copy_from_slice(&crc.to_le_bytes());
    fs::write(&marker, wrong).unwrap();
    assert!(open(SegmentedMode::Strict).is_err());
    assert_eq!(fs::read(marker).unwrap(), wrong);
}
