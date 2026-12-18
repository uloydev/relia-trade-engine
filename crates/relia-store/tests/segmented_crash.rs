//! Local store flushes are not client ACKs. No quorum or network in these fixtures.
#![cfg(all(target_os = "linux", feature = "segmented-fixture"))]

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::fs::FileExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use openraft::storage::{
    RaftLogReader, RaftLogStorage, RaftLogStorageExt, RaftStateMachine, StorageHelper,
};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, RaftSnapshotBuilder, Vote};
use relia_core::{CommandEnvelope, State, COMMAND_VERSION};
use relia_store::{
    fixture_replay_entry, CoreStateMachine, LogCommand, ReliaRaftConfig, SegmentedLogStore,
    SegmentedMode,
};
use relia_types::{GroupId, ShardId, TenantId};

type Record = Entry<ReliaRaftConfig>;
const MODE: SegmentedMode = SegmentedMode::Piggyback;
const CHILD: &str = "RELIA_SEGMENTED_CRASH_CHILD";

fn open(root: &Path) -> (CoreStateMachine, SegmentedLogStore) {
    let initial = State::new(ShardId::new(0));
    let sm = CoreStateMachine::open(root, 0, initial.clone(), None).unwrap();
    let log = SegmentedLogStore::open_fixture(root, 0, &sm, MODE).unwrap();
    (
        sm.with_segmented_snapshot_replay(log.clone(), initial)
            .unwrap(),
        log,
    )
}

fn genesis() -> Record {
    Entry::default()
}

fn account(index: u64, term: u64, node: u64, key: &str) -> Record {
    let cmd = CommandEnvelope {
        v: COMMAND_VERSION,
        command_id: key.into(),
        idempotency_key: key.into(),
        tenant_id: TenantId::new(1),
        shard_id: ShardId::new(0),
        account_id: None,
        issued_at_micros: index,
        payload: relia_core::Command::OpenAccount {
            currency: "USD".into(),
            leverage: 100,
            group_id: GroupId::new(1),
        },
    };
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(term, node), index),
        payload: EntryPayload::Normal(LogCommand::new(index, term, cmd).encode().unwrap()),
    }
}

fn prefix() -> Record {
    account(1, 3, 7, "prefix")
}
fn suffix() -> Record {
    account(2, 3, 7, "unclassified")
}

async fn seed(log: &mut SegmentedLogStore) {
    log.save_vote(&Vote::new_committed(3, 7)).await.unwrap();
    log.blocking_append([genesis(), prefix()]).await.unwrap();
    log.save_committed(Some(prefix().log_id)).await.unwrap();
}

#[tokio::test]
#[ignore = "spawned only by sigkill_preserves_snapshot_and_unclassified_suffix"]
async fn crash_child() {
    if env::var_os(CHILD).as_deref() != Some("1".as_ref()) {
        return;
    }
    // create_dir, not create_dir_all: never use a pre-existing fixture here.
    fs::create_dir("candidate").unwrap();
    let (mut sm, mut log) = open(Path::new("candidate"));
    seed(&mut log).await;
    sm.apply([genesis(), prefix()]).await.unwrap();
    assert_eq!(
        sm.build_snapshot().await.unwrap().meta.last_log_id,
        Some(prefix().log_id)
    );
    log.purge(prefix().log_id).await.unwrap();
    log.blocking_append([suffix()]).await.unwrap();
    File::create_new("append-synced").unwrap();
    // SIGKILL comes from the parent. EOF also releases the child if the parent dies.
    let _ = io::stdin().read(&mut [0]).unwrap();
}

struct Reap(Child);

impl Drop for Reap {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn sigkill_preserves_snapshot_and_unclassified_suffix() {
    let scratch = tempfile::tempdir().unwrap();
    let mut child = Reap(
        Command::new(env::current_exe().unwrap())
            .current_dir(scratch.path())
            .env_clear()
            .env(CHILD, "1")
            .args(["--ignored", "--exact", "crash_child", "--nocapture"])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    while !scratch.path().join("append-synced").exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "child exited before synced append"
        );
        assert!(
            Instant::now() < deadline,
            "child never reached synced append"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));

    let root = scratch.path().join("candidate");
    let cut = Some(prefix().log_id);
    let raw = SegmentedLogStore::inspect_fixture(&root, 0, cut).unwrap();
    assert!(!raw.clean);
    assert_eq!(raw.committed, cut);
    assert_eq!(raw.persisted_hint, cut);
    assert_eq!(raw.last_log_id, Some(suffix().log_id));
    assert_eq!(raw.entries.len(), 1);
    assert_eq!(
        fixture_replay_entry(raw.entries[0].clone()).unwrap(),
        suffix()
    );

    let (mut sm, mut log) = open(&root);
    StorageHelper::new(&mut log, &mut sm)
        .get_initial_state()
        .await
        .unwrap();
    assert_eq!(sm.applied().unwrap().0, cut);
    assert_eq!(sm.snapshot_view().accounts.len(), 1);
    assert_eq!(log.get_log_state().await.unwrap().last_purged_log_id, cut);
    assert_eq!(
        log.read_vote().await.unwrap(),
        Some(Vote::new_committed(3, 7))
    );
    let replacement = account(2, 4, 8, "replacement");
    log.save_vote(&Vote::new_committed(4, 8)).await.unwrap();
    log.truncate(suffix().log_id).await.unwrap();
    log.blocking_append([replacement.clone()]).await.unwrap();
    log.save_committed(Some(replacement.log_id)).await.unwrap();
    sm.apply([replacement.clone()]).await.unwrap();
    let expected_state = sm.snapshot_view();
    log.shutdown(sm.applied().unwrap().0).await.unwrap();

    let clean = SegmentedLogStore::inspect_fixture(&root, 0, cut).unwrap();
    assert!(clean.clean);
    assert_eq!(clean.committed, Some(replacement.log_id));
    assert_eq!(clean.persisted_hint, clean.committed);
    assert_eq!(clean.last_log_id, clean.committed);
    assert_eq!(clean.meta.vote(), Some((4, 8, true)));
    let (mut sm, mut log) = open(&root);
    StorageHelper::new(&mut log, &mut sm)
        .get_initial_state()
        .await
        .unwrap();
    assert_eq!(log.try_get_log_entries(2..).await.unwrap(), [replacement]);
    assert_eq!(sm.applied().unwrap().0, clean.committed);
    assert_eq!(sm.snapshot_view().accounts.len(), 2);
    assert_eq!(sm.snapshot_view(), expected_state);
    log.shutdown_unclean().await.unwrap();
    assert!(
        !SegmentedLogStore::inspect_fixture(&root, 0, cut)
            .unwrap()
            .clean
    );
}

#[tokio::test]
async fn unsynced_tail_page_loss_never_extends_the_proven_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let (_, mut log) = open(dir.path());
    seed(&mut log).await;
    log.shutdown_unclean().await.unwrap(); // force the hint and join preallocation
    let (_, mut log) = open(dir.path());
    let epoch = File::options()
        .read(true)
        .write(true)
        .open(dir.path().join("wal.log/segments/epoch-0000000000000001"))
        .unwrap();
    let offsets = [0, epoch.metadata().unwrap().len() - 4096];
    let read_pages = || {
        offsets.map(|at| {
            let mut page = [0; 4096];
            epoch.read_exact_at(&mut page, at).unwrap();
            page
        })
    };
    let prefix_only = read_pages();
    log.blocking_append([suffix()]).await.unwrap();
    let suffix_synced = read_pages();
    log.save_committed(Some(suffix().log_id)).await.unwrap();
    log.shutdown_unclean().await.unwrap();
    let hint_synced = read_pages();

    // Independently keep/drop data and witness pages before each modeled fdatasync.
    // These are real before/after reference images, not observations inside a syscall.
    for (hint_flush, before, after) in [
        (false, &prefix_only, &suffix_synced),
        (true, &suffix_synced, &hint_synced),
    ] {
        assert!(before.iter().zip(after).all(|(a, b)| a != b));
        for mask in 0..4 {
            for (i, at) in offsets.iter().enumerate() {
                let survived = mask & (1 << i) != 0;
                epoch
                    .write_all_at(if survived { &after[i] } else { &before[i] }, *at)
                    .unwrap();
            }
            epoch.sync_data().unwrap();
            let raw = SegmentedLogStore::inspect_fixture(dir.path(), 0, None);
            if mask == 1 || mask == 2 {
                assert!(
                    matches!(raw, Err(relia_store::StoreError::CorruptLog(_))),
                    "hint_flush={hint_flush}, mask={mask}: {raw:?}"
                );
                continue;
            }
            let raw = raw.unwrap();
            assert!(!raw.clean);
            let cut = if hint_flush && mask == 3 {
                suffix()
            } else {
                prefix()
            };
            assert_eq!(raw.committed, Some(cut.log_id));
            assert_eq!(raw.persisted_hint, raw.committed);
            let mut expected = vec![genesis(), prefix()];
            if hint_flush || mask == 3 {
                expected.push(suffix());
            }
            assert_eq!(raw.last_log_id, expected.last().map(|e| e.log_id));
            assert_eq!(
                raw.entries
                    .into_iter()
                    .map(|e| fixture_replay_entry(e).unwrap())
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
}

fn tree(root: &Path, path: &Path, entries: &mut BTreeMap<PathBuf, Option<blake3::Hash>>) {
    for e in path.read_dir().unwrap() {
        let e = e.unwrap();
        let path = e.path();
        let relative = path.strip_prefix(root).unwrap().to_path_buf();
        let ty = e.file_type().unwrap();
        if ty.is_dir() {
            entries.insert(relative, None);
            tree(root, &path, entries);
        } else {
            assert!(ty.is_file(), "unexpected special file {path:?}");
            let hash = blake3::Hasher::new()
                .update_reader(File::open(&path).unwrap())
                .unwrap()
                .finalize();
            entries.insert(relative, Some(hash));
        }
    }
}

#[tokio::test]
#[ignore = "requires RELIA_FROZEN_NODE, sha256sum and strace --kill-on-exit"]
async fn frozen_control_refuses_candidate_without_modifying_bytes() {
    const SHA: &str = "84d39ccc320040200b029987ddbe98fb95d987bca8a1c98319c84e017cf4de14";
    let Some(binary) = env::var_os("RELIA_FROZEN_NODE") else {
        eprintln!("skipped: RELIA_FROZEN_NODE unset");
        return;
    };
    let binary = fs::canonicalize(binary).unwrap();
    let digest = Command::new("sha256sum")
        .arg("--")
        .arg(&binary)
        .output()
        .unwrap();
    assert!(digest.status.success());
    assert_eq!(
        String::from_utf8_lossy(&digest.stdout)
            .split_whitespace()
            .next(),
        Some(SHA)
    );

    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path().join("candidate");
    fs::create_dir(&root).unwrap();
    let (mut sm, mut log) = open(&root);
    seed(&mut log).await;
    sm.apply([genesis(), prefix()]).await.unwrap();
    log.shutdown(sm.applied().unwrap().0).await.unwrap();
    assert!(
        SegmentedLogStore::inspect_fixture(&root, 0, None)
            .unwrap()
            .clean
    );

    let mut before = BTreeMap::new();
    tree(&root, &root, &mut before);
    let wal = root.join("wal.log");
    assert!(wal.is_dir());
    let trace = scratch.path().join("trace");
    let stderr = scratch.path().join("stderr");
    let seed_file = scratch.path().join("seed.json");
    let mut child = Reap(
        Command::new("strace")
            .args([
                "--kill-on-exit",
                "-f",
                "-qq",
                "-y",
                "-Z",
                "-e",
                "trace=read,openat",
                "-P",
            ])
            .arg(&wal)
            .arg("-o")
            .arg(&trace)
            .arg("--")
            .arg(&binary)
            .current_dir(scratch.path())
            .env_clear()
            .env("RELIA_BIND", "127.0.0.1:0")
            .env("RELIA_SEED_FILE", &seed_file)
            .env("RELIA_DATA_DIR", &root)
            .env("TOKIO_WORKER_THREADS", "2")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(File::create_new(&stderr).unwrap())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "frozen node did not refuse candidate at startup"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut after = BTreeMap::new();
    tree(&root, &root, &mut after);
    assert_eq!(before, after, "frozen node changed candidate tree");
    let stderr = fs::read_to_string(stderr).unwrap();
    assert_eq!(status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("Is a directory"), "{stderr}");
    assert!(
        seed_file.is_file(),
        "old node never initialized external seed"
    );
    let trace = fs::read_to_string(trace).unwrap();
    let evidence = trace
        .lines()
        .find(|s| s.contains(wal.to_str().unwrap()) && s.contains("= -1 EISDIR"))
        .unwrap_or_else(|| panic!("no EISDIR on wal.log: {trace}"));
    eprintln!("frozen sha256={SHA} status={status}; {evidence}; {} file hashes and {} directories unchanged", before.values().flatten().count(), before.values().filter(|v| v.is_none()).count());
}
