use std::ffi::OsStr;
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

fn node(root: &Path, selector: Option<&OsStr>, export: bool) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_relia-node"));
    cmd.env_clear()
        .env("RELIA_DATA_DIR", root)
        .env("RELIA_BIND", "127.0.0.1:0")
        // Fail even if a regression tries to start the legacy service.
        .env("RELIA_NODE_ID", "invalid")
        .env("RELIA_SEED_FILE", root.join("nested/demo-seed.json"));
    if let Some(value) = selector {
        cmd.env("RELIA_FIXTURE_WAL", value);
    }
    if export {
        cmd.arg("--audit-export");
    }
    cmd.output().unwrap()
}

#[test]
fn rejected_selector_neither_initializes_nor_exports() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("never-created");
    for (value, err) in [
        ("segmented-strict", "segmented fixture"),
        ("segmented-piggyback", "segmented fixture"),
        ("strict", "unknown RELIA_FIXTURE_WAL"),
        ("", "unknown RELIA_FIXTURE_WAL"),
    ] {
        for export in [false, true] {
            let result = node(&root, Some(OsStr::new(value)), export);
            assert!(!result.status.success());
            let stderr = String::from_utf8_lossy(&result.stderr);
            assert!(
                stderr.contains(err) || stderr.contains("requires a Linux segmented-fixture build"),
                "{value:?} {export}: {stderr}"
            );
            assert!(result.stdout.is_empty());
            assert!(!root.exists());
        }
    }
}

#[cfg(unix)]
#[test]
fn non_utf8_selector_is_not_unset() {
    use std::os::unix::ffi::OsStrExt;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("never-created");
    let result = node(&root, Some(OsStr::from_bytes(&[0xff])), false);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("unknown RELIA_FIXTURE_WAL"));
    assert!(!root.exists());
}

#[test]
fn directory_fence_blocks_seed_and_offline_audit_repair_even_without_selector() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let store =
        relia_node::compliance::ComplianceStore::open(root.join("compliance"), 2_555).unwrap();
    drop(store);
    assert!(node(root, None, true).status.success());

    fs::create_dir(root.join("wal.log")).unwrap();
    let sentinel = root.join("compliance/audit.head.tmp");
    fs::write(&sentinel, b"do not repair").unwrap();
    for export in [true, false] {
        let result = node(root, None, export);
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("cannot be opened or exported"));
        assert!(result.stdout.is_empty());
        assert_eq!(fs::read(&sentinel).unwrap(), b"do not repair");
        assert!(!root.join("nested").exists());
        assert!(!root.join("wal.meta").exists());
    }
}
