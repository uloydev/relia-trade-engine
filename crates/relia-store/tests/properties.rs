use std::fs;

use proptest::prelude::*;
use relia_store::{RecordType, SnapshotManifest, SnapshotStore, Wal, WalEntry};
use relia_types::Seq;

#[derive(Debug, Clone)]
enum Op {
    Append(Vec<(u64, u8, Vec<u8>)>),
    Truncate(u64),
    Purge(u64),
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        5 => prop::collection::vec((any::<u64>(), 0u8..=3, prop::collection::vec(any::<u8>(), 1..=16)), 1..=3)
            .prop_map(Op::Append),
        2 => (1u64..=20).prop_map(Op::Truncate),
        2 => (1u64..=20).prop_map(Op::Purge),
    ]
}

fn record_type(tag: u8) -> RecordType {
    match tag % 4 {
        0 => RecordType::Command,
        1 => RecordType::Noop,
        2 => RecordType::Membership,
        _ => RecordType::SnapshotMarker,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn wal_operations_match_in_memory_reference_and_reopen(
        ops in prop::collection::vec(op_strategy(), 1..=30),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let mut wal = Wal::open(&path, 0).unwrap();
        let mut reference: Vec<WalEntry> = Vec::new();
        for op in ops {
            match op {
                Op::Append(entries) => {
                    let start = reference.last().map(|e| e.seq.get() + 1).unwrap_or(1);
                    let batch: Vec<WalEntry> = entries
                        .into_iter()
                        .enumerate()
                        .map(|(offset, (term, tag, payload))| {
                            WalEntry::new(
                                Seq::new(start + offset as u64),
                                term,
                                record_type(tag),
                                payload,
                            )
                        })
                        .collect();
                    wal.append_batch(&batch).unwrap();
                    reference.extend(batch);
                }
                Op::Truncate(seq) => {
                    let target = Seq::new(seq);
                    wal.truncate_from(target).unwrap();
                    reference.retain(|entry| entry.seq < target);
                }
                Op::Purge(seq) => {
                    let target = Seq::new(seq);
                    wal.purge_upto(target).unwrap();
                    reference.retain(|entry| entry.seq > target);
                }
            }
            prop_assert_eq!(wal.entries(), reference.as_slice());
        }
        drop(wal);
        let reopened = Wal::open(&path, 0).unwrap();
        prop_assert_eq!(reopened.entries(), reference.as_slice());
    }

    #[test]
    fn snapshot_round_trip_preserves_manifest_and_checksum(
        shard_id in any::<u32>(),
        schema in any::<u32>(),
        seq in any::<u64>(),
        index in any::<u64>(),
        term in any::<u64>(),
        hash in "[a-z0-9:]{1,32}",
        body in prop::collection::vec(any::<u8>(), 0..=256),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = SnapshotStore::new(dir.path());
        let manifest = SnapshotManifest::new(
            shard_id,
            schema,
            seq,
            index,
            term,
            hash,
            0,
            "none",
        );
        let written = store.write(manifest, &body).unwrap();
        let loaded = store.load().unwrap().unwrap();
        prop_assert_eq!(&loaded.manifest, &written);
        prop_assert_eq!(&loaded.body, &body);
        prop_assert_eq!(written.body_checksum, crc32c::crc32c(&body));
    }

    #[test]
    fn arbitrary_wal_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..=512)) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("arbitrary.log");
        fs::write(&path, &bytes).unwrap();
        let result = Wal::open(&path, 0);
        if let Ok(wal) = result {
            prop_assert_eq!(wal.len(), wal.entries().len());
        }
    }

    #[test]
    fn arbitrary_snapshot_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..=512)) {
        let dir = tempfile::tempdir().unwrap();
        let store = SnapshotStore::new(dir.path());
        fs::write(store.path(), &bytes).unwrap();
        let result = store.load();
        prop_assert!(result.is_ok() || result.is_err());
    }
}
