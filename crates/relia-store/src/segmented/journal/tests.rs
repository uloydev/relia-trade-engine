use std::fs::OpenOptions;

use super::*;

fn damage(dir: &Path, epoch: u64, at: usize, bytes: &[u8]) {
    let file = OpenOptions::new()
        .write(true)
        .open(dir.join(epoch_name(epoch)))
        .unwrap();
    file.write_all_at(bytes, at as u64).unwrap();
    file.sync_data().unwrap();
}

#[test]
fn real_rollover_streams_max_record_and_pins_immutable_prefix() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut journal = Journal::create(dir, 9).unwrap();
    journal.append(b"prefix").unwrap();
    let first = journal.pin().unwrap();
    let record = vec![0xa5; MAX_RECORD];
    journal.append(&record).unwrap();
    assert_eq!(2, journal.pos.epoch);
    let both = journal.pin().unwrap();
    journal.append(&[]).unwrap();
    journal.finish().unwrap();
    drop(journal);
    // One sealed, one active, one ready, plus genesis. No sparse truncation.
    assert_eq!(4, fs::read_dir(dir).unwrap().count());
    for epoch in 1..=3 {
        let meta = fs::metadata(dir.join(epoch_name(epoch))).unwrap();
        assert_eq!(meta.len(), SIZE as u64);
        assert!(meta.blocks() >= (SIZE / 512) as u64);
    }
    let mut seen = 0;
    first
        .replay(|event| {
            let Event::Record(b) = event else {
                return Ok(());
            };
            assert_eq!(b, b"prefix");
            seen += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, 1);
    seen = 0;
    both.replay(|event| {
        let Event::Record(b) = event else {
            return Ok(());
        };
        assert_eq!(b, if seen == 0 { b"prefix" } else { &record[..] });
        seen += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(seen, 2);
    seen = 0;
    let mut reopened = Journal::recover(dir, 9, |event| {
        let Event::Record(b) = event else {
            return Ok(());
        };
        assert_eq!(
            b,
            match seen {
                0 => &b"prefix"[..],
                1 => &record[..],
                _ => &[],
            }
        );
        seen += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(seen, 3);
    reopened.append(b"reopened").unwrap();
    reopened.finish().unwrap();
    // Remove a required epoch; a larger ready epoch does not take its place.
    let active = dir.join(epoch_name(2));
    fs::rename(&active, dir.join("out-of-order")).unwrap();
    assert!(Journal::inspect(dir, 9, |_| Ok(())).is_err());
    fs::rename(dir.join("out-of-order"), &active).unwrap();
    // Sealed frame damage, including corruption after a pin, is not torn EOF.
    damage(dir, 1, META + FRAME, b"!");
    assert!(both.replay(|_| Ok(())).is_err());
    assert!(Journal::inspect(dir, 9, |_| Ok(())).is_err());
}

#[test]
fn ambiguous_active_tail_and_nonzero_ready_padding_are_errors() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut j = Journal::create(dir, 1).unwrap();
    j.append(b"ab").unwrap();
    j.finish().unwrap();
    drop(j);
    let f = File::open(dir.join(epoch_name(1))).unwrap();
    let mut original = [0; FRAME + 2];
    f.read_exact_at(&mut original, META as u64).unwrap();
    for (at, bad) in [
        (META, &b"\0\0\0\0"[..]),
        (META + FRAME, &b"c"[..]),
        (META + 16, &u32::MAX.to_le_bytes()[..]),
        (META, &[0; FRAME + 2][..]),
    ] {
        damage(dir, 1, at, bad);
        assert!(
            Journal::recover(dir, 1, |_| Ok(())).is_err(),
            "corruption at {at}"
        );
        damage(dir, 1, META, &original);
    }
    for (epoch, at) in [(1, SIZE / 2), (2, SIZE - 1)] {
        damage(dir, epoch, at, &[1]);
        assert!(Journal::inspect(dir, 1, |_| Ok(())).is_err());
        damage(dir, epoch, at, &[0]);
    }
    Journal::inspect(dir, 1, |_| Ok(())).unwrap();
    assert!(Journal::inspect(dir, 2, |_| Ok(())).is_err());
    fs::remove_file(dir.join(GENESIS)).unwrap();
    assert!(Journal::recover(dir, 1, |_| Ok(())).is_err());
    assert!(Journal::create(dir, 1).is_err());
}

#[test]
fn unfinished_chunk_stream_and_truncated_segment_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut j = Journal::create(dir, 2).unwrap();
    // Simulate loss of all bytes of the continuation, including its witness.
    let start = j.pos;
    j.append(&vec![0x11; CHUNK + 1]).unwrap();
    j.finish().unwrap();
    let end = j.pos;
    damage(dir, 1, start.data + FRAME + CHUNK, &[0; FRAME + 1]);
    damage(dir, 1, end.back, &[0; WITNESS]);
    assert!(Journal::inspect(dir, 2, |_| panic!("partial logical record visited")).is_err());
    j.active.set_len(SIZE as u64 - 1).unwrap();
    assert!(Journal::inspect(dir, 2, |_| Ok(())).is_err());
}

#[test]
fn capacity_failure_precedes_any_partial_write_and_poisons() {
    let temp = tempfile::tempdir().unwrap();
    let mut j = Journal::create(temp.path(), 1).unwrap();
    j.pos.epoch = j.max_epoch_name();
    j.pos.data = j.pos.back - (4096 + FRAME + WITNESS + 7);
    let original = j.pos;
    assert!(j.pos.fits_budget(7, j.max_epoch_name()));
    assert!(j.append(&[1; 8]).is_err());
    assert_eq!(j.pos, original);
    assert!(j.append(b"x").is_err());
    assert!(j.sync().is_err());
    assert!(j.finish().is_err());
}

#[test]
fn failed_idle_allocator_notifies_owner_without_overwriting_existing_epoch() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut j = Journal::create(dir, 5).unwrap();
    let _ready = j.take_ready().unwrap();
    let sender = j.failure_sender();
    let mut failure = sender.subscribe();
    // Duplicate publication fails EEXIST, even though file sync succeeded.
    j.next = Some(Provision::start(dir.into(), j.id, 2, sender).unwrap());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(15), failure.changed())
            .await
            .unwrap()
            .unwrap();
    });
    assert!(failure.borrow().is_some());
    assert!(j.append(b"unwritten").is_err());
    assert!(j.finish().is_err());
    Journal::inspect(dir, 5, |_| panic!("failed writer appended data")).unwrap();
}

#[test]
fn reclaim_with_live_pin_keeps_pinned_replay_and_bounds_named_epochs() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut journal = Journal::create(dir, 3).unwrap();
    journal.append(b"before").unwrap();
    let pin = journal.pin().unwrap();
    assert!(journal.reclaim(b"base-1").unwrap());
    assert!(dir.join(CHECKPOINT).exists());
    assert!(!dir.join(epoch_name(1)).exists());
    assert!(dir.join(GENESIS).exists());
    assert_eq!(journal.base_epoch, 2);
    assert_eq!(journal.pos.epoch, 2);
    journal.append(b"after-1").unwrap();
    let second = journal.pin().unwrap();
    for i in 2..20u64 {
        journal.append(format!("after-{i}").as_bytes()).unwrap();
        assert!(journal.reclaim(format!("base-{i}").as_bytes()).unwrap());
        let named = fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| parse_epoch(&e.file_name().into_string().unwrap()).is_some())
            .count();
        assert!(named <= 2, "named epochs grew to {named}");
    }
    assert!(!journal.reclaim(b"final").unwrap());
    journal.finish().unwrap();
    drop(journal);

    let mut before = Vec::new();
    pin.replay(|event| {
        if let Event::Record(bytes) = event {
            before.push(bytes.to_vec());
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(before, vec![b"before".to_vec()]);

    let mut base = None;
    let mut records = Vec::new();
    second
        .replay(|event| match event {
            Event::Base(bytes) => {
                base = Some(bytes.to_vec());
                Ok(())
            }
            Event::Record(bytes) => {
                records.push(bytes.to_vec());
                Ok(())
            }
        })
        .unwrap();
    assert_eq!(base.as_deref(), Some(&b"base-1"[..]));
    assert_eq!(records, vec![b"after-1".to_vec()]);

    let mut base = None;
    let mut records = Vec::new();
    let mut reopened = Journal::recover(dir, 3, |event| match event {
        Event::Base(bytes) => {
            base = Some(bytes.to_vec());
            Ok(())
        }
        Event::Record(bytes) => {
            records.push(bytes.to_vec());
            Ok(())
        }
    })
    .unwrap();
    assert_eq!(base.as_deref(), Some(&b"base-19"[..]));
    assert!(records.is_empty());
    reopened.finish().unwrap();
    drop(reopened);
}

#[test]
fn checkpoint_recovery_ignores_stale_epochs_and_rejects_damaged_checkpoint() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut journal = Journal::create(dir, 4).unwrap();
    journal.append(b"before").unwrap();
    journal.reclaim(b"base-state").unwrap();
    journal.finish().unwrap();
    drop(journal);

    let stale = dir.join(epoch_name(1));
    fs::write(&stale, b"redundant").unwrap();
    fs::write(dir.join(CHECKPOINT_TMP), b"unpublished").unwrap();
    Journal::inspect(dir, 4, |event| match event {
        Event::Base(bytes) => {
            assert_eq!(bytes, b"base-state");
            Ok(())
        }
        Event::Record(_) => panic!("reclaimed old epoch visible"),
    })
    .unwrap();
    assert!(stale.exists());
    assert!(dir.join(CHECKPOINT_TMP).exists());

    let mut recovered = Journal::recover(dir, 4, |event| match event {
        Event::Base(bytes) => {
            assert_eq!(bytes, b"base-state");
            Ok(())
        }
        Event::Record(_) => panic!("reclaimed old epoch visible"),
    })
    .unwrap();
    recovered.finish().unwrap();
    assert!(!stale.exists());
    assert!(!dir.join(CHECKPOINT_TMP).exists());
    drop(recovered);

    let checkpoint = dir.join(CHECKPOINT);
    let mut bytes = fs::read(&checkpoint).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    fs::write(&checkpoint, bytes).unwrap();
    assert!(Journal::inspect(dir, 4, |_| Ok(())).is_err());
    assert!(Journal::recover(dir, 4, |_| Ok(())).is_err());
}

#[test]
fn injected_reclaim_fault_windows_recover_only_published_state() {
    for fault in [
        Fault::Seal,
        Fault::BeforeCheckpoint,
        Fault::AfterCheckpoint,
        Fault::Unlink,
        Fault::UnlinkAfter,
    ] {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let mut journal = Journal::create(dir, 6).unwrap();
        journal.append(b"before").unwrap();
        journal.sync().unwrap();
        let pin = journal.pin().unwrap();
        journal.fault = Some(fault);
        assert!(journal.reclaim(b"base-state").is_err(), "{fault:?}");
        drop(journal);
        let mut pinned_records = Vec::new();
        pin.replay(|event| {
            if let Event::Record(bytes) = event {
                pinned_records.push(bytes.to_vec());
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(pinned_records, vec![b"before".to_vec()], "{fault:?}");

        let mut base = None;
        let mut records = Vec::new();
        let mut recovered = Journal::recover(dir, 6, |event| match event {
            Event::Base(bytes) => {
                base = Some(bytes.to_vec());
                Ok(())
            }
            Event::Record(bytes) => {
                records.push(bytes.to_vec());
                Ok(())
            }
        })
        .unwrap();
        recovered.finish().unwrap();
        drop(recovered);
        if matches!(
            fault,
            Fault::AfterCheckpoint | Fault::Unlink | Fault::UnlinkAfter
        ) {
            assert_eq!(base.as_deref(), Some(&b"base-state"[..]), "{fault:?}");
            assert!(records.is_empty(), "{fault:?}");
        } else {
            assert!(base.is_none(), "{fault:?}");
            assert_eq!(records, vec![b"before".to_vec()], "{fault:?}");
        }
    }
}
