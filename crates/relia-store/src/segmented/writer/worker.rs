use super::*;
use std::time::{Duration, Instant};

const HINT_DELAY: Duration = Duration::from_millis(25);

pub(super) fn run(
    journal: &mut Journal,
    rx: &mpsc::Receiver<Request>,
    s: &Shared,
    mode: CommitMode,
) -> Result<(), StoreError> {
    let mut next = None;
    let mut deadline =
        s.read(|st| (st.known != st.persisted).then(|| Instant::now() + HINT_DELAY))?;
    loop {
        s.check()?;
        if deadline.is_some_and(|d| Instant::now() >= d) {
            flush(journal, s, "idle_hint")?;
            deadline = None;
        }
        let timeout = deadline
            .map(|d: Instant| d.saturating_duration_since(Instant::now()))
            .unwrap_or(Duration::from_secs(1));
        let request = match next.take() {
            Some(r) => r,
            None => match rx.recv_timeout(timeout) {
                Ok(r) => r,
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(bad("WAL dropped without shutdown"))
                }
            },
        };
        if matches!(request.op, Op::Append(_)) {
            let mut bytes = request.bytes;
            let mut batch = vec![request];
            let mut n = match &batch[0].op {
                Op::Append(v) => v.len().max(1),
                _ => 0,
            };
            while n < MAX_OPS && bytes < TARGET {
                let Ok(req) = rx.try_recv() else { break };
                let Op::Append(records) = &req.op else {
                    next = Some(req);
                    break;
                };
                if bytes + req.bytes > TARGET || n + records.len().max(1) > MAX_OPS {
                    next = Some(req);
                    break;
                }
                bytes += req.bytes;
                n += records.len().max(1);
                batch.push(req);
            }
            append_batch(journal, s, batch)?;
            deadline = None;
            continue;
        }
        let mut request = request;
        let op = std::mem::replace(&mut request.op, Op::Barrier(None));
        let mut pin = None;
        match op {
            #[cfg(test)]
            Op::Panic => panic!("injected WAL worker panic"),
            Op::Append(_) => return Err(bad("invalid append dispatch")),
            Op::Control(Record::Hint(h)) => {
                let dirty = {
                    let mut st = s.state.write().map_err(|_| bad("WAL state poisoned"))?;
                    st.validate(&Record::Hint(h))?;
                    st.known = h;
                    st.known != st.persisted
                };
                if dirty && mode == CommitMode::Strict {
                    flush(journal, s, "strict_hint")?;
                    deadline = None;
                } else if dirty {
                    deadline.get_or_insert_with(|| Instant::now() + HINT_DELAY);
                }
            }
            Op::Control(r) => {
                let is_purge = matches!(r, Record::Purge { .. });
                s.read(|st| st.validate(&r))??;
                let dirty = write_hint(journal, s)?;
                journal.append(&r.encode()?)?;
                journal.sync()?;
                tracing::trace!(kind = "control", piggyback = dirty, "segmented WAL sync");
                let mut st = s.state.write().map_err(|_| bad("WAL state poisoned"))?;
                st.persisted = st.known;
                st.apply(r);
                deadline = None;
                let checkpoint = if is_purge {
                    if st.known != st.persisted {
                        let hint = Record::Hint(st.known);
                        st.validate(&hint)?;
                        journal.append(&hint.encode()?)?;
                        journal.sync()?;
                        st.persisted = st.known;
                    }
                    Some(st.encode_checkpoint()?)
                } else {
                    // A covering snapshot can advance the known prefix during purge.
                    if st.known != st.persisted {
                        deadline = Some(Instant::now() + HINT_DELAY);
                    }
                    None
                };
                drop(st);
                if let Some(state) = checkpoint {
                    journal.reclaim(&state)?;
                }
            }
            Op::Barrier(cut) => {
                if let Some(id) = cut {
                    s.read(|st| st.cut(id))??;
                }
                flush(journal, s, "barrier")?;
                deadline = None;
            }
            Op::Pin(id) => {
                s.read(|st| st.cut(id))??;
                flush(journal, s, "snapshot")?;
                pin = Some(journal.pin()?);
                deadline = None;
            }
            Op::Install(intent, publish) => {
                flush(journal, s, "install_hint")?;
                let prepare = Record::InstallPrepare(intent);
                s.read(|st| st.validate(&prepare))??;
                journal.append(&prepare.encode()?)?;
                journal.sync()?;
                s.state
                    .write()
                    .map_err(|_| bad("WAL state poisoned"))?
                    .apply(prepare);
                s.check()?;
                publish()?;
                s.check()?;
                let resolve = Record::InstallResolve(true);
                journal.append(&resolve.encode()?)?;
                journal.sync()?;
                s.state
                    .write()
                    .map_err(|_| bad("WAL state poisoned"))?
                    .resolve_install_in_memory(true)?;
                deadline = None;
            }
            Op::Shutdown => {
                flush(journal, s, "shutdown")?;
                journal.finish()?;
                s.check()?;
                request.complete(None);
                return Ok(());
            }
        }
        s.check()?;
        request.complete(pin);
    }
}

fn write_hint(journal: &mut Journal, s: &Shared) -> Result<bool, StoreError> {
    let (known, persisted) = s.read(|st| (st.known, st.persisted))?;
    if known == persisted {
        return Ok(false);
    }
    journal.append(&Record::Hint(known).encode()?)?;
    Ok(true)
}

fn flush(journal: &mut Journal, s: &Shared, kind: &'static str) -> Result<(), StoreError> {
    if write_hint(journal, s)? {
        #[cfg(test)]
        if s.fail_hint_sync.load(Ordering::Acquire) {
            return Err(StoreError::Io(std::io::Error::other(
                "injected hint sync failure",
            )));
        }
        journal.sync()?;
        tracing::trace!(kind, "segmented WAL sync");
        let mut st = s.state.write().map_err(|_| bad("WAL state poisoned"))?;
        st.persisted = st.known;
    }
    Ok(())
}

fn append_batch(
    journal: &mut Journal,
    s: &Shared,
    mut batch: Vec<Request>,
) -> Result<(), StoreError> {
    let mut tip = s.read(|st| st.log_state().last_log_id)?;
    let mut count = 0;
    for req in &batch {
        if let Op::Append(records) = &req.op {
            for record in records {
                let Record::Entry(e) = record else {
                    return Err(bad("non-entry in append"));
                };
                LogicalState::next(tip, e.log_id)?;
                tip = Some(e.log_id);
                count += 1;
            }
        }
    }
    let dirty = write_hint(journal, s)?;
    for req in &batch {
        if let Op::Append(records) = &req.op {
            for record in records {
                journal.append(&record.encode()?)?;
            }
        }
    }
    if dirty || count > 0 {
        journal.sync()?;
        tracing::trace!(
            kind = "append",
            entries = count,
            ops = batch.len(),
            piggyback = dirty,
            "segmented WAL sync"
        );
    }
    {
        let mut st = s.state.write().map_err(|_| bad("WAL state poisoned"))?;
        st.persisted = st.known;
        for req in &mut batch {
            if let Op::Append(records) = &mut req.op {
                for record in records.drain(..) {
                    st.apply(record);
                }
            }
        }
    }
    for req in batch {
        s.check()?;
        req.complete(None);
    }
    Ok(())
}
