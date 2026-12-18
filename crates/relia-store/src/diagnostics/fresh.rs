//! Disposable single-process diagnostic. No request strings, peer addresses or payloads.
//! Preallocate on startup; write only at shutdown. An incomplete/overflowed stream has no footer.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use openraft::LogId;
use serde::Serialize;

use super::{Interval, Stage, ORIGIN};

const LIMIT: usize = 160_000;
type Span = (u64, u64);

/// Each storage interval applies to the whole operation/batch, not an amortized share.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    Http {
        request: u64,
        arrival: u64,
        parsed: u64,
        created: u64,
        available: u64,
    },
    Reserve {
        command: u64,
        span: Span,
    },
    Queue {
        command: u64,
        span: Span,
    },
    Reply {
        request: u64,
        command: u64,
        order: u64,
        log: [u64; 3],
        replay: bool,
        span: Span,
    },
    Wal {
        log: [u64; 3],
        entries: usize,
        encode: Span,
        write: Span,
        sync: Span,
    },
    Stage {
        stage: &'static str,
        log: [u64; 3],
        span: Span,
        items: usize,
    },
}

struct Capture {
    events: Mutex<Vec<Event>>,
    output: File,
    full: AtomicBool,
}

static CAPTURE: OnceLock<Capture> = OnceLock::new();

/// Start exactly once, refusing to overwrite an existing artifact.
pub fn start(path: &Path) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    ORIGIN.get_or_init(Instant::now);
    CAPTURE
        .set(Capture {
            events: Mutex::new(Vec::with_capacity(LIMIT)),
            output: options.open(path)?,
            full: AtomicBool::new(false),
        })
        .map_err(|_| io::Error::other("fresh trace already started"))
}

/// Whether the local operator started this bounded capture.
pub fn active() -> bool {
    CAPTURE
        .get()
        .is_some_and(|c| !c.full.load(Ordering::Relaxed))
}

pub fn record(event: Event) {
    let Some(c) = CAPTURE.get() else { return };
    if !c.full.load(Ordering::Relaxed) {
        if let Ok(mut v) = c.events.lock() {
            if v.len() < LIMIT {
                v.push(event);
                return;
            }
        }
        c.full.store(true, Ordering::Relaxed);
    }
}

/// Emit only a complete successful capture; missing footer invalidates the file.
pub fn finish() -> io::Result<()> {
    let Some(c) = CAPTURE.get() else {
        return Ok(());
    };
    let rows = c
        .events
        .lock()
        .map_err(|_| io::Error::other("fresh trace poisoned"))?;
    if c.full.swap(true, Ordering::Relaxed) {
        return Err(io::Error::other(
            "fresh trace exhausted or already finished",
        ));
    }
    let mut w = BufWriter::new(&c.output);
    for row in rows.iter() {
        serde_json::to_writer(&mut w, row)?;
        w.write_all(b"\n")?;
    }
    writeln!(w, "{{\"complete\":{}}}", rows.len())?;
    w.flush()
}

pub fn micros(at: Instant) -> u64 {
    at.duration_since(*ORIGIN.get_or_init(Instant::now))
        .as_micros() as u64
}

pub fn log_key(id: LogId<u64>) -> [u64; 3] {
    [id.leader_id.term, id.leader_id.node_id, id.index]
}

pub fn endpoints(interval: Interval) -> Option<Span> {
    interval.0
}

pub(super) fn stage(stage: Stage, id: LogId<u64>, span: Span, items: usize) {
    if matches!(
        stage,
        Stage::ClientWrite | Stage::MetaSlotSync | Stage::CommittedMetaPersist | Stage::SmApply
    ) {
        record(Event::Stage {
            stage: stage.name(),
            log: log_key(id),
            span,
            items,
        });
    }
}
