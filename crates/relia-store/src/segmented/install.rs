use std::fs::File;
use std::io::ErrorKind;
use std::path::Path;

use openraft::LogId;
use serde::{Deserialize, Serialize};

use super::{invalid, journal::Journal, ordered, writer::LogicalState};
use crate::meta::sync_dir;
use crate::{SnapshotStore, StoreError};

pub(crate) const MAX_SNAPSHOT_FILE: u64 = 256 * 1024 * 1024;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SnapshotStamp {
    pub cut: Option<LogId<u64>>,
    pub digest: [u8; 32],
}

impl SnapshotStamp {
    pub(crate) fn new(cut: Option<LogId<u64>>, body: &[u8]) -> Self {
        Self {
            cut,
            digest: *blake3::hash(body).as_bytes(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InstallIntent {
    pub old: Option<SnapshotStamp>,
    pub new: SnapshotStamp,
}

// `cut` comes from the decoded snapshot body, never from the prepare record.
pub(crate) fn disk_stamp(
    root: &Path,
    cut: Option<LogId<u64>>,
) -> Result<Option<SnapshotStamp>, StoreError> {
    let store = SnapshotStore::new(root);
    let Some(file) = store.open_current()? else {
        if cut.is_some() {
            return Err(invalid("fixture snapshot missing"));
        }
        return Ok(None);
    };
    if file.metadata()?.len() > MAX_SNAPSHOT_FILE {
        return Err(invalid("fixture snapshot exceeds size budget"));
    }
    let record = SnapshotStore::read_record(file)?;
    if record.manifest.last_log_index != cut.map_or(0, |id| id.index)
        || record.manifest.last_log_term != cut.map_or(0, |id| id.leader_id.term)
    {
        return Err(invalid("snapshot manifest disagrees with applied log ID"));
    }
    Ok(Some(SnapshotStamp::new(cut, &record.body)))
}

fn covers(current: Option<SnapshotStamp>, installed: SnapshotStamp) -> bool {
    current.is_some_and(|c| {
        c == installed
            || c.cut
                .zip(installed.cut)
                .is_some_and(|(cur, base)| base.index < cur.index && ordered(base, cur))
    })
}

/// Only `snapshot.bin` decides an unfinished transaction. Staging files are not evidence.
pub(super) fn recover(
    root: &Path,
    cut: Option<LogId<u64>>,
    state: &mut LogicalState,
    journal: Option<&mut Journal>,
) -> Result<bool, StoreError> {
    let pending = state.pending_install();
    let installed = state.last_installed();
    if installed.is_none() && pending.is_none() {
        return Ok(false);
    }
    let current = disk_stamp(root, cut)?;
    if installed.is_some_and(|stamp| !covers(current, stamp)) {
        return Err(invalid(
            "published snapshot does not cover installed WAL floor",
        ));
    }
    let Some(intent) = pending else {
        return Ok(false);
    };
    let finish = if current == Some(intent.new) {
        true
    } else if current == intent.old {
        false
    } else {
        return Err(invalid(
            "published snapshot matches neither side of pending install",
        ));
    };
    match root.join("wal.log/clean").symlink_metadata() {
        Ok(_) => return Err(invalid("pending install under clean shutdown marker")),
        Err(e) if e.kind() == ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    match journal {
        Some(j) => {
            // SIGKILL can leave the rename visible before directory fsync. Never persist a
            // resolution that a second crash could separate from its chosen snapshot.
            if current.is_some() {
                File::open(root.join("snapshot.bin"))?.sync_all()?;
            }
            sync_dir(root)?;
            state.resolve_install(j, finish)?;
        }
        None => state.resolve_install_in_memory(finish)?,
    }
    Ok(true)
}
