//! Append-only Linux fixture journal. Caller owns the exclusive directory fence.
//!
//! Genesis selects epoch 1. Only a synced seal can activate its already published
//! successor. Without that seal the successor is ready and must be entirely unused.
//! Frames grow up; offset/rolling-CRC witnesses grow down, separated by at least
//! one 4 KiB block. Both use the same fdatasync. Neither implies Raft commitment.
//!
//! Recovery assumes successful file/directory syncs survive and no coordinated
//! rollback of both data and witnesses. It detects a zeroed final frame, not an
//! adversarial rewrite or rollback of the whole device. A partial frame, witness,
//! chain or unfinished logical record is an error, never an invitation to truncate.

mod format;
mod scan;
#[cfg(test)]
mod tests;

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use rustix::fs::{linkat, open, AtFlags, Mode, OFlags, CWD};
use tokio::sync::watch;

use crate::{StoreError, MAX_FRAME_PAYLOAD};
use format::*;

type Result<T> = std::result::Result<T, StoreError>;
const MAX_RECORD: usize = MAX_FRAME_PAYLOAD as usize + 128;
// Normal budget allows one transition base beyond the ordinary generation limit.
pub(super) const MAX_EPOCHS: u64 = 16;
pub(super) const MAX_EPOCH_FILES: usize = MAX_EPOCHS as usize + 1;
const SNAPSHOT_HEADROOM: u64 = 512 * 1024 * 1024;

fn corrupt(reason: &str) -> StoreError {
    StoreError::CorruptLog(format!("segmented journal: {reason}"))
}

fn epoch_name(epoch: u64) -> String {
    format!("epoch-{epoch:016x}")
}

pub(super) fn parse_epoch(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("epoch-")?;
    if hex.len() != 16
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let epoch = u64::from_str_radix(hex, 16).ok()?;
    (epoch > 0).then_some(epoch)
}

fn successor(epoch: u64) -> Result<u64> {
    epoch
        .checked_add(1)
        .ok_or_else(|| corrupt("epoch overflow"))
}

#[derive(Clone, Copy, Debug)]
struct Identity {
    shard: u32,
    id: [u8; 16],
}

impl Identity {
    fn header(self, epoch: u64) -> [u8; META] {
        let mut h = [0; META];
        h[..4].copy_from_slice(if epoch == 0 { b"RLJG" } else { b"RLSG" });
        h[4] = VERSION;
        h[8..12].copy_from_slice(&self.shard.to_le_bytes());
        h[12..28].copy_from_slice(&self.id);
        h[28..36].copy_from_slice(&epoch.to_le_bytes());
        h[36..44].copy_from_slice(&epoch.saturating_sub(1).to_le_bytes());
        let crc = crc32c::crc32c(&h[..44]);
        h[44..].copy_from_slice(&crc.to_le_bytes());
        h
    }

    fn allocate(self, dir: &Path, epoch: u64) -> Result<File> {
        if epoch != 0 {
            if scan::count_epoch_files(dir)? >= MAX_EPOCH_FILES {
                return Err(corrupt("fixture disk budget exhausted"));
            }
            // Admission only, not a reservation against other users of the mount.
            let stat = rustix::fs::statvfs(dir).map_err(io::Error::from)?;
            if stat.f_bavail.saturating_mul(stat.f_frsize) < SNAPSHOT_HEADROOM + SIZE as u64 {
                return Err(io::Error::other("insufficient WAL and snapshot headroom").into());
            }
        }
        let name = if epoch == 0 {
            GENESIS.into()
        } else {
            epoch_name(epoch)
        };
        // No named half-built file after process death; linkat never replaces a name.
        let mut file = File::from(
            open(
                dir,
                OFlags::TMPFILE | OFlags::RDWR | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )
            .map_err(io::Error::from)?,
        );
        if epoch != 0 {
            static ZEROS: [u8; CHUNK] = [0; CHUNK];
            for _ in 0..SIZE / CHUNK {
                file.write_all(&ZEROS)?;
            }
        }
        file.write_all_at(&self.header(epoch), 0)?;
        file.sync_all()?;
        if epoch != 0 && file.metadata()?.blocks() < (SIZE / 512) as u64 {
            return Err(corrupt("filesystem did not allocate full segment"));
        }
        let directory = File::open(dir)?;
        linkat(
            CWD,
            format!("/proc/self/fd/{}", file.as_raw_fd()),
            &directory,
            name,
            AtFlags::SYMLINK_FOLLOW,
        )
        .map_err(io::Error::from)?;
        directory.sync_all()?;
        Ok(file)
    }
}

#[derive(Debug)]
enum Provision {
    Building(JoinHandle<Result<File>>),
    Ready(File),
}

impl Provision {
    fn start(
        dir: PathBuf,
        id: Identity,
        epoch: u64,
        failed: watch::Sender<Option<String>>,
    ) -> Result<Self> {
        let worker = thread::Builder::new()
            .name("wal-prezero".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(|| id.allocate(&dir, epoch))
                    .unwrap_or_else(|_| Err(corrupt("allocator panicked")));
                if let Err(e) = &result {
                    failed.send_replace(Some(e.to_string()));
                }
                result
            })?;
        Ok(Self::Building(worker))
    }

    fn finish(self) -> Result<File> {
        match self {
            Self::Building(worker) => worker.join().map_err(|_| corrupt("allocator panicked"))?,
            Self::Ready(file) => Ok(file),
        }
    }
}

#[derive(Debug)]
pub(super) struct Journal {
    dir: PathBuf,
    id: Identity,
    active: File,
    pos: Position,
    next: Option<Provision>,
    failed: watch::Sender<Option<String>>,
    pins: Arc<()>,
    stopped: bool,
    base_epoch: u64,
    base_chain: u32,
    base_state: Option<Arc<[u8]>>,
    #[cfg(test)]
    fault: Option<Fault>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fault {
    Seal,
    BeforeCheckpoint,
    AfterCheckpoint,
    Unlink,
    UnlinkAfter,
}

#[derive(Debug)]
pub(super) struct BaseInfo {
    pub(super) epoch: u64,
    pub(super) chain: u32,
    pub(super) state: Option<Arc<[u8]>>,
}

#[derive(Clone, Copy)]
pub(super) enum Event<'a> {
    Base(&'a [u8]),
    Record(&'a [u8]),
}

impl Journal {
    pub(super) fn create(dir: &Path, shard: u32) -> Result<Self> {
        if fs::read_dir(dir)?.next().transpose()?.is_some() {
            return Err(corrupt("creation requires empty directory"));
        }
        let mut id = Identity { shard, id: [0; 16] };
        File::open("/dev/urandom")?.read_exact(&mut id.id)?;
        let active = id.allocate(dir, 1)?;
        id.allocate(dir, 0)?;
        let pos = Position::new(1, crc32c::crc32c(&id.header(0)));
        Self::start(
            dir,
            id,
            active,
            pos,
            None,
            BaseInfo {
                epoch: 1,
                chain: crc32c::crc32c(&id.header(0)),
                state: None,
            },
        )
    }

    /// Visit complete physical records. Discard *all* visitor state if this fails.
    pub(super) fn recover(
        dir: &Path,
        shard: u32,
        visit: impl FnMut(Event<'_>) -> Result<()>,
    ) -> Result<Self> {
        let (id, file, pos, ready, base) = scan::scan(dir, shard, true, visit)?;
        Self::start(dir, id, file, pos, ready, base)
    }

    /// For stopped copies: no allocations on disk, directory changes or sync calls.
    pub(super) fn inspect(
        dir: &Path,
        shard: u32,
        visit: impl FnMut(Event<'_>) -> Result<()>,
    ) -> Result<()> {
        scan::scan(dir, shard, false, visit).map(drop)
    }

    fn start(
        dir: &Path,
        id: Identity,
        active: File,
        pos: Position,
        ready: Option<File>,
        base: BaseInfo,
    ) -> Result<Self> {
        let (failed, _) = watch::channel(None);
        let max_epoch = base.epoch.saturating_add(MAX_EPOCHS - 1);
        let next = match ready {
            Some(file) => Some(Provision::Ready(file)),
            None if pos.epoch >= max_epoch => None,
            None => Some(Provision::start(
                dir.to_owned(),
                id,
                successor(pos.epoch)?,
                failed.clone(),
            )?),
        };
        Ok(Self {
            dir: dir.into(),
            id,
            active,
            pos,
            next,
            failed,
            pins: Arc::new(()),
            stopped: false,
            base_epoch: base.epoch,
            base_chain: base.chain,
            base_state: base.state,
            #[cfg(test)]
            fault: None,
        })
    }

    #[cfg(test)]
    fn fault_hit(&mut self, fault: Fault) -> Result<()> {
        if self.fault == Some(fault) {
            self.fault = None;
            return Err(corrupt("injected journal failure"));
        }
        Ok(())
    }

    fn max_epoch_name(&self) -> u64 {
        self.base_epoch.saturating_add(MAX_EPOCHS - 1)
    }

    pub(super) fn failure_sender(&self) -> watch::Sender<Option<String>> {
        self.failed.clone()
    }

    fn check_allocator(&mut self) -> Result<()> {
        if let Some(err) = self.failed.borrow().as_ref() {
            return Err(StoreError::Io(io::Error::other(err.clone())));
        }
        if matches!(&self.next, Some(Provision::Building(worker)) if worker.is_finished()) {
            let ready = self.take_ready()?;
            self.next = Some(Provision::Ready(ready));
        }
        Ok(())
    }

    fn take_ready(&mut self) -> Result<File> {
        self.next
            .take()
            .ok_or_else(|| corrupt("missing allocator"))?
            .finish()
    }

    fn guarded<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.stopped {
            return Err(corrupt("journal stopped or poisoned"));
        }
        self.stopped = true;
        self.check_allocator()?;
        let result = f(self)?;
        self.check_allocator()?;
        self.stopped = false;
        Ok(result)
    }

    fn rotate(&mut self) -> Result<()> {
        let epoch = successor(self.pos.epoch)?;
        let ready = self.take_ready()?; // already linked, file + directory synced
        self.active.sync_data()?;
        self.active.write_all_at(&self.pos.seal(), SEAL_AT as u64)?;
        self.active.sync_data()?;
        #[cfg(test)]
        self.fault_hit(Fault::Seal)?;
        self.active = ready;
        self.pos = Position::new(epoch, self.pos.chain);
        if epoch < self.max_epoch_name() {
            self.next = Some(Provision::start(
                self.dir.clone(),
                self.id,
                successor(epoch)?,
                self.failed.clone(),
            )?);
        } else {
            self.next = None;
        }
        Ok(())
    }

    pub(super) fn append(&mut self, bytes: &[u8]) -> Result<()> {
        self.guarded(|s| {
            if bytes.len() > MAX_RECORD {
                return Err(StoreError::FrameTooLarge(
                    bytes.len().try_into().unwrap_or(u32::MAX),
                ));
            }
            if !s.pos.fits_budget(bytes.len(), s.max_epoch_name()) {
                return Err(corrupt("record exceeds remaining fixture disk budget"));
            }
            let mut left = bytes;
            let mut first = true;
            loop {
                if s.pos.capacity() == 0 {
                    s.rotate()?;
                }
                let (payload, rest) = left.split_at(left.len().min(s.pos.capacity()));
                let kind =
                    (if first { FIRST } else { 0 }) | (if rest.is_empty() { LAST } else { 0 });
                let h = frame(s.pos.epoch, kind, payload);
                let at = s.pos.data;
                let witness = s.pos.advance(payload.len(), &h);
                s.active.write_all_at(&h, at as u64)?;
                s.active.write_all_at(payload, (at + FRAME) as u64)?;
                s.active.write_all_at(&witness, s.pos.back as u64)?;
                if rest.is_empty() {
                    return Ok(());
                }
                left = rest;
                first = false;
            }
        })
    }

    pub(super) fn sync(&mut self) -> Result<()> {
        self.guarded(|s| Ok(s.active.sync_data()?))
    }

    /// Capture only immutable bytes, including the active segment's witnesses and
    /// the checkpoint base. No pin claims any entry is committed. The selected
    /// checkpoint bytes and open segment handles remain valid if reclaim later
    /// unlinks those epochs.
    pub(super) fn pin(&mut self) -> Result<JournalPin> {
        self.guarded(|s| {
            // Only the writer creates pins. Readers can drop pins concurrently.
            if Arc::strong_count(&s.pins) > 4 {
                return Err(corrupt("too many outstanding journal pins"));
            }
            s.active.sync_data()?;
            let files = (s.base_epoch..=s.pos.epoch)
                .map(|epoch| scan::segment(&s.dir, s.id, epoch, false))
                .collect::<Result<Vec<_>>>()?;
            Ok(JournalPin {
                id: s.id,
                start_epoch: s.base_epoch,
                start_chain: s.base_chain,
                base_state: s.base_state.clone(),
                end: s.pos,
                files,
                _lease: s.pins.clone(),
            })
        })
    }

    fn ensure_provision(&mut self) -> Result<()> {
        if self.next.is_none() && self.pos.epoch < self.max_epoch_name() {
            self.next = Some(Provision::start(
                self.dir.clone(),
                self.id,
                successor(self.pos.epoch)?,
                self.failed.clone(),
            )?);
        }
        Ok(())
    }

    fn remove_epochs_before(&mut self, base: u64) -> Result<()> {
        let mut removed = false;
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let Some(epoch) = entry.file_name().to_str().and_then(parse_epoch) else {
                continue;
            };
            if epoch >= base {
                continue;
            }
            if !entry.file_type()?.is_file() {
                return Err(corrupt("unexpected non-file epoch"));
            }
            #[cfg(test)]
            self.fault_hit(Fault::Unlink)?;
            fs::remove_file(entry.path())?;
            #[cfg(test)]
            self.fault_hit(Fault::UnlinkAfter)?;
            removed = true;
        }
        if removed {
            File::open(&self.dir)?.sync_all()?;
        }
        Ok(())
    }

    /// Seal active, publish a new checkpoint base, then unlink old epochs. Pins own
    /// immutable checkpoint bytes and open handles to their selected epoch range, so
    /// unlink cannot change a pinned replay and named epochs stay bounded.
    pub(super) fn reclaim(&mut self, state: &[u8]) -> Result<bool> {
        if state.len() > MAX_CHECKPOINT_STATE {
            return Ok(false);
        }
        self.guarded(|s| {
            if s.pos.epoch == s.base_epoch && s.pos.data == META {
                return Ok(false);
            }
            if s.next.is_none() {
                let epoch = successor(s.pos.epoch)?;
                s.next = Some(Provision::start(
                    s.dir.clone(),
                    s.id,
                    epoch,
                    s.failed.clone(),
                )?);
            }
            s.rotate()?;
            let base = s.pos.epoch;
            let chain = s.pos.chain;
            #[cfg(test)]
            s.fault_hit(Fault::BeforeCheckpoint)?;
            write_checkpoint(&s.dir, s.id, base, chain, state)?;
            #[cfg(test)]
            s.fault_hit(Fault::AfterCheckpoint)?;
            s.base_epoch = base;
            s.base_chain = chain;
            s.base_state = Some(Arc::from(state));
            s.remove_epochs_before(base)?;
            s.ensure_provision()?;
            Ok(true)
        })
    }

    /// Stop even if provisioning fails. No late ENOSPC gets hidden by a clean close.
    pub(super) fn finish(&mut self) -> Result<()> {
        let synced = self.sync();
        self.stopped = true;
        let allocated = self.next.take().map(Provision::finish).transpose();
        synced.and(allocated.map(drop))
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        if let Some(next) = self.next.take() {
            if let Err(err) = next.finish() {
                tracing::error!(%err, "segmented journal allocation failed on drop");
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct JournalPin {
    id: Identity,
    start_epoch: u64,
    start_chain: u32,
    base_state: Option<Arc<[u8]>>,
    end: Position,
    files: Vec<File>,
    _lease: Arc<()>,
}

impl JournalPin {
    pub(crate) fn replay(&self, mut visit: impl FnMut(Event<'_>) -> Result<()>) -> Result<()> {
        if self.end.epoch < self.start_epoch
            || self.files.len() as u64 != self.end.epoch - self.start_epoch + 1
        {
            return Err(corrupt("pinned journal range mismatch"));
        }
        if let Some(state) = &self.base_state {
            visit(Event::Base(state))?;
        }
        let mut chain = self.start_chain;
        let mut reader = scan::Reader::new();
        for (i, file) in self.files.iter().enumerate() {
            let epoch = self.start_epoch + i as u64;
            scan::validate_header(file, self.id, epoch)?;
            let mut pos = Position::new(epoch, chain);
            let mut records = |payload: &[u8]| visit(Event::Record(payload));
            if epoch == self.end.epoch {
                reader.frames(file, &mut pos, Some(self.end), &mut records)?;
            } else {
                reader.frames(file, &mut pos, None, &mut records)?;
                if !scan::sealed(file, pos)? {
                    return Err(corrupt("missing pinned predecessor seal"));
                }
            }
            chain = pos.chain;
        }
        reader.complete()
    }
}

fn encode_checkpoint(id: Identity, epoch: u64, chain: u32, state: &[u8]) -> Result<Vec<u8>> {
    if state.len() > MAX_CHECKPOINT_STATE {
        return Err(corrupt("checkpoint state exceeds budget"));
    }
    let mut h = [0u8; CK_META];
    h[..4].copy_from_slice(b"RLCK");
    h[4] = CK_VERSION;
    h[8..16].copy_from_slice(&epoch.to_le_bytes());
    h[16..20].copy_from_slice(&chain.to_le_bytes());
    h[20..24].copy_from_slice(&(state.len() as u32).to_le_bytes());
    h[24..40].copy_from_slice(&id.id);
    h[40..44].copy_from_slice(&id.shard.to_le_bytes());
    let crc = crc32c::crc32c(&h[..44]);
    h[44..48].copy_from_slice(&crc.to_le_bytes());
    let mut out = Vec::with_capacity(CK_META + state.len() + CK_DIGEST);
    out.extend_from_slice(&h);
    out.extend_from_slice(state);
    let digest = blake3::hash(&out);
    out.extend_from_slice(digest.as_bytes());
    Ok(out)
}

fn write_checkpoint(dir: &Path, id: Identity, epoch: u64, chain: u32, state: &[u8]) -> Result<()> {
    let bytes = encode_checkpoint(id, epoch, chain, state)?;
    let tmp = dir.join(CHECKPOINT_TMP);
    let final_path = dir.join(CHECKPOINT);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags((OFlags::NOFOLLOW | OFlags::CLOEXEC).bits() as i32)
        .open(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, &final_path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}
