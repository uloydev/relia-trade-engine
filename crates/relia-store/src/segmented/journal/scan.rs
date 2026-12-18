use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::sync::Arc;

use super::*;

pub(super) fn count_epoch_files(dir: &Path) -> Result<usize> {
    let mut count = 0;
    for entry in fs::read_dir(dir)? {
        if entry?.file_name().to_str().and_then(parse_epoch).is_some() {
            count += 1;
        }
    }
    Ok(count)
}

type Checkpoint = (u64, u32, Arc<[u8]>);

fn read_checkpoint(dir: &Path, id: Identity, shard: u32) -> Result<Option<Checkpoint>> {
    let path = dir.join(CHECKPOINT);
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC).bits() as i32)
        .open(&path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let meta = file.metadata()?;
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.len() < (CK_META + CK_DIGEST) as u64
        || meta.len() > MAX_CHECKPOINT_FILE
    {
        return Err(corrupt("invalid checkpoint file type, links or size"));
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.take(MAX_CHECKPOINT_FILE + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != meta.len() || bytes.len() < CK_META + CK_DIGEST {
        return Err(corrupt("checkpoint size changed"));
    }
    let h = &bytes[..CK_META];
    if &h[..4] != b"RLCK"
        || h[4] != CK_VERSION
        || h[5..8].iter().any(|&b| b != 0)
        || crc32c::crc32c(&h[..44])
            != u32::from_le_bytes(
                h[44..48]
                    .try_into()
                    .map_err(|_| corrupt("checkpoint header"))?,
            )
    {
        return Err(corrupt("checkpoint header or version mismatch"));
    }
    let epoch = u64::from_le_bytes(
        h[8..16]
            .try_into()
            .map_err(|_| corrupt("checkpoint header"))?,
    );
    let chain = u32::from_le_bytes(
        h[16..20]
            .try_into()
            .map_err(|_| corrupt("checkpoint header"))?,
    );
    let len = u32::from_le_bytes(
        h[20..24]
            .try_into()
            .map_err(|_| corrupt("checkpoint header"))?,
    ) as usize;
    if epoch == 0
        || h[24..40] != id.id
        || u32::from_le_bytes(
            h[40..44]
                .try_into()
                .map_err(|_| corrupt("checkpoint header"))?,
        ) != shard
        || len > MAX_CHECKPOINT_STATE
        || bytes.len() != CK_META + len + CK_DIGEST
    {
        return Err(corrupt("checkpoint identity, shard or length mismatch"));
    }
    let split = bytes.len() - CK_DIGEST;
    if blake3::hash(&bytes[..split]).as_bytes().as_slice() != &bytes[split..] {
        return Err(corrupt("checkpoint digest mismatch"));
    }
    Ok(Some((epoch, chain, Arc::from(&bytes[CK_META..split]))))
}

fn open_exact(path: &Path, size: usize, writable: bool) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(writable)
        .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
        .open(path)?;
    let m = file.metadata()?;
    if !m.is_file() || m.nlink() != 1 || m.len() != size as u64 {
        return Err(corrupt("unexpected journal file type, links or size"));
    }
    // A sparse copy may be inspected, but isn't a pre-provisioned writer fixture.
    if writable && size == SIZE && m.blocks() < (SIZE / 512) as u64 {
        return Err(corrupt("sparse segment cannot be opened for append"));
    }
    Ok(file)
}

pub(super) fn segment(dir: &Path, id: Identity, epoch: u64, writable: bool) -> Result<File> {
    let file = open_exact(&dir.join(epoch_name(epoch)), SIZE, writable)?;
    validate_header(&file, id, epoch)?;
    Ok(file)
}

pub(super) fn validate_header(file: &File, id: Identity, epoch: u64) -> Result<()> {
    let mut h = [0; META];
    file.read_exact_at(&mut h, 0)?;
    if h != id.header(epoch) {
        return Err(corrupt("segment identity, version or predecessor mismatch"));
    }
    Ok(())
}

fn zeros(file: &File, mut from: usize, to: usize, buf: &mut [u8]) -> Result<()> {
    while from < to {
        let n = (to - from).min(buf.len());
        file.read_exact_at(&mut buf[..n], from as u64)?;
        if buf[..n].iter().any(|&v| v != 0) {
            return Err(corrupt("nonzero bytes in unused segment area"));
        }
        from += n;
    }
    Ok(())
}

pub(super) fn scan(
    dir: &Path,
    shard: u32,
    writable: bool,
    mut visit: impl FnMut(Event<'_>) -> Result<()>,
) -> Result<(Identity, File, Position, Option<File>, BaseInfo)> {
    let genesis = open_exact(&dir.join(GENESIS), META, writable)?;
    let mut h = [0; META];
    genesis.read_exact_at(&mut h, 0)?;
    let mut id = Identity { shard, id: [0; 16] };
    id.id.copy_from_slice(&h[12..28]);
    if h != id.header(0) {
        return Err(corrupt("genesis shard, version or checksum mismatch"));
    }
    if writable {
        genesis.sync_all()?;
    }
    let mut epochs = BTreeSet::new();
    let mut has_genesis = false;
    let mut tmp_present = false;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(corrupt("non-UTF8 journal file"));
        };
        let ty = entry.file_type()?;
        if name == GENESIS {
            if !ty.is_file() {
                return Err(corrupt("genesis is not a regular file"));
            }
            has_genesis = true;
        } else if name == CHECKPOINT || name == CHECKPOINT_TMP {
            if !ty.is_file() {
                return Err(corrupt("checkpoint is not a regular file"));
            }
            if name == CHECKPOINT_TMP {
                tmp_present = true;
            }
        } else if let Some(epoch) = parse_epoch(name) {
            if !ty.is_file() || !epochs.insert(epoch) {
                return Err(corrupt("invalid or duplicate epoch file"));
            }
            if epochs.len() > MAX_EPOCH_FILES {
                return Err(corrupt("journal file budget exceeded"));
            }
        } else {
            return Err(corrupt("unexpected journal file"));
        }
    }
    if !has_genesis {
        return Err(corrupt("missing genesis file"));
    }
    let (base_epoch, base_chain, base_state) = match read_checkpoint(dir, id, shard)? {
        Some((epoch, chain, state)) => (epoch, chain, Some(state)),
        None => (1, crc32c::crc32c(&h), None),
    };
    if let Some(state) = &base_state {
        visit(Event::Base(state))?;
    }
    let mut reader = Reader::new();
    let mut pos = Position::new(base_epoch, base_chain);
    let mut records = |payload: &[u8]| visit(Event::Record(payload));
    loop {
        if !epochs.contains(&pos.epoch) {
            return Err(corrupt("missing epoch file in chain"));
        }
        let file = segment(dir, id, pos.epoch, writable)?;
        reader.frames(&file, &mut pos, None, &mut records)?;
        let has_seal = sealed(&file, pos)?;
        if writable {
            // SIGKILL can leave readable dirty pages. Re-establish all barriers.
            file.sync_all()?;
        }
        if has_seal {
            pos = Position::new(successor(pos.epoch)?, pos.chain);
            continue;
        }
        reader.complete()?;
        let next = successor(pos.epoch)?;
        let ready = if epochs.contains(&next) {
            let f = segment(dir, id, next, writable)?;
            zeros(&f, META, SIZE, &mut reader.buf)?;
            if writable {
                f.sync_all()?;
            }
            Some(f)
        } else {
            None
        };
        let max_epoch = if ready.is_some() { next } else { pos.epoch };
        if epochs
            .iter()
            .any(|epoch| *epoch >= base_epoch && *epoch > max_epoch)
        {
            return Err(corrupt("missing, duplicate or unexpected journal files"));
        }
        if writable {
            for epoch in epochs.iter().copied().filter(|epoch| *epoch < base_epoch) {
                fs::remove_file(dir.join(epoch_name(epoch)))?;
            }
            if tmp_present {
                match fs::remove_file(dir.join(CHECKPOINT_TMP)) {
                    Ok(()) => {}
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
            }
            File::open(dir)?.sync_all()?;
        }
        return Ok((
            id,
            file,
            pos,
            ready,
            BaseInfo {
                epoch: base_epoch,
                chain: base_chain,
                state: base_state,
            },
        ));
    }
}

pub(super) fn sealed(file: &File, pos: Position) -> Result<bool> {
    let mut seal = [0; FRAME];
    file.read_exact_at(&mut seal, SEAL_AT as u64)?;
    if seal == [0; FRAME] {
        return Ok(false);
    }
    if seal != pos.seal() {
        return Err(corrupt("invalid segment seal"));
    }
    Ok(true)
}

pub(super) struct Reader {
    buf: Vec<u8>,
    record: Vec<u8>,
}

impl Reader {
    pub(super) fn new() -> Self {
        Self {
            buf: vec![0; CHUNK],
            record: Vec::new(),
        }
    }

    pub(super) fn complete(&self) -> Result<()> {
        if self.record.is_empty() {
            Ok(())
        } else {
            Err(corrupt("unfinished logical record"))
        }
    }

    pub(super) fn frames(
        &mut self,
        file: &File,
        pos: &mut Position,
        end: Option<Position>,
        visit: &mut impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        loop {
            if let Some(end) = end {
                if *pos == end {
                    return Ok(());
                }
                if pos.data >= end.data || pos.back <= end.back {
                    return Err(corrupt("pinned end witness mismatch"));
                }
            }
            let mut h = [0; FRAME];
            file.read_exact_at(&mut h, pos.data as u64)?;
            if h == [0; FRAME] {
                if end.is_some() {
                    return Err(corrupt("missing pinned frame"));
                }
                return zeros(file, pos.data + FRAME, pos.back, &mut self.buf);
            }
            let n = pos.length(&h)?;
            if end.is_some_and(|e| pos.data + FRAME + n > e.data)
                || (h[5] & FIRST != 0) != self.record.is_empty()
                || n > MAX_RECORD - self.record.len()
            {
                return Err(corrupt("invalid logical record boundary or size"));
            }
            let payload = &mut self.buf[..n];
            file.read_exact_at(payload, (pos.data + FRAME) as u64)?;
            if frame(pos.epoch, h[5], payload) != h {
                return Err(corrupt("chunk CRC mismatch"));
            }
            let expected = pos.advance(n, &h);
            let mut witness = [0; WITNESS];
            file.read_exact_at(&mut witness, pos.back as u64)?;
            if witness != expected {
                return Err(corrupt("chunk witness mismatch"));
            }
            let last = h[5] & LAST != 0;
            if self.record.is_empty() && last {
                visit(payload)?;
            } else {
                self.record.try_reserve_exact(n).map_err(io::Error::other)?;
                self.record.extend_from_slice(payload);
                if last {
                    visit(&self.record)?;
                    self.record.clear();
                }
            }
        }
    }
}
