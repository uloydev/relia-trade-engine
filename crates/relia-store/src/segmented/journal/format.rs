use super::{corrupt, Result};

pub(super) const GENESIS: &str = "genesis";
pub(super) const META: usize = 48;
pub(super) const SIZE: usize = 64 * 1024 * 1024;
pub(super) const CHUNK: usize = 1024 * 1024;
pub(super) const FRAME: usize = 24;
pub(super) const SEAL_AT: usize = SIZE - FRAME;
pub(super) const WITNESS: usize = 12;
pub(super) const VERSION: u8 = 1;
pub(super) const FIRST: u8 = 1;
pub(super) const LAST: u8 = 2;
pub(super) const CHECKPOINT: &str = "checkpoint";
pub(super) const CHECKPOINT_TMP: &str = ".checkpoint.tmp";
pub(super) const CK_META: usize = 48;
pub(super) const CK_DIGEST: usize = 32;
pub(super) const CK_VERSION: u8 = 1;
pub(super) const MAX_CHECKPOINT_STATE: usize = 256 * 1024 * 1024;
pub(super) const MAX_CHECKPOINT_FILE: u64 = (CK_META + MAX_CHECKPOINT_STATE + CK_DIGEST) as u64;

pub(super) fn frame(epoch: u64, kind: u8, payload: &[u8]) -> [u8; FRAME] {
    let mut h = [0; FRAME];
    h[..4].copy_from_slice(b"RLWA");
    h[4] = VERSION;
    h[5] = kind;
    h[8..16].copy_from_slice(&epoch.to_le_bytes());
    h[16..20].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    let crc = crc32c::crc32c_append(crc32c::crc32c(&h[..20]), payload);
    h[20..].copy_from_slice(&crc.to_le_bytes());
    h
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Position {
    pub(super) epoch: u64,
    pub(super) data: usize,
    pub(super) back: usize,
    pub(super) chain: u32,
}

impl Position {
    pub(super) fn new(epoch: u64, chain: u32) -> Self {
        Self {
            epoch,
            data: META,
            back: SEAL_AT,
            chain,
        }
    }

    pub(super) fn capacity(self) -> usize {
        (self.back - self.data)
            .saturating_sub(4096 + FRAME + WITNESS)
            .min(CHUNK)
    }

    pub(super) fn fits_budget(mut self, mut bytes: usize, max_epoch: u64) -> bool {
        loop {
            if self.capacity() == 0 {
                if self.epoch >= max_epoch {
                    return false;
                }
                self = Self::new(self.epoch + 1, 0);
            }
            let n = bytes.min(self.capacity());
            self.data += FRAME + n;
            self.back -= WITNESS;
            bytes -= n;
            if bytes == 0 {
                return true;
            }
        }
    }

    pub(super) fn advance(&mut self, length: usize, h: &[u8; FRAME]) -> [u8; WITNESS] {
        self.data += FRAME + length;
        self.back -= WITNESS;
        let mut w = [0; WITNESS];
        w[..4].copy_from_slice(b"RWIT");
        w[4..8].copy_from_slice(&(self.data as u32).to_le_bytes());
        self.chain = crc32c::crc32c_append(self.chain, h);
        w[8..].copy_from_slice(&self.chain.to_le_bytes());
        w
    }

    pub(super) fn seal(self) -> [u8; FRAME] {
        let mut s = [0; FRAME];
        s[..4].copy_from_slice(b"RLSL");
        s[4..12].copy_from_slice(&self.epoch.to_le_bytes());
        s[12..16].copy_from_slice(&(self.data as u32).to_le_bytes());
        s[16..20].copy_from_slice(&(self.back as u32).to_le_bytes());
        s[20..].copy_from_slice(&self.chain.to_le_bytes());
        s
    }

    pub(super) fn length(self, h: &[u8; FRAME]) -> Result<usize> {
        let len = u32::from_le_bytes([h[16], h[17], h[18], h[19]]) as usize;
        if &h[..4] != b"RLWA"
            || h[4] != VERSION
            || h[5] > (FIRST | LAST)
            || h[6..8] != [0; 2]
            || h[8..16] != self.epoch.to_le_bytes()
            || self.capacity() == 0
            || len > self.capacity()
            || (len == 0 && h[5] != (FIRST | LAST))
            || (h[5] & LAST == 0 && len != self.capacity())
        {
            return Err(corrupt("bad chunk header, epoch or length"));
        }
        Ok(len)
    }
}
