//! Advisory index snapshots. A hint lists every record of one sealed segment
//! without its larger values, so opening skips reading them. Hints are checked
//! against their own checksums and the segment length; a missing or damaged
//! hint only costs a full replay.
//!
//! A hint is a run of frame envelopes. Each block repeats (key length, value
//! length or DELETE, expiry, key, then the value when inline or its offset and
//! CRC32). The last block holds the segment length, record count and "END!".

use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::Path;

use tracing::warn;

use crate::frame::{CORRUPT, DELETE, Frame, RECORD};
use crate::index::{INLINE, Location, Storage};
use crate::segment::{Segment, SegmentId};

const MAGIC: &[u8; 4] = b"NDBH";
const TRAILER: &[u8; 4] = b"END!";
const BLOCK: usize = 64 << 10;
/// A hint must be this many times smaller than its segment to be worth keeping.
const RATIO: u64 = 4;

/// Builds the hint for a segment while its records are written or replayed.
/// It gives up, and frees its memory, once the hint stops being much smaller
/// than the segment.
#[derive(Default)]
pub struct Hint {
    bytes: Vec<u8>,
    block: usize,
    count: u64,
    skip: bool,
}

impl Hint {
    /// Record that `key` now lives at `location`, or was deleted. Offsets must
    /// not decrease; `end` is the segment length so far.
    pub fn push(&mut self, key: &[u8], location: Option<&Location>, end: u64) {
        if self.skip {
            return;
        }
        if self.bytes.len() > BLOCK && self.bytes.len() as u64 * RATIO > end {
            *self = Self { skip: true, ..Self::default() };
            return;
        }
        if self.bytes.len() == self.block {
            self.bytes.resize(self.block + Frame::HEADER, 0);
        }
        let key_len = u16::try_from(key.len()).expect("bounded key");
        let (len, expiry) = location.map_or((DELETE, 0), |loc| (loc.len(), loc.expiry()));
        self.bytes.extend_from_slice(&key_len.to_le_bytes());
        self.bytes.extend_from_slice(&len.to_le_bytes());
        self.bytes.extend_from_slice(&expiry.to_le_bytes());
        self.bytes.extend_from_slice(key);
        match location.map(Location::storage) {
            Some(Storage::Inline { bytes, len, .. }) => {
                self.bytes.extend_from_slice(&bytes[..usize::from(*len)]);
            }
            Some(Storage::Disk { offset, crc, .. }) => {
                self.bytes.extend_from_slice(&offset.to_le_bytes());
                self.bytes.extend_from_slice(&crc.to_le_bytes());
            }
            None => (),
        }
        self.count += 1;
        if self.bytes.len() - self.block >= BLOCK {
            self.close();
        }
    }

    /// Checksum the open block.
    pub fn close(&mut self) {
        if self.bytes.len() > self.block {
            Frame::close(MAGIC, &mut self.bytes[self.block..]);
            self.block = self.bytes.len();
        }
    }

    /// Write the hint for a finished segment of `len` bytes, resetting the
    /// builder. Writes nothing when the hint would not pay for itself.
    /// # Errors
    /// Returns filesystem errors, which callers may ignore.
    pub fn save(&mut self, path: &Path, len: u64) -> io::Result<bool> {
        let mut hint = std::mem::take(self);
        if hint.skip || hint.count == 0 || hint.bytes.len() as u64 * RATIO > len {
            return Ok(false);
        }
        hint.close();
        hint.bytes.resize(hint.block + Frame::HEADER, 0);
        hint.bytes.extend_from_slice(&len.to_le_bytes());
        hint.bytes.extend_from_slice(&hint.count.to_le_bytes());
        hint.bytes.extend_from_slice(TRAILER);
        hint.close();
        // Replace instead of truncating, so no mapped file ever shrinks.
        match fs::remove_file(path) {
            Err(error) if error.kind() != ErrorKind::NotFound => return Err(error),
            _ => File::options().write(true).create_new(true).open(path)?.write_all(&hint.bytes)?,
        }
        Ok(true)
    }

    /// [`Hint::save`] beside segment `id`, or go without a hint.
    pub fn store(&mut self, dir: &Path, id: SegmentId, len: u64) {
        if let Err(error) = self.save(&dir.join(id.hint()), len) {
            warn!(%error, number = id.number, "Skipped writing a hint file");
        }
    }

    /// Replay the hint at `path` for a segment of `len` bytes at `slot`,
    /// calling `reserve` with the record count and then `apply` per record.
    /// Returns false when there is no hint.
    /// # Errors
    /// Rejects damaged or mismatched hints. Records already applied are true,
    /// so replaying the whole segment afterwards still gives the right index.
    pub fn load(
        path: &Path,
        slot: u32,
        len: u64,
        reserve: impl FnOnce(usize),
        mut apply: impl FnMut(&[u8], Option<Location>),
    ) -> io::Result<bool> {
        const END: usize = 20;
        let file = match File::open(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
            file => file?,
        };
        let map = Segment::whole(&file)?;
        let split = map.len().checked_sub(Frame::HEADER + END).ok_or(CORRUPT)?;
        let (mut blocks, trailer) = map.split_at(split);
        let trailer = Frame::split(MAGIC, trailer)?.ok_or(CORRUPT)?;
        let count = u64::from_le_bytes(trailer[8..16].try_into().expect("fixed trailer"));
        if trailer[..8] != len.to_le_bytes()
            || &trailer[16..] != TRAILER
            || count > (blocks.len() / RECORD) as u64
        {
            return Err(CORRUPT.into());
        }
        reserve(usize::try_from(count).map_err(|_| CORRUPT)?);
        let mut seen = 0;
        while !blocks.is_empty() {
            let mut body = Frame::split(MAGIC, blocks)?.ok_or(CORRUPT)?;
            blocks = &blocks[Frame::HEADER + body.len()..];
            while !body.is_empty() {
                let (header, rest) = body.split_at_checked(RECORD).ok_or(CORRUPT)?;
                let key_len = u16::from_le_bytes([header[0], header[1]]);
                let len = u16::from_le_bytes([header[2], header[3]]);
                let expiry = u64::from_le_bytes(header[4..].try_into().expect("fixed header"));
                let (key, rest) = rest.split_at_checked(usize::from(key_len)).ok_or(CORRUPT)?;
                let (storage, rest) = if len == DELETE {
                    (None, rest)
                } else if usize::from(len) <= INLINE {
                    let (value, rest) = rest.split_at_checked(usize::from(len)).ok_or(CORRUPT)?;
                    (Some(Storage::new(slot, 0, value)), rest)
                } else {
                    let (offset, rest) = rest.split_first_chunk().ok_or(CORRUPT)?;
                    let (crc, rest) = rest.split_first_chunk().ok_or(CORRUPT)?;
                    let offset = u64::from_le_bytes(*offset);
                    let crc = u32::from_le_bytes(*crc);
                    (Some(Storage::Disk { file: slot, offset, len, crc }), rest)
                };
                apply(key, storage.map(|storage| Location::new(expiry, storage)));
                body = rest;
                seen += 1;
            }
        }
        if seen == count { Ok(true) } else { Err(CORRUPT.into()) }
    }
}
