//! The in-memory index from key to the location of its live value. Values of
//! sixteen bytes or fewer are stored inline to skip positioned reads.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

use ahash::RandomState;
use memmap2::Mmap;

use crate::frame::{CORRUPT, Change};

// Keep small values in the same space as a positioned read descriptor.
const INLINE: usize = 16;

/// Where a live value is stored.
pub enum Storage {
    /// The value bytes, zero padded, small enough to skip positioned reads.
    Inline {
        /// The value, zero padded to the inline capacity.
        bytes: [u8; INLINE],
        /// The value length.
        len: u16,
    },
    /// A positioned read into a segment, protected by a checksum.
    Disk {
        /// The segment slot in the open file list.
        file: u32,
        /// The byte offset of the value.
        offset: u64,
        /// The value length.
        len: u16,
        /// The CRC32 of the value bytes.
        crc: u32,
    },
}

impl Storage {
    /// Choose inline storage for small values, checksummed disk storage otherwise.
    #[must_use]
    pub fn new(file: usize, offset: u64, value: &[u8]) -> Self {
        let len = u16::try_from(value.len()).expect("bounded value");
        if value.len() <= INLINE {
            let mut bytes = [0; INLINE];
            bytes[..value.len()].copy_from_slice(value);
            Self::Inline { bytes, len }
        } else {
            Self::Disk {
                file: u32::try_from(file).expect("open descriptor limit"),
                offset,
                len,
                crc: crc32fast::hash(value),
            }
        }
    }
}

/// The expiry and storage of one live value.
pub struct Location {
    expiry: u64,
    storage: Storage,
}

const _: () = assert!(size_of::<Location>() <= 32);

impl Location {
    /// The absolute Unix time in nanoseconds when this value stops being live.
    #[must_use]
    pub fn expiry(&self) -> u64 {
        self.expiry
    }

    /// Read the value into `out`, replacing its contents. Sealed segments are
    /// read from their memory mapping; the active segment falls back to a
    /// positioned read because it may have grown past its mapping.
    /// # Errors
    /// Returns positioned read or checksum failures.
    pub fn load(&self, files: &[File], maps: &[Option<Mmap>], out: &mut Vec<u8>) -> io::Result<()> {
        match &self.storage {
            Storage::Inline { bytes, len } => {
                out.clear();
                out.extend_from_slice(&bytes[..usize::from(*len)]);
            }
            Storage::Disk { file, offset, len, crc } => {
                out.clear();
                let slot = *file as usize;
                let end = *offset + u64::from(*len);
                if let Some(map) = maps.get(slot).and_then(Option::as_ref) {
                    let start = usize::try_from(*offset).map_err(|_| CORRUPT)?;
                    let end = usize::try_from(end).map_err(|_| CORRUPT)?;
                    let bytes = map.get(start..end).ok_or(CORRUPT)?;
                    out.extend_from_slice(bytes);
                } else {
                    out.resize(usize::from(*len), 0);
                    files[slot].read_exact_at(out, *offset)?;
                }
                if crc32fast::hash(out) != *crc {
                    return Err(CORRUPT.into());
                }
            }
        }
        Ok(())
    }

    /// Point a disk value at its compacted home on segment zero. Inline values
    /// never move.
    pub fn relocate(&mut self, offset: u64) {
        if let Storage::Disk { file, offset: at, .. } = &mut self.storage {
            *file = 0;
            *at = offset;
        }
    }
}

/// A hash map from key to the location of its live value. Hashing is keyed
/// per process, so untrusted keys cannot force collisions.
#[derive(Default)]
pub struct Index {
    map: HashMap<Box<[u8]>, Location, RandomState>,
}

impl Index {
    /// An empty index.
    #[must_use]
    pub fn new() -> Self {
        Self { map: HashMap::with_hasher(RandomState::new()) }
    }

    /// The number of indexed keys, live and expired.
    #[must_use]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether the index holds no keys at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Point `key` at `change`'s value, or forget the key when the change is a
    /// tombstone or already expired.
    pub fn apply(&mut self, file: usize, offset: u64, change: Change<'_>, now: u64) {
        let Some(value) = change.value.filter(|_| change.expiry > now) else {
            self.map.remove(change.key);
            return;
        };
        let location =
            Location { expiry: change.expiry, storage: Storage::new(file, offset, value) };
        if let Some(old) = self.map.get_mut(change.key) {
            *old = location;
        } else {
            self.map.insert(change.key.into(), location);
        }
    }

    /// The live location of `key`, or `None` when missing or expired.
    #[must_use]
    pub fn get(&self, key: &[u8], now: u64) -> Option<&Location> {
        self.map.get(key).filter(|loc| loc.expiry() > now)
    }

    /// Live keys matching `prefix` in byte order.
    #[must_use]
    pub fn keys(&self, prefix: &[u8], now: u64) -> Vec<Vec<u8>> {
        let mut keys: Vec<_> = self
            .map
            .iter()
            .filter(|(key, loc)| loc.expiry() > now && key.starts_with(prefix))
            .map(|(key, _)| key.to_vec())
            .collect();
        keys.sort_unstable();
        keys
    }

    /// Every key and location, including expired ones, in map order.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&Box<[u8]>, &mut Location)> {
        self.map.iter_mut()
    }

    /// Forget expired entries.
    pub fn retain_live(&mut self, now: u64) {
        self.map.retain(|_, loc| loc.expiry() > now);
    }
}
