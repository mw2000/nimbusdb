//! The in-memory index from key to the location of its live value. Values of
//! sixteen bytes or fewer are stored inline to skip positioned reads.

use std::collections::HashMap;
use std::io;

use ahash::RandomState;

use crate::frame::{CORRUPT, Change};
use crate::segment::Table;

/// The longest value kept in the index, sized to match a disk descriptor.
pub const INLINE: usize = 16;

/// Where a live value is stored.
#[derive(Clone, Copy)]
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
        /// The segment slot in the open [`Table`].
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
    pub fn new(file: u32, offset: u64, value: &[u8]) -> Self {
        let len = u16::try_from(value.len()).expect("bounded value");
        if value.len() <= INLINE {
            let mut bytes = [0; INLINE];
            bytes[..value.len()].copy_from_slice(value);
            Self::Inline { bytes, len }
        } else {
            Self::Disk { file, offset, len, crc: crc32fast::hash(value) }
        }
    }
}

/// The expiry and storage of one live value.
#[derive(Clone, Copy)]
pub struct Location {
    expiry: u64,
    storage: Storage,
}

const _: () = assert!(size_of::<Location>() <= 32);

impl Location {
    /// A value that lives in `storage` until `expiry`.
    #[must_use]
    pub fn new(expiry: u64, storage: Storage) -> Self {
        Self { expiry, storage }
    }

    /// Where `change` puts its value when written to slot `file` with the
    /// value at `offset`, or `None` for a tombstone.
    #[must_use]
    pub fn of(change: Change<'_>, file: u32, offset: u64) -> Option<Self> {
        Some(Self::new(change.expiry, Storage::new(file, offset, change.value?)))
    }

    /// The absolute Unix time in nanoseconds when this value stops being live.
    #[must_use]
    pub fn expiry(&self) -> u64 {
        self.expiry
    }

    /// Where the value bytes are.
    #[must_use]
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// The value length.
    #[must_use]
    pub fn len(&self) -> u16 {
        match self.storage {
            Storage::Inline { len, .. } | Storage::Disk { len, .. } => len,
        }
    }

    /// Whether the value has no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The same value stored elsewhere. Inline values have no address.
    #[must_use]
    pub fn at(mut self, slot: u32, target: u64) -> Self {
        if let Storage::Disk { file, offset, .. } = &mut self.storage {
            (*file, *offset) = (slot, target);
        }
        self
    }

    /// Whether this is the value of the record `change` at (`file`, `offset`).
    /// Inline locations do not know their record, so equal contents match:
    /// copying an equal record twice is harmless.
    #[must_use]
    pub fn matches(&self, change: Change<'_>, file: u32, offset: u64) -> bool {
        match &self.storage {
            Storage::Inline { bytes, len } => {
                self.expiry == change.expiry && change.value == Some(&bytes[..usize::from(*len)])
            }
            Storage::Disk { file: slot, offset: at, .. } => (*slot, *at) == (file, offset),
        }
    }

    /// Read the value into `out`, replacing its contents.
    /// # Errors
    /// Returns read or checksum failures.
    pub fn load(&self, segments: &Table, out: &mut Vec<u8>) -> io::Result<()> {
        match &self.storage {
            Storage::Inline { bytes, len } => {
                out.clear();
                out.extend_from_slice(&bytes[..usize::from(*len)]);
            }
            Storage::Disk { file, offset, len, crc } => {
                let segment = segments.get(*file).ok_or(CORRUPT)?;
                segment.read(*offset, usize::from(*len), out)?;
                if crc32fast::hash(out) != *crc {
                    return Err(CORRUPT.into());
                }
            }
        }
        Ok(())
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

    /// Make room for `additional` keys.
    pub fn reserve(&mut self, additional: usize) {
        self.map.reserve(additional);
    }

    /// Point `key` at `location`, or forget the key when it was deleted or the
    /// location already expired.
    pub fn apply(&mut self, key: &[u8], location: Option<Location>, now: u64) {
        let Some(location) = location.filter(|loc| loc.expiry() > now) else {
            self.map.remove(key);
            return;
        };
        if let Some(old) = self.map.get_mut(key) {
            *old = location;
        } else {
            self.map.insert(key.into(), location);
        }
    }

    /// The location of `key`, even when expired.
    #[must_use]
    pub fn peek(&self, key: &[u8]) -> Option<&Location> {
        self.map.get(key)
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

    /// Point `key` at its copy in the checkpoint at `slot`, unless a write
    /// newer than the checkpoint already replaced it.
    pub fn relocate(&mut self, key: &[u8], slot: u32, target: u64) {
        if let Some(location) = self.map.get_mut(key)
            && matches!(location.storage, Storage::Disk { file, .. } if file < slot)
        {
            *location = location.at(slot, target);
        }
    }

    /// Forget `key` if it expired by `now`.
    pub fn expire(&mut self, key: &[u8], now: u64) {
        if self.map.get(key).is_some_and(|loc| loc.expiry() <= now) {
            self.map.remove(key);
        }
    }
}
