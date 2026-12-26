//! The in-memory index from key to the location of its live value. Values of
//! sixteen bytes or fewer are stored inline to skip positioned reads.

use std::io;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use ahash::RandomState;
use hashbrown::HashTable;

use crate::frame::{Body, CORRUPT, Change};
use crate::hint::Hint;
use crate::segment::{Handle, Segment, Table};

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

    /// The slot of the segment that holds the value, unless it is inline.
    #[must_use]
    pub fn slot(&self) -> Option<u32> {
        match self.storage {
            Storage::Inline { .. } => None,
            Storage::Disk { file, .. } => Some(file),
        }
    }

    /// Read the value into `out`, replacing its contents. `segment` is the one
    /// at [`Location::slot`].
    /// # Errors
    /// Returns read or checksum failures.
    pub fn load(&self, segment: Option<&Segment>, out: &mut Vec<u8>) -> io::Result<()> {
        match &self.storage {
            Storage::Inline { bytes, len } => {
                out.clear();
                out.extend_from_slice(&bytes[..usize::from(*len)]);
            }
            Storage::Disk { offset, len, crc, .. } => {
                let segment = segment.ok_or(CORRUPT)?;
                segment.read(*offset, usize::from(*len), out)?;
                if crc32fast::hash(out) != *crc {
                    return Err(CORRUPT.into());
                }
            }
        }
        Ok(())
    }
}

/// One slice of the key directory behind its own lock. The table holds only
/// positions; each entry is one run of bytes in the arena, so a lookup touches
/// the table once and the arena once. Entries never change size, and deleted
/// ones are swept once they fill half of the arena.
///
/// Entry: expiry, then the inline value or (offset, slot, CRC32), then value
/// length, key length and key. An expiry of zero marks a deleted entry.
#[derive(Default)]
#[repr(align(64))]
pub struct Shard {
    table: HashTable<u32>,
    arena: Vec<u8>,
    dead: usize,
    /// The open segments that locations in this shard point into.
    pub segments: Table,
}

impl Shard {
    /// Entry bytes before the key.
    pub const HEAD: usize = 28;

    /// Read the entry at the front of `bytes`.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> (&[u8], Location) {
        let (head, rest) = bytes.split_first_chunk::<{ Self::HEAD }>().expect("whole entry");
        let key_len = u16::from_le_bytes([head[26], head[27]]);
        let len = u16::from_le_bytes([head[24], head[25]]);
        let storage = if usize::from(len) <= INLINE {
            Storage::Inline { bytes: head[8..24].try_into().expect("fixed entry"), len }
        } else {
            Storage::Disk {
                offset: u64::from_le_bytes(head[8..16].try_into().expect("fixed entry")),
                file: u32::from_le_bytes(head[16..20].try_into().expect("fixed entry")),
                crc: u32::from_le_bytes(head[20..24].try_into().expect("fixed entry")),
                len,
            }
        };
        let expiry = u64::from_le_bytes(head[..8].try_into().expect("fixed entry"));
        (&rest[..usize::from(key_len)], Location::new(expiry, storage))
    }

    /// Everything in an entry but its key.
    #[must_use]
    pub fn encode(key: &[u8], location: &Location) -> [u8; Self::HEAD] {
        let mut head = [0; Self::HEAD];
        head[..8].copy_from_slice(&location.expiry.to_le_bytes());
        match &location.storage {
            Storage::Inline { bytes, .. } => head[8..24].copy_from_slice(bytes),
            Storage::Disk { file, offset, crc, .. } => {
                head[8..16].copy_from_slice(&offset.to_le_bytes());
                head[16..20].copy_from_slice(&file.to_le_bytes());
                head[20..24].copy_from_slice(&crc.to_le_bytes());
            }
        }
        head[24..26].copy_from_slice(&location.len().to_le_bytes());
        let key_len = u16::try_from(key.len()).expect("bounded key");
        head[26..].copy_from_slice(&key_len.to_le_bytes());
        head
    }

    /// The key of the entry at `at`.
    #[must_use]
    pub fn key(arena: &[u8], at: u32) -> &[u8] {
        let head = &arena[at as usize..];
        let key_len = u16::from_le_bytes([head[26], head[27]]);
        &head[Self::HEAD..Self::HEAD + usize::from(key_len)]
    }

    /// The location of `key`, even when expired.
    #[must_use]
    pub fn peek(&self, hash: u64, key: &[u8]) -> Option<Location> {
        let at = self.table.find(hash, |&at| Self::key(&self.arena, at) == key)?;
        Some(Self::decode(&self.arena[*at as usize..]).1)
    }

    /// Point `key` at `location`, or forget the key when it was deleted or the
    /// location already expired.
    pub fn apply(
        &mut self,
        keyed: &RandomState,
        hash: u64,
        key: &[u8],
        location: Option<Location>,
        now: u64,
    ) {
        match location.filter(|location| location.expiry > now) {
            Some(location) => self.insert(keyed, hash, key, &location),
            None => self.remove(keyed, hash, key),
        }
    }

    /// Point `key` at `location`.
    pub fn insert(&mut self, keyed: &RandomState, hash: u64, key: &[u8], location: &Location) {
        let head = Self::encode(key, location);
        if let Some(&at) = self.table.find(hash, |&at| Self::key(&self.arena, at) == key) {
            self.arena[at as usize..][..Self::HEAD].copy_from_slice(&head);
            return;
        }
        let at = u32::try_from(self.arena.len()).expect("under 4 GiB of keys per shard");
        self.arena.extend_from_slice(&head);
        self.arena.extend_from_slice(key);
        let arena = &self.arena;
        self.table.insert_unique(hash, at, |&at| keyed.hash_one(Self::key(arena, at)));
    }

    /// Point `key` at `target` in `slot` if it still points into one of the
    /// sorted `sources`. Slot order is not log order, so a key written since
    /// can be in any other slot.
    pub fn relocate(&mut self, hash: u64, key: &[u8], sources: &[u32], slot: u32, target: u64) {
        let Some(&at) = self.table.find(hash, |&at| Self::key(&self.arena, at) == key) else {
            return;
        };
        let entry = &mut self.arena[at as usize..];
        let location = Self::decode(entry).1;
        if location.slot().is_some_and(|old| sources.binary_search(&old).is_ok()) {
            entry[..Self::HEAD].copy_from_slice(&Self::encode(key, &location.at(slot, target)));
        }
    }

    /// Forget `key`.
    pub fn remove(&mut self, keyed: &RandomState, hash: u64, key: &[u8]) {
        let Ok(entry) = self.table.find_entry(hash, |&at| Self::key(&self.arena, at) == key) else {
            return;
        };
        let (at, _) = entry.remove();
        self.arena[at as usize..][..8].fill(0);
        self.dead += Self::HEAD + key.len();
        if self.dead > self.arena.len() / 2 {
            self.sweep(keyed);
        }
    }

    /// Rebuild the shard without its deleted entries.
    pub fn sweep(&mut self, keyed: &RandomState) {
        let live = Vec::with_capacity(self.arena.len() - self.dead);
        let old = std::mem::replace(&mut self.arena, live);
        self.table = HashTable::with_capacity(self.table.len());
        self.dead = 0;
        for (key, location) in Entries(&old).filter(|(_, location)| location.expiry > 0) {
            self.insert(keyed, keyed.hash_one(key), key, &location);
        }
    }

    /// Every entry in insertion order, deleted ones included.
    #[must_use]
    pub fn entries(&self) -> Entries<'_> {
        Entries(&self.arena)
    }
}

/// Walks the entries of one arena.
pub struct Entries<'a>(&'a [u8]);

impl<'a> Iterator for Entries<'a> {
    type Item = (&'a [u8], Location);

    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        let (key, location) = Shard::decode(self.0);
        self.0 = &self.0[Shard::HEAD + key.len()..];
        Some((key, location))
    }
}

/// The share of the shards that one of several recovery threads fills.
#[derive(Clone, Copy)]
pub struct Part {
    /// Which thread this is, starting at zero.
    pub part: usize,
    /// How many threads there are.
    pub parts: usize,
}

impl Part {
    /// Whether this thread fills `shard`.
    #[must_use]
    pub fn owns(self, shard: usize) -> bool {
        shard % self.parts == self.part
    }
}

/// The key directory: a sharded hash map from key to the location of its live
/// value, with the segments those locations point into. Hashing is keyed per
/// process, so untrusted keys cannot force collisions.
///
/// Shards are only ever locked one at a time or all in order. Nothing here
/// touches a file while a lock is held.
pub struct Index {
    keyed: RandomState,
    shards: Box<[RwLock<Shard>]>,
}

impl Default for Index {
    fn default() -> Self {
        Self::new()
    }
}

impl Index {
    /// Enough that readers rarely meet and that growing one shard is short.
    pub const SHARDS: usize = 64;

    /// An empty index.
    #[must_use]
    pub fn new() -> Self {
        let shards = (0..Self::SHARDS).map(|_| RwLock::default()).collect();
        Self { keyed: RandomState::new(), shards }
    }

    /// The hash of `key` and the shard it selects. The table uses the lowest
    /// and the seven highest bits, so the shard comes from bits in between.
    #[must_use]
    pub fn place(&self, key: &[u8]) -> (u64, usize) {
        let hash = self.keyed.hash_one(key);
        (hash, (hash >> 40) as usize % Self::SHARDS)
    }

    /// Share one shard.
    pub fn read(&self, shard: usize) -> RwLockReadGuard<'_, Shard> {
        self.shards[shard].read().expect("writer panicked")
    }

    /// Own one shard.
    pub fn write(&self, shard: usize) -> RwLockWriteGuard<'_, Shard> {
        self.shards[shard].write().expect("writer panicked")
    }

    /// Share every shard, for one consistent view.
    #[must_use]
    pub fn read_all(&self) -> Vec<RwLockReadGuard<'_, Shard>> {
        (0..Self::SHARDS).map(|shard| self.read(shard)).collect()
    }

    /// Own every shard, for one atomic change.
    #[must_use]
    pub fn write_all(&self) -> Vec<RwLockWriteGuard<'_, Shard>> {
        (0..Self::SHARDS).map(|shard| self.write(shard)).collect()
    }

    /// The number of indexed keys, live and expired.
    #[must_use]
    pub fn len(&self) -> usize {
        self.read_all().iter().map(|shard| shard.table.len()).sum()
    }

    /// Whether the index holds no keys at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Make room for `total` keys in an index that is still empty, in the
    /// shards that belong to `part`.
    pub fn reserve(&self, part: Part, total: usize) {
        for shard in (0..Self::SHARDS).filter(|&shard| part.owns(shard)) {
            let mut shard = self.write(shard);
            if shard.table.is_empty() {
                shard.table = HashTable::with_capacity(total / Self::SHARDS);
            }
        }
    }

    /// Apply a recovered record if its key belongs to `part`.
    pub fn load(&self, part: Part, key: &[u8], location: Option<Location>, now: u64) {
        let (hash, shard) = self.place(key);
        if part.owns(shard) {
            self.write(shard).apply(&self.keyed, hash, key, location, now);
        }
    }

    /// See [`Shard::apply`].
    pub fn apply(&self, key: &[u8], location: Option<Location>, now: u64) {
        let (hash, shard) = self.place(key);
        self.write(shard).apply(&self.keyed, hash, key, location, now);
    }

    /// Apply one commit atomically: no reader sees part of it. `body` is a
    /// frame this process encoded, already written to `slot`. Each record is
    /// noted in `hint`.
    pub fn commit(&self, mut body: Body<'_>, slot: u32, now: u64, hint: &mut Hint) {
        let mut next = || {
            let (change, offset) = body.advance().expect("valid commit")?;
            let location = Location::of(change, slot, offset);
            hint.push(change.key, location.as_ref(), offset);
            Some((change.key, location))
        };
        let first = next().expect("commits are never empty");
        let Some(second) = next() else {
            self.apply(first.0, first.1, now);
            return;
        };
        let changes: Vec<_> = [first, second].into_iter().chain(std::iter::from_fn(next)).collect();
        let mut shards = self.write_all();
        for (key, location) in changes {
            let (hash, shard) = self.place(key);
            shards[shard].apply(&self.keyed, hash, key, location, now);
        }
    }

    /// Drain `staged` records of the segment at `slot`, keeping those the
    /// index still points at in `live` and noting keys expired by `now`.
    pub fn select<'a>(
        &self,
        slot: u32,
        now: u64,
        staged: &mut Vec<(Change<'a>, u64)>,
        live: &mut Vec<(Change<'a>, Location)>,
        expired: &mut Vec<&'a [u8]>,
    ) {
        let staged = self.group(staged.drain(..), |(change, _)| change.key);
        for run in staged.chunk_by(|a, b| a.0 == b.0) {
            let shard = self.read(run[0].0);
            for &(_, hash, (change, offset)) in run {
                match shard.peek(hash, change.key) {
                    Some(location) if location.expiry <= now => expired.push(change.key),
                    Some(location) if location.matches(change, slot, offset) => {
                        live.push((change, location));
                    }
                    _ => (),
                }
            }
        }
    }

    /// Sort `items` by the shard of their key and note its hash. Compaction
    /// takes each shard once per chunk this way: holds stay short, and the
    /// lookups inside one still overlap their cache misses.
    pub fn group<'a, T>(
        &self,
        items: impl Iterator<Item = T>,
        key: impl Fn(&T) -> &'a [u8],
    ) -> Vec<(usize, u64, T)> {
        let place = |item| {
            let (hash, shard) = self.place(key(&item));
            (shard, hash, item)
        };
        let mut items: Vec<_> = items.map(place).collect();
        items.sort_unstable_by_key(|item| item.0);
        items
    }

    /// Read a live value into `out`, clearing it and returning false on a miss.
    /// # Errors
    /// Returns read or checksum failures.
    pub fn get(&self, key: &[u8], now: u64, out: &mut Vec<u8>) -> io::Result<bool> {
        let (hash, shard) = self.place(key);
        let shard = self.read(shard);
        let Some(location) = shard.peek(hash, key).filter(|location| location.expiry > now) else {
            out.clear();
            return Ok(false);
        };
        let segment = location.slot().and_then(|slot| shard.segments.get(slot)).cloned();
        // A page fault must not hold up writers.
        drop(shard);
        location.load(segment.as_ref().map(|segment| &***segment), out)?;
        Ok(true)
    }

    /// Live keys matching `prefix` in byte order.
    #[must_use]
    pub fn keys(&self, prefix: &[u8], now: u64) -> Vec<Vec<u8>> {
        let mut keys = Vec::new();
        for shard in self.read_all() {
            let live = shard.entries().filter(|(_, location)| location.expiry > now);
            keys.extend(live.filter(|(key, _)| key.starts_with(prefix)).map(|(key, _)| key.into()));
        }
        keys.sort_unstable();
        keys
    }

    /// Live keys matching `prefix` in byte order, each with its value, as of
    /// one instant. Values are read after unlocking: segments never change.
    /// # Errors
    /// Returns read or checksum failures.
    pub fn scan(&self, prefix: &[u8], now: u64) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut found = Vec::new();
        let shards = self.read_all();
        let segments = shards[0].segments.clone();
        for shard in shards {
            let live = shard.entries().filter(|(_, location)| location.expiry > now);
            found.extend(
                live.filter(|(key, _)| key.starts_with(prefix)).map(|(key, at)| (key.to_vec(), at)),
            );
        }
        found.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let load = |(key, location): (_, Location)| {
            let mut value = Vec::new();
            let segment = location.slot().and_then(|slot| segments.get(slot));
            location.load(segment.map(|segment| &***segment), &mut value)?;
            Ok((key, value))
        };
        found.into_iter().map(load).collect()
    }

    /// Point keys at their value offsets in the segment at `slot`, except
    /// those written since. `sources` are the sorted slots it was copied from.
    pub fn relocate(&self, sources: &[u32], slot: u32, moves: &[(&[u8], u64)]) {
        let moves = self.group(moves.iter(), |(key, _)| key);
        for run in moves.chunk_by(|a, b| a.0 == b.0) {
            let mut shard = self.write(run[0].0);
            for &(_, hash, &(key, target)) in run {
                shard.relocate(hash, key, sources, slot, target);
            }
        }
    }

    /// Forget `key` if it expired by `now`.
    pub fn expire(&self, key: &[u8], now: u64) {
        let (hash, shard) = self.place(key);
        let mut shard = self.write(shard);
        if shard.peek(hash, key).is_some_and(|location| location.expiry <= now) {
            shard.remove(&self.keyed, hash, key);
        }
    }

    /// Append a segment, or `None` to reserve a slot, and return its slot.
    #[must_use]
    pub fn push(&self, segment: Option<&Arc<Segment>>) -> u32 {
        let mut shards = self.write_all();
        let slot = shards[0].segments.next();
        for shard in &mut shards {
            shard.segments.push(segment.cloned());
        }
        slot
    }

    /// Open a published checkpoint to readers at its reserved `slot`.
    pub fn install(&self, slot: u32, segment: &Arc<Segment>) {
        for mut shard in self.write_all() {
            shard.segments.install(slot, segment.clone());
        }
    }

    /// Close every segment before `slot`, which nothing may point at. Returns
    /// the last references, because unmapping is slow.
    #[must_use]
    pub fn release(&self, slot: u32) -> Vec<Handle> {
        self.write_all().iter_mut().flat_map(|shard| shard.segments.release(slot)).collect()
    }

    /// Close the segments at `slots`, which nothing may point at. See
    /// [`Index::release`].
    #[must_use]
    pub fn free(&self, slots: &[u32]) -> Vec<Handle> {
        let mut shards = self.write_all();
        shards.iter_mut().flat_map(|shard| shard.segments.free(slots.iter().copied())).collect()
    }
}
