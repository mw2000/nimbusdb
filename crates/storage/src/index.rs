//! The in-memory index from key to the location of its live value. Values of
//! sixteen bytes or fewer are stored inline to skip positioned reads. Each
//! shard also counts the dead records it knows of in every segment.

use std::io;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use ahash::RandomState;
use hashbrown::HashTable;

use crate::frame::{Body, CORRUPT, Change, RECORD};
use crate::hint::Hint;
use crate::segment::{Handle, Segment, Table};

/// The longest value kept in the index, sized to match a disk descriptor.
pub const INLINE: usize = 16;

/// Where a live value is stored.
#[derive(Clone, Copy)]
pub enum Storage {
    /// The value bytes, zero padded, small enough to skip positioned reads.
    Inline {
        /// The segment slot in the open [`Table`] that holds the record.
        file: u32,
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
            Self::Inline { file, bytes, len }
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

    /// The same value stored elsewhere. Inline values keep no offset.
    #[must_use]
    pub fn at(mut self, slot: u32, target: u64) -> Self {
        match &mut self.storage {
            Storage::Inline { file, .. } => *file = slot,
            Storage::Disk { file, offset, .. } => (*file, *offset) = (slot, target),
        }
        self
    }

    /// Whether this is the value of the record `change` at (`file`, `offset`).
    /// Inline locations do not know their offset, so equal contents in the
    /// same file match: copying an equal record twice is harmless.
    #[must_use]
    pub fn matches(&self, change: Change<'_>, file: u32, offset: u64) -> bool {
        match &self.storage {
            Storage::Inline { file: slot, bytes, len } => {
                *slot == file
                    && self.expiry == change.expiry
                    && change.value == Some(&bytes[..usize::from(*len)])
            }
            Storage::Disk { file: slot, offset: at, .. } => (*slot, *at) == (file, offset),
        }
    }

    /// Whether this and `other` are certainly the same record. Inline
    /// locations never are, since equal values may repeat in one file.
    #[must_use]
    pub fn same(&self, other: &Self) -> bool {
        match (&self.storage, &other.storage) {
            (Storage::Disk { file, offset, .. }, Storage::Disk { file: slot, offset: at, .. }) => {
                (file, offset) == (slot, at)
            }
            _ => false,
        }
    }

    /// The slot of the segment that holds the record.
    #[must_use]
    pub fn slot(&self) -> u32 {
        match self.storage {
            Storage::Inline { file, .. } | Storage::Disk { file, .. } => file,
        }
    }

    /// The segment to read the value from, or `None` when it is inline.
    #[must_use]
    pub fn segment<'a>(&self, table: &'a Table) -> Option<&'a Handle> {
        match self.storage {
            Storage::Inline { .. } => None,
            Storage::Disk { file, .. } => table.get(file),
        }
    }

    /// Read the value into `out`, replacing its contents. `segment` is the one
    /// from [`Location::segment`].
    /// # Errors
    /// Returns read or checksum failures.
    pub fn load(&self, segment: Option<&Segment>, out: &mut Vec<u8>) -> io::Result<()> {
        match &self.storage {
            Storage::Inline { bytes, len, .. } => {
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

/// Value records that a segment still holds but the index no longer needs.
/// Delete markers are never counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Dead {
    /// How many records.
    pub records: u64,
    /// Their encoded size, record headers included and frame headers not.
    pub bytes: u64,
}

impl Dead {
    /// Count the record of `key` with a `len` byte value.
    pub fn add(&mut self, key: &[u8], len: u16) {
        self.records += 1;
        self.bytes += (RECORD + key.len() + usize::from(len)) as u64;
    }
}

/// The dead records of one shard, by segment slot.
#[derive(Default)]
pub struct Ledger {
    first: u32,
    slots: Vec<Dead>,
}

impl Ledger {
    /// The counts of `slot`, unless it was released.
    pub fn entry(&mut self, slot: u32) -> Option<&mut Dead> {
        let at = slot.checked_sub(self.first)? as usize;
        if at >= self.slots.len() {
            self.slots.resize(at + 1, Dead::default());
        }
        Some(&mut self.slots[at])
    }

    /// Count the record of `key` with a `len` byte value in `slot` as dead.
    pub fn bury(&mut self, slot: u32, key: &[u8], len: u16) {
        // Released slots have no file left to count against.
        if let Some(dead) = self.entry(slot) {
            dead.add(key, len);
        }
    }

    /// The dead records counted in `slot`.
    #[must_use]
    pub fn get(&self, slot: u32) -> Dead {
        let at = slot.checked_sub(self.first).map(|at| at as usize);
        at.and_then(|at| self.slots.get(at)).copied().unwrap_or_default()
    }

    /// Forget every slot before `slot`.
    pub fn release(&mut self, slot: u32) {
        let gone = slot.saturating_sub(self.first) as usize;
        self.slots.drain(..gone.min(self.slots.len()));
        self.first = self.first.max(slot);
    }
}

/// One slice of the key directory behind its own lock. The table holds only
/// positions; each entry is one run of bytes in the arena, so a lookup touches
/// the table once and the arena once. Entries never change size, and deleted
/// ones are swept once they fill half of the arena.
///
/// Entry: expiry, then the inline value or (offset, CRC32, unused), then slot,
/// value length, key length and key. An expiry of zero marks a deleted entry.
#[derive(Default)]
#[repr(align(64))]
pub struct Shard {
    table: HashTable<u32>,
    arena: Vec<u8>,
    deleted: usize,
    sweeps: u32,
    /// The dead records that writes to this shard left behind.
    pub dead: Ledger,
    /// The open segments that locations in this shard point into.
    pub segments: Table,
}

impl Shard {
    /// Entry bytes before the key.
    pub const HEAD: usize = 32;

    /// Read the entry at the front of `bytes`.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> (&[u8], Location) {
        let (head, rest) = bytes.split_first_chunk::<{ Self::HEAD }>().expect("whole entry");
        let file = u32::from_le_bytes(head[24..28].try_into().expect("fixed entry"));
        let len = u16::from_le_bytes([head[28], head[29]]);
        let key_len = u16::from_le_bytes([head[30], head[31]]);
        let storage = if usize::from(len) <= INLINE {
            Storage::Inline { file, bytes: head[8..24].try_into().expect("fixed entry"), len }
        } else {
            Storage::Disk {
                file,
                offset: u64::from_le_bytes(head[8..16].try_into().expect("fixed entry")),
                crc: u32::from_le_bytes(head[16..20].try_into().expect("fixed entry")),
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
            Storage::Disk { offset, crc, .. } => {
                head[8..16].copy_from_slice(&offset.to_le_bytes());
                head[16..20].copy_from_slice(&crc.to_le_bytes());
            }
        }
        head[24..28].copy_from_slice(&location.slot().to_le_bytes());
        head[28..30].copy_from_slice(&location.len().to_le_bytes());
        let key_len = u16::try_from(key.len()).expect("bounded key");
        head[30..].copy_from_slice(&key_len.to_le_bytes());
        head
    }

    /// The key of the entry at `at`.
    #[must_use]
    pub fn key(arena: &[u8], at: u32) -> &[u8] {
        let head = &arena[at as usize..];
        let key_len = u16::from_le_bytes([head[30], head[31]]);
        &head[Self::HEAD..Self::HEAD + usize::from(key_len)]
    }

    /// The location of `key`, even when expired.
    #[must_use]
    pub fn peek(&self, hash: u64, key: &[u8]) -> Option<Location> {
        let at = self.table.find(hash, |&at| Self::key(&self.arena, at) == key)?;
        Some(Self::decode(&self.arena[*at as usize..]).1)
    }

    /// Point `key` at `location`, or forget the key when it was deleted or the
    /// location already expired. A value that arrives expired is dead itself.
    pub fn apply(
        &mut self,
        keyed: &RandomState,
        hash: u64,
        key: &[u8],
        location: Option<Location>,
        now: u64,
    ) {
        match location {
            Some(location) if location.expiry > now => self.insert(keyed, hash, key, &location),
            Some(location) => {
                self.dead.bury(location.slot(), key, location.len());
                self.remove(keyed, hash, key);
            }
            None => self.remove(keyed, hash, key),
        }
    }

    /// Point `key` at `location`, counting the record it replaces as dead.
    /// Replaying the record the key already points at counts nothing.
    pub fn insert(&mut self, keyed: &RandomState, hash: u64, key: &[u8], location: &Location) {
        let head = Self::encode(key, location);
        if let Some(&at) = self.table.find(hash, |&at| Self::key(&self.arena, at) == key) {
            let entry = &mut self.arena[at as usize..];
            let old = Self::decode(entry).1;
            entry[..Self::HEAD].copy_from_slice(&head);
            if !old.same(location) {
                self.dead.bury(old.slot(), key, old.len());
            }
            return;
        }
        let at = u32::try_from(self.arena.len()).expect("under 4 GiB of keys per shard");
        self.arena.extend_from_slice(&head);
        self.arena.extend_from_slice(key);
        let arena = &self.arena;
        self.table.insert_unique(hash, at, |&at| keyed.hash_one(Self::key(arena, at)));
    }

    /// Point the key of `change`, whose value is not inline, at its copy at
    /// `target` in `slot`, if it still points into one of the sorted
    /// `sources`, whose record is then dead. Otherwise a newer write or a
    /// delete replaced it, so the copy is dead. Slot order is not log order,
    /// so a newer write can be in any other slot.
    pub fn relocate(
        &mut self,
        hash: u64,
        change: Change<'_>,
        sources: &[u32],
        slot: u32,
        target: u64,
    ) {
        let found = self.table.find(hash, |&at| Self::key(&self.arena, at) == change.key);
        if let Some(&at) = found {
            let entry = &mut self.arena[at as usize..];
            let location = Self::decode(entry).1;
            if sources.binary_search(&location.slot()).is_ok() {
                let head = Self::encode(change.key, &location.at(slot, target));
                entry[..Self::HEAD].copy_from_slice(&head);
                self.dead.bury(location.slot(), change.key, location.len());
                return;
            }
        }
        let len = u16::try_from(change.value.map_or(0, <[u8]>::len)).expect("bounded value");
        self.dead.bury(slot, change.key, len);
    }

    /// Point inline entries that still point into the sorted `sources` at
    /// `slot`, adding each to `moved`. They need no offset, and reading the
    /// arena in order is much faster than looking each key up. Reads up to
    /// `limit` entries from `cursor` on, and returns how many.
    pub fn adopt(
        &mut self,
        sources: &[u32],
        slot: u32,
        moved: &mut Dead,
        cursor: &mut Cursor,
        limit: usize,
    ) -> usize {
        cursor.follow(self.sweeps);
        let mut seen = 0;
        while seen < limit && cursor.at < self.arena.len() {
            let entry = &mut self.arena[cursor.at..];
            let (key, location) = Self::decode(entry);
            let (len, file) = (location.len(), location.slot());
            cursor.at += Self::HEAD + key.len();
            seen += 1;
            if location.expiry > 0
                && usize::from(len) <= INLINE
                && sources.binary_search(&file).is_ok()
            {
                self.dead.bury(file, key, len);
                moved.add(key, len);
                entry[24..28].copy_from_slice(&slot.to_le_bytes());
            }
        }
        seen
    }

    /// Forget keys that expired by `now`. Reads up to `limit` entries from
    /// `cursor` on, and returns how many.
    pub fn expire(
        &mut self,
        keyed: &RandomState,
        now: u64,
        cursor: &mut Cursor,
        limit: usize,
    ) -> usize {
        cursor.follow(self.sweeps);
        let (mut seen, mut expired) = (0, Vec::new());
        for (key, location) in Entries(&self.arena[cursor.at..]).take(limit) {
            cursor.at += Self::HEAD + key.len();
            seen += 1;
            if (1..=now).contains(&location.expiry) {
                expired.push(key.to_vec());
            }
        }
        for key in expired {
            self.remove(keyed, keyed.hash_one(&key[..]), &key);
        }
        seen
    }

    /// Free `slots` with their counts. See [`Table::free`].
    pub fn release(&mut self, slots: impl IntoIterator<Item = u32>) -> Vec<Handle> {
        let old = self.segments.free(slots);
        self.dead.release(self.segments.first());
        old
    }

    /// Forget `key`, counting its record as dead.
    pub fn remove(&mut self, keyed: &RandomState, hash: u64, key: &[u8]) {
        let Ok(entry) = self.table.find_entry(hash, |&at| Self::key(&self.arena, at) == key) else {
            return;
        };
        let (at, _) = entry.remove();
        let entry = &mut self.arena[at as usize..];
        let old = Self::decode(entry).1;
        entry[..8].fill(0);
        self.dead.bury(old.slot(), key, old.len());
        self.deleted += Self::HEAD + key.len();
        if self.deleted > self.arena.len() / 2 {
            self.sweep(keyed);
        }
    }

    /// Rebuild the shard without its deleted entries.
    pub fn sweep(&mut self, keyed: &RandomState) {
        let live = Vec::with_capacity(self.arena.len() - self.deleted);
        let old = std::mem::replace(&mut self.arena, live);
        self.table = HashTable::with_capacity(self.table.len());
        self.deleted = 0;
        self.sweeps = self.sweeps.wrapping_add(1);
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

/// How far a walk through one arena has come.
#[derive(Clone, Copy, Default)]
pub struct Cursor {
    at: usize,
    sweeps: u32,
}

impl Cursor {
    /// Start over if a sweep moved the entries since the last step.
    pub fn follow(&mut self, sweeps: u32) {
        if self.sweeps != sweeps {
            *self = Self { at: 0, sweeps };
        }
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
    /// index still points at in `live`.
    pub fn select<'a>(
        &self,
        slot: u32,
        staged: &mut Vec<(Change<'a>, u64)>,
        live: &mut Vec<(Change<'a>, Location)>,
    ) {
        let staged = self.group(staged.drain(..), |(change, _)| change.key);
        for run in staged.chunk_by(|a, b| a.0 == b.0) {
            let shard = self.read(run[0].0);
            for &(_, hash, (change, offset)) in run {
                let location = shard.peek(hash, change.key);
                if let Some(location) = location.filter(|at| at.matches(change, slot, offset)) {
                    live.push((change, location));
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
        let segment = location.segment(&shard.segments).cloned();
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
            let segment = location.segment(&segments);
            location.load(segment.map(|segment| &***segment), &mut value)?;
            Ok((key, value))
        };
        found.into_iter().map(load).collect()
    }

    /// Point keys at their copied values at offsets in the segment at `slot`.
    /// `sources` are the sorted slots it was copied from. See
    /// [`Shard::relocate`].
    pub fn relocate(&self, sources: &[u32], slot: u32, moves: &[(Change<'_>, u64)]) {
        let moves = self.group(moves.iter(), |(change, _)| change.key);
        for run in moves.chunk_by(|a, b| a.0 == b.0) {
            let mut shard = self.write(run[0].0);
            for &(_, hash, &(change, target)) in run {
                shard.relocate(hash, change, sources, slot, target);
            }
        }
    }

    /// Call `step` on every shard until it has read all entries. It gets how
    /// many entries it may read under one lock and returns how many it did.
    /// `pause` runs after every `chunk` entries with no lock held.
    /// # Errors
    /// Returns the error from `pause`.
    pub fn walk(
        &self,
        chunk: usize,
        pause: &mut impl FnMut() -> io::Result<()>,
        mut step: impl FnMut(&mut Shard, &mut Cursor, usize) -> usize,
    ) -> io::Result<()> {
        let mut left = chunk;
        for shard in 0..Self::SHARDS {
            let mut cursor = Cursor::default();
            loop {
                let seen = step(&mut self.write(shard), &mut cursor, left);
                if seen < left {
                    left -= seen;
                    break;
                }
                left = chunk;
                pause()?;
            }
        }
        Ok(())
    }

    /// Move inline values from the sorted `sources` to `slot`, which holds a
    /// copy of each that was live, `copies` in all. Copies that no entry moves
    /// to are dead, and until the end of this call all of them count as dead.
    /// # Errors
    /// Returns the error from `pause`.
    pub fn adopt(
        &self,
        sources: &[u32],
        slot: u32,
        copies: Dead,
        chunk: usize,
        pause: &mut impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        // Only the sum over all shards counts, so one of them can hold it.
        if let Some(dead) = self.write(0).dead.entry(slot) {
            dead.records += copies.records;
            dead.bytes += copies.bytes;
        }
        let mut moved = Dead::default();
        self.walk(chunk, pause, |shard, cursor, limit| {
            shard.adopt(sources, slot, &mut moved, cursor, limit)
        })?;
        if let Some(dead) = self.write(0).dead.entry(slot) {
            dead.records -= moved.records;
            dead.bytes -= moved.bytes;
        }
        Ok(())
    }

    /// Forget every key that expired by `now`.
    /// # Errors
    /// Returns the error from `pause`.
    pub fn expire(
        &self,
        now: u64,
        chunk: usize,
        pause: &mut impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        self.walk(chunk, pause, |shard, cursor, limit| {
            shard.expire(&self.keyed, now, cursor, limit)
        })
    }

    /// The dead records counted so far in the segment at `slot`. Never too
    /// low; a damaged hint can make it too high. A key that expires while
    /// indexed counts once it is forgotten, see [`Index::expire`].
    #[must_use]
    pub fn dead(&self, slot: u32) -> Dead {
        (0..Self::SHARDS).fold(Dead::default(), |sum, shard| {
            let dead = self.read(shard).dead.get(slot);
            Dead { records: sum.records + dead.records, bytes: sum.bytes + dead.bytes }
        })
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
        let mut shards = self.write_all();
        let release = |shard: &mut RwLockWriteGuard<'_, Shard>| {
            let first = shard.segments.first();
            shard.release(first..slot)
        };
        shards.iter_mut().flat_map(release).collect()
    }

    /// Close the segments at `slots`, which nothing may point at. See
    /// [`Index::release`].
    #[must_use]
    pub fn free(&self, slots: &[u32]) -> Vec<Handle> {
        let mut shards = self.write_all();
        shards.iter_mut().flat_map(|shard| shard.release(slots.iter().copied())).collect()
    }
}
