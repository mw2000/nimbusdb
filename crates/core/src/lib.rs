//! Thread-safe Bitcask storage for Unix. Share a `Db` with `Arc` and drop it to close.
//! A commit writes one frame. Call `Db::sync` for a durability barrier unless
//! `Options::sync_on_commit` is enabled. Never modify files behind an open database.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nimbusdb_storage::{Change, Log, check_batch_size};

const WEEK: Duration = Duration::from_secs(7 * 86_400);

/// Database configuration. Commits are buffered by the OS by default.
#[derive(Clone)]
pub struct Options {
    /// Rotate before crossing this many bytes. A single commit may exceed it.
    pub segment_bytes: u64,
    /// Wait for the filesystem to persist each commit before acknowledging it.
    pub sync_on_commit: bool,
    /// Nanoseconds since the Unix epoch. Supply a monotonic virtual clock for simulation.
    pub clock: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            segment_bytes: 64 << 20,
            sync_on_commit: false,
            clock: Arc::new(|| {
                let elapsed =
                    SystemTime::now().duration_since(UNIX_EPOCH).expect("clock before epoch");
                u64::try_from(elapsed.as_nanos()).expect("clock outside supported range")
            }),
        }
    }
}

impl Options {
    /// Open or create a dedicated database directory with an exclusive process lock.
    /// # Errors
    /// Rejects zero segment size, foreign files, corruption, lock conflicts and I/O errors.
    pub fn open(self, path: impl AsRef<Path>) -> io::Result<Db> {
        if self.segment_bytes == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let log = Log::open(path.as_ref(), (self.clock)())?;
        Ok(Db { options: self, state: RwLock::new(State { log, watch: None, sequence: 0 }) })
    }
}

/// One committed change. Old/new presence distinguishes create, update and delete.
#[derive(Debug)]
pub struct Event {
    /// Process-local sequence number shared by all changes in one commit.
    pub commit: u64,
    /// Changed key.
    pub key: Vec<u8>,
    /// Value before this commit, if live.
    pub old: Option<Vec<u8>>,
    /// Value after this commit, if live.
    pub new: Option<Vec<u8>>,
}

struct State {
    log: Log,
    watch: Option<SyncSender<Event>>,
    sequence: u64,
}

/// A single writer and concurrent positioned readers.
pub struct Db {
    options: Options,
    state: RwLock<State>,
}

/// A sorted snapshot of key/value pairs.
pub type Rows = Vec<(Vec<u8>, Vec<u8>)>;

impl Db {
    /// Open using default options.
    /// # Errors
    /// See [`Options::open`].
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Options::default().open(path)
    }

    fn expiry(&self, ttl: Duration) -> io::Result<u64> {
        let ns = u64::try_from(ttl.as_nanos()).map_err(|_| ErrorKind::InvalidInput)?;
        (self.options.clock)().checked_add(ns).ok_or_else(|| ErrorKind::InvalidInput.into())
    }

    /// Set a value for seven days.
    /// # Errors
    /// See [`Self::set_with_ttl`].
    pub fn set(&self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.set_with_ttl(key, value, WEEK)
    }

    /// Set a value with a lifetime starting now. Zero expires immediately.
    /// # Errors
    /// Rejects unrepresentable deadlines, records over 32 KiB including 12 bytes of metadata, and I/O failures.
    pub fn set_with_ttl(&self, key: &[u8], value: &[u8], ttl: Duration) -> io::Result<()> {
        let change = Change { key, value: Some(value), expiry: self.expiry(ttl)? };
        change.size()?;
        self.commit(std::iter::once(change))
    }

    /// Append a tombstone. Missing keys are harmless.
    /// # Errors
    /// Returns size or storage errors.
    pub fn delete(&self, key: &[u8]) -> io::Result<()> {
        let change = Change { key, value: None, expiry: 0 };
        change.size()?;
        self.commit(std::iter::once(change))
    }

    fn commit<'a>(&self, changes: impl Iterator<Item = Change<'a>> + Clone) -> io::Result<()> {
        let mut state = self.state.write().expect("writer panicked");
        let now = (self.options.clock)();
        let mut events = Vec::new();
        if state.watch.is_some() {
            for change in changes.clone() {
                let mut value = Vec::new();
                let old = state.log.get(change.key, now, &mut value)?.then_some(value);
                let after = change.value.filter(|_| change.expiry > now).map(<[u8]>::to_vec);
                if old.is_some() || after.is_some() {
                    events.push(Event {
                        commit: state.sequence,
                        key: change.key.to_vec(),
                        old,
                        new: after,
                    });
                }
            }
        }
        state.log.append(changes, now, self.options.segment_bytes, self.options.sync_on_commit)?;
        state.sequence += 1;
        if let Some(tx) = &state.watch {
            for event in events {
                if tx.try_send(event).is_err() {
                    state.watch = None;
                    break;
                }
            }
        }
        Ok(())
    }

    /// Read a live value. Missing and expired keys return `None`.
    /// # Errors
    /// Returns storage and checksum failures.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let mut value = Vec::new();
        Ok(self.get_into(key, &mut value)?.then_some(value))
    }

    /// Reuse the caller's allocation. Returns false and clears `out` on a miss.
    /// # Errors
    /// Returns storage and checksum failures. Discard `out` on error.
    pub fn get_into(&self, key: &[u8], out: &mut Vec<u8>) -> io::Result<bool> {
        let state = self.state.read().expect("writer panicked");
        state.log.get(key, (self.options.clock)(), out)
    }

    /// List live keys in byte order. An empty prefix matches all keys.
    /// # Errors
    /// Fails if a previous commit requires recovery.
    pub fn keys(&self, prefix: &[u8]) -> io::Result<Vec<Vec<u8>>> {
        let state = self.state.read().expect("writer panicked");
        state.log.keys(prefix, (self.options.clock)())
    }

    /// Read matching pairs in byte order at one instant.
    /// # Errors
    /// Returns storage and checksum failures.
    pub fn scan(&self, prefix: &[u8]) -> io::Result<Rows> {
        let state = self.state.read().expect("writer panicked");
        let now = (self.options.clock)();
        state
            .log
            .keys(prefix, now)?
            .into_iter()
            .map(|key| {
                let mut value = Vec::new();
                assert!(state.log.get(&key, now, &mut value)?);
                Ok((key, value))
            })
            .collect()
    }

    /// Persist all earlier commits.
    /// # Errors
    /// Returns filesystem sync failures.
    pub fn sync(&self) -> io::Result<()> {
        self.state.read().expect("writer panicked").log.sync()
    }

    /// Replace obsolete records with a sealed checkpoint under the writer lock.
    /// # Errors
    /// Returns checksum or filesystem errors, including cleanup failures after publication.
    pub fn compact(&self) -> io::Result<()> {
        self.state.write().expect("writer panicked").log.compact((self.options.clock)())
    }

    /// Replace the current subscription. A full queue disconnects the watcher;
    /// rescan after disconnection. Expiry alone does not emit an event.
    #[must_use]
    pub fn watch(&self, capacity: usize) -> Receiver<Event> {
        let (tx, rx) = mpsc::sync_channel(capacity);
        self.state.write().expect("writer panicked").watch = Some(tx);
        rx
    }

    /// Start an atomic write batch. Dropping it rolls back.
    #[must_use]
    pub fn batch(&self) -> Batch<'_> {
        Batch { db: self, pending: BTreeMap::new(), bytes: 0 }
    }
}

/// Last write wins per key. Reads fall through to the current database, not a snapshot.
pub struct Batch<'a> {
    db: &'a Db,
    pending: BTreeMap<Vec<u8>, Pending>,
    bytes: usize,
}

struct Pending {
    value: Option<Vec<u8>>,
    expiry: u64,
}

impl Batch<'_> {
    /// Stage a seven-day value.
    /// # Errors
    /// See [`Self::set_with_ttl`].
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.set_with_ttl(key, value, WEEK)
    }

    /// Stage a value whose lifetime starts when staged.
    /// # Errors
    /// Rejects oversized records, batches over 8 MiB, or deadline overflow.
    pub fn set_with_ttl(&mut self, key: &[u8], value: &[u8], ttl: Duration) -> io::Result<()> {
        self.stage(Change { key, value: Some(value), expiry: self.db.expiry(ttl)? })
    }

    /// Stage a tombstone.
    /// # Errors
    /// Rejects oversized records or batches.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.stage(Change { key, value: None, expiry: 0 })
    }

    fn stage(&mut self, change: Change<'_>) -> io::Result<()> {
        let mut bytes = self.bytes + change.size()?;
        let entry = self.pending.entry(change.key.to_vec());
        if let Entry::Occupied(ref slot) = entry {
            let old = slot.get();
            bytes -= Change { key: change.key, value: old.value.as_deref(), expiry: old.expiry }
                .size()?;
        }
        check_batch_size(bytes)?;
        let pending = Pending { value: change.value.map(<[u8]>::to_vec), expiry: change.expiry };
        match entry {
            Entry::Occupied(mut slot) => {
                slot.insert(pending);
            }
            Entry::Vacant(slot) => {
                slot.insert(pending);
            }
        }
        self.bytes = bytes;
        Ok(())
    }

    /// Read through staged changes.
    /// # Errors
    /// Returns underlying read errors.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        if let Some(entry) = self.pending.get(key) {
            return Ok(if entry.expiry > (self.db.options.clock)() {
                entry.value.clone()
            } else {
                None
            });
        }
        self.db.get(key)
    }

    /// Check visibility including staged changes.
    /// # Errors
    /// Returns underlying read errors.
    pub fn exists(&self, key: &[u8]) -> io::Result<bool> {
        Ok(self.get(key)?.is_some())
    }

    /// Discard all staged changes.
    pub fn rollback(self) {}

    /// Publish all changes together.
    /// # Errors
    /// On append or sync failure, reopen to resolve the commit outcome.
    pub fn commit(self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.db.commit(self.pending.iter().map(|(key, entry)| Change {
            key,
            value: entry.value.as_deref(),
            expiry: entry.expiry,
        }))
    }
}
