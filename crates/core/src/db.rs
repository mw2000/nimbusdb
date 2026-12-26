//! The database type: open, read, write, watch and compact. One writer at a
//! time appends to the log; readers never wait for it or for the disk.

use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nimbusdb_storage::{Body, Change, Log, Merge, Pick, Sealer};
use tracing::field::Empty;
use tracing::{debug_span, info_span};

use crate::batch::Batch;
use crate::event::Event;
use crate::observe::{Meter, Observe};

/// The default lifetime of a value set with [`Db::set`] or [`Batch::set`].
pub const DEFAULT_TTL: Duration = Duration::from_secs(7 * 86_400);

/// A sorted snapshot of key/value pairs.
pub type Rows = Vec<(Vec<u8>, Vec<u8>)>;

/// Database configuration. Commits are buffered by the OS by default.
#[derive(Clone)]
pub struct Options {
    /// Rotate before crossing this many bytes. A single commit may exceed it.
    pub segment_bytes: u64,
    /// Wait for the filesystem to persist each commit before acknowledging it.
    pub sync_on_commit: bool,
    /// How many records [`Db::compact`] examines at a time. Smaller values
    /// shorten the longest wait it causes; larger ones finish it sooner.
    pub compact_records: usize,
    /// Make full log files durable on a background thread. Without it, that
    /// happens in [`Db::seal`], [`Db::sync`] and [`Db::compact`], or in a
    /// commit once too many are waiting.
    pub background_seal: bool,
    /// Nanoseconds since the Unix epoch. Supply a monotonic virtual clock for simulation.
    pub clock: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            segment_bytes: 64 << 20,
            sync_on_commit: false,
            compact_records: 512,
            background_seal: true,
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
    /// Rejects a zero segment size or compaction chunk, foreign files, corruption, lock conflicts and I/O errors.
    pub fn open(self, path: impl AsRef<Path>) -> io::Result<Db> {
        let span = info_span!(
            "db.open",
            segment_bytes = self.segment_bytes,
            sync = self.sync_on_commit,
            otel.status_code = Empty
        );
        Meter::new("open").measure(span, || {
            if self.segment_bytes == 0 || self.compact_records == 0 {
                return Err(ErrorKind::InvalidInput.into());
            }
            let log = Log::open(path.as_ref(), (self.clock)(), self.sync_on_commit)?;
            let log = Arc::new(log);
            // A durable log never leaves anything to seal.
            let background = self.background_seal && !self.sync_on_commit;
            let sealer = background.then(|| Sealer::spawn(log.clone())).transpose()?;
            Ok(Db {
                options: self,
                observe: Observe::new(),
                sealer,
                log,
                merging: Mutex::new(()),
                watch: RwLock::new(None),
                sequence: AtomicU64::new(0),
            })
        })
    }
}

/// A single writer and concurrent positioned readers.
pub struct Db {
    options: Options,
    observe: Observe,
    sealer: Option<Sealer>,
    log: Arc<Log>,
    merging: Mutex<()>,
    watch: RwLock<Option<SyncSender<Event>>>,
    sequence: AtomicU64,
}

impl Db {
    /// Open using default options.
    /// # Errors
    /// See [`Options::open`].
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Options::default().open(path)
    }

    /// The metrics of this database.
    #[must_use]
    pub fn observe(&self) -> &Observe {
        &self.observe
    }

    /// The current clock reading, in nanoseconds since the Unix epoch.
    #[must_use]
    pub fn now(&self) -> u64 {
        (self.options.clock)()
    }

    /// The absolute deadline, in clock nanoseconds, of a lifetime starting at
    /// `now`.
    /// # Errors
    /// Rejects deadlines the clock cannot represent.
    pub fn deadline(now: u64, ttl: Duration) -> io::Result<u64> {
        let ns = u64::try_from(ttl.as_nanos()).map_err(|_| ErrorKind::InvalidInput)?;
        now.checked_add(ns).ok_or_else(|| ErrorKind::InvalidInput.into())
    }

    /// The absolute deadline, in clock nanoseconds, of a lifetime starting now.
    /// # Errors
    /// Rejects deadlines the clock cannot represent.
    pub fn expiry(&self, ttl: Duration) -> io::Result<u64> {
        Db::deadline(self.now(), ttl)
    }

    /// Set a value for [`DEFAULT_TTL`].
    /// # Errors
    /// See [`Self::set_with_ttl`].
    pub fn set(&self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.set_with_ttl(key, value, DEFAULT_TTL)
    }

    /// Set a value with a lifetime starting now. Zero expires immediately.
    /// # Errors
    /// Rejects unrepresentable deadlines, records over 32 KiB including 12 bytes of metadata, and I/O failures.
    pub fn set_with_ttl(&self, key: &[u8], value: &[u8], ttl: Duration) -> io::Result<()> {
        let span = debug_span!(
            "db.set",
            key_bytes = key.len(),
            value_bytes = value.len(),
            otel.status_code = Empty
        );
        self.observe.set.measure(span, || {
            let now = self.now();
            let change = Change { key, value: Some(value), expiry: Db::deadline(now, ttl)? };
            change.size()?;
            self.commit_at(now, std::iter::once(change))
        })
    }

    /// Append a tombstone. Missing keys are harmless.
    /// # Errors
    /// Returns size or storage errors.
    pub fn delete(&self, key: &[u8]) -> io::Result<()> {
        let span = debug_span!("db.delete", key_bytes = key.len(), otel.status_code = Empty);
        self.observe.delete.measure(span, || {
            let change = Change { key, value: None, expiry: 0 };
            change.size()?;
            self.commit(std::iter::once(change))
        })
    }

    /// Publish an iterator of changes as one atomic frame. Emits one watch
    /// event per changed key and disconnects the watcher on a full queue.
    /// # Errors
    /// On append or sync failure, reopen to resolve the commit outcome.
    pub fn commit<'a>(&self, changes: impl Iterator<Item = Change<'a>>) -> io::Result<()> {
        self.commit_at(self.now(), changes)
    }

    /// Commit at the fixed clock reading `now`, so a caller that already read
    /// the clock does not pay for a second read. Concurrent commits may share
    /// one write and one sync.
    /// # Errors
    /// See [`Self::commit`].
    pub fn commit_at<'a>(
        &self,
        now: u64,
        changes: impl Iterator<Item = Change<'a>>,
    ) -> io::Result<()> {
        let publish = |body: Body<'_>, apply: &mut dyn FnMut()| self.publish(body, now, apply);
        let rotated = self.log.commit(changes, now, self.options.segment_bytes, publish)?;
        if rotated && let Some(sealer) = &self.sealer {
            sealer.wake();
        }
        Ok(())
    }

    /// Run `apply`, which makes the commit in `body` visible, and tell the
    /// watcher what it changed. Called with the writer lock held.
    pub fn publish(&self, body: Body<'_>, now: u64, apply: &mut dyn FnMut()) {
        let commit = self.sequence.fetch_add(1, Ordering::Relaxed);
        let watch = self.watch.read().expect("watcher panicked");
        let Some(tx) = watch.as_ref() else {
            return apply();
        };
        let events = self.events(body, commit, now).inspect_err(|error| {
            tracing::error!(%error, "Lost a watch event; subscriber must rescan");
        });
        apply();
        let keep = events.is_ok_and(|events| {
            events.into_iter().all(|event| match tx.try_send(event) {
                Ok(()) => true,
                Err(TrySendError::Full(_)) => {
                    Observe::overflow();
                    false
                }
                Err(TrySendError::Disconnected(_)) => false,
            })
        });
        drop(watch);
        if !keep {
            *self.watch.write().expect("watcher panicked") = None;
        }
    }

    /// The events for a commit that is not visible yet, in key byte order.
    /// # Errors
    /// Returns failures to read the values it replaces.
    pub fn events(&self, mut body: Body<'_>, commit: u64, now: u64) -> io::Result<Vec<Event>> {
        let mut events = Vec::new();
        while let Some((change, _)) = body.advance()? {
            let mut value = Vec::new();
            let old = self.log.get(change.key, now, &mut value)?.then_some(value);
            let after = change.value.filter(|_| change.expiry > now).map(<[u8]>::to_vec);
            if old.is_some() || after.is_some() {
                events.push(Event { commit, key: change.key.to_vec(), old, new: after });
            }
        }
        events.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(events)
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
        let span = debug_span!("db.get", key_bytes = key.len(), otel.status_code = Empty);
        self.observe.get.measure(span, || {
            let found = self.log.get(key, self.now(), out)?;
            if found { &self.observe.hits } else { &self.observe.misses }.increment(1);
            tracing::debug!(found, value_bytes = out.len(), "Point read resolved");
            Ok(found)
        })
    }

    /// List live keys in byte order. An empty prefix matches all keys.
    /// # Errors
    /// Fails if a previous commit requires recovery.
    pub fn keys(&self, prefix: &[u8]) -> io::Result<Vec<Vec<u8>>> {
        let span = debug_span!("db.keys", prefix_bytes = prefix.len(), otel.status_code = Empty);
        self.observe.keys.measure(span, || {
            self.log.ready()?;
            Ok(self.log.index().keys(prefix, self.now()))
        })
    }

    /// Read matching pairs in byte order at one instant.
    /// # Errors
    /// Returns storage and checksum failures.
    pub fn scan(&self, prefix: &[u8]) -> io::Result<Rows> {
        let span = debug_span!("db.scan", prefix_bytes = prefix.len(), otel.status_code = Empty);
        self.observe.scan.measure(span, || {
            self.log.ready()?;
            self.log.index().scan(prefix, self.now())
        })
    }

    /// Persist all earlier commits while reads and writes continue.
    /// # Errors
    /// Returns filesystem sync failures.
    pub fn sync(&self) -> io::Result<()> {
        let span = debug_span!("db.sync", otel.status_code = Empty);
        self.observe.sync.measure(span, || Sealer::sync(&self.log))
    }

    /// Make the oldest full log file durable, returning false when none is
    /// waiting. Only useful without [`Options::background_seal`].
    /// # Errors
    /// Returns filesystem errors, after which the database must be reopened.
    pub fn seal(&self) -> io::Result<bool> {
        let span = debug_span!("db.seal", otel.status_code = Empty);
        self.observe.seal.measure(span, || Sealer::step(&self.log))
    }

    /// Remove everything that is deleted, expired or replaced from disk while
    /// reads and writes continue. Files without any of it are left alone.
    /// Everything committed before the call becomes durable.
    /// # Errors
    /// See [`Self::compact_with`].
    pub fn compact(&self) -> io::Result<()> {
        self.compact_with(|| Ok(()))
    }

    /// Compact, calling `pause` between steps while no lock is held. Sleep in
    /// it to spread the work out, or return an error to cancel. It may use the
    /// database but must not compact it, which would deadlock.
    /// # Errors
    /// Returns checksum or filesystem errors, or the error from `pause`. The
    /// data is intact either way.
    pub fn compact_with(&self, pause: impl FnMut() -> io::Result<()>) -> io::Result<()> {
        self.merge(None, pause)
    }

    /// Rewrite only the full log files, and files compacted before, in which
    /// at least `percent` of the bytes are dead. Called often, this writes far
    /// less than [`Self::compact`] for the same disk use: 50 is a good start.
    /// Deleted and replaced values can stay on disk until [`Self::compact`].
    /// # Errors
    /// Rejects more than 100 percent. See [`Self::compact_with`].
    pub fn compact_above(&self, percent: u8) -> io::Result<()> {
        self.compact_above_with(percent, || Ok(()))
    }

    /// [`Self::compact_above`] with the `pause` of [`Self::compact_with`].
    /// # Errors
    /// Rejects more than 100 percent. See [`Self::compact_with`].
    pub fn compact_above_with(
        &self,
        percent: u8,
        pause: impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        if percent > 100 {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.merge(Some(percent), pause)
    }

    /// Compact the files that `percent` picks. See [`Pick`].
    /// # Errors
    /// See [`Self::compact_with`].
    pub fn merge(
        &self,
        percent: Option<u8>,
        pause: impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        let span = info_span!("db.compact", percent, otel.status_code = Empty);
        self.observe.compact.measure(span, || {
            let _merging = self.merging.lock().expect("compaction panicked");
            let size = if percent.is_none() { Merge::FULL } else { 1 };
            let pick = Pick { percent, limit: self.options.segment_bytes.saturating_mul(size) };
            Merge::run(&self.log, self.now(), pick, self.options.compact_records, pause)
        })
    }

    /// Replace the current subscription. A full queue disconnects the watcher,
    /// as does a replaced value that cannot be read; rescan after
    /// disconnection. Expiry alone does not emit an event.
    #[must_use]
    pub fn watch(&self, capacity: usize) -> Receiver<Event> {
        let (tx, rx) = mpsc::sync_channel(capacity);
        *self.watch.write().expect("watcher panicked") = Some(tx);
        rx
    }

    /// Start an atomic write batch. Dropping it rolls back.
    #[must_use]
    pub fn batch(&self) -> Batch<'_> {
        Batch::new(self)
    }
}
