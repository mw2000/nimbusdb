//! Atomic multi-key commits with read-through staging. Last write wins per
//! key; dropping a batch rolls it back.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::io::{self};
use std::time::Duration;

use ahash::RandomState;
use nimbusdb_storage::{Change, Frame};
use tracing::debug_span;
use tracing::field::Empty;

use crate::db::{DEFAULT_TTL, Db};
use crate::observe::Observe;

/// Staged state for one key inside a [`Batch`].
pub struct Pending {
    value: Option<Vec<u8>>,
    expiry: u64,
}

/// An atomic write batch. Reads fall through to the current database, not a
/// snapshot, so staged changes are visible before commit. The clock is read
/// once per batch and every staged lifetime starts from that reading.
pub struct Batch<'a> {
    db: &'a Db,
    pending: HashMap<Vec<u8>, Pending, RandomState>,
    bytes: usize,
    start: Option<u64>,
}

impl<'a> Batch<'a> {
    /// Start a batch against `db`.
    #[must_use]
    pub fn new(db: &'a Db) -> Self {
        Self { db, pending: HashMap::with_hasher(RandomState::new()), bytes: 0, start: None }
    }

    /// Stage a value for [`DEFAULT_TTL`].
    /// # Errors
    /// See [`Self::set_with_ttl`].
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.set_with_ttl(key, value, DEFAULT_TTL)
    }

    /// Stage a value whose lifetime starts when staged.
    /// # Errors
    /// Rejects oversized records, batches over 8 MiB, or deadline overflow.
    pub fn set_with_ttl(&mut self, key: &[u8], value: &[u8], ttl: Duration) -> io::Result<()> {
        let start = *self.start.get_or_insert_with(|| self.db.now());
        self.stage(Change { key, value: Some(value), expiry: Db::deadline(start, ttl)? })
    }

    /// Stage a tombstone.
    /// # Errors
    /// Rejects oversized records or batches.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.stage(Change { key, value: None, expiry: 0 })
    }

    /// Stage a change, replacing any earlier value for the same key.
    /// # Errors
    /// Rejects oversized records or batches.
    pub fn stage(&mut self, change: Change<'_>) -> io::Result<()> {
        let mut bytes = self.bytes + change.size()?;
        let entry = self.pending.entry(change.key.to_vec());
        if let Entry::Occupied(ref slot) = entry {
            let old = slot.get();
            bytes -= Change { key: change.key, value: old.value.as_deref(), expiry: old.expiry }
                .size()?;
        }
        Frame::check_batch(bytes)?;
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
            return Ok(if entry.expiry > self.db.now() { entry.value.clone() } else { None });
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

    /// Publish all changes together as one frame.
    /// # Errors
    /// On append or sync failure, reopen to resolve the commit outcome.
    pub fn commit(self) -> io::Result<()> {
        let span = debug_span!(
            "db.batch",
            records = self.pending.len(),
            bytes = self.bytes,
            otel.status_code = Empty
        );
        Observe::measure("batch", span, || {
            if self.pending.is_empty() {
                return Ok(());
            }
            self.db.commit(self.pending.iter().map(|(key, entry)| Change {
                key,
                value: entry.value.as_deref(),
                expiry: entry.expiry,
            }))
        })
    }
}
