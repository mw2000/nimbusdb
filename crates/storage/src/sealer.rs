//! Makes rotated logs durable without the log lock. Rotation only switches
//! files, so the log it leaves may still be in the page cache. The new log
//! starts as a `.tail` whose name records how long its predecessor must be,
//! and becomes a `.log` once the predecessor is durable. After power loss,
//! recovery compares that length to decide whether the tail may be kept.
//!
//! Logs are sealed oldest first, so the durable logs always form a prefix.

use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use metrics::{gauge, histogram};
use tracing::{debug_span, error, warn};

use crate::hint::Hint;
use crate::log::{Log, SEAL_SECONDS, UNSEALED};
use crate::segment::{Entry, Segment, SegmentId};

/// A rotated log that is not durable yet.
pub struct Pending {
    /// The rotated log.
    pub segment: Arc<Segment>,
    /// Its hint, still in memory.
    pub hint: Hint,
    /// Its final length.
    pub len: u64,
}

impl Pending {
    /// Hand out this log for sealing, leaving a placeholder without its hint.
    #[must_use]
    pub fn take(&mut self) -> Self {
        let hint = std::mem::take(&mut self.hint);
        Self { segment: self.segment.clone(), hint, len: self.len }
    }

    /// Sync and map the log, write its hint, then let its successor drop the
    /// `.tail` name. The directory sync also persists the successor's entry.
    /// # Errors
    /// Returns filesystem errors. A hint that cannot be written is skipped.
    pub fn seal(mut self, dir: &Path) -> io::Result<()> {
        let id = self.segment.id();
        let _span = debug_span!("storage.seal", number = id.number, bytes = self.len).entered();
        let start = Instant::now();
        self.segment.file().sync_all()?;
        self.segment.seal()?;
        if let Err(error) = self.hint.save(&dir.join(id.hint()), self.len) {
            warn!(%error, number = id.number, "Skipped writing a hint file");
        }
        let next = SegmentId { number: id.number + 1, base: false };
        let tail = Entry { id: next, after: Some(self.len) };
        fs::rename(dir.join(tail.filename()), dir.join(next.filename()))?;
        File::open(dir)?.sync_all()?;
        histogram!(SEAL_SECONDS).record(start.elapsed().as_secs_f64());
        Ok(())
    }
}

/// Seals rotated logs, on its own thread or on whichever thread asks.
pub struct Sealer {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Sealer {
    /// Rotated logs that may wait at once. Past this, writers seal one
    /// themselves, which bounds open files and how much recovery must replay.
    pub const BACKLOG: usize = 16;

    /// Seal logs in the background whenever [`Sealer::wake`] is called.
    /// # Errors
    /// Returns thread creation failures.
    pub fn spawn(log: Arc<Log>) -> io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = thread::Builder::new().name("nimbusdb-sealer".into()).spawn(move || {
            while !stopped.load(Ordering::Acquire) {
                match Self::step(&log) {
                    Ok(true) => (),
                    Ok(false) => thread::park(),
                    Err(error) => {
                        error!(%error, "Stopped sealing logs; reopen the database");
                        return;
                    }
                }
            }
        })?;
        Ok(Self { stop, thread: Some(thread) })
    }

    /// Tell the background thread that a log was rotated.
    pub fn wake(&self) {
        if let Some(thread) = &self.thread {
            thread.thread().unpark();
        }
    }

    /// Seal the oldest rotated log. Returns false when none is waiting.
    /// # Errors
    /// Returns filesystem errors, after which the log refuses further use: the
    /// kernel may have dropped the pages, so retrying could falsely succeed.
    pub fn step(log: &Log) -> io::Result<bool> {
        let _gate = log.gate();
        log.ready()?;
        let Some(pending) = log.pending().front_mut().map(Pending::take) else {
            return Ok(false);
        };
        pending.seal(log.path()).inspect_err(|_| log.fail())?;
        let mut queue = log.pending();
        queue.pop_front().expect("one seal at a time");
        gauge!(UNSEALED).set(f64::from(u32::try_from(queue.len()).expect("bounded")));
        Ok(true)
    }

    /// Seal every rotated log up to and including `number`.
    /// # Errors
    /// See [`Sealer::step`].
    pub fn through(log: &Log, number: u64) -> io::Result<()> {
        log.ready()?;
        while log.pending().front().is_some_and(|front| front.segment.id().number <= number) {
            Self::step(log)?;
        }
        Ok(())
    }

    /// Persist every commit made before this call without blocking others.
    /// # Errors
    /// See [`Sealer::step`].
    pub fn sync(log: &Log) -> io::Result<()> {
        let active = log.active()?;
        Self::through(log, active.id().number - 1)?;
        active.file().sync_data().inspect_err(|_| log.fail())
    }
}

impl Drop for Sealer {
    /// Wait for the log being sealed, if any. Recovery handles the rest.
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.wake();
        if let Some(thread) = self.thread.take() {
            // The thread already reported its own failure.
            let _ = thread.join();
        }
    }
}
