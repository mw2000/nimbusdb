//! The exclusively locked segment directory and its in-memory key index.
//! Only a log that was never sealed can have a torn tail; recovery truncates
//! it and drops the logs after it, none of which was ever reported durable.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use metrics::{
    Histogram, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};
use tracing::field::Empty;
use tracing::{debug_span, info, info_span, trace_span, warn};

use crate::frame::{CORRUPT, Change, Frame, Records};
use crate::hint::Hint;
use crate::index::{Index, Location};
use crate::merge::Merge;
use crate::sealer::Pending;
use crate::segment::{Directory, Entry, Segment, SegmentId, Table};

const FRAME_BYTES: &str = "nimbusdb_storage.frame_bytes";
const HINTS: &str = "nimbusdb_storage.hints_total";
const ROTATIONS: &str = "nimbusdb_storage.rotations_total";
/// How long each background seal took.
pub const SEAL_SECONDS: &str = "nimbusdb_storage.seal_duration_seconds";
const UNSEALED: &str = "nimbusdb_storage.unsealed_segments";
const TORN_TAILS: &str = "nimbusdb_storage.torn_tails_total";

static DESCRIBE: LazyLock<()> = LazyLock::new(|| {
    describe_histogram!(FRAME_BYTES, metrics::Unit::Bytes, "Encoded commit frame sizes");
    describe_counter!(HINTS, "Sealed segments opened by hint result: used, missing or rejected");
    describe_counter!(ROTATIONS, "Active segment rotations");
    describe_histogram!(SEAL_SECONDS, metrics::Unit::Seconds, "Time to make a rotated log durable");
    describe_gauge!(UNSEALED, "Rotated logs waiting to be made durable");
    describe_counter!(TORN_TAILS, "Recoveries that truncated a torn final append");
});

/// An exclusively locked segment directory and its in-memory key index.
pub struct Log {
    dir: Directory,
    segments: Table,
    last: u64,
    end: u64,
    index: Index,
    hint: Hint,
    buffer: Vec<u8>,
    failed: bool,
    durable: bool,
    pending: VecDeque<Pending>,
    gate: Arc<Mutex<()>>,
    frame_bytes: Histogram,
}

impl Log {
    /// Recover the latest checkpoint and subsequent writes at Unix time `now`
    /// in nanoseconds, taking an exclusive process lock on the directory.
    /// With `durable`, every append and rotation is synced before it returns.
    /// # Errors
    /// Returns lock, corruption and filesystem errors.
    pub fn open(path: &Path, now: u64, durable: bool) -> io::Result<Self> {
        LazyLock::force(&DESCRIBE);
        let span = info_span!("storage.open", path = %path.display(), files = Empty).entered();
        let dir = Directory::open(path)?;
        let list = Entry::scan(&dir.path)?;
        span.record("files", list.len());
        let start = list.iter().rposition(|entry| entry.id.base).unwrap_or(0);
        let mut log = Self {
            dir,
            segments: Table::default(),
            last: 0,
            end: 0,
            index: Index::new(),
            hint: Hint::default(),
            buffer: Vec::new(),
            failed: false,
            durable,
            pending: VecDeque::new(),
            gate: Arc::default(),
            frame_bytes: histogram!(FRAME_BYTES),
        };
        for (i, &entry) in list.iter().enumerate().skip(start) {
            let id = entry.id;
            // A tail behind a segment that is not a log cannot come from a crash.
            if !id.base && log.last.checked_add(1) != Some(id.number)
                || entry.after.is_some() && log.segments.active().is_none_or(|s| s.id().base)
            {
                return Err(CORRUPT.into());
            }
            let next = list.get(i + 1).map(|next| next.after);
            // Unless a plain segment follows, the log may be unsealed.
            let writable = !id.base && next != Some(None);
            // An earlier iteration made the predecessor durable and renamed this.
            let path = log.dir.path.join(id.filename());
            let file = File::options().read(true).append(writable).open(path)?;
            let segment = Segment::new(id, file);
            if writable {
                log.recover(&segment, next.flatten(), now)?;
            } else {
                segment.seal()?;
                log.replay(&segment, now)?;
            }
            let end = log.end;
            log.segments.push(Some(Arc::new(segment)));
            log.last = id.number;
            let Some(expected) = next.flatten().filter(|_| writable) else { continue };
            if end == expected {
                let hint = std::mem::take(&mut log.hint);
                let segment = log.segments.active().expect("just pushed").clone();
                Pending { segment, hint, len: end }.seal(&log.dir.path)?;
                continue;
            }
            // Power failed before this log was durable. Drop newer logs first,
            // newest first, so another crash leaves the same situation.
            warn!(number = id.number, end, expected, "Discarded logs after an unsynced one");
            for later in list[i + 1..].iter().rev() {
                later.remove(&log.dir.path)?;
            }
            log.dir.lock.sync_all()?;
            break;
        }
        info!(keys = log.index.len(), "Recovered database");
        if log.segments.active().is_none_or(|segment| segment.id().base) {
            log.create(None)?;
        }
        Ok(log)
    }

    /// Rebuild the index from a log that may not have been sealed, truncating
    /// a torn final append. `expected` is its full length when a tail knows it.
    /// # Errors
    /// Returns corruption, truncation and filesystem errors.
    pub fn recover(
        &mut self,
        segment: &Segment,
        expected: Option<u64>,
        now: u64,
    ) -> io::Result<()> {
        let map = Segment::map(segment.file())?;
        let _span = debug_span!("storage.recover", bytes = map.len()).entered();
        let slot = self.segments.next();
        let mut records = Records::new(&map);
        while let Some((change, offset)) = records.advance()? {
            let location = Location::of(change, slot, offset);
            self.hint.push(change.key, location.as_ref(), offset);
            self.index.apply(change.key, location, now);
        }
        let (end, len) = (records.end() as u64, map.len() as u64);
        // The mapping must be gone before its file shrinks.
        drop(map);
        self.end = end;
        // A log of full length holds only whole frames, so this one is damaged.
        if expected.is_some_and(|expected| len > expected || (len == expected && end < len)) {
            return Err(CORRUPT.into());
        }
        if end < len {
            warn!(bytes = len - end, "Truncated a torn final append");
            counter!(TORN_TAILS).increment(1);
            segment.file().set_len(end)?;
            segment.file().sync_data()?;
        }
        Ok(())
    }

    /// Rebuild the index from a sealed segment, through its hint when it has a
    /// valid one. Values skipped this way are still checksummed when read.
    /// # Errors
    /// Returns corruption, including any torn tail, and filesystem errors.
    pub fn replay(&mut self, segment: &Segment, now: u64) -> io::Result<()> {
        let frames = segment.frames()?;
        let len = frames.len() as u64;
        let span =
            debug_span!("storage.replay", base = segment.id().base, bytes = len, hint = Empty)
                .entered();
        let slot = self.segments.next();
        let index = RefCell::new(&mut self.index);
        let hint = Hint::load(
            &self.dir.path.join(segment.id().hint()),
            slot,
            len,
            |count| {
                let mut index = index.borrow_mut();
                if index.is_empty() {
                    index.reserve(count);
                }
            },
            |key, location| index.borrow_mut().apply(key, location, now),
        );
        let result = match hint {
            Ok(true) => "used",
            Ok(false) => "missing",
            Err(error) => {
                warn!(%error, number = segment.id().number, "Ignored an unusable hint file");
                "rejected"
            }
        };
        span.record("hint", result);
        counter!(HINTS, "result" => result).increment(1);
        if result == "used" {
            return Ok(());
        }
        let mut records = Records::new(frames);
        while let Some((change, offset)) = records.advance()? {
            self.index.apply(change.key, Location::of(change, slot, offset), now);
        }
        if records.end() == frames.len() { Ok(()) } else { Err(CORRUPT.into()) }
    }

    /// Switch to the next numbered log. The old one is made durable now when
    /// the log is `durable`, and otherwise queued for a [`crate::Sealer`].
    /// `reserve` leaves a slot for a checkpoint between the two.
    /// # Errors
    /// Returns sync, creation and directory errors.
    pub fn rotate(&mut self, reserve: bool) -> io::Result<()> {
        let segment = self.segments.active().expect("active log").clone();
        let pending = Pending { segment, hint: std::mem::take(&mut self.hint), len: self.end };
        if reserve {
            self.segments.push(None);
        }
        self.create(Some(self.end))?;
        if self.durable {
            return pending.seal(&self.dir.path);
        }
        self.pending.push_back(pending);
        gauge!(UNSEALED).set(f64::from(u32::try_from(self.pending.len()).expect("bounded")));
        Ok(())
    }

    /// Create the next numbered log and make it active. `after` is the length
    /// of a predecessor that is not durable; without one the directory is synced.
    /// # Errors
    /// Returns creation and directory errors.
    pub fn create(&mut self, after: Option<u64>) -> io::Result<()> {
        let id = SegmentId { number: self.last.checked_add(1).ok_or(CORRUPT)?, base: false };
        let _span = debug_span!("storage.create", number = id.number).entered();
        let file = File::options()
            .read(true)
            .append(true)
            .create_new(true)
            .open(self.dir.path.join(Entry { id, after }.filename()))?;
        if after.is_none() {
            self.dir.lock.sync_all()?;
        }
        self.segments.push(Some(Arc::new(Segment::new(id, file))));
        self.last = id.number;
        self.end = 0;
        counter!(ROTATIONS).increment(1);
        Ok(())
    }

    /// Rotate so that everything written so far becomes the input of a
    /// [`Merge`], reserving a slot for its checkpoint in front of the new log.
    /// # Errors
    /// Returns rotation errors, after which the database must be reopened.
    pub fn split(&mut self) -> io::Result<Merge> {
        self.ready()?;
        self.failed = true;
        let sources = self.segments.segments();
        let slot = self.segments.next();
        let id = SegmentId { number: self.last, base: true };
        self.rotate(true)?;
        self.failed = false;
        Ok(Merge::new(self.dir.path.clone(), id, slot, sources))
    }

    /// The lock that keeps logs sealed one at a time and in order.
    #[must_use]
    pub fn gate(&self) -> Arc<Mutex<()>> {
        self.gate.clone()
    }

    /// The number of rotated logs that are not durable yet.
    #[must_use]
    pub fn backlog(&self) -> usize {
        self.pending.len()
    }

    /// The oldest log number that is not durable yet.
    /// # Errors
    /// Fails if an earlier write requires recovery.
    pub fn unsealed(&self) -> io::Result<Option<u64>> {
        self.ready()?;
        Ok(self.pending.front().map(|pending| pending.segment.id().number))
    }

    /// Hand out the oldest rotated log and the directory it is in. It stays
    /// queued until [`Log::finish_seal`].
    /// # Errors
    /// Fails if an earlier write requires recovery.
    pub fn begin_seal(&mut self) -> io::Result<Option<(Pending, PathBuf)>> {
        self.ready()?;
        Ok(self.pending.front_mut().map(|front| {
            let hint = std::mem::take(&mut front.hint);
            let pending = Pending { segment: front.segment.clone(), hint, len: front.len };
            (pending, self.dir.path.clone())
        }))
    }

    /// Forget the oldest rotated log, which is now durable.
    pub fn finish_seal(&mut self) {
        self.pending.pop_front().expect("one seal at a time");
        gauge!(UNSEALED).set(f64::from(u32::try_from(self.pending.len()).expect("bounded")));
    }

    /// Drain `staged` records of the segment at `slot`, keeping those the
    /// index still points at in `live` and noting keys expired by `now`.
    /// # Errors
    /// Fails if an earlier write requires recovery.
    pub fn select<'a>(
        &self,
        slot: u32,
        now: u64,
        staged: &mut Vec<(Change<'a>, u64)>,
        live: &mut Vec<(Change<'a>, Location)>,
        expired: &mut Vec<&'a [u8]>,
    ) -> io::Result<()> {
        self.ready()?;
        live.clear();
        for (change, offset) in staged.drain(..) {
            match self.index.peek(change.key) {
                Some(location) if location.expiry() <= now => expired.push(change.key),
                Some(location) if location.matches(change, slot, offset) => {
                    live.push((change, *location));
                }
                _ => (),
            }
        }
        Ok(())
    }

    /// Open a published checkpoint to readers.
    pub fn install(&mut self, slot: u32, segment: Arc<Segment>) {
        self.segments.install(slot, segment);
    }

    /// Point keys at their value offsets in the checkpoint at `slot`, except
    /// those written since.
    pub fn relocate(&mut self, slot: u32, moves: &[(&[u8], u64)]) {
        for &(key, offset) in moves {
            self.index.relocate(key, slot, offset);
        }
    }

    /// Forget those of `keys` that expired by `now`.
    pub fn expire(&mut self, keys: &[&[u8]], now: u64) {
        for key in keys {
            self.index.expire(key, now);
        }
    }

    /// Close every segment before `slot`, which nothing may point at. The
    /// caller drops them after unlocking, because unmapping is slow.
    pub fn release(&mut self, slot: u32) -> Vec<Option<Arc<Segment>>> {
        self.segments.release(slot)
    }

    /// The active log.
    /// # Errors
    /// Fails if an earlier write requires recovery.
    pub fn active(&self) -> io::Result<Arc<Segment>> {
        self.ready()?;
        Ok(self.segments.active().expect("active log").clone())
    }

    /// Mark the durability of earlier commits as unknown.
    pub fn fail(&mut self) {
        self.failed = true;
    }

    /// Reject commits after an uncertain write or sync outcome.
    /// # Errors
    /// Returns an uncertain commit error until the database is reopened.
    pub fn ready(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("uncertain commit; reopen database"));
        }
        Ok(())
    }

    /// Append one atomic frame, rotating at `limit` bytes. The index is built in the same pass that encodes the frame,
    /// so no commit is ever parsed twice.
    /// # Errors
    /// Rejects empty, invalid or oversized commits. Reopen after a write or
    /// sync error.
    pub fn append<'a>(
        &mut self,
        changes: impl Iterator<Item = Change<'a>>,
        now: u64,
        limit: u64,
    ) -> io::Result<()> {
        let span = trace_span!("storage.append", bytes = Empty, rotated = Empty).entered();
        self.ready()?;
        let mut applies = Vec::new();
        Frame::encode(&mut self.buffer, changes, |change, value_offset| {
            applies.push((change, value_offset));
        })?;
        span.record("bytes", self.buffer.len());
        let frame_bytes = u32::try_from(self.buffer.len()).expect("bounded frame");
        self.frame_bytes.record(f64::from(frame_bytes));
        self.failed = true;
        if self.end > 0 && self.end + self.buffer.len() as u64 > limit {
            self.rotate(false)?;
            span.record("rotated", true);
        }
        let mut file = self.segments.active().expect("active log").file();
        file.write_all(&self.buffer)?;
        if self.durable {
            file.sync_data()?;
        }
        let slot = self.segments.next() - 1;
        let base = self.end + Frame::HEADER as u64;
        for (change, value_offset) in applies {
            let offset = base + value_offset;
            let location = Location::of(change, slot, offset);
            self.hint.push(change.key, location.as_ref(), offset);
            self.index.apply(change.key, location, now);
        }
        self.end += self.buffer.len() as u64;
        self.failed = false;
        Ok(())
    }

    /// Read a live value into `out`, clearing it and returning false on a miss.
    /// # Errors
    /// Returns read or checksum errors, or an uncertain write outcome.
    pub fn get(&self, key: &[u8], now: u64, out: &mut Vec<u8>) -> io::Result<bool> {
        self.ready()?;
        let Some(loc) = self.index.get(key, now) else {
            out.clear();
            return Ok(false);
        };
        loc.load(&self.segments, out)?;
        Ok(true)
    }

    /// List live keys matching `prefix` in byte order.
    /// # Errors
    /// Fails if an earlier write requires recovery.
    pub fn keys(&self, prefix: &[u8], now: u64) -> io::Result<Vec<Vec<u8>>> {
        self.ready()?;
        Ok(self.index.keys(prefix, now))
    }
}
