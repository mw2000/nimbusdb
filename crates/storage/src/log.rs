//! The exclusively locked segment directory and its in-memory key index.
//! Only the last log can have a torn tail; recovery truncates it.

use std::cell::RefCell;
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, LazyLock};

use metrics::{counter, describe_counter, describe_histogram, histogram};
use tracing::field::Empty;
use tracing::{debug_span, info, info_span, trace_span, warn};

use crate::frame::{CORRUPT, Change, Frame, Records};
use crate::hint::Hint;
use crate::index::{Index, Location};
use crate::merge::Merge;
use crate::segment::{Directory, Segment, SegmentId, Table};

const FRAME_BYTES: &str = "nimbusdb_storage.frame_bytes";
const HINTS: &str = "nimbusdb_storage.hints_total";
const ROTATIONS: &str = "nimbusdb_storage.rotations_total";
const TORN_TAILS: &str = "nimbusdb_storage.torn_tails_total";

static DESCRIBE: LazyLock<()> = LazyLock::new(|| {
    describe_histogram!(FRAME_BYTES, metrics::Unit::Bytes, "Encoded commit frame sizes");
    describe_counter!(HINTS, "Sealed segments opened by hint result: used, missing or rejected");
    describe_counter!(ROTATIONS, "Active segment rotations");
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
}

impl Log {
    /// Recover the latest checkpoint and subsequent writes at Unix time `now`
    /// in nanoseconds, taking an exclusive process lock on the directory.
    /// # Errors
    /// Returns lock, corruption and filesystem errors.
    pub fn open(path: &Path, now: u64) -> io::Result<Self> {
        LazyLock::force(&DESCRIBE);
        let span = info_span!("storage.open", path = %path.display(), files = Empty).entered();
        let dir = Directory::open(path)?;
        let list = SegmentId::scan(&dir.path)?;
        span.record("files", list.len());
        let start = list.iter().rposition(|id| id.base).unwrap_or(0);
        let mut log = Self {
            dir,
            segments: Table::default(),
            last: 0,
            end: 0,
            index: Index::new(),
            hint: Hint::default(),
            buffer: Vec::new(),
            failed: false,
        };
        for (i, &id) in list.iter().enumerate().skip(start) {
            if !id.base && log.last.checked_add(1) != Some(id.number) {
                return Err(CORRUPT.into());
            }
            let active = !id.base && i + 1 == list.len();
            let file =
                File::options().read(true).append(active).open(log.dir.path.join(id.filename()))?;
            let segment = Segment::new(id, file);
            if active {
                log.recover(&segment, now)?;
            } else {
                segment.seal()?;
                log.replay(&segment, now)?;
            }
            log.segments.push(Some(Arc::new(segment)));
            log.last = id.number;
        }
        info!(keys = log.index.len(), "Recovered database");
        if list.last().is_none_or(|id| id.base) {
            log.rotate()?;
        }
        Ok(log)
    }

    /// Rebuild the index from the active log, truncating a torn final append.
    /// # Errors
    /// Returns corruption, truncation and filesystem errors.
    pub fn recover(&mut self, segment: &Segment, now: u64) -> io::Result<()> {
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
        if end < len {
            warn!(bytes = len - end, "Truncated a torn final append");
            counter!(TORN_TAILS).increment(1);
            segment.file().set_len(end)?;
            segment.file().sync_data()?;
        }
        self.end = end;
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

    /// Seal the active log and open the next numbered one.
    /// # Errors
    /// Returns sync, creation and directory errors.
    pub fn rotate(&mut self) -> io::Result<()> {
        self.seal()?;
        self.create()
    }

    /// Persist and map the last segment, if any, and write its hint.
    /// # Errors
    /// Returns sync and mapping errors. A hint that cannot be written is skipped.
    pub fn seal(&mut self) -> io::Result<()> {
        let Some(old) = self.segments.active() else { return Ok(()) };
        let _span = debug_span!("storage.seal", number = old.id().number).entered();
        old.file().sync_all()?;
        old.seal()?;
        // A checkpoint gets its hint from the merge that wrote it.
        if !old.id().base
            && let Err(error) = self.hint.save(&self.dir.path.join(old.id().hint()), self.end)
        {
            warn!(%error, number = old.id().number, "Skipped writing a hint file");
        }
        Ok(())
    }

    /// Create the next numbered log and make it active.
    /// # Errors
    /// Returns creation and directory errors.
    pub fn create(&mut self) -> io::Result<()> {
        let id = SegmentId { number: self.last.checked_add(1).ok_or(CORRUPT)?, base: false };
        let _span = debug_span!("storage.create", number = id.number).entered();
        let file = File::options()
            .read(true)
            .append(true)
            .create_new(true)
            .open(self.dir.path.join(id.filename()))?;
        self.dir.lock.sync_all()?;
        self.segments.push(Some(Arc::new(Segment::new(id, file))));
        self.last = id.number;
        self.end = 0;
        counter!(ROTATIONS).increment(1);
        Ok(())
    }

    /// Seal everything written so far as the input of a [`Merge`], reserving a
    /// slot for its checkpoint in front of the new active log.
    /// # Errors
    /// Returns rotation errors, after which the database must be reopened.
    pub fn split(&mut self) -> io::Result<Merge> {
        self.ready()?;
        self.failed = true;
        self.seal()?;
        let sources = self.segments.segments();
        let slot = self.segments.next();
        let id = SegmentId { number: self.last, base: true };
        self.segments.push(None);
        self.create()?;
        self.failed = false;
        Ok(Merge::new(self.dir.path.clone(), id, slot, sources))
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

    /// Persist preceding appends.
    /// # Errors
    /// Returns sync errors or an uncertain write outcome.
    pub fn sync(&self) -> io::Result<()> {
        self.active()?.file().sync_data()
    }

    /// Append one atomic frame, rotating at `limit` bytes and optionally
    /// syncing it. The index is built in the same pass that encodes the frame,
    /// so no commit is ever parsed twice.
    /// # Errors
    /// Rejects empty, invalid or oversized commits. Reopen after a write or
    /// sync error.
    pub fn append<'a>(
        &mut self,
        changes: impl Iterator<Item = Change<'a>>,
        now: u64,
        limit: u64,
        sync: bool,
    ) -> io::Result<()> {
        let span = trace_span!("storage.append", bytes = Empty, rotated = Empty).entered();
        self.ready()?;
        let mut applies = Vec::new();
        Frame::encode(&mut self.buffer, changes, |change, value_offset| {
            applies.push((change, value_offset));
        })?;
        span.record("bytes", self.buffer.len());
        let frame_bytes = u32::try_from(self.buffer.len()).expect("bounded frame");
        histogram!(FRAME_BYTES).record(f64::from(frame_bytes));
        self.failed = true;
        if self.end > 0 && self.end + self.buffer.len() as u64 > limit {
            self.rotate()?;
            span.record("rotated", true);
        }
        let mut file = self.segments.active().expect("active log").file();
        file.write_all(&self.buffer)?;
        if sync {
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
