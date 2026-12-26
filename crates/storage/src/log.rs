//! The exclusively locked segment directory and its in-memory key index.
//! Only a log that was never sealed can have a torn tail; recovery truncates
//! it and drops the logs after it, none of which was ever reported durable.
//!
//! Commits are staged in memory. The first caller to find no write in progress
//! writes everything staged so far, with one write and, when durable, one
//! sync, while the others wait for it to finish. Readers only ever wait for
//! the index, never for the disk.

use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::{self, Write};
use std::num::NonZero;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread::{self, ScopedJoinHandle};

use metrics::{
    Histogram, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};
use tracing::field::Empty;
use tracing::{debug_span, info, info_span, trace_span, warn};

use crate::frame::{Body, CORRUPT, Change, Frame, Records};
use crate::hint::Hint;
use crate::index::{Index, Location, Part};
use crate::sealer::{Pending, Sealer};
use crate::segment::{Directory, Entry, Kind, Segment, SegmentId};

const FRAME_BYTES: &str = "nimbusdb_storage.frame_bytes";
const HINTS: &str = "nimbusdb_storage.hints_total";
const ROTATIONS: &str = "nimbusdb_storage.rotations_total";
/// How long each background seal took.
pub const SEAL_SECONDS: &str = "nimbusdb_storage.seal_duration_seconds";
/// Rotated logs waiting to be made durable.
pub const UNSEALED: &str = "nimbusdb_storage.unsealed_segments";
const TORN_TAILS: &str = "nimbusdb_storage.torn_tails_total";

static DESCRIBE: LazyLock<()> = LazyLock::new(|| {
    describe_histogram!(FRAME_BYTES, metrics::Unit::Bytes, "Encoded commit frame sizes");
    describe_counter!(HINTS, "Sealed segments opened by hint result: used, missing or rejected");
    describe_counter!(ROTATIONS, "Active segment rotations");
    describe_histogram!(SEAL_SECONDS, metrics::Unit::Seconds, "Time to make a rotated log durable");
    describe_gauge!(UNSEALED, "Rotated logs waiting to be made durable");
    describe_counter!(TORN_TAILS, "Recoveries that truncated a torn final append");
});

/// Commits waiting for a writer, already encoded.
#[derive(Default)]
pub struct Stage {
    frames: Vec<u8>,
    /// How many commits were ever staged.
    staged: u64,
    /// Whether a caller is writing, and how many wait for it.
    writing: bool,
    waiting: u32,
}

/// The end of the log, owned by one caller at a time.
#[derive(Default)]
pub struct Writer {
    active: Option<Arc<Segment>>,
    slot: u32,
    last: u64,
    end: u64,
    hint: Hint,
    /// The commits being written, swapped with [`Stage`] to reuse both buffers.
    frames: Vec<u8>,
}

/// The turn of one caller to write what is staged. Ending it lets the next
/// caller start, even when this one panicked.
pub struct Turn<'a> {
    log: &'a Log,
    staged: u64,
    done: bool,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if self.done {
            self.log.finished.store(self.staged, Ordering::Release);
        } else {
            self.log.fail();
        }
        let mut stage = self.log.stage.lock().unwrap_or_else(PoisonError::into_inner);
        stage.writing = false;
        // Waking nobody would still cost a system call.
        if stage.waiting > 0 {
            self.log.wake.notify_all();
        }
    }
}

/// An exclusively locked segment directory and its in-memory key index.
///
/// Locks are taken in the order stage, writer, gate, pending. The index shards
/// come last and are only ever held for short work in memory.
pub struct Log {
    dir: Directory,
    durable: bool,
    index: Index,
    stage: Mutex<Stage>,
    /// How many staged commits are finished. Changes at the end of a write.
    finished: AtomicU64,
    wake: Condvar,
    writer: Mutex<Writer>,
    pending: Mutex<VecDeque<Pending>>,
    gate: Mutex<()>,
    failed: AtomicBool,
    frame_bytes: Histogram,
}

impl Log {
    /// How often to check for a finished write before sleeping.
    const SPINS: u32 = 512;
    /// How many bytes of hints and logs justify another recovery thread.
    const PART: u64 = 1 << 20;
    /// Every recovery thread walks every record, so many would only repeat work.
    const PARTS: usize = 8;

    /// Recover the latest checkpoint and subsequent writes at Unix time `now`
    /// in nanoseconds, taking an exclusive process lock on the directory.
    /// With `durable`, every commit and rotation is synced before it returns.
    /// # Errors
    /// Returns lock, corruption and filesystem errors.
    pub fn open(path: &Path, now: u64, durable: bool) -> io::Result<Self> {
        LazyLock::force(&DESCRIBE);
        let span = info_span!("storage.open", path = %path.display(), files = Empty).entered();
        let dir = Directory::open(path)?;
        let list = Entry::scan(&dir.path)?;
        span.record("files", list.len());
        let (list, old) = Entry::current(list)?;
        let (mut writer, mut sealed) = (Writer::default(), Vec::new());
        let mut log = Self {
            dir,
            durable,
            index: Index::new(),
            stage: Mutex::default(),
            finished: AtomicU64::new(0),
            wake: Condvar::new(),
            writer: Mutex::default(),
            pending: Mutex::default(),
            gate: Mutex::default(),
            failed: AtomicBool::new(false),
            frame_bytes: histogram!(FRAME_BYTES),
        };
        for (i, &entry) in list.iter().enumerate() {
            let id = entry.id;
            // Each segment starts after the last, and a checkpoint at one. A
            // tail behind a segment that is not a log cannot come from a crash.
            if writer.last.checked_add(1) != Some(id.first)
                || entry.after.is_some()
                    && writer.active.as_ref().is_none_or(|s| s.id().kind != Kind::Log)
            {
                return Err(CORRUPT.into());
            }
            let next = list.get(i + 1).map(|next| next.after);
            // Unless a plain segment follows, the log may be unsealed.
            let writable = id.kind == Kind::Log && next != Some(None);
            // An earlier iteration made the predecessor durable and renamed this.
            let path = log.dir.path.join(id.filename());
            let file = File::options().read(true).append(writable).open(path)?;
            let segment = Arc::new(Segment::new(id, file));
            writer.slot = log.index.push(&segment);
            if writable {
                log.replay(&std::mem::take(&mut sealed), now)?;
                log.recover(&mut writer, &segment, next.flatten(), now)?;
            } else {
                segment.seal()?;
                sealed.push((writer.slot, segment.clone()));
            }
            writer.active = Some(segment.clone());
            writer.last = id.number;
            let Some(expected) = next.flatten().filter(|_| writable) else { continue };
            let end = writer.end;
            if end == expected {
                let hint = std::mem::take(&mut writer.hint);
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
        log.replay(&sealed, now)?;
        info!(keys = log.index.len(), "Recovered database");
        if writer.active.as_ref().is_none_or(|segment| segment.id().kind != Kind::Log) {
            log.create(&mut writer, None)?;
        }
        // The segments that replace these were read, so they can go once the
        // directory is sure to keep their names.
        if !old.is_empty() {
            log.dir.lock.sync_all()?;
            old.iter().try_for_each(|old| old.remove(&log.dir.path))?;
        }
        log.writer = Mutex::new(writer);
        Ok(log)
    }

    /// Rebuild the index from a log that may not have been sealed, truncating
    /// a torn final append. `expected` is its full length when a tail knows it.
    /// # Errors
    /// Returns corruption, truncation and filesystem errors.
    pub fn recover(
        &self,
        writer: &mut Writer,
        segment: &Segment,
        expected: Option<u64>,
        now: u64,
    ) -> io::Result<()> {
        let map = Segment::whole(segment.file())?;
        let _span = debug_span!("storage.recover", bytes = map.len()).entered();
        let mut records = Records::new(&map);
        while let Some((change, offset)) = records.advance()? {
            let location = Location::of(change, writer.slot, offset);
            writer.hint.push(change.key, location.as_ref(), offset);
            self.index.apply(change.key, location, now);
        }
        let (end, len) = (records.end() as u64, map.len() as u64);
        // The mapping must be gone before its file shrinks.
        drop(map);
        writer.end = end;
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
        segment.grow(0, end);
        Ok(())
    }

    /// Rebuild the index from sealed segments, oldest first. Several threads
    /// each walk all of them but fill only their own shards, so every key
    /// still sees its records in log order.
    /// # Errors
    /// See [`Log::replay_part`].
    pub fn replay(&self, sealed: &[(u32, Arc<Segment>)], now: u64) -> io::Result<()> {
        let mut bytes = 0;
        for (_, segment) in sealed {
            let hint = fs::metadata(self.dir.path.join(segment.id().hint()));
            bytes += hint.map_or(segment.frames()?.len() as u64, |hint| hint.len());
        }
        let cores = thread::available_parallelism().map_or(1, NonZero::get).min(Self::PARTS);
        let parts = cores.min(usize::try_from(bytes / Self::PART).unwrap_or(cores) + 1);
        let run = |part| {
            sealed.iter().try_for_each(|(slot, segment)| {
                self.replay_part(segment, *slot, now, Part { part, parts })
            })
        };
        thread::scope(|scope| {
            let others: Vec<_> = (1..parts).map(|part| scope.spawn(move || run(part))).collect();
            let first = run(0);
            let join = |other: ScopedJoinHandle<'_, _>| other.join().expect("replay panicked");
            others.into_iter().map(join).fold(first, io::Result::and)
        })
    }

    /// Fill some shards from a sealed segment, through its hint when it has a
    /// valid one. Values skipped this way are still checksummed when read.
    /// # Errors
    /// Returns corruption, including any torn tail, and filesystem errors.
    pub fn replay_part(
        &self,
        segment: &Segment,
        slot: u32,
        now: u64,
        part: Part,
    ) -> io::Result<()> {
        let frames = segment.frames()?;
        let len = frames.len() as u64;
        let span =
            debug_span!("storage.replay", kind = ?segment.id().kind, bytes = len, hint = Empty)
                .entered();
        let mut tombstones = 0;
        let hint = Hint::load(
            &self.dir.path.join(segment.id().hint()),
            slot,
            len,
            |count| self.index.reserve(part, count),
            |key, location| {
                tombstones += u64::from(location.is_none());
                self.index.load(part, key, location, now);
            },
        );
        let result = match &hint {
            Ok(true) => "used",
            Ok(false) => "missing",
            Err(_) => "rejected",
        };
        span.record("hint", result);
        if part.part == 0 {
            counter!(HINTS, "result" => result).increment(1);
            if let Err(error) = hint {
                warn!(%error, number = segment.id().number, "Ignored an unusable hint file");
            }
        }
        if result == "used" {
            segment.entomb(tombstones);
            return Ok(());
        }
        tombstones = 0;
        let mut records = Records::new(frames);
        while let Some((change, offset)) = records.advance()? {
            tombstones += u64::from(change.value.is_none());
            self.index.load(part, change.key, Location::of(change, slot, offset), now);
        }
        segment.entomb(tombstones);
        if records.end() == frames.len() { Ok(()) } else { Err(CORRUPT.into()) }
    }

    /// Switch to the next numbered log. The old one is made durable now when
    /// the log is `durable`, and otherwise queued for a [`Sealer`].
    /// # Errors
    /// Returns sync, creation and directory errors.
    pub fn rotate(&self, writer: &mut Writer) -> io::Result<()> {
        while self.pending().len() >= Sealer::BACKLOG {
            Sealer::step(self)?;
        }
        let segment = writer.active.clone().expect("active log");
        let pending = Pending { segment, hint: std::mem::take(&mut writer.hint), len: writer.end };
        self.create(writer, Some(pending.len))?;
        if self.durable {
            return pending.seal(&self.dir.path);
        }
        let mut queue = self.pending();
        queue.push_back(pending);
        gauge!(UNSEALED).set(f64::from(u32::try_from(queue.len()).expect("bounded")));
        Ok(())
    }

    /// Create the next numbered log and make it active. `after` is the length
    /// of a predecessor that is not durable; without one the directory is synced.
    /// # Errors
    /// Returns creation and directory errors.
    pub fn create(&self, writer: &mut Writer, after: Option<u64>) -> io::Result<()> {
        let id = SegmentId::log(writer.last.checked_add(1).ok_or(CORRUPT)?);
        let _span = debug_span!("storage.create", number = id.number).entered();
        let file = File::options()
            .read(true)
            .append(true)
            .create_new(true)
            .open(self.dir.path.join(Entry { id, after }.filename()))?;
        if after.is_none() {
            self.dir.lock.sync_all()?;
        }
        let segment = Arc::new(Segment::new(id, file));
        writer.slot = self.index.push(&segment);
        writer.active = Some(segment);
        writer.last = id.number;
        writer.end = 0;
        counter!(ROTATIONS).increment(1);
        Ok(())
    }

    /// The number of the newest log that will not be written again. With
    /// `rotate`, that includes everything written so far.
    /// # Errors
    /// Returns rotation errors, after which the database must be reopened.
    pub fn split(&self, rotate: bool) -> io::Result<u64> {
        let mut writer = self.writer();
        self.ready()?;
        if rotate && writer.end > 0 {
            self.rotate(&mut writer).inspect_err(|_| self.fail())?;
        }
        Ok(writer.last - 1)
    }

    /// The key directory.
    #[must_use]
    pub fn index(&self) -> &Index {
        &self.index
    }

    /// Where the segment files live.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.dir.path
    }

    /// Own the commits that wait for a writer.
    pub fn stage(&self) -> MutexGuard<'_, Stage> {
        self.stage.lock().expect("commit panicked")
    }

    /// Own the end of the log.
    pub fn writer(&self) -> MutexGuard<'_, Writer> {
        self.writer.lock().expect("writer panicked")
    }

    /// Rotated logs that are not durable yet, oldest first.
    pub fn pending(&self) -> MutexGuard<'_, VecDeque<Pending>> {
        self.pending.lock().expect("sealer panicked")
    }

    /// Keep others from sealing, so logs are sealed one at a time and in order.
    pub fn gate(&self) -> MutexGuard<'_, ()> {
        self.gate.lock().expect("sealer panicked")
    }

    /// The active log.
    /// # Errors
    /// Fails if an earlier write requires recovery.
    pub fn active(&self) -> io::Result<Arc<Segment>> {
        let writer = self.writer();
        self.ready()?;
        Ok(writer.active.clone().expect("active log"))
    }

    /// Mark the durability of earlier commits as unknown.
    pub fn fail(&self) {
        self.failed.store(true, Ordering::Release);
    }

    /// Reject calls after an uncertain write or sync outcome.
    /// # Errors
    /// Returns an uncertain commit error until the database is reopened.
    pub fn ready(&self) -> io::Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(io::Error::other("uncertain commit; reopen database"));
        }
        Ok(())
    }

    /// Commit `changes` as one atomic frame, rotating at `limit` bytes. This
    /// call may write commits staged by others, or find its own already done.
    /// `publish` runs once per commit written here, in log order, and must
    /// call its second argument to make that commit visible to readers.
    /// Returns whether the log rotated.
    /// # Errors
    /// Rejects empty, invalid or oversized commits. Reopen after a write or
    /// sync error.
    pub fn commit<'a>(
        &self,
        changes: impl Iterator<Item = Change<'a>>,
        now: u64,
        limit: u64,
        publish: impl FnMut(Body<'_>, &mut dyn FnMut()),
    ) -> io::Result<bool> {
        self.ready()?;
        let mut stage = self.stage();
        Frame::encode(&mut stage.frames, changes)?;
        stage.staged += 1;
        let ticket = stage.staged;
        while stage.writing {
            stage = self.wait(stage);
            if self.finished.load(Ordering::Acquire) >= ticket {
                return Ok(false);
            }
        }
        // The turn before this one may have failed and left a torn frame.
        self.ready()?;
        // Taken first, so that a panic here cannot leave a turn that never ends.
        let mut writer = self.writer();
        stage.writing = true;
        let mut turn = Turn { log: self, staged: stage.staged, done: false };
        writer.frames.clear();
        std::mem::swap(&mut stage.frames, &mut writer.frames);
        drop(stage);
        let result = self.write(&mut writer, now, limit, publish);
        drop(writer);
        turn.done = result.is_ok();
        result
    }

    /// Wait until the write in progress has probably finished.
    pub fn wait<'a>(&'a self, stage: MutexGuard<'a, Stage>) -> MutexGuard<'a, Stage> {
        let before = self.finished.load(Ordering::Acquire);
        let finished = || self.finished.load(Ordering::Acquire) != before;
        drop(stage);
        // A buffered write is shorter than going to sleep and waking up. A
        // sync is not.
        for _ in 0..if self.durable { 0 } else { Self::SPINS } {
            if finished() {
                return self.stage();
            }
            std::hint::spin_loop();
        }
        let mut stage = self.stage();
        if stage.writing && !finished() {
            stage.waiting += 1;
            stage = self.wake.wait(stage).expect("commit panicked");
            stage.waiting -= 1;
        }
        stage
    }

    /// Write and publish every frame the `writer` took. See [`Log::commit`].
    /// # Errors
    /// Returns write, sync and rotation errors.
    pub fn write(
        &self,
        writer: &mut Writer,
        now: u64,
        limit: u64,
        mut publish: impl FnMut(Body<'_>, &mut dyn FnMut()),
    ) -> io::Result<bool> {
        let span = trace_span!("storage.write", bytes = writer.frames.len(), rotated = Empty);
        let span = span.entered();
        let frames = std::mem::take(&mut writer.frames);
        let (mut rest, mut rotated) = (&frames[..], false);
        while !rest.is_empty() {
            // Take as many commits as fit. The first may exceed an empty log.
            let mut len = 0;
            while len < rest.len() {
                let frame = Frame::next(&rest[len..]).0.len();
                if writer.end + len as u64 > 0 && writer.end + (len + frame) as u64 > limit {
                    break;
                }
                len += frame;
            }
            if len == 0 {
                self.rotate(writer)?;
                span.record("rotated", true);
                rotated = true;
                continue;
            }
            let mut file = writer.active.as_ref().expect("active log").file();
            file.write_all(&rest[..len])?;
            if self.durable {
                file.sync_data()?;
            }
            let end = writer.end + len as u64;
            writer.active.as_ref().expect("active log").grow(writer.end, end);
            while writer.end < end {
                let (frame, after) = Frame::next(rest);
                self.frame_bytes
                    .record(f64::from(u32::try_from(frame.len()).expect("bounded frame")));
                let start = writer.end + Frame::HEADER as u64;
                let body = Body::new(&frame[Frame::HEADER..], start);
                publish(body.clone(), &mut || {
                    self.index.commit(body.clone(), writer.slot, now, &mut writer.hint);
                });
                writer.end += frame.len() as u64;
                rest = after;
            }
        }
        writer.frames = frames;
        Ok(rotated)
    }

    /// Read a live value into `out`, clearing it and returning false on a miss.
    /// # Errors
    /// Returns read or checksum errors, or an uncertain write outcome.
    pub fn get(&self, key: &[u8], now: u64, out: &mut Vec<u8>) -> io::Result<bool> {
        self.ready()?;
        self.index.get(key, now, out)
    }
}
