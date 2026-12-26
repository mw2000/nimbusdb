//! Compaction beside live traffic. It picks the segments with enough dead
//! records and rewrites each run of neighbors as one part, which takes their
//! place in the log. It locks the index for one bounded chunk at a time and
//! never touches a file while holding a lock.
//!
//! Writes racing with a merge only ever land in newer logs, so replaying the
//! segments in log order is right at every step. The copy may drop a record
//! because a newer write replaced it, so that write is synced before the part
//! can replace the segments that held the record.
//!
//! A deleted or expired key may still have an older value in a segment that
//! is not rewritten. The part then keeps a tombstone, or the value would come
//! back. Parts are published oldest first, so a later one can rely on the
//! dead records that earlier ones removed being gone.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::PathBuf;
use std::sync::Arc;

use tracing::field::Empty;
use tracing::{debug_span, info_span, warn};

use crate::frame::{Body, CORRUPT, Frame, Records};
use crate::hint::Hint;
use crate::index::{Dead, INLINE};
use crate::log::Log;
use crate::sealer::Sealer;
use crate::segment::{Kind, Segment, SegmentId};

/// Which segments a compaction rewrites, and how large it makes the parts.
#[derive(Clone, Copy)]
pub struct Pick {
    /// Rewrite sealed segments in which at least this percentage of the bytes
    /// is dead. `None` rewrites everything that holds a dead record or a
    /// tombstone, and every log.
    pub percent: Option<u8>,
    /// Join neighbors into one part up to about this many live bytes.
    pub limit: u64,
}

/// One rewrite: neighboring sealed segments, and the part that replaces them.
pub struct Merge {
    dir: PathBuf,
    id: SegmentId,
    sources: Vec<(u32, Arc<Segment>)>,
    /// Whether an older segment may hold values that tombstones must hide.
    keep: bool,
}

impl Merge {
    /// Stop filling a chunk at this many staged bytes, whatever its record count.
    pub const CHUNK_BYTES: usize = 1 << 20;
    /// Sync a part each time it grows this much. Unwritten pages would
    /// otherwise pile up until the kernel makes foreground writes wait.
    pub const SYNC_BYTES: u64 = 16 << 20;
    /// A segment whose live bytes are under the limit divided by this joins a
    /// neighbor that is rewritten anyway, so that small files do not pile up.
    pub const SMALL: u64 = 4;
    /// A full compaction makes parts this many times larger. Each part needs a
    /// sync of the active log, which holds up foreground writes.
    pub const FULL: u64 = 4;

    /// Compact `log` as of Unix time `now`, locking the index for at most
    /// `chunk` records at a time. `pause` runs between chunks and steps with
    /// no lock held; its error cancels the compaction, at the latest once the
    /// index has moved to a part that was already published. Callers must not
    /// run two compactions of one log at once.
    /// # Errors
    /// Returns read, checksum, publication or cleanup failures, or the error
    /// from `pause`. The log stays usable unless it is uncertain which files
    /// recovery would use, and must be reopened then.
    pub fn run(
        log: &Log,
        now: u64,
        pick: Pick,
        chunk: usize,
        mut pause: impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        assert!(chunk > 0);
        let span = info_span!("storage.compact", live = Empty, bytes = Empty).entered();
        log.index().expire(now, chunk, &mut pause)?;
        let last = log.split(pick.percent.is_none())?;
        pause()?;
        Sealer::through(log, last)?;
        pause()?;
        let (mut live, mut bytes) = (0, 0);
        for merge in Self::plan(log, last, pick)? {
            let copied = merge.rewrite(log, chunk, &mut pause)?;
            live += copied.0;
            bytes += copied.1;
        }
        span.record("live", live);
        span.record("bytes", bytes);
        Ok(())
    }

    /// Choose what to rewrite among the segments up to log `last`, which are
    /// all sealed. Oldest first.
    /// # Errors
    /// Rejects a part without its closing seal.
    pub fn plan(log: &Log, last: u64, pick: Pick) -> io::Result<Vec<Self>> {
        let mut segments = log.index().read(0).segments.segments();
        segments.retain(|(_, segment)| segment.id().number <= last);
        // Slots are not in log order once any were freed out of order.
        segments.sort_unstable_by_key(|(_, segment)| segment.id());
        let mut stats = Vec::with_capacity(segments.len());
        for (slot, segment) in &segments {
            let (dead, len) = (log.index().dead(*slot), segment.frames()?.len() as u64);
            let picked = match pick.percent {
                None => {
                    dead.records > 0 || segment.tombstones() > 0 || segment.id().kind == Kind::Log
                }
                Some(percent) => dead.records > 0 && dead.bytes * 100 >= len * u64::from(percent),
            };
            stats.push((dead.records > 0, len.saturating_sub(dead.bytes), picked));
        }
        let small = |live: u64| live < pick.limit / Self::SMALL;
        // Both directions, so a run of small segments joins from either end.
        for i in 1..stats.len() {
            stats[i].2 |= stats[i - 1].2 && small(stats[i].1);
        }
        for i in (1..stats.len()).rev() {
            stats[i - 1].2 |= stats[i].2 && small(stats[i - 1].1);
        }
        let mut merges = Vec::<Self>::new();
        let (mut keep, mut open, mut total) = (false, false, 0);
        for ((slot, segment), (dead, live, picked)) in segments.into_iter().zip(stats) {
            if !picked {
                keep |= dead;
                open = false;
                continue;
            }
            let id = segment.id();
            total += live;
            if let Some(merge) = merges.last_mut().filter(|_| open && total <= pick.limit) {
                merge.id.number = id.number;
                merge.sources.push((slot, segment));
                continue;
            }
            (open, total) = (true, live);
            let (dir, id) = (log.path().into(), SegmentId::part(id.first, id.number));
            merges.push(Self { dir, id, sources: vec![(slot, segment)], keep });
        }
        Ok(merges)
    }

    /// Copy the sources into a part, publish it and move the index over.
    /// Returns how many live records and bytes it holds.
    /// # Errors
    /// See [`Merge::run`].
    pub fn rewrite(
        self,
        log: &Log,
        chunk: usize,
        pause: &mut impl FnMut() -> io::Result<()>,
    ) -> io::Result<(u64, u64)> {
        let mut hint = Hint::default();
        let (segment, live) = self.copy(log, chunk, &mut hint, pause)?;
        let bytes = segment.frames()?.len() as u64;
        Sealer::sync(log)?;
        pause()?;
        self.id.publish(&self.dir, &self.dir.join("nimbus.tmp"))?;
        // From here on recovery may use the part, so the index has to move to
        // it before the next compaction picks segments. Cancel only after.
        let mut cancelled = Ok(());
        let mut later = || {
            if cancelled.is_ok() {
                cancelled = pause();
            }
            Ok(())
        };
        File::open(&self.dir)
            .and_then(|dir| dir.sync_all())
            .and_then(|()| {
                if let Err(error) = hint.save(&self.dir.join(self.id.hint()), bytes) {
                    warn!(%error, number = self.id.number, "Skipped writing a hint file");
                }
                later()?;
                self.relocate(log, segment, chunk, &mut later)
            })
            .inspect_err(|_| log.fail())?;
        let slots: Vec<_> = self.sources.iter().map(|&(slot, _)| slot).collect();
        // Unmapping is slow, so the last references go away outside the lock.
        drop(log.index().free(&slots));
        let Self { dir, id, sources, .. } = self;
        drop(sources);
        later()?;
        // A checkpoint left behind would hide the part that replaced it.
        id.supersede(&dir).inspect_err(|_| log.fail())?;
        cancelled.map(|()| (live, bytes))
    }

    /// Copy live records into the staging file and sync it. Returns the mapped
    /// part and its live record count.
    /// # Errors
    /// Returns read, checksum and write failures, or the error from `pause`.
    pub fn copy(
        &self,
        log: &Log,
        chunk: usize,
        hint: &mut Hint,
        pause: &mut impl FnMut() -> io::Result<()>,
    ) -> io::Result<(Segment, u64)> {
        let _span = debug_span!("storage.compact.copy", sources = self.sources.len()).entered();
        let tmp = self.dir.join("nimbus.tmp");
        match fs::remove_file(&tmp) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => (),
        }
        let mut file = File::options().read(true).write(true).create_new(true).open(&tmp)?;
        let (mut staged, mut kept) = (Vec::new(), Vec::new());
        let mut frame = Vec::new();
        let (mut pos, mut synced, mut live, mut tombstones) = (0, 0, 0, 0);
        for (slot, source) in &self.sources {
            let frames = source.frames()?;
            let mut records = Records::new(frames);
            let mut more = true;
            while more {
                log.ready()?;
                let mut bytes = 0;
                while staged.len() < chunk && bytes < Self::CHUNK_BYTES {
                    let Some((change, offset)) = records.advance()? else {
                        more = false;
                        break;
                    };
                    bytes += change.size()?;
                    if self.keep || change.value.is_some() {
                        staged.push((change, offset));
                    }
                }
                kept.clear();
                log.index().select(*slot, self.keep, &mut staged, &mut kept);
                if !kept.is_empty() {
                    frame.clear();
                    Frame::encode(&mut frame, kept.iter().map(|&(change, _)| change))?;
                    file.write_all(&frame)?;
                    let mut body = Body::new(&frame[Frame::HEADER..], pos + Frame::HEADER as u64);
                    for (change, location) in &kept {
                        let (_, offset) = body.advance()?.expect("one per change");
                        // Hints hold no slots, and the part has none yet.
                        let location = location.map(|location| location.at(0, offset));
                        hint.push(change.key, location.as_ref(), offset);
                        *if location.is_some() { &mut live } else { &mut tombstones } += 1;
                    }
                    pos += frame.len() as u64;
                    if pos - synced >= Self::SYNC_BYTES {
                        file.sync_data()?;
                        synced = pos;
                    }
                }
                pause()?;
            }
            if records.end() != frames.len() {
                return Err(CORRUPT.into());
            }
        }
        file.write_all(Segment::closing())?;
        file.sync_all()?;
        let segment = Segment::new(self.id, file);
        segment.seal()?;
        segment.entomb(tombstones);
        Ok((segment, live))
    }

    /// Open the published part to readers and move the index onto it. Walking
    /// the part also verifies it before its sources go away.
    /// # Errors
    /// Returns checksum failures, or the error from `pause`. Stopping early
    /// leaves the index split between valid old and new locations.
    pub fn relocate(
        &self,
        log: &Log,
        segment: Segment,
        chunk: usize,
        pause: &mut impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        let _span = debug_span!("storage.compact.relocate").entered();
        let segment = Arc::new(segment);
        let part = log.index().push(&segment);
        pause()?;
        let mut sources: Vec<_> = self.sources.iter().map(|&(slot, _)| slot).collect();
        sources.sort_unstable();
        let mut records = Records::new(segment.frames()?);
        let mut moves = Vec::new();
        let (mut copies, mut more) = (Dead::default(), true);
        while more {
            moves.clear();
            for _ in 0..chunk {
                let Some((change, offset)) = records.advance()? else {
                    more = false;
                    break;
                };
                match change.value {
                    Some(value) if value.len() > INLINE => moves.push((change, offset)),
                    Some(value) => {
                        copies.add(change.key, u16::try_from(value.len()).expect("inline"));
                    }
                    None => (),
                }
            }
            log.index().relocate(&sources, part, &moves);
            pause()?;
        }
        if records.end() != segment.frames()?.len() {
            return Err(CORRUPT.into());
        }
        log.index().adopt(&sources, part, copies, chunk, pause)
    }
}
