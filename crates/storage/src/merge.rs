//! Compaction beside live traffic. A merge seals the log, copies the records
//! the index still points at into a checkpoint, publishes it, then moves the
//! index over. It takes the log lock for one bounded chunk at a time and never
//! while touching the disk, except to rotate the log at the start.
//!
//! Writes racing with the merge only ever land in logs newer than the
//! checkpoint, so replaying checkpoint then logs is right at every step. The
//! copy may drop a record because a newer write replaced it, so that write is
//! synced before the checkpoint can replace the segments that held the record.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use tracing::field::Empty;
use tracing::{debug_span, info_span, warn};

use crate::frame::{CORRUPT, Change, Frame, Records};
use crate::hint::Hint;
use crate::index::INLINE;
use crate::log::Log;
use crate::segment::{Segment, SegmentId};

/// One compaction: the sealed segments it reads and the checkpoint it writes.
pub struct Merge {
    dir: PathBuf,
    id: SegmentId,
    slot: u32,
    sources: Vec<(u32, Arc<Segment>)>,
}

impl Merge {
    /// Stop filling a chunk at this many staged bytes, whatever its record count.
    pub const CHUNK_BYTES: usize = 1 << 20;

    /// Describe a merge of `sources` into checkpoint `id`, whose table slot is
    /// already reserved.
    #[must_use]
    pub fn new(dir: PathBuf, id: SegmentId, slot: u32, sources: Vec<(u32, Arc<Segment>)>) -> Self {
        Self { dir, id, slot, sources }
    }

    /// Compact `log` as of Unix time `now`, holding its lock for at most
    /// `chunk` records at a time. `pause` runs between chunks and steps with
    /// no lock held; its error cancels the merge. Callers must not run two
    /// merges of one log at once.
    ///
    /// The log stays usable after any error here, and old segments are
    /// deleted only once nothing points at them.
    /// # Errors
    /// Returns read, checksum, publication or cleanup failures, or the error
    /// from `pause`.
    pub fn run(
        log: &RwLock<Log>,
        now: u64,
        chunk: usize,
        mut pause: impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        assert!(chunk > 0);
        let span = info_span!("storage.compact", live = Empty, bytes = Empty).entered();
        // Sync first without the lock, so the rotation under it has little left.
        Self::sync(log)?;
        pause()?;
        let merge = log.write().expect("writer panicked").split()?;
        pause()?;
        let mut hint = Hint::default();
        let mut expired = Vec::new();
        let (segment, live) = merge.copy(log, now, chunk, &mut hint, &mut expired, &mut pause)?;
        let bytes = segment.frames()?.len() as u64;
        span.record("live", live);
        span.record("bytes", bytes);
        Self::sync(log)?;
        pause()?;
        fs::rename(merge.dir.join("nimbus.tmp"), merge.dir.join(merge.id.filename()))?;
        File::open(&merge.dir)?.sync_all()?;
        if let Err(error) = hint.save(&merge.dir.join(merge.id.hint()), bytes) {
            warn!(%error, number = merge.id.number, "Skipped writing a hint file");
        }
        pause()?;
        merge.relocate(log, segment, chunk, &mut pause)?;
        for keys in expired.chunks(chunk) {
            log.write().expect("writer panicked").expire(keys, now);
            pause()?;
        }
        let old = log.write().expect("writer panicked").release(merge.slot);
        // Unmapping is slow, so the last references go away outside the lock.
        drop(old);
        let Self { dir, id, .. } = merge;
        pause()?;
        id.supersede(&dir)
    }

    /// Persist every commit made before this call without blocking others.
    /// Earlier logs were synced when they were sealed.
    /// # Errors
    /// Returns sync errors, after which the log refuses further use: the
    /// kernel may have dropped the pages, so retrying could falsely succeed.
    pub fn sync(log: &RwLock<Log>) -> io::Result<()> {
        let active = log.read().expect("writer panicked").active()?;
        active.file().sync_data().inspect_err(|_| {
            log.write().expect("writer panicked").fail();
        })
    }

    /// Copy live records into the staging file and sync it. Returns the mapped
    /// checkpoint and its record count, and collects keys that have expired.
    /// # Errors
    /// Returns read, checksum and write failures, or the error from `pause`.
    pub fn copy<'a>(
        &'a self,
        log: &RwLock<Log>,
        now: u64,
        chunk: usize,
        hint: &mut Hint,
        expired: &mut Vec<&'a [u8]>,
        pause: &mut impl FnMut() -> io::Result<()>,
    ) -> io::Result<(Segment, u64)> {
        let _span = debug_span!("storage.compact.copy", sources = self.sources.len()).entered();
        let tmp = self.dir.join("nimbus.tmp");
        match fs::remove_file(&tmp) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => (),
        }
        let mut file = File::options().read(true).write(true).create_new(true).open(&tmp)?;
        let (mut staged, mut live) = (Vec::new(), Vec::new());
        let mut frame = Vec::new();
        let (mut pos, mut count) = (0, 0);
        for (slot, source) in &self.sources {
            let frames = source.frames()?;
            let mut records = Records::new(frames);
            let mut more = true;
            while more {
                let mut bytes = 0;
                while staged.len() < chunk && bytes < Self::CHUNK_BYTES {
                    let Some((change, offset)) = records.advance()? else {
                        more = false;
                        break;
                    };
                    bytes += change.size()?;
                    // Everything a tombstone hides is in these sources too.
                    if change.value.is_some() {
                        staged.push((change, offset));
                    }
                }
                log.read().expect("writer panicked").select(
                    *slot,
                    now,
                    &mut staged,
                    &mut live,
                    expired,
                )?;
                if !live.is_empty() {
                    let body = pos + Frame::HEADER as u64;
                    let mut locations = live.iter().map(|&(_, location)| location);
                    let changes = live.iter().map(|&(change, _)| change);
                    Frame::encode(&mut frame, changes, |change: Change<'_>, offset| {
                        let location = locations.next().expect("one per change");
                        let location = location.at(self.slot, body + offset);
                        hint.push(change.key, Some(&location), body + offset);
                    })?;
                    file.write_all(&frame)?;
                    pos += frame.len() as u64;
                    count += live.len() as u64;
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
        Ok((segment, count))
    }

    /// Open the published checkpoint to readers and move the index onto it.
    /// Walking the checkpoint also verifies it before its sources go away.
    /// # Errors
    /// Returns checksum failures, or the error from `pause`. Stopping early
    /// leaves the index split between valid old and new locations.
    pub fn relocate(
        &self,
        log: &RwLock<Log>,
        segment: Segment,
        chunk: usize,
        pause: &mut impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        let _span = debug_span!("storage.compact.relocate").entered();
        let segment = Arc::new(segment);
        log.write().expect("writer panicked").install(self.slot, segment.clone());
        pause()?;
        let mut records = Records::new(segment.frames()?);
        let mut moves = Vec::new();
        let mut more = true;
        while more {
            moves.clear();
            while moves.len() < chunk {
                let Some((change, offset)) = records.advance()? else {
                    more = false;
                    break;
                };
                if change.value.is_some_and(|value| value.len() > INLINE) {
                    moves.push((change.key, offset));
                }
            }
            log.write().expect("writer panicked").relocate(self.slot, &moves);
            pause()?;
        }
        if records.end() == segment.frames()?.len() { Ok(()) } else { Err(CORRUPT.into()) }
    }
}
