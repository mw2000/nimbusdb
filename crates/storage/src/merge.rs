//! Compaction beside live traffic. A merge rotates the log, copies the records
//! the index still points at into a checkpoint, publishes it, then moves the
//! index over. It locks the index for one bounded chunk at a time and never
//! touches a file while holding a lock.
//!
//! Writes racing with the merge only ever land in logs newer than the
//! checkpoint, so replaying checkpoint then logs is right at every step. The
//! copy may drop a record because a newer write replaced it, so that write is
//! synced before the checkpoint can replace the segments that held the record.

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
    /// Sync the checkpoint each time it grows this much. Unwritten pages would
    /// otherwise pile up until the kernel makes foreground writes wait.
    pub const SYNC_BYTES: u64 = 16 << 20;

    /// Describe a merge of `sources`, in log order, into checkpoint `id`,
    /// whose table slot is already reserved.
    #[must_use]
    pub fn new(dir: PathBuf, id: SegmentId, slot: u32, sources: Vec<(u32, Arc<Segment>)>) -> Self {
        Self { dir, id, slot, sources }
    }

    /// Compact `log` as of Unix time `now`, locking the index for at most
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
        log: &Log,
        now: u64,
        chunk: usize,
        mut pause: impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        assert!(chunk > 0);
        let span = info_span!("storage.compact", live = Empty, bytes = Empty).entered();
        log.index().expire(now, chunk, &mut pause)?;
        let merge = log.split()?;
        pause()?;
        Sealer::through(log, merge.id.number)?;
        pause()?;
        let mut hint = Hint::default();
        let (segment, live) = merge.copy(log, chunk, &mut hint, &mut pause)?;
        let bytes = segment.frames()?.len() as u64;
        span.record("live", live);
        span.record("bytes", bytes);
        Sealer::sync(log)?;
        pause()?;
        merge.id.publish(&merge.dir, &merge.dir.join("nimbus.tmp"))?;
        if let Err(error) = hint.save(&merge.dir.join(merge.id.hint()), bytes) {
            warn!(%error, number = merge.id.number, "Skipped writing a hint file");
        }
        pause()?;
        merge.relocate(log, segment, chunk, &mut pause)?;
        // Unmapping is slow, so the last references go away outside the lock.
        drop(log.index().release(merge.slot));
        let Self { dir, id, .. } = merge;
        pause()?;
        id.supersede(&dir)
    }

    /// Copy live records into the staging file and sync it. Returns the mapped
    /// checkpoint and its record count.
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
        let (mut staged, mut live) = (Vec::new(), Vec::new());
        let mut frame = Vec::new();
        let (mut pos, mut synced, mut count) = (0, 0, 0);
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
                    // Everything a tombstone hides is in these sources too.
                    if change.value.is_some() {
                        staged.push((change, offset));
                    }
                }
                live.clear();
                log.index().select(*slot, &mut staged, &mut live);
                if !live.is_empty() {
                    frame.clear();
                    Frame::encode(&mut frame, live.iter().map(|&(change, _)| change))?;
                    file.write_all(&frame)?;
                    let mut body = Body::new(&frame[Frame::HEADER..], pos + Frame::HEADER as u64);
                    for (change, location) in &live {
                        let (_, offset) = body.advance()?.expect("one per change");
                        hint.push(change.key, Some(&location.at(self.slot, offset)), offset);
                    }
                    pos += frame.len() as u64;
                    if pos - synced >= Self::SYNC_BYTES {
                        file.sync_data()?;
                        synced = pos;
                    }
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
    /// leaves the index split between valid old and new locations, and the
    /// copies not moved yet are not counted dead.
    pub fn relocate(
        &self,
        log: &Log,
        segment: Segment,
        chunk: usize,
        pause: &mut impl FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        let _span = debug_span!("storage.compact.relocate").entered();
        let segment = Arc::new(segment);
        log.index().install(self.slot, &segment);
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
            log.index().relocate(&sources, self.slot, &moves);
            pause()?;
        }
        if records.end() != segment.frames()?.len() {
            return Err(CORRUPT.into());
        }
        log.index().adopt(&sources, self.slot, copies, chunk, pause)
    }
}
