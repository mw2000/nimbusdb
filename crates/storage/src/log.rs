//! The exclusively locked segment directory and its in-memory key index.
//! Only the last log can have a torn tail; recovery truncates it.

use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use memmap2::Mmap;
use metrics::{counter, describe_counter, describe_histogram, histogram};
use tracing::field::Empty;
use tracing::{debug_span, info, info_span, trace_span, warn};

use crate::frame::{CORRUPT, Change, Frame};
use crate::index::Index;
use crate::segment::Segment;

const SEAL: &[u8; 8] = b"NDB1END!";

const FRAME_BYTES: &str = "nimbusdb_storage.frame_bytes";
const ROTATIONS: &str = "nimbusdb_storage.rotations_total";
const TORN_TAILS: &str = "nimbusdb_storage.torn_tails_total";

static DESCRIBE: LazyLock<()> = LazyLock::new(|| {
    describe_histogram!(FRAME_BYTES, metrics::Unit::Bytes, "Encoded commit frame sizes");
    describe_counter!(ROTATIONS, "Active segment rotations");
    describe_counter!(TORN_TAILS, "Recoveries that truncated a torn final append");
});

/// An exclusively locked segment directory and its in-memory key index.
/// Sealed segments are memory mapped so reads copy from the page cache
/// instead of issuing positioned reads.
pub struct Log {
    dir: File,
    path: PathBuf,
    files: Vec<File>,
    maps: Vec<Option<Mmap>>,
    last: u64,
    end: u64,
    index: Index,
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
        fs::create_dir_all(path)?;
        let path = path.canonicalize()?;
        let dir = File::open(&path)?;
        dir.try_lock()?;
        let list = Segment::scan(&path)?;
        span.record("files", list.len());
        let start = list.iter().rposition(|&(_, base)| base).unwrap_or(0);
        let mut log = Self {
            dir,
            path,
            files: Vec::new(),
            maps: Vec::new(),
            last: 0,
            end: 0,
            index: Index::new(),
            buffer: Vec::new(),
            failed: false,
        };
        for (i, &(id, base)) in list.iter().enumerate().skip(start) {
            if !base && log.last.checked_add(1) != Some(id) {
                return Err(CORRUPT.into());
            }
            let active = !base && i + 1 == list.len();
            let file = File::options()
                .read(true)
                .append(active)
                .open(log.path.join(Segment::filename(id, base)))?;
            log.recover(&file, base, active, now)?;
            // Sealed segments never change size again, so a mapping made here
            // stays valid; the active log may still grow, so it stays unmapped.
            let map = if active { None } else { Some(Segment::map(&file)?) };
            log.files.push(file);
            log.maps.push(map);
            log.last = id;
        }
        info!(keys = log.index.len(), "Recovered database");
        if list.last().is_none_or(|&(_, base)| base) {
            log.rotate()?;
        }
        Ok(log)
    }

    /// Replay one segment file into the index, truncating a torn tail on the
    /// active log and rejecting one anywhere else.
    /// # Errors
    /// Returns corruption, truncation and filesystem errors.
    pub fn recover(&mut self, file: &File, base: bool, active: bool, now: u64) -> io::Result<()> {
        let len = file.metadata()?.len();
        let _span = debug_span!("storage.recover", base, active, bytes = len).entered();
        let mut reader = BufReader::with_capacity(128 << 10, file);
        let len = if base { len.checked_sub(SEAL.len() as u64).ok_or(CORRUPT)? } else { len };
        let mut pos = 0;
        let slot = self.files.len();
        while pos < len {
            let next =
                Frame::read(&mut reader, &mut self.buffer, pos, len - pos, |change, offset| {
                    self.index.apply(slot, offset, change, now);
                })?;
            let Some(end) = next else {
                if !active {
                    return Err(CORRUPT.into());
                }
                warn!(bytes = len - pos, "Truncated a torn final append");
                counter!(TORN_TAILS).increment(1);
                file.set_len(pos)?;
                file.sync_data()?;
                break;
            };
            assert!(pos < end && end <= len);
            pos = end;
        }
        if base {
            let mut seal = [0; 8];
            reader.read_exact(&mut seal)?;
            if &seal != SEAL {
                return Err(CORRUPT.into());
            }
        }
        self.end = pos;
        Ok(())
    }

    /// Seal the active log and open the next numbered one.
    /// # Errors
    /// Returns sync, creation and directory errors.
    pub fn rotate(&mut self) -> io::Result<()> {
        let id = self.last.checked_add(1).ok_or(CORRUPT)?;
        let _span = debug_span!("storage.rotate", id).entered();
        if let Some(file) = self.files.last_mut() {
            file.sync_all()?;
            let map = Segment::map(file)?;
            *self.maps.last_mut().expect("aligned with files") = Some(map);
        }
        let file = File::options()
            .read(true)
            .append(true)
            .create_new(true)
            .open(self.path.join(Segment::filename(id, false)))?;
        self.dir.sync_all()?;
        self.files.push(file);
        self.maps.push(None);
        self.last = id;
        self.end = 0;
        counter!(ROTATIONS).increment(1);
        Ok(())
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
        self.ready()?;
        self.files.last().expect("active log").sync_data()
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
        let slot = self.files.len() - 1;
        let file = self.files.last().expect("active log");
        (&*file).write_all(&self.buffer)?;
        if sync {
            file.sync_data()?;
        }
        let base = self.end + Frame::HEADER as u64;
        for (change, value_offset) in applies {
            self.index.apply(slot, base + value_offset, change, now);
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
        loc.load(&self.files, &self.maps, out)?;
        Ok(true)
    }

    /// List live keys matching `prefix` in byte order.
    /// # Errors
    /// Fails if an earlier write requires recovery.
    pub fn keys(&self, prefix: &[u8], now: u64) -> io::Result<Vec<Vec<u8>>> {
        self.ready()?;
        Ok(self.index.keys(prefix, now))
    }

    /// Publish a checkpoint of live records before deleting older segments.
    /// Relocations land only after publication, so a failed rename leaves
    /// every old offset readable.
    /// # Errors
    /// Returns read, checksum, publication or cleanup failures.
    pub fn compact(&mut self, now: u64) -> io::Result<()> {
        self.ready()?;
        let id = self.last.checked_add(1).ok_or(CORRUPT)?;
        let span =
            info_span!("storage.compact", keys = self.index.len(), live = Empty, bytes = Empty)
                .entered();
        let tmp = self.path.join("nimbus.tmp");
        match fs::remove_file(&tmp) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => (),
        }
        let file = File::options().read(true).write(true).create_new(true).open(&tmp)?;
        let mut writer = BufWriter::with_capacity(256 << 10, &file);
        // Keep the old offsets valid until publication. Inline values never move.
        let mut relocations = Vec::new();
        let mut value = Vec::new();
        let mut frame = Vec::new();
        let mut pos = 0;
        for (key, loc) in self.index.iter_mut() {
            if loc.expiry() <= now {
                continue;
            }
            loc.load(&self.files, &self.maps, &mut value)?;
            let change = Change { key, value: Some(&value), expiry: loc.expiry() };
            let mut value_offset = 0;
            Frame::encode(&mut frame, std::iter::once(change), |_, offset| {
                value_offset = offset;
            })?;
            writer.write_all(&frame)?;
            // Inline locations are pushed too; relocating them is a no-op, and
            // the push doubles as the live count.
            relocations.push((loc, pos + Frame::HEADER as u64 + value_offset));
            pos += frame.len() as u64;
        }
        span.record("live", relocations.len());
        span.record("bytes", pos);
        writer.write_all(SEAL)?;
        writer.flush()?;
        drop(writer);
        file.sync_all()?;
        // After rename, no further writes may reach the previous generation.
        fs::rename(tmp, self.path.join(Segment::filename(id, true)))?;
        self.failed = true;
        self.dir.sync_all()?;
        for (loc, target) in relocations {
            loc.relocate(target);
        }
        self.index.retain_live(now);
        self.files = vec![file];
        self.maps = vec![None];
        self.last = id;
        self.rotate()?;
        self.failed = false;
        for (old, base) in Segment::scan(&self.path)? {
            if old < id {
                fs::remove_file(self.path.join(Segment::filename(old, base)))?;
            }
        }
        self.dir.sync_all()
    }
}
