//! Segment files are numbered logs. A `.base` file is a sealed checkpoint that
//! supersedes every log up to and including its own number. Either may have a
//! `.hint` file beside it, which is advisory and never required.

use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use memmap2::{Mmap, MmapOptions};

use crate::frame::CORRUPT;

const SEAL: &[u8; 8] = b"NDB1END!";

/// A segment's place in the log. Orders by number, with a checkpoint after
/// the log it supersedes.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SegmentId {
    /// The log number, starting at one.
    pub number: u64,
    /// Whether this is a checkpoint rather than a log.
    pub base: bool,
}

impl SegmentId {
    /// The file name: `NNNNNNNNNNNNNNNNNNNN.base` or `.log`.
    #[must_use]
    pub fn filename(self) -> String {
        format!("{:020}.{}", self.number, if self.base { "base" } else { "log" })
    }

    /// The name of the advisory hint file beside this segment.
    #[must_use]
    pub fn hint(self) -> String {
        format!("{}.hint", self.filename())
    }

    /// Delete every segment that `self` supersedes, with its hint.
    /// # Errors
    /// Returns filesystem errors. Leftovers are harmless and retried by the
    /// next compaction.
    pub fn supersede(self, dir: &Path) -> io::Result<()> {
        for old in Entry::scan(dir)?.into_iter().filter(|old| old.id < self) {
            old.remove(dir)?;
        }
        File::open(dir)?.sync_all()
    }
}

/// A segment as named on disk.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Entry {
    /// The segment's identity.
    pub id: SegmentId,
    /// For a log whose predecessor is not known to be durable, the length the
    /// predecessor must have for this log to count.
    pub after: Option<u64>,
}

impl Entry {
    /// The file name: that of the segment, or `N.LENGTH.tail` with both
    /// numbers twenty digits long.
    #[must_use]
    pub fn filename(self) -> String {
        match self.after {
            Some(len) => format!("{:020}.{len:020}.tail", self.id.number),
            None => self.id.filename(),
        }
    }

    /// Delete the segment and its hint.
    /// # Errors
    /// Returns filesystem errors other than a missing hint.
    pub fn remove(self, dir: &Path) -> io::Result<()> {
        match fs::remove_file(dir.join(self.id.hint())) {
            Err(error) if error.kind() != ErrorKind::NotFound => Err(error),
            _ => fs::remove_file(dir.join(self.filename())),
        }
    }

    /// List segments in log order.
    /// # Errors
    /// Rejects any entry that is not a segment, a hint or the checkpoint
    /// staging file.
    pub fn scan(dir: &Path) -> io::Result<Vec<Self>> {
        let digits = |s: &str| s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit());
        let mut list = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().ok_or(CORRUPT)?;
            if name == "nimbus.tmp" {
                continue;
            }
            let (number, ext) = name.split_once('.').ok_or(CORRUPT)?;
            let after = ext.strip_suffix(".tail").filter(|len| digits(len));
            if !digits(number)
                || !(after.is_some() || matches!(ext, "log" | "base" | "log.hint" | "base.hint"))
                || !entry.file_type()?.is_file()
            {
                return Err(io::Error::new(
                    CORRUPT,
                    "expected a dedicated Rust NimbusDB directory",
                ));
            }
            if !ext.ends_with("hint") {
                let number = number.parse().map_err(|_| CORRUPT)?;
                let after = after.map(str::parse).transpose().map_err(|_| CORRUPT)?;
                list.push(Self { id: SegmentId { number, base: ext == "base" }, after });
            }
        }
        list.sort_unstable();
        Ok(list)
    }
}

/// One open segment. Sealed segments are read through a memory mapping. The
/// active log is mapped one full step at a time while it grows, and its end is
/// read with positioned reads.
pub struct Segment {
    id: SegmentId,
    file: File,
    map: OnceLock<Mmap>,
    steps: [OnceLock<Mmap>; Segment::STEPS],
}

impl Segment {
    /// How much of a growing log to map at once.
    const STEP: usize = 4 << 20;
    /// How many steps to map. A longer log is read normally past them.
    const STEPS: usize = 16;

    /// Wrap an open file. It stays unmapped until [`Segment::seal`].
    #[must_use]
    pub fn new(id: SegmentId, file: File) -> Self {
        Self { id, file, map: OnceLock::new(), steps: Default::default() }
    }

    /// The segment's identity.
    #[must_use]
    pub fn id(&self) -> SegmentId {
        self.id
    }

    /// The underlying file.
    #[must_use]
    pub fn file(&self) -> &File {
        &self.file
    }

    /// Map the bytes of a file in `range` read-only.
    /// # Errors
    /// Returns mapping failures.
    /// # Safety contract
    /// Mapping is unsafe because a concurrent truncate makes a mapping
    /// unsound: reading past the new end is a `SIGBUS`. The range must lie
    /// within the file and hold only bytes that are never written again.
    /// `NimbusDB` holds the directory under an exclusive process lock and
    /// truncates only a torn active log during recovery, after dropping the
    /// mapping it was scanned through and before any other. Compaction unlinks
    /// files without truncating them, and an unlinked file stays readable
    /// until its last mapping is dropped.
    #[allow(unsafe_code, reason = "invariant documented above; mapped files are never truncated")]
    pub fn map(file: &File, range: Range<usize>) -> io::Result<Mmap> {
        // SAFETY: the mapping is read-only and the file is never truncated
        // while mapped; see the safety contract above.
        unsafe { MmapOptions::new().offset(range.start as u64).len(range.len()).map(file) }
    }

    /// Map all of a file that is not being written.
    /// # Errors
    /// Returns mapping failures.
    pub fn whole(file: &File) -> io::Result<Mmap> {
        let len = usize::try_from(file.metadata()?.len()).map_err(|_| CORRUPT)?;
        Self::map(file, 0..len)
    }

    /// Map the steps completed when the log grew from `start` to `end` bytes.
    /// Without a mapping, reads only get slower.
    pub fn grow(&self, start: u64, end: u64) {
        let step = |at: u64| usize::try_from(at).map_or(Self::STEPS, |at| at / Self::STEP);
        for step in step(start)..step(end).min(Self::STEPS) {
            if let Ok(map) = Self::map(&self.file, step * Self::STEP..(step + 1) * Self::STEP) {
                let _ = self.steps[step].set(map);
            }
        }
    }

    /// Map a segment that will never change again.
    /// # Errors
    /// Returns mapping failures.
    pub fn seal(&self) -> io::Result<()> {
        if self.map.get().is_none() {
            // Sealing is serialized, so losing this race is impossible and harmless.
            let _ = self.map.set(Self::whole(&self.file)?);
        }
        Ok(())
    }

    /// The frames of a sealed segment.
    /// # Errors
    /// Rejects a checkpoint without its closing seal.
    pub fn frames(&self) -> io::Result<&[u8]> {
        let bytes = self.map.get().expect("sealed segment");
        if self.id.base { Ok(bytes.strip_suffix(SEAL).ok_or(CORRUPT)?) } else { Ok(bytes) }
    }

    /// The bytes that mark a checkpoint as completely written.
    #[must_use]
    pub fn closing() -> &'static [u8] {
        SEAL
    }

    /// Read `len` bytes at `offset` into `out`, replacing its contents.
    /// # Errors
    /// Returns positioned read errors, or corruption past the end of a mapping.
    pub fn read(&self, offset: u64, len: usize, out: &mut Vec<u8>) -> io::Result<()> {
        out.clear();
        let start = usize::try_from(offset).map_err(|_| CORRUPT)?;
        if let Some(map) = self.map.get() {
            let bytes = map.get(start..).and_then(|rest| rest.get(..len)).ok_or(CORRUPT)?;
            out.extend_from_slice(bytes);
            return Ok(());
        }
        let step = self.steps.get(start / Self::STEP).and_then(OnceLock::get);
        if let Some(bytes) = step.and_then(|map| map[start % Self::STEP..].get(..len)) {
            out.extend_from_slice(bytes);
            return Ok(());
        }
        out.resize(len, 0);
        self.file.read_exact_at(out, offset)
    }
}

/// The open segments, addressed by slots that stay stable while compaction
/// drops old segments from the front. A slot can be reserved for a checkpoint
/// that is still being written.
///
/// Each table wraps its segments in an [`Arc`] of its own. Readers of
/// different shards then count their references in different places, instead of
/// all fighting over one counter in the segment.
#[derive(Clone, Default)]
pub struct Table {
    first: u32,
    slots: Vec<Option<Handle>>,
}

/// One table's reference to an open segment.
pub type Handle = Arc<Arc<Segment>>;

impl Table {
    /// The slot the next [`Table::push`] fills.
    #[must_use]
    pub fn next(&self) -> u32 {
        let len = u32::try_from(self.slots.len()).expect("open descriptor limit");
        self.first.checked_add(len).expect("fewer than 2^32 rotations")
    }

    /// Append a segment, or `None` to reserve a slot for [`Table::install`].
    pub fn push(&mut self, segment: Option<Arc<Segment>>) {
        self.slots.push(segment.map(Arc::new));
    }

    /// Fill a reserved slot.
    pub fn install(&mut self, slot: u32, segment: Arc<Segment>) {
        let place = &mut self.slots[(slot - self.first) as usize];
        assert!(place.is_none(), "slot reserved for one checkpoint");
        *place = Some(Arc::new(segment));
    }

    /// The segment at `slot`.
    #[must_use]
    pub fn get(&self, slot: u32) -> Option<&Handle> {
        self.slots.get(slot.checked_sub(self.first)? as usize)?.as_ref()
    }

    /// Every open segment with its slot.
    #[must_use]
    pub fn segments(&self) -> Vec<(u32, Arc<Segment>)> {
        (self.first..)
            .zip(&self.slots)
            .filter_map(|(i, s)| Some((i, Arc::clone(s.as_deref()?))))
            .collect()
    }

    /// Remove every slot before `slot`, returning the segments so the caller
    /// can unmap them after releasing its lock.
    pub fn release(&mut self, slot: u32) -> Vec<Option<Handle>> {
        let old = self.slots.drain(..(slot - self.first) as usize).collect();
        self.first = slot;
        old
    }
}

/// Where the segment files live.
pub struct Directory {
    /// The canonical directory path.
    pub path: PathBuf,
    /// The open directory, holding the exclusive process lock.
    pub lock: File,
}

impl Directory {
    /// Create the directory if needed and lock it for this process.
    /// # Errors
    /// Returns filesystem errors, or `WouldBlock` when another process holds it.
    pub fn open(path: &Path) -> io::Result<Self> {
        fs::create_dir_all(path)?;
        let path = path.canonicalize()?;
        let lock = File::open(&path)?;
        lock.try_lock()?;
        Ok(Self { path, lock })
    }
}
