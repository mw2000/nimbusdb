//! Segment files are numbered logs. A `.base` file is a sealed checkpoint that
//! supersedes every segment up to and including its own number. A
//! `LAST.FIRST.part` holds the surviving records of logs FIRST to LAST and
//! supersedes every segment inside that range. Any of them may have a `.hint`
//! file beside it, which is advisory and never required.

use std::cmp::Reverse;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use memmap2::{Mmap, MmapOptions};

use crate::frame::CORRUPT;

const SEAL: &[u8; 8] = b"NDB1END!";

/// What a segment file holds. Of two segments that cover the same logs, the
/// later kind supersedes the earlier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// Commits as they were written.
    Log,
    /// The surviving records of a run of logs, with a closing seal.
    Part,
    /// The surviving records of every log so far, with a closing seal.
    Base,
}

/// A segment's place in the log: the logs it covers. Orders by the last of
/// them, then by kind, so segments that no other supersedes sort in log order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SegmentId {
    /// The last log number it covers, starting at one.
    pub number: u64,
    /// What the file holds.
    pub kind: Kind,
    /// The first log number it covers: its own for a log, one for a checkpoint.
    pub first: u64,
}

impl SegmentId {
    /// Log `number`.
    #[must_use]
    pub fn log(number: u64) -> Self {
        Self { number, kind: Kind::Log, first: number }
    }

    /// The checkpoint of every log up to `number`.
    #[must_use]
    pub fn base(number: u64) -> Self {
        Self { number, kind: Kind::Base, first: 1 }
    }

    /// The survivors of logs `first` to `last`.
    #[must_use]
    pub fn part(first: u64, last: u64) -> Self {
        Self { number: last, kind: Kind::Part, first }
    }

    /// The file name: `N.log`, `N.base` or `LAST.FIRST.part`, with every
    /// number twenty digits long.
    #[must_use]
    pub fn filename(self) -> String {
        match self.kind {
            Kind::Log => format!("{:020}.log", self.number),
            Kind::Part => format!("{:020}.{:020}.part", self.number, self.first),
            Kind::Base => format!("{:020}.base", self.number),
        }
    }

    /// The name of the advisory hint file beside this segment.
    #[must_use]
    pub fn hint(self) -> String {
        format!("{}.hint", self.filename())
    }

    /// Whether `self` makes `other` obsolete: it covers all of its logs, and
    /// more of them or with a later kind.
    #[must_use]
    pub fn supersedes(self, other: Self) -> bool {
        let inside = self.first <= other.first && other.number <= self.number;
        let same = (self.first, self.number) == (other.first, other.number);
        inside && (!same || self.kind > other.kind)
    }

    /// Delete every segment that `self` supersedes, with its hint.
    /// # Errors
    /// Returns filesystem errors. Leftovers are harmless and retried by the
    /// next compaction.
    pub fn supersede(self, dir: &Path) -> io::Result<()> {
        for old in Entry::scan(dir)?.into_iter().filter(|old| self.supersedes(old.id)) {
            old.remove(dir)?;
        }
        File::open(dir)?.sync_all()
    }

    /// Give the finished file at `staged` this segment's name. A hint is only
    /// checked against itself and the segment length, so one left by an
    /// earlier file of this name could describe the wrong records: it is
    /// deleted, durably, before the file takes the name.
    /// # Errors
    /// Returns filesystem errors. The old file, if any, keeps the name until
    /// the rename succeeds.
    pub fn publish(self, dir: &Path, staged: &Path) -> io::Result<()> {
        match fs::remove_file(dir.join(self.hint())) {
            Err(error) if error.kind() != ErrorKind::NotFound => return Err(error),
            _ => File::open(dir)?.sync_all()?,
        }
        fs::rename(staged, dir.join(self.filename()))?;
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

    /// Read a file name: a segment, `None` for a hint, or an error for a name
    /// that is neither.
    /// # Errors
    /// Rejects foreign names and parts that cover no logs.
    pub fn parse(name: &str) -> io::Result<Option<Self>> {
        let number = |s: &str| {
            let digits = s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit());
            digits.then(|| s.parse::<u64>().ok()).flatten()
        };
        let fields: Vec<_> = name.split('.').collect();
        let (fields, hint) = match fields.split_last() {
            Some((&"hint", rest)) => (rest, true),
            _ => (&fields[..], false),
        };
        let entry = match *fields {
            [n, "log"] => number(n).map(|n| Self { id: SegmentId::log(n), after: None }),
            [n, "base"] => number(n).map(|n| Self { id: SegmentId::base(n), after: None }),
            [n, first, "part"] => number(n)
                .zip(number(first))
                .filter(|&(n, first)| (1..=n).contains(&first))
                .map(|(n, first)| Self { id: SegmentId::part(first, n), after: None }),
            [n, len, "tail"] if !hint => number(n)
                .zip(number(len))
                .map(|(n, len)| Self { id: SegmentId::log(n), after: Some(len) }),
            _ => None,
        };
        let entry = entry.ok_or_else(Self::foreign)?;
        Ok((!hint).then_some(entry))
    }

    /// The error for a directory that holds something else.
    #[must_use]
    pub fn foreign() -> io::Error {
        io::Error::new(CORRUPT, "expected a dedicated Rust NimbusDB directory")
    }

    /// List segments in log order.
    /// # Errors
    /// Rejects any entry that is not a segment, a hint or the staging file.
    pub fn scan(dir: &Path) -> io::Result<Vec<Self>> {
        let mut list = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().ok_or(CORRUPT)?;
            if name == "nimbus.tmp" {
                continue;
            }
            let segment = Self::parse(name)?;
            if !entry.file_type()?.is_file() {
                return Err(Self::foreign());
            }
            list.extend(segment);
        }
        list.sort_unstable();
        Ok(list)
    }

    /// The segments of `list` that no other one supersedes, in log order.
    /// Interrupted cleanup can leave superseded ones behind.
    /// # Errors
    /// Rejects two segments that overlap without one containing the other,
    /// and two entries for the same segment.
    pub fn current(mut list: Vec<Self>) -> io::Result<Vec<Self>> {
        // Outer segments come before the ones they contain, so each segment
        // is checked against the innermost open one that reaches it.
        list.sort_unstable_by_key(|e| (e.id.first, Reverse(e.id.number), Reverse(e.id.kind)));
        let (mut open, mut current) = (Vec::<SegmentId>::new(), Vec::new());
        for entry in list {
            while open.last().is_some_and(|outer| outer.number < entry.id.first) {
                open.pop();
            }
            match open.last() {
                Some(&outer) if outer.supersedes(entry.id) => (),
                Some(_) => return Err(CORRUPT.into()),
                None => current.push(entry),
            }
            open.push(entry.id);
        }
        current.sort_unstable();
        Ok(current)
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
    /// Rejects a checkpoint or part without its closing seal.
    pub fn frames(&self) -> io::Result<&[u8]> {
        let bytes = self.map.get().expect("sealed segment");
        match self.id.kind {
            Kind::Log => Ok(bytes),
            Kind::Part | Kind::Base => Ok(bytes.strip_suffix(SEAL).ok_or(CORRUPT)?),
        }
    }

    /// The bytes that mark a checkpoint or part as completely written.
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

/// The open segments, addressed by slots that never move. Slots are handed
/// out in order but can be freed in any order, so slot order is not log
/// order. A slot can be reserved for a segment that is still being written.
///
/// Each table wraps its segments in an [`Arc`] of its own. Readers of
/// different shards then count their references in different places, instead of
/// all fighting over one counter in the segment.
#[derive(Clone, Default)]
pub struct Table {
    first: u32,
    slots: Vec<Slot>,
}

/// One table's reference to an open segment.
pub type Handle = Arc<Arc<Segment>>;

/// What one slot of a [`Table`] holds.
#[derive(Clone)]
pub enum Slot {
    /// Nothing yet: kept for [`Table::install`].
    Reserved,
    /// An open segment.
    Open(Handle),
    /// Nothing ever again. Freed slots at the front are dropped.
    Free,
}

impl Table {
    /// The slot the next [`Table::push`] fills.
    #[must_use]
    pub fn next(&self) -> u32 {
        let len = u32::try_from(self.slots.len()).expect("open descriptor limit");
        self.first.checked_add(len).expect("fewer than 2^32 rotations")
    }

    /// Append a segment, or `None` to reserve a slot for [`Table::install`].
    pub fn push(&mut self, segment: Option<Arc<Segment>>) {
        self.slots.push(segment.map_or(Slot::Reserved, |segment| Slot::Open(Arc::new(segment))));
    }

    /// Fill a reserved slot.
    pub fn install(&mut self, slot: u32, segment: Arc<Segment>) {
        let place = &mut self.slots[(slot - self.first) as usize];
        assert!(matches!(place, Slot::Reserved), "slot reserved for one segment");
        *place = Slot::Open(Arc::new(segment));
    }

    /// The segment at `slot`.
    #[must_use]
    pub fn get(&self, slot: u32) -> Option<&Handle> {
        match self.slots.get(slot.checked_sub(self.first)? as usize)? {
            Slot::Open(handle) => Some(handle),
            Slot::Reserved | Slot::Free => None,
        }
    }

    /// Every open segment with its slot, in slot order.
    #[must_use]
    pub fn segments(&self) -> Vec<(u32, Arc<Segment>)> {
        let open = |(i, slot): (u32, &Slot)| match slot {
            Slot::Open(handle) => Some((i, Arc::clone(&**handle))),
            Slot::Reserved | Slot::Free => None,
        };
        (self.first..).zip(&self.slots).filter_map(open).collect()
    }

    /// Free every slot before `slot`, reserved ones included. See
    /// [`Table::free`].
    pub fn release(&mut self, slot: u32) -> Vec<Handle> {
        self.free(self.first..slot)
    }

    /// Free `slots`, open or reserved, and drop the freed ones at the front.
    /// Returns the segments so the caller can unmap them after releasing its
    /// lock. Slots already gone are skipped.
    pub fn free(&mut self, slots: impl IntoIterator<Item = u32>) -> Vec<Handle> {
        let mut old = Vec::new();
        for slot in slots {
            let place = slot.checked_sub(self.first).and_then(|i| self.slots.get_mut(i as usize));
            if let Some(Slot::Open(handle)) =
                place.map(|place| std::mem::replace(place, Slot::Free))
            {
                old.push(handle);
            }
        }
        let front = self.slots.iter().take_while(|slot| matches!(slot, Slot::Free)).count();
        self.slots.drain(..front);
        self.first += u32::try_from(front).expect("open descriptor limit");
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
