//! Only the last log can have a torn tail. A sealed checkpoint supersedes
//! every smaller file number, including files left by interrupted cleanup.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

mod frame;

use frame::{CORRUPT, HEADER};
pub use frame::{Change, check_batch_size};

const SEAL: &[u8; 8] = b"NDB1END!";
type Index = HashMap<Box<[u8]>, Location>;

struct Location {
    expiry: u64,
    storage: Storage,
}

// Keep small values in the same space as a positioned read descriptor.
const INLINE: usize = 16;
enum Storage {
    Inline { bytes: [u8; INLINE], len: u16 },
    Disk { file: u32, offset: u64, len: u16, crc: u32 },
}
const _: () = assert!(size_of::<Location>() <= 32);

fn apply(index: &mut Index, file: usize, offset: u64, change: Change<'_>, now: u64) {
    let Some(value) = change.value.filter(|_| change.expiry > now) else {
        index.remove(change.key);
        return;
    };
    let len = u16::try_from(value.len()).expect("bounded value");
    let storage = if value.len() <= INLINE {
        let mut bytes = [0; INLINE];
        bytes[..value.len()].copy_from_slice(value);
        Storage::Inline { bytes, len }
    } else {
        Storage::Disk {
            file: u32::try_from(file).expect("open descriptor limit"),
            offset,
            len,
            crc: crc32fast::hash(value),
        }
    };
    let location = Location { expiry: change.expiry, storage };
    if let Some(old) = index.get_mut(change.key) {
        *old = location;
    } else {
        index.insert(change.key.into(), location);
    }
}

/// Exclusively locked segment directory and its in-memory key index.
pub struct Log {
    dir: File,
    path: PathBuf,
    files: Vec<File>,
    last: u64,
    end: u64,
    index: Index,
    buffer: Vec<u8>,
    failed: bool,
}

fn segments(path: &Path) -> io::Result<Vec<(u64, bool)>> {
    let mut list = Vec::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().ok_or(CORRUPT)?;
        if name == "nimbus.tmp" {
            continue;
        }
        let (number, ext) = name.split_once('.').ok_or(CORRUPT)?;
        if number.len() != 20
            || !number.bytes().all(|b| b.is_ascii_digit())
            || !matches!(ext, "log" | "base")
            || !entry.file_type()?.is_file()
        {
            return Err(io::Error::new(CORRUPT, "expected a dedicated Rust NimbusDB directory"));
        }
        list.push((number.parse().map_err(|_| CORRUPT)?, ext == "base"));
    }
    list.sort_unstable();
    Ok(list)
}

fn filename(id: u64, base: bool) -> String {
    let ext = if base { "base" } else { "log" };
    format!("{id:020}.{ext}")
}

impl Log {
    /// Recover the latest checkpoint and subsequent writes at Unix time `now` in nanoseconds.
    /// # Errors
    /// Returns lock, corruption and filesystem errors.
    pub fn open(path: &Path, now: u64) -> io::Result<Self> {
        fs::create_dir_all(path)?;
        let path = path.canonicalize()?;
        let dir = File::open(&path)?;
        dir.try_lock()?;
        let list = segments(&path)?;
        let start = list.iter().rposition(|&(_, base)| base).unwrap_or(0);
        let mut log = Self {
            dir,
            path,
            files: Vec::new(),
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
                .open(log.path.join(filename(id, base)))?;
            log.recover(&file, base, active, now)?;
            log.files.push(file);
            log.last = id;
        }
        if list.last().is_none_or(|&(_, base)| base) {
            log.rotate()?;
        }
        Ok(log)
    }

    fn recover(&mut self, file: &File, base: bool, active: bool, now: u64) -> io::Result<()> {
        let mut reader = BufReader::with_capacity(128 << 10, file);
        let mut len = file.metadata()?.len();
        if base {
            len = len.checked_sub(SEAL.len() as u64).ok_or(CORRUPT)?;
        }
        let mut pos = 0;
        let slot = self.files.len();
        while pos < len {
            let next =
                frame::read(&mut reader, &mut self.buffer, pos, len - pos, |change, offset| {
                    apply(&mut self.index, slot, offset, change, now);
                })?;
            let Some(end) = next else {
                if !active {
                    return Err(CORRUPT.into());
                }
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

    fn rotate(&mut self) -> io::Result<()> {
        if let Some(file) = self.files.last() {
            file.sync_all()?;
        }
        let id = self.last.checked_add(1).ok_or(CORRUPT)?;
        let file = File::options()
            .read(true)
            .append(true)
            .create_new(true)
            .open(self.path.join(filename(id, false)))?;
        self.dir.sync_all()?;
        self.files.push(file);
        self.last = id;
        self.end = 0;
        Ok(())
    }

    fn ready(&self) -> io::Result<()> {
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

    /// Append one atomic frame, rotating at `limit` bytes and optionally syncing it.
    /// # Errors
    /// Rejects empty, invalid or oversized commits. Reopen after a write or sync error.
    pub fn append<'a>(
        &mut self,
        changes: impl Iterator<Item = Change<'a>>,
        now: u64,
        limit: u64,
        sync: bool,
    ) -> io::Result<()> {
        self.ready()?;
        frame::encode(&mut self.buffer, changes)?;
        self.failed = true;
        if self.end > 0 && self.end + self.buffer.len() as u64 > limit {
            self.rotate()?;
        }
        let file = self.files.last().expect("active log");
        (&*file).write_all(&self.buffer)?;
        if sync {
            file.sync_data()?;
        }
        // Index exactly the bytes written, using the same decoder as recovery.
        let slot = self.files.len() - 1;
        frame::replay(&self.buffer[HEADER..], self.end + HEADER as u64, |change, offset| {
            apply(&mut self.index, slot, offset, change, now);
        })?;
        self.end += self.buffer.len() as u64;
        self.failed = false;
        Ok(())
    }

    fn read(files: &[File], loc: &Location, out: &mut Vec<u8>) -> io::Result<()> {
        match loc.storage {
            Storage::Inline { ref bytes, len } => {
                out.clear();
                out.extend_from_slice(&bytes[..len as usize]);
            }
            Storage::Disk { file, offset, len, crc } => {
                out.resize(len as usize, 0);
                files[file as usize].read_exact_at(out, offset)?;
                if crc32fast::hash(out) != crc {
                    return Err(CORRUPT.into());
                }
            }
        }
        Ok(())
    }

    /// Read a live value into `out`, clearing it and returning false on a miss.
    /// # Errors
    /// Returns read or checksum errors, or an uncertain write outcome.
    pub fn get(&self, key: &[u8], now: u64, out: &mut Vec<u8>) -> io::Result<bool> {
        self.ready()?;
        let Some(loc) = self.index.get(key).filter(|loc| loc.expiry > now) else {
            out.clear();
            return Ok(false);
        };
        Self::read(&self.files, loc, out)?;
        Ok(true)
    }

    /// List live keys matching `prefix` in byte order.
    /// # Errors
    /// Fails if an earlier write requires recovery.
    pub fn keys(&self, prefix: &[u8], now: u64) -> io::Result<Vec<Vec<u8>>> {
        self.ready()?;
        let mut keys: Vec<_> = self
            .index
            .iter()
            .filter(|(key, loc)| loc.expiry > now && key.starts_with(prefix))
            .map(|(key, _)| key.to_vec())
            .collect();
        keys.sort_unstable();
        Ok(keys)
    }

    /// Publish a checkpoint of live records before deleting older segments.
    /// # Errors
    /// Returns read, checksum, publication or cleanup failures.
    pub fn compact(&mut self, now: u64) -> io::Result<()> {
        self.ready()?;
        let id = self.last.checked_add(1).ok_or(CORRUPT)?;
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
        for (key, loc) in &mut self.index {
            if loc.expiry <= now {
                continue;
            }
            Self::read(&self.files, loc, &mut value)?;
            let change = Change { key, value: Some(&value), expiry: loc.expiry };
            frame::encode(&mut frame, std::iter::once(change))?;
            writer.write_all(&frame)?;
            pos += frame.len() as u64;
            if let Storage::Disk { file, offset, .. } = &mut loc.storage {
                relocations.push((file, offset, pos - value.len() as u64));
            }
        }
        writer.write_all(SEAL)?;
        writer.flush()?;
        drop(writer);
        file.sync_all()?;
        // After rename, no further writes may reach the previous generation.
        fs::rename(tmp, self.path.join(filename(id, true)))?;
        self.failed = true;
        self.dir.sync_all()?;
        for (slot, offset, target) in relocations {
            *slot = 0;
            *offset = target;
        }
        self.index.retain(|_, loc| loc.expiry > now);
        self.files = vec![file];
        self.last = id;
        self.rotate()?;
        self.failed = false;
        for (old, base) in segments(&self.path)? {
            if old < id {
                fs::remove_file(self.path.join(filename(old, base)))?;
            }
        }
        self.dir.sync_all()
    }
}
