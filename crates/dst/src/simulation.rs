//! The simulation: a seeded model checker driving the real database against a
//! `BTreeMap` model with a virtual clock and simulated torn disk writes.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fastrand::Rng;
use nimbusdb::{Db, Options, Rows};
use tempfile::TempDir;

/// Each live key with its value and expiry.
pub type Model = BTreeMap<[u8; 1], (Vec<u8>, u64)>;

/// A database history and the model it must agree with. Every choice comes
/// from the seed, so a failure replays exactly.
pub struct Simulation {
    seed: u64,
    step: usize,
    rng: Rng,
    clock: Arc<AtomicU64>,
    now: u64,
    options: Options,
    value_limit: usize,
    dir: TempDir,
    model: Model,
}

impl Simulation {
    /// Choose a configuration from `seed`.
    /// # Errors
    /// Returns temporary directory failures.
    pub fn new(seed: u64) -> io::Result<Self> {
        let mut rng = Rng::with_seed(seed);
        let clock = Arc::new(AtomicU64::new(1));
        let time = clock.clone();
        let options = Options {
            clock: Arc::new(move || time.load(Ordering::Relaxed)),
            segment_bytes: rng.u64(128..4096),
            sync_on_commit: false,
            compact_records: rng.usize(1..8),
        };
        // Longer values make hints worth writing; shorter ones suppress them.
        let value_limit = if rng.bool() { 96 } else { 600 };
        let dir = Self::directory()?;
        let model = Model::new();
        Ok(Self { seed, step: 0, rng, clock, now: 1, options, value_limit, dir, model })
    }

    /// Crashes are simulated, so prefer memory over waiting for a real disk.
    /// # Errors
    /// Returns temporary directory failures.
    pub fn directory() -> io::Result<TempDir> {
        let memory = Path::new("/dev/shm");
        if memory.is_dir() { tempfile::tempdir_in(memory) } else { tempfile::tempdir() }
    }

    /// Run `steps` modeled operations, checking the whole database after each.
    /// # Errors
    /// Returns model or storage assertion failures.
    pub fn run(mut self, steps: usize) -> io::Result<()> {
        let mut db = self.open()?;
        for step in 0..steps {
            self.step = step;
            match self.rng.u8(0..16) {
                0 => self.compact(&db)?,
                1 => {
                    drop(db);
                    db = self.open()?;
                }
                2..=5 => self.write(&db)?,
                6..=9 => self.batch(&db)?,
                10 => db = self.tear(db)?,
                _ => self.set(&db)?,
            }
            self.check(&db, "live")?;
        }
        Ok(())
    }

    /// Open the database.
    /// # Errors
    /// Returns recovery failures.
    pub fn open(&self) -> io::Result<Db> {
        self.options.clone().open(self.dir.path())
    }

    /// Compare every live row of `db` with the model.
    /// # Errors
    /// Returns read failures.
    pub fn check(&self, db: &Db, state: &str) -> io::Result<()> {
        let rows: Rows = self.model.iter().map(|(k, (v, _))| (k.to_vec(), v.clone())).collect();
        assert_eq!(db.scan(b"")?, rows, "seed={} step={} {state}", self.seed, self.step);
        Ok(())
    }

    /// A random key from a small space, so histories overwrite often.
    pub fn key(&mut self) -> [u8; 1] {
        [self.rng.u8(0..24)]
    }

    /// A random value, inline or on disk.
    pub fn value(&mut self) -> Vec<u8> {
        let mut value = vec![0; self.rng.usize(0..self.value_limit)];
        self.rng.fill(&mut value);
        value
    }

    /// A random lifetime. Long ones outlast many compactions; short ones
    /// expire during one; zero never becomes visible.
    pub fn lifetime(&mut self) -> u64 {
        if self.rng.bool() { self.rng.u64(0..32) } else { self.rng.u64(100..10_000) }
    }

    /// Set a key for a random lifetime.
    /// # Errors
    /// Returns storage failures.
    pub fn set(&mut self, db: &Db) -> io::Result<()> {
        let (key, value, ttl) = (self.key(), self.value(), self.lifetime());
        db.set_with_ttl(&key, &value, Duration::from_nanos(ttl))?;
        if ttl == 0 {
            self.model.remove(&key);
        } else {
            self.model.insert(key, (value, self.now + ttl));
        }
        Ok(())
    }

    /// Advance the clock, delete or set.
    /// # Errors
    /// Returns storage failures.
    pub fn write(&mut self, db: &Db) -> io::Result<()> {
        match self.rng.u8(0..4) {
            0 => {
                self.now += self.rng.u64(1..12);
                self.clock.store(self.now, Ordering::Relaxed);
                self.model.retain(|_, (_, expiry)| *expiry > self.now);
            }
            1 => {
                let key = self.key();
                db.delete(&key)?;
                self.model.remove(&key);
            }
            _ => self.set(db)?,
        }
        Ok(())
    }

    /// Stage a batch, then commit or roll it back.
    /// # Errors
    /// Returns storage failures.
    pub fn batch(&mut self, db: &Db) -> io::Result<()> {
        let (value, ttl) = (self.value(), self.lifetime().max(1));
        let mut candidate = self.model.clone();
        let mut batch = db.batch();
        for _ in 0..self.rng.usize(1..9) {
            let key = self.key();
            if self.rng.bool() {
                batch.delete(&key)?;
                candidate.remove(&key);
            } else {
                batch.set_with_ttl(&key, &value, Duration::from_nanos(ttl))?;
                candidate.insert(key, (value.clone(), self.now + ttl));
            }
            let expected = candidate.get(&key).map(|(value, _)| value.clone());
            assert_eq!(batch.get(&key)?, expected, "seed={} step={}", self.seed, self.step);
        }
        if self.rng.bool() {
            batch.commit()?;
            self.model = candidate;
        } else {
            batch.rollback();
        }
        Ok(())
    }

    /// Sync the prefix, then persist only a random prefix of the next commit.
    /// # Errors
    /// Returns storage failures.
    pub fn tear(&mut self, db: Db) -> io::Result<Db> {
        let (key, value) = (self.key(), self.value());
        db.sync()?;
        let mut batch = db.batch();
        batch.set(&key, &value)?;
        batch.set(b"uncommitted", b"sentinel")?;
        batch.commit()?;
        drop(db);
        let last = fs::read_dir(self.dir.path())?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
            .max()
            .expect("active file");
        let file = File::options().write(true).open(last)?;
        let frame = 16 + 12 + 1 + value.len() + 12 + b"uncommitted".len() + b"sentinel".len();
        file.set_len(file.metadata()?.len() - self.rng.u64(1..=frame as u64))?;
        drop(file);
        self.open()
    }

    /// Compact while other calls run. Every pause is a point where writes may
    /// land, the process may die, or the caller may cancel.
    /// # Errors
    /// Returns storage failures.
    pub fn compact(&mut self, db: &Db) -> io::Result<()> {
        // Each source segment pauses at least once, so unbounded writes here
        // could leave more segments behind than the compaction removed.
        let mut writes_left: usize = 64;
        let mut pauses_left = if self.rng.bool() { self.rng.usize(0..40) } else { usize::MAX };
        let result = db.compact_with(|| {
            for _ in 0..self.rng.usize(0..3).min(writes_left) {
                self.write(db)?;
                writes_left -= 1;
            }
            self.check(db, "compacting")?;
            if self.rng.u8(0..4) == 0 {
                self.crash()?;
            }
            pauses_left = pauses_left.checked_sub(1).ok_or(ErrorKind::Interrupted)?;
            Ok(())
        });
        match result {
            Err(error) if error.kind() == ErrorKind::Interrupted => Ok(()),
            result => result,
        }
    }

    /// Recover a copy of the files as they are now, as if the process died.
    /// # Errors
    /// Returns recovery failures.
    pub fn crash(&self) -> io::Result<()> {
        let copy = Self::directory()?;
        for entry in fs::read_dir(self.dir.path())? {
            let entry = entry?;
            fs::copy(entry.path(), copy.path().join(entry.file_name()))?;
        }
        self.check(&self.options.clone().open(copy.path())?, "crashed")
    }
}

#[cfg(test)]
mod tests {
    use super::Simulation;
    use std::io;

    #[test]
    fn replayable_histories() -> io::Result<()> {
        for seed in [0, 1, 42, u64::MAX] {
            Simulation::new(seed)?.run(500)?;
        }
        Ok(())
    }
}
