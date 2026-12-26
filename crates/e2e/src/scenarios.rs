//! The scenarios: a killed writer, concurrent snapshots and checkpoint crash
//! windows, each driving the real database with real files and processes.

use std::fs;
use std::io::{self, BufRead, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use nimbusdb::{Db, Options};

/// The end-to-end scenarios, runnable individually or as a suite.
pub struct Scenarios;

impl Scenarios {
    /// The child half of [`Scenarios::crash`]: commit, print, then wait for
    /// the parent's signal or EOF, which also releases the lock if the parent
    /// fails.
    /// # Errors
    /// Returns I/O failures.
    pub fn child(path: &Path) -> io::Result<()> {
        let db =
            Options { sync_on_commit: true, segment_bytes: 64, ..Options::default() }.open(path)?;
        db.set(b"old", b"will be deleted")?;
        let mut batch = db.batch();
        batch.delete(b"old")?;
        batch.set(b"live", &[9; 1024])?;
        batch.commit()?;
        let mut pending = db.batch();
        pending.set(b"pending", b"never committed")?;
        writeln!(io::stdout(), "committed")?;
        io::stdout().flush()?;
        // Parent kills us here. EOF also releases the lock if the parent fails.
        io::stdin().read_line(&mut String::new())?;
        Ok(())
    }

    /// Kill a writer between commit and release, then verify that recovery
    /// sees the committed batch and the exclusive lock was held.
    /// # Errors
    /// Returns assertion or I/O failures.
    pub fn crash(&self) -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut process = Command::new(std::env::current_exe()?)
            .env("NIMBUS_E2E_CHILD_DIR", dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut line = String::new();
        io::BufReader::new(process.stdout.take().expect("piped stdout")).read_line(&mut line)?;
        assert_eq!(line.trim(), "committed");
        assert!(matches!(Db::open(dir.path()), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
        process.kill()?;
        assert!(!process.wait()?.success());
        let db = Db::open(dir.path())?;
        assert_eq!(db.scan(b"")?, [(b"live".to_vec(), vec![9; 1024])]);
        Ok(())
    }

    /// Commit from four threads while two readers check snapshot consistency.
    /// # Errors
    /// Returns assertion or I/O failures.
    pub fn concurrent_snapshots(&self) -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Db::open(dir.path())?;
        thread::scope(|scope| {
            for writer in 0..4u8 {
                let db = &db;
                scope.spawn(move || {
                    for i in 0..200u16 {
                        let mut batch = db.batch();
                        let mut value = [writer; 32];
                        value[..2].copy_from_slice(&i.to_be_bytes());
                        batch.set(b"x:1", &value).expect("set");
                        batch.set(b"x:2", &value).expect("set");
                        batch.commit().expect("commit");
                    }
                });
            }
            for _ in 0..2 {
                scope.spawn(|| {
                    for _ in 0..500 {
                        let rows = db.scan(b"x:").expect("snapshot");
                        assert!(rows.is_empty() || (rows.len() == 2 && rows[0].1 == rows[1].1));
                    }
                });
            }
        });
        let rows = db.scan(b"x:")?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, rows[1].1);
        assert_eq!(&rows[0].1[..2], &199u16.to_be_bytes());
        drop(db);
        assert_eq!(Db::open(dir.path())?.scan(b"")?, rows);
        Ok(())
    }

    /// Commit from more threads than cores so that commits share writes, with
    /// logs so small that groups cross them. Every caller must see its own
    /// commit as soon as it returns, and the watcher must see each commit
    /// once, in the order that decided the final values.
    /// # Errors
    /// Returns assertion or I/O failures.
    pub fn grouped_commits(&self, sync_on_commit: bool) -> io::Result<()> {
        const WRITERS: u8 = 12;
        const ROUNDS: u16 = 150;
        let dir = tempfile::tempdir()?;
        let open = || {
            Options { sync_on_commit, segment_bytes: 2048, ..Options::default() }.open(dir.path())
        };
        let db = open()?;
        let events = db.watch(2 * usize::from(WRITERS) * usize::from(ROUNDS));
        thread::scope(|scope| {
            for writer in 0..WRITERS {
                let db = &db;
                scope.spawn(move || {
                    for i in 0..ROUNDS {
                        let value = [&[writer][..], &i.to_be_bytes(), &[7; 40]].concat();
                        let mut batch = db.batch();
                        batch.set(&[writer], &value).expect("set");
                        batch.set(b"shared", &value).expect("set");
                        batch.commit().expect("commit");
                        assert_eq!(db.get(&[writer]).expect("get"), Some(value));
                    }
                });
            }
        });
        let events: Vec<_> = events.try_iter().collect();
        assert_eq!(events.len(), 2 * usize::from(WRITERS) * usize::from(ROUNDS));
        let mut shared = None;
        for (commit, pair) in (0..).zip(events.chunks(2)) {
            assert!(pair.iter().all(|event| event.commit == commit && event.new == pair[0].new));
            assert_eq!(pair[1].old, shared, "commit={commit} replaced another value");
            shared.clone_from(&pair[1].new);
        }
        assert_eq!(db.get(b"shared")?, shared);
        let rows = db.scan(b"")?;
        drop(db);
        assert_eq!(open()?.scan(b"")?, rows);
        Ok(())
    }

    /// Leave checkpoint crash debris on disk and verify recovery of each
    /// window: an unfinished staging file, a crash after rename before
    /// cleanup, and a truncated seal.
    /// # Errors
    /// Returns assertion or I/O failures.
    pub fn checkpoint_crash_windows(&self) -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path();
        let db = Db::open(path)?;
        db.set(b"stale", b"obsolete")?;
        let old = path.join("00000000000000000001.log");
        let stale = fs::read(&old)?;
        db.delete(b"stale")?;
        db.set(b"live", &[1; 17])?;
        drop(db);
        fs::write(path.join("nimbus.tmp"), b"unfinished checkpoint")?;
        let db = Db::open(path)?;
        assert_eq!(db.keys(b"")?, [b"live".to_vec()]);
        db.compact()?;
        drop(db);
        // Simulate a crash after rename but before the next log and cleanup.
        fs::remove_file(path.join("00000000000000000002.log"))?;
        fs::write(old, stale)?;
        let db = Db::open(path)?;
        assert_eq!(db.scan(b"")?, [(b"live".to_vec(), vec![1; 17])]);
        db.set(b"other", b"new")?;
        drop(db);
        let part = path.join("00000000000000000001.00000000000000000001.part");
        let len = part.metadata()?.len();
        fs::File::options().write(true).open(part)?.set_len(len - 1)?;
        assert!(matches!(Db::open(path), Err(e) if e.kind() == io::ErrorKind::InvalidData));
        Ok(())
    }

    /// The child half of [`Scenarios::compaction_crash`]: overwrite numbered
    /// keys forever while compacting, reporting each round once it is synced.
    /// # Errors
    /// Returns I/O failures.
    pub fn compacting_child(path: &Path) -> io::Result<()> {
        let db = Options { segment_bytes: 64 << 10, compact_records: 8, ..Options::default() }
            .open(path)?;
        thread::scope(|scope| {
            scope.spawn(|| {
                for percent in [0, 30, 60, 100].into_iter().cycle() {
                    db.compact_above(percent).expect("compact some");
                    if percent == 100 {
                        db.compact().expect("compact");
                    }
                }
            });
            for round in 0u32.. {
                for key in 0..64u8 {
                    db.set(&[key], &round.to_le_bytes().repeat(64))?;
                }
                db.sync()?;
                writeln!(io::stdout(), "{round}")?;
                io::stdout().flush()?;
            }
            Ok(())
        })
    }

    /// Kill a process that is writing and compacting at once, at staggered
    /// moments, and verify that no acknowledged round is lost.
    /// # Errors
    /// Returns assertion or I/O failures.
    pub fn compaction_crash(&self) -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        for attempt in 0..24u32 {
            let mut process = Command::new(std::env::current_exe()?)
                .env("NIMBUS_E2E_COMPACT_DIR", dir.path())
                .stdout(Stdio::piped())
                .spawn()?;
            let mut lines = io::BufReader::new(process.stdout.take().expect("piped stdout"));
            let mut acknowledged = 0;
            for _ in 0..=attempt {
                let mut line = String::new();
                lines.read_line(&mut line)?;
                acknowledged = line.trim().parse().expect("round number");
            }
            thread::sleep(Duration::from_micros(u64::from(attempt) * 137));
            process.kill()?;
            process.wait()?;
            let rows = Db::open(dir.path())?.scan(b"")?;
            assert_eq!(rows.len(), 64, "attempt={attempt}");
            for (key, value) in rows {
                let round = u32::from_le_bytes(value[..4].try_into().expect("round"));
                assert!(round >= acknowledged, "attempt={attempt} key={key:?} went back");
                assert_eq!(value, round.to_le_bytes().repeat(64));
            }
        }
        Ok(())
    }

    /// Read and write from several threads while compaction runs nonstop.
    /// Each writer owns its keys, so it must always read its own last write.
    /// # Errors
    /// Returns assertion or I/O failures.
    pub fn concurrent_compaction(&self) -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let open = || {
            Options { segment_bytes: 32 << 10, compact_records: 4, ..Options::default() }
                .open(dir.path())
        };
        let db = open()?;
        let writing = AtomicUsize::new(3);
        thread::scope(|scope| {
            for writer in 0..3u8 {
                let (db, writing) = (&db, &writing);
                scope.spawn(move || {
                    for i in 0..6000u16 {
                        let key = [writer, u8::try_from(i % 50).expect("small")];
                        // Alternate inline, positioned and deleted values.
                        let value = i.to_le_bytes().repeat(if i % 3 == 0 { 4 } else { 150 });
                        db.set(&key, &value).expect("set");
                        assert_eq!(db.get(&key).expect("get"), Some(value));
                        if i % 7 == 0 {
                            db.delete(&key).expect("delete");
                            assert_eq!(db.get(&key).expect("get"), None);
                        }
                    }
                    writing.fetch_sub(1, Ordering::Release);
                });
            }
            scope.spawn(|| {
                while writing.load(Ordering::Acquire) > 0 {
                    db.compact_above(50).expect("compact some");
                    db.compact().expect("compact");
                }
            });
        });
        let rows = db.scan(b"")?;
        drop(db);
        assert_eq!(open()?.scan(b"")?, rows);
        Ok(())
    }

    /// Run every scenario.
    /// # Errors
    /// Returns the first failure.
    pub fn run_all(&self) -> io::Result<()> {
        self.crash()?;
        self.concurrent_snapshots()?;
        self.grouped_commits(false)?;
        self.grouped_commits(true)?;
        self.checkpoint_crash_windows()?;
        self.concurrent_compaction()?;
        self.compaction_crash()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::Scenarios;
    use std::io;

    #[test]
    fn concurrent_snapshots() -> io::Result<()> {
        Scenarios.concurrent_snapshots()
    }

    #[test]
    fn grouped_commits() -> io::Result<()> {
        Scenarios.grouped_commits(false)?;
        Scenarios.grouped_commits(true)
    }

    #[test]
    fn concurrent_compaction() -> io::Result<()> {
        Scenarios.concurrent_compaction()
    }

    #[test]
    fn checkpoint_crash_windows() -> io::Result<()> {
        Scenarios.checkpoint_crash_windows()
    }
}
