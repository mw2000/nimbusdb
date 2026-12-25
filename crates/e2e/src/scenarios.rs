//! The scenarios: a killed writer, concurrent snapshots and checkpoint crash
//! windows, each driving the real database with real files and processes.

use std::fs;
use std::io::{self, BufRead, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;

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
        fs::remove_file(path.join("00000000000000000003.log"))?;
        fs::write(old, stale)?;
        let db = Db::open(path)?;
        assert_eq!(db.scan(b"")?, [(b"live".to_vec(), vec![1; 17])]);
        db.set(b"other", b"new")?;
        drop(db);
        let base = path.join("00000000000000000002.base");
        let len = base.metadata()?.len();
        fs::File::options().write(true).open(base)?.set_len(len - 1)?;
        assert!(matches!(Db::open(path), Err(e) if e.kind() == io::ErrorKind::InvalidData));
        Ok(())
    }

    /// Run every scenario.
    /// # Errors
    /// Returns the first failure.
    pub fn run_all(&self) -> io::Result<()> {
        self.crash()?;
        self.concurrent_snapshots()?;
        self.checkpoint_crash_windows()?;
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
    fn checkpoint_crash_windows() -> io::Result<()> {
        Scenarios.checkpoint_crash_windows()
    }
}
