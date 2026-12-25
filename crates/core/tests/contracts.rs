//! Storage contracts at the public API boundary.

use std::fs;
use std::io::{self, ErrorKind};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::TryRecvError;
use std::time::Duration;

use nimbusdb::{Db, Options};

#[test]
fn expiry_shadows_old_values_across_replay() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let time = Arc::new(AtomicU64::new(1));
    let clock = time.clone();
    let options = Options {
        clock: Arc::new(move || clock.load(Ordering::Relaxed)),
        segment_bytes: 48,
        ..Options::default()
    };
    let db = options.clone().open(dir.path())?;
    db.set(b"ab", b"old")?;
    db.set(b"b", b"unrelated")?;
    db.set(b"a\xff", b"")?;
    db.set_with_ttl(b"ab", &[8; 17], Duration::from_nanos(5))?;
    time.store(5, Ordering::Relaxed);
    assert_eq!(db.keys(b"a")?, [b"ab", b"a\xff"]);
    let mut out = Vec::new();
    assert!(db.get_into(b"ab", &mut out)?);
    assert_eq!(out, [8; 17]);
    time.store(6, Ordering::Relaxed);
    assert!(!db.get_into(b"ab", &mut out)?);
    assert!(out.is_empty());
    drop(db);
    let db = options.clone().open(dir.path())?;
    assert_eq!(db.scan(b"a")?, [(b"a\xff".to_vec(), vec![])]);
    db.compact()?;
    drop(db);
    time.store(604_800_000_000_001, Ordering::Relaxed);
    assert!(options.open(dir.path())?.keys(b"")?.is_empty());
    Ok(())
}

#[test]
fn watch_only_publishes_committed_changes() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let rx = db.watch(3);
    db.set(b"a", b"one")?;
    let mut batch = db.batch();
    batch.delete(b"a")?;
    assert!(!batch.exists(b"a")?);
    batch.rollback();
    let mut batch = db.batch();
    batch.set(b"a", b"two")?;
    batch.set(b"a", b"three")?;
    batch.set(b"b", b"")?;
    assert_eq!(db.get(b"a")?, Some(b"one".to_vec()));
    batch.commit()?;
    let create = rx.try_recv().expect("create");
    let update = rx.try_recv().expect("update");
    let other = rx.try_recv().expect("batch create");
    assert_ne!(create.commit, update.commit);
    assert_eq!(update.commit, other.commit);
    assert_eq!(update.key, b"a");
    assert_eq!(update.old, Some(b"one".to_vec()));
    assert_eq!(update.new, Some(b"three".to_vec()));
    assert_eq!(other.new, Some(vec![]));
    db.delete(b"a")?;
    let removed = rx.try_recv().expect("delete");
    assert_eq!(removed.old, update.new);
    assert_eq!(removed.new, None);
    let slow = db.watch(1);
    db.set(b"k", b"1")?;
    db.set(b"k", b"2")?;
    assert!(slow.try_recv().is_ok());
    assert!(matches!(slow.try_recv(), Err(TryRecvError::Disconnected)));
    assert_eq!(db.get(b"k")?, Some(b"2".to_vec()));
    Ok(())
}

#[test]
fn maximum_batch_survives_failed_extension_and_replay() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let mut batch = db.batch();
    for key in 0..=255u8 {
        batch.set(&[key], &vec![key; 32755])?;
    }
    assert_eq!(batch.set(b"extra", b"").expect_err("batch limit").kind(), ErrorKind::InvalidInput);
    assert!(batch.set(&[7], &vec![0; 32756]).is_err());
    batch.set(&[8], &vec![19; 32755])?;
    batch.commit()?;
    db.set(b"tail", b"committed")?;
    drop(db);
    let db = Db::open(dir.path())?;
    assert_eq!(db.keys(b"")?.len(), 257);
    for key in 0..=255u8 {
        let byte = if key == 8 { 19 } else { key };
        assert_eq!(db.get(&[key])?, Some(vec![byte; 32755]));
    }
    assert_eq!(db.get(b"tail")?, Some(b"committed".to_vec()));
    Ok(())
}

#[test]
fn failed_checkpoint_publication_keeps_old_offsets() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    db.set(b"k", &[1; 128])?;
    db.set(b"k", &[2; 33])?;
    // A directory at the target forces rename to fail after writing the checkpoint.
    let obstacle = dir.path().join("00000000000000000002.base");
    fs::create_dir(&obstacle)?;
    assert!(db.compact().is_err());
    fs::remove_dir(obstacle)?;
    assert_eq!(db.get(b"k")?, Some(vec![2; 33]));
    db.set(b"later", &[3; 32])?;
    db.compact()?;
    let expected = vec![(b"k".to_vec(), vec![2; 33]), (b"later".to_vec(), vec![3; 32])];
    assert_eq!(db.scan(b"")?, expected);
    drop(db);
    assert_eq!(Db::open(dir.path())?.scan(b"")?, expected);
    Ok(())
}

#[test]
fn foreign_files_are_untouched() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("1.dfile");
    fs::write(&path, b"go data")?;
    assert!(matches!(Db::open(dir.path()), Err(e) if e.kind() == ErrorKind::InvalidData));
    assert_eq!(fs::read(&path)?, b"go data");
    assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    Ok(())
}
