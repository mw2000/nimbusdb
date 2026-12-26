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
    let obstacle = dir.path().join("00000000000000000001.00000000000000000001.part");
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
fn hints_are_optional_and_never_trusted_blindly() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let open = || Options { segment_bytes: 8 << 10, ..Options::default() }.open(dir.path());
    let db = open()?;
    for i in 0..64u8 {
        db.set(&[i % 40], &[i; 1000])?;
        db.set(b"small", &[i; 3])?;
    }
    db.delete(&[7])?;
    let expected = db.scan(b"")?;
    db.sync()?;
    drop(db);
    let hints = || -> io::Result<Vec<_>> {
        let mut paths = fs::read_dir(dir.path())?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<io::Result<Vec<_>>>()?;
        paths.retain(|path| path.extension().is_some_and(|ext| ext == "hint"));
        Ok(paths)
    };
    assert!(hints()?.len() > 4, "sealed logs have hints");
    assert_eq!(open()?.scan(b"")?, expected);
    // Every kind of damage falls back to the segment itself.
    for (i, path) in hints()?.iter().enumerate() {
        let mut bytes = fs::read(path)?;
        match i % 4 {
            0 => fs::remove_file(path)?,
            1 => fs::write(path, &bytes[..bytes.len() / 2])?,
            2 => fs::write(path, b"")?,
            _ => {
                let middle = bytes.len() / 2;
                bytes[middle] ^= 1;
                fs::write(path, bytes)?;
            }
        }
    }
    let db = open()?;
    assert_eq!(db.scan(b"")?, expected);
    db.compact()?;
    let part = |path: &std::path::PathBuf| path.to_string_lossy().ends_with(".part.hint");
    assert!(!hints()?.is_empty() && hints()?.iter().all(part), "only parts keep hints");
    drop(db);
    Ok(())
}

#[test]
fn parallel_recovery_keeps_log_order() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    // Long keys make the log exceed what one recovery thread replays. Small
    // values have no hints, large ones do.
    for size in [4, 2000] {
        let open = || Options { segment_bytes: 512 << 10, ..Options::default() }.open(dir.path());
        let db = open()?;
        for round in 0..4u8 {
            for i in 0..1500u16 {
                let key = [&i.to_le_bytes()[..], &[b'k'; 600]].concat();
                if i % 7 == u16::from(round) {
                    db.delete(&key)?;
                } else if i % 3 != u16::from(round) {
                    db.set(&key, &vec![round; size])?;
                }
            }
        }
        let expected = db.scan(b"")?;
        assert!(expected.len() > 1000);
        drop(db);
        assert!(open()?.scan(b"")? == expected, "size={size}");
        let db = open()?;
        db.compact()?;
        drop(db);
        assert!(open()?.scan(b"")? == expected, "size={size} compacted");
    }
    Ok(())
}

#[test]
fn hint_left_by_a_crashed_rotation_is_ignored() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let open = || Options { segment_bytes: 4096, ..Options::default() }.open(dir.path());
    let hint = dir.path().join("00000000000000000001.log.hint");
    let db = open()?;
    db.set(b"a", &[1; 3000])?;
    db.set(b"b", &[2; 3000])?;
    db.sync()?;
    drop(db);
    let stale = fs::read(&hint)?;
    // Crash after writing the hint but before creating the next log, so the
    // hinted log becomes active again and grows.
    fs::remove_file(dir.path().join("00000000000000000002.log"))?;
    let db = open()?;
    db.set(b"a", &[3; 500])?;
    db.set(b"b", &[4; 3000])?;
    drop(db);
    fs::write(&hint, stale)?;
    let expected = [(b"a".to_vec(), vec![3; 500]), (b"b".to_vec(), vec![4; 3000])];
    assert_eq!(open()?.scan(b"")?, expected);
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

#[test]
fn partial_compaction_never_brings_old_values_back() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let time = Arc::new(AtomicU64::new(1));
    let clock = time.clone();
    let options = Options {
        clock: Arc::new(move || clock.load(Ordering::Relaxed)),
        segment_bytes: 1000,
        ..Options::default()
    };
    let open = || options.clone().open(dir.path());
    let db = open()?;
    // The first log holds old values, but too few dead bytes to be picked.
    for key in [&b"deleted"[..], b"expired", b"instant"] {
        db.set(key, b"before")?;
    }
    db.set(b"cold", &[1; 800])?;
    // The second hides them, and is mostly dead once `hot` changes again.
    db.delete(b"deleted")?;
    db.set_with_ttl(b"expired", b"after", Duration::from_nanos(5))?;
    db.set_with_ttl(b"instant", b"after", Duration::ZERO)?;
    db.set(b"hot", &[2; 800])?;
    db.set(b"hot", &[3; 800])?;
    db.set(b"last", &[4; 800])?;
    time.store(10, Ordering::Relaxed);
    let parts = || -> io::Result<usize> {
        let names = fs::read_dir(dir.path())?.map(|entry| Ok(entry?.path()));
        let names = names.collect::<io::Result<Vec<_>>>()?;
        Ok(names.iter().filter(|path| path.extension().is_some_and(|ext| ext == "part")).count())
    };
    db.compact_above(50)?;
    assert_eq!(parts()?, 1, "only the second log is rewritten");
    drop(db);
    let live = [&b"cold"[..], b"hot", b"last"];
    let db = open()?;
    assert_eq!(db.keys(b"")?, live);
    db.compact()?;
    drop(db);
    // Nothing deleted or replaced is left anywhere.
    for entry in fs::read_dir(dir.path())? {
        let path = entry?.path();
        let bytes = fs::read(&path)?;
        for gone in [&b"before"[..], b"after", b"deleted", b"expired", b"instant", &[2; 800]] {
            let found = bytes.windows(gone.len()).any(|window| window == gone);
            assert!(!found, "{} in {}", gone.escape_ascii(), path.display());
        }
    }
    assert_eq!(open()?.keys(b"")?, live);
    assert!(matches!(open()?.compact_above(101), Err(e) if e.kind() == ErrorKind::InvalidInput));
    Ok(())
}
