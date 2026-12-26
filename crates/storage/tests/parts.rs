//! Recovery of directories holding `.part` files, built by hand.

use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::Arc;

use ahash::RandomState;
use nimbusdb_storage::{
    Change, Entry, Frame, Hint, Kind, Location, Log, Merge, Pick, Records, Segment, SegmentId,
    Shard, Storage, Table,
};

const NOW: u64 = 1;

/// A record: a key, and the byte its value repeats or `None` to delete.
type Record = (&'static [u8], Option<u8>);

/// Long enough that hints pay for themselves.
fn value(byte: u8) -> Vec<u8> {
    vec![byte; 400]
}

/// Write segment `id` with one frame per record, sealed unless it is a log.
fn write(dir: &Path, id: SegmentId, records: &[Record]) -> io::Result<()> {
    let mut bytes = Vec::new();
    for &(key, byte) in records {
        let value = byte.map(value);
        let expiry = if value.is_some() { u64::MAX } else { 0 };
        let change = Change { key, value: value.as_deref(), expiry };
        Frame::encode(&mut bytes, std::iter::once(change))?;
    }
    if id.kind != Kind::Log {
        bytes.extend_from_slice(Segment::closing());
    }
    fs::write(dir.join(id.filename()), bytes)
}

/// Write the hint of the sealed segment `id` as it is on disk now.
fn hint(dir: &Path, id: SegmentId) -> io::Result<()> {
    let segment = Segment::new(id, File::open(dir.join(id.filename()))?);
    segment.seal()?;
    let frames = segment.frames()?;
    let (mut hint, mut records) = (Hint::default(), Records::new(frames));
    while let Some((change, offset)) = records.advance()? {
        hint.push(change.key, Location::of(change, 0, offset).as_ref(), offset);
    }
    assert!(hint.save(&dir.join(id.hint()), frames.len() as u64)?, "hint worth keeping");
    Ok(())
}

fn rows(log: &Log) -> io::Result<Vec<(Vec<u8>, u8)>> {
    let rows = log.index().scan(b"", NOW)?;
    Ok(rows.into_iter().map(|(key, value)| (key, value[0])).collect())
}

fn recover(dir: &Path) -> io::Result<Vec<(Vec<u8>, u8)>> {
    rows(&Log::open(dir, NOW, false)?)
}

/// Recover a copy, because opening deletes superseded segments.
fn recover_copy(dir: &Path) -> io::Result<Vec<(Vec<u8>, u8)>> {
    let copy = tempfile::tempdir()?;
    for name in names(dir)? {
        fs::copy(dir.join(&name), copy.path().join(&name))?;
    }
    recover(copy.path())
}

fn expect(pairs: &[(&[u8], u8)]) -> Vec<(Vec<u8>, u8)> {
    pairs.iter().map(|&(key, byte)| (key.to_vec(), byte)).collect()
}

fn names(dir: &Path) -> io::Result<Vec<String>> {
    let mut names = fs::read_dir(dir)?
        .map(|entry| Ok(entry?.file_name().into_string().expect("utf-8")))
        .collect::<io::Result<Vec<_>>>()?;
    names.sort_unstable();
    Ok(names)
}

fn corrupt(dir: &Path) -> bool {
    matches!(Log::open(dir, NOW, false), Err(e) if e.kind() == ErrorKind::InvalidData)
}

#[test]
fn part_takes_the_place_of_the_logs_it_replaces() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    write(path, SegmentId::log(1), &[(b"a", Some(1)), (b"b", Some(1)), (b"d", Some(1))])?;
    // Leftovers of interrupted cleanup, which would add keys if replayed.
    write(path, SegmentId::log(2), &[(b"a", Some(2)), (b"x", Some(2))])?;
    write(path, SegmentId::log(3), &[(b"b", Some(3)), (b"d", None), (b"y", Some(3))])?;
    hint(path, SegmentId::log(2))?;
    write(path, SegmentId::part(2, 3), &[(b"a", Some(2)), (b"b", Some(3)), (b"d", None)])?;
    hint(path, SegmentId::part(2, 3))?;
    write(path, SegmentId::log(4), &[(b"b", Some(4))])?;
    write(path, SegmentId::log(5), &[(b"c", Some(5))])?;
    let expected = expect(&[(b"a", 2), (b"b", 4), (b"c", 5)]);
    assert_eq!(recover(path)?, expected);

    let part = SegmentId::part(2, 3);
    let (one, four, five) = (SegmentId::log(1), SegmentId::log(4), SegmentId::log(5));
    let kept = [one.filename(), five.filename(), four.filename(), part.filename(), part.hint()];
    let mut kept = kept.to_vec();
    kept.sort_unstable();
    assert_eq!(names(path)?, kept, "opening deletes the replaced logs and their hints");
    assert_eq!(recover(path)?, expected);

    let log = Log::open(path, NOW, false)?;
    Merge::run(&log, NOW, Pick { percent: None, limit: 1 << 20 }, 2, || Ok(()))?;
    assert_eq!(rows(&log)?, expected);
    drop(log);
    let part = SegmentId::part(1, 5);
    let names = names(path)?;
    assert_eq!(names, [part.filename(), part.hint(), SegmentId::log(6).filename()]);
    assert_eq!(recover(path)?, expected);
    Ok(())
}

#[test]
fn outer_segments_replace_inner_ones() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    write(path, SegmentId::log(1), &[(b"a", Some(1))])?;
    for number in 2..=4 {
        write(path, SegmentId::log(number), &[(b"a", Some(9))])?;
    }
    write(path, SegmentId::part(2, 3), &[(b"a", Some(8))])?;
    write(path, SegmentId::part(4, 4), &[(b"a", Some(8))])?;
    write(path, SegmentId::part(2, 4), &[(b"b", Some(4))])?;
    write(path, SegmentId::log(5), &[(b"c", Some(5))])?;
    assert_eq!(recover_copy(path)?, expect(&[(b"a", 1), (b"b", 4), (b"c", 5)]));

    // A checkpoint hides parts at or below its number, even one covering the
    // same logs, until it is deleted.
    write(path, SegmentId::base(4), &[(b"a", Some(7))])?;
    write(path, SegmentId::part(1, 4), &[(b"a", Some(6))])?;
    assert_eq!(recover_copy(path)?, expect(&[(b"a", 7), (b"c", 5)]));
    fs::remove_file(path.join(SegmentId::base(4).filename()))?;
    assert_eq!(recover_copy(path)?, expect(&[(b"a", 6), (b"c", 5)]));
    fs::remove_file(path.join(SegmentId::part(1, 4).filename()))?;
    assert_eq!(recover_copy(path)?, expect(&[(b"a", 1), (b"b", 4), (b"c", 5)]));

    // A part that starts at one covers a checkpoint below it.
    write(path, SegmentId::base(4), &[(b"a", Some(7))])?;
    write(path, SegmentId::part(1, 5), &[(b"d", Some(5))])?;
    assert_eq!(recover_copy(path)?, expect(&[(b"d", 5)]));
    Ok(())
}

#[test]
fn overlaps_and_gaps_are_corruption() -> io::Result<()> {
    let cases: &[&[SegmentId]] = &[
        &[SegmentId::log(1), SegmentId::part(2, 3), SegmentId::part(3, 4)],
        // Even when a larger part replaces both.
        &[SegmentId::part(1, 5), SegmentId::part(2, 3), SegmentId::part(3, 4)],
        // A part may not straddle a checkpoint.
        &[SegmentId::base(3), SegmentId::part(2, 4)],
        &[SegmentId::log(1), SegmentId::part(3, 4)],
        &[SegmentId::base(3), SegmentId::part(5, 6)],
        &[SegmentId::part(2, 3), SegmentId::log(4)],
        &[SegmentId::log(1), SegmentId::part(2, 3), SegmentId::log(5)],
    ];
    for &case in cases {
        let dir = tempfile::tempdir()?;
        for &id in case {
            write(dir.path(), id, &[(b"k", Some(1))])?;
        }
        assert!(corrupt(dir.path()), "{case:?}");
    }
    // Parts must cover at least one log.
    for name in ["00000000000000000002.00000000000000000003.part", "00000000000000000002.part"] {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join(name), Segment::closing())?;
        assert!(corrupt(dir.path()), "{name}");
    }
    // A part without its closing seal.
    let dir = tempfile::tempdir()?;
    write(dir.path(), SegmentId::log(1), &[(b"k", Some(1))])?;
    fs::write(dir.path().join(SegmentId::part(2, 2).filename()), b"torn")?;
    assert!(corrupt(dir.path()));
    Ok(())
}

#[test]
fn damaged_part_hints_fall_back_to_the_part() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let part = SegmentId::part(1, 2);
    let letters: &'static [u8] = b"abcdefghijklmnopqrstuvwxyz";
    let records: Vec<Record> =
        (0..64u8).map(|i| (&letters[usize::from(i % 26)..][..1], Some(i))).collect();
    write(path, part, &records)?;
    write(path, SegmentId::log(3), &[(b"z", Some(3))])?;
    let expected = recover(path)?;
    assert_eq!(expected.len(), 26);
    hint(path, part)?;
    assert_eq!(recover(path)?, expected);
    let mut bytes = fs::read(path.join(part.hint()))?;
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    fs::write(path.join(part.hint()), &bytes)?;
    assert_eq!(recover(path)?, expected);
    fs::write(path.join(part.hint()), &bytes[..middle])?;
    assert_eq!(recover(path)?, expected);
    Ok(())
}

#[test]
fn publishing_a_part_again_drops_its_stale_hint() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let part = SegmentId::part(1, 1);
    let first: &[Record] = &[(b"k", Some(1)), (b"m", Some(2)), (b"n", Some(3)), (b"o", Some(4))];
    // The same length, with the first two keys swapped: the old hint still
    // matches every checksum but gives each key the other's value.
    let second: &[Record] = &[(b"m", Some(1)), (b"k", Some(2)), (b"n", Some(3)), (b"o", Some(4))];
    let staged = path.join("nimbus.tmp");
    for publish in [false, true] {
        write(path, part, first)?;
        hint(path, part)?;
        assert_eq!(recover(path)?[..2], expect(&[(b"k", 1), (b"m", 2)]));
        write(path, part, second)?;
        fs::rename(path.join(part.filename()), &staged)?;
        write(path, part, first)?;
        if publish {
            part.publish(path, &staged)?;
            assert!(!path.join(part.hint()).exists());
            assert_eq!(recover(path)?[..2], expect(&[(b"k", 2), (b"m", 1)]));
        } else {
            // Taking the name without dropping the hint reads the old records.
            fs::rename(&staged, path.join(part.filename()))?;
            assert_eq!(recover(path)?[..2], expect(&[(b"k", 1), (b"m", 2)]));
        }
    }
    Ok(())
}

#[test]
fn torn_log_after_a_part_is_truncated() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    write(path, SegmentId::log(1), &[(b"a", Some(1))])?;
    write(path, SegmentId::part(2, 3), &[(b"b", Some(3))])?;
    write(path, SegmentId::log(4), &[(b"c", Some(4)), (b"d", Some(4))])?;
    let log = path.join(SegmentId::log(4).filename());
    let len = fs::metadata(&log)?.len();
    File::options().write(true).open(&log)?.set_len(len - 10)?;
    assert_eq!(recover(path)?, expect(&[(b"a", 1), (b"b", 3), (b"c", 4)]));
    assert_eq!(fs::metadata(&log)?.len(), len / 2, "the torn frame is cut off");
    assert!(!path.join(SegmentId::log(5).filename()).exists(), "the log stays active");
    Ok(())
}

#[test]
fn slots_free_in_any_order() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut table = Table::default();
    for number in 1..=4 {
        write(dir.path(), SegmentId::log(number), &[])?;
        let file = File::open(dir.path().join(SegmentId::log(number).filename()))?;
        table.push(Arc::new(Segment::new(SegmentId::log(number), file)));
    }
    let open = |table: &Table| table.segments().iter().map(|(slot, _)| *slot).collect::<Vec<_>>();
    assert_eq!(table.free([2, 0, 9]).len(), 2);
    assert_eq!(open(&table), [1, 3]);
    assert!(table.get(0).is_none() && table.get(1).is_some() && table.get(2).is_none());
    assert_eq!(table.free([1, 3]).len(), 2);
    assert!(table.segments().is_empty());
    assert_eq!(table.next(), 4, "slots are never handed out twice");
    Ok(())
}

#[test]
fn relocation_skips_keys_outside_the_sources() {
    let keyed = RandomState::new();
    let mut shard = Shard::default();
    let at = |file| Location::new(u64::MAX, Storage::Disk { file, offset: 0, len: 400, crc: 0 });
    // A part in slot 6 copied slots 2 and 3; key `b` was written to log slot 5
    // since, which comes before the part in slot order.
    for (key, slot) in [(&b"a"[..], 2), (b"b", 5), (b"c", 1)] {
        shard.insert(&keyed, keyed.hash_one(key), key, &at(slot));
    }
    for key in [&b"a"[..], b"b", b"c"] {
        let change = Change { key, value: Some(&[0; 400]), expiry: u64::MAX };
        shard.relocate(keyed.hash_one(key), change, &[2, 3], 6, 100);
    }
    let slot = |key: &[u8]| shard.peek(keyed.hash_one(key), key).map(|l| l.slot());
    assert_eq!([slot(b"a"), slot(b"b"), slot(b"c")], [Some(6), Some(5), Some(1)]);
}

#[test]
fn rewritten_checkpoint_is_not_hidden_by_the_old_one() -> io::Result<()> {
    // Split into several parts, or rewritten as one.
    for limit in [8, 450] {
        let dir = tempfile::tempdir()?;
        let path = dir.path();
        write(path, SegmentId::base(3), &[(b"a", Some(1)), (b"b", Some(1))])?;
        write(path, SegmentId::log(4), &[(b"a", None)])?;
        write(path, SegmentId::log(5), &[(b"c", Some(5))])?;
        let log = Log::open(path, NOW, false)?;
        // The second run drops the tombstone.
        for percent in [Some(40), None] {
            Merge::run(&log, NOW, Pick { percent, limit }, 1, || Ok(()))?;
            assert!(!path.join(SegmentId::base(3).filename()).exists());
        }
        drop(log);
        assert_eq!(recover(path)?, expect(&[(b"b", 1), (b"c", 5)]));
    }
    Ok(())
}

#[test]
fn checkpoint_splits_into_parts_all_at_once() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let letters: &'static [u8] = b"abcdefghijkl";
    let old: Vec<Record> = letters.chunks(1).map(|key| (key, Some(1))).collect();
    write(path, SegmentId::base(4), &old)?;
    write(path, SegmentId::log(5), &[(b"a", None), (b"b", Some(5))])?;
    write(path, SegmentId::log(6), &[(b"c", Some(6))])?;
    let expected = recover_copy(path)?;
    // Cancel at every pause, and lose the process there as well. Before each
    // attempt, one that makes a single part leaves it behind.
    let log = Log::open(path, NOW, false)?;
    let whole = path.join(SegmentId::part(1, 4).filename());
    let mut finished = false;
    for cancel in 0.. {
        let pick = |limit| Pick { percent: Some(10), limit };
        let left = Merge::run(&log, NOW, pick(4000), 2, || {
            if whole.exists() { Err(ErrorKind::Interrupted.into()) } else { Ok(()) }
        });
        assert!(left.is_err() && whole.exists());
        let mut pauses = 0;
        let result = Merge::run(&log, NOW, pick(1000), 2, || {
            assert_eq!(recover_copy(path)?, expected, "crashed at pause {pauses}");
            pauses += 1;
            if pauses > cancel { Err(ErrorKind::Interrupted.into()) } else { Ok(()) }
        });
        assert_eq!(rows(&log)?, expected);
        assert_eq!(recover_copy(path)?, expected);
        finished = !path.join(SegmentId::base(4).filename()).exists();
        if finished {
            break;
        }
        assert!(result.is_err());
    }
    assert!(finished);
    drop(log);
    let parts = Entry::scan(path)?.iter().filter(|entry| entry.id.kind == Kind::Part).count();
    assert_eq!(parts, 3, "nine live records in frames of two");
    Ok(())
}
