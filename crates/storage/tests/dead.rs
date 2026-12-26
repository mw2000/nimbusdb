//! Dead record counts against what the files really hold.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt;

use fastrand::Rng;
use nimbusdb_storage::{
    Change, Dead, Entry, Kind, Log, Merge, Pick, RECORD, Records, Sealer, Segment, SegmentId,
};

/// Commit `changes` as one frame, rotating at `limit` bytes.
fn commit(log: &Log, changes: &[Change<'_>], now: u64, limit: u64) -> io::Result<()> {
    log.commit(changes.iter().copied(), now, limit, |_, apply| apply()).map(drop)
}

/// For every open segment, the value records that no index entry points at.
fn truth(log: &Log) -> io::Result<BTreeMap<u32, Dead>> {
    let mut dead = BTreeMap::<u32, Dead>::new();
    for (slot, segment) in log.index().read(0).segments.segments() {
        let map = Segment::whole(segment.file())?;
        let bytes = if segment.id().kind == Kind::Log { &map[..] } else { segment.frames()? };
        let mut records = Records::new(bytes);
        let count = dead.entry(slot).or_default();
        while let Some((change, _)) = records.advance()? {
            if change.value.is_some() {
                count.records += 1;
                count.bytes += change.size()? as u64;
            }
        }
    }
    for shard in log.index().read_all() {
        for (key, location) in shard.entries().filter(|(_, location)| location.expiry() > 0) {
            let count = dead.get_mut(&location.slot()).expect("entry points at an open segment");
            count.records -= 1;
            count.bytes -= (RECORD + key.len() + usize::from(location.len())) as u64;
        }
    }
    Ok(dead)
}

/// Check that the counts of every open segment match `truth` exactly.
fn check(log: &Log, place: &str) -> io::Result<()> {
    for (slot, truth) in truth(log)? {
        assert_eq!(log.index().dead(slot), truth, "{place} slot {slot}");
    }
    Ok(())
}

/// One random change to a small key space: sets inline or on disk, some
/// expiring soon or already expired, and deletes.
fn change<'a>(rng: &mut Rng, keys: &'a [[u8; 1]], values: &'a [u8], now: u64) -> Change<'a> {
    let key = &keys[rng.usize(..keys.len())];
    if rng.u8(..5) == 0 {
        return Change { key, value: None, expiry: 0 };
    }
    let value = &values[..rng.usize(..48)];
    let expiry = now + if rng.bool() { rng.u64(0..8) } else { 1 << 40 };
    Change { key, value: Some(value), expiry }
}

#[test]
fn counts_match_files_through_writes_compactions_and_reopens() -> io::Result<()> {
    let keys: Vec<[u8; 1]> = (0..24).map(|key| [key]).collect();
    let values: Vec<u8> = (0..48).collect();
    for seed in 0..12 {
        let mut rng = Rng::with_seed(seed);
        let dir = tempfile::tempdir()?;
        let limit = rng.u64(200..2000);
        let now = Cell::new(1);
        let mut log = Log::open(dir.path(), now.get(), false)?;
        for step in 0..400 {
            let place = format!("seed={seed} step={step}");
            match rng.u8(..20) {
                0 => now.set(now.get() + rng.u64(1..4)),
                1 => {
                    if rng.bool() {
                        Sealer::sync(&log)?;
                    }
                    drop(log);
                    // The contents of a checkpoint are those of a part.
                    let first = |id: &SegmentId| id.kind == Kind::Part && id.first == 1;
                    let mut ids = Entry::scan(dir.path())?.into_iter().map(|entry| entry.id);
                    if let Some(id) = ids.find(first).filter(|_| rng.bool()) {
                        let path = |name: String| dir.path().join(name);
                        let base = SegmentId::base(id.number);
                        if path(id.hint()).exists() {
                            fs::rename(path(id.hint()), path(base.hint()))?;
                        }
                        fs::rename(path(id.filename()), path(base.filename()))?;
                    }
                    log = Log::open(dir.path(), now.get(), false)?;
                    // Before writes leave little of it alive.
                    if log.index().read(0).segments.segments()[0].1.id().kind == Kind::Base {
                        let pick = Pick { percent: Some(0), limit: 64 };
                        Merge::run(&log, now.get(), pick, 3, || Ok(()))?;
                    }
                }
                // Writes land between every step, including after the copy and
                // before the index moves.
                2 => {
                    let chunk = rng.usize(1..6);
                    // Unbounded writes could add more logs than this removes.
                    let mut left = 64usize;
                    let percent = rng.bool().then(|| rng.u8(0..=100));
                    // Large parts split later, once they pass for a checkpoint.
                    let limit = if rng.bool() { limit } else { 1 << 20 };
                    Merge::run(&log, now.get(), Pick { percent, limit }, chunk, || {
                        for _ in 0..rng.usize(..3).min(left) {
                            left -= 1;
                            let change = change(&mut rng, &keys, &values, now.get());
                            commit(&log, &[change], now.get(), limit)?;
                        }
                        Ok(())
                    })?;
                }
                // Some keys repeat with equal contents inside one commit.
                _ => {
                    let first = change(&mut rng, &keys, &values, now.get());
                    let mut changes = vec![first];
                    for _ in 0..rng.usize(..4) {
                        let next = change(&mut rng, &keys, &values, now.get());
                        changes.push(if rng.bool() { first } else { next });
                    }
                    commit(&log, &changes, now.get(), limit)?;
                }
            }
            check(&log, &place)?;
        }
    }
    Ok(())
}

#[test]
fn partly_applied_hint_never_lowers_counts() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let (keys, values): (Vec<_>, _) = ((0..200u32).map(u32::to_le_bytes).collect(), [7; 900]);
    let log = Log::open(dir.path(), 1, false)?;
    for round in 0..40 {
        for (i, key) in keys.iter().enumerate() {
            let value = &values[..if (i + round) % 3 == 0 { 8 } else { 900 }];
            let change = match (i + round) % 7 {
                0 => Change { key, value: None, expiry: 0 },
                _ => Change { key, value: Some(value), expiry: 1 << 40 },
            };
            commit(&log, &[change], 1, 64 << 20)?;
        }
    }
    // Seal the first log, whose hint now spans several checksummed blocks.
    commit(&log, &[Change { key: b"x", value: Some(b"y"), expiry: 1 << 40 }], 1, 1)?;
    Sealer::sync(&log)?;
    check(&log, "before reopening")?;
    drop(log);
    let hint = dir.path().join(format!("{:020}.log.hint", 1));
    let len = fs::metadata(&hint)?.len();
    assert!(len > 2 << 16, "hint of {len} bytes has too few blocks");
    // Damage the last block of records, so the ones before it are applied
    // and then the whole log is replayed.
    let file = File::options().read(true).write(true).open(&hint)?;
    let mut byte = [0];
    file.read_exact_at(&mut byte, len - 100)?;
    file.write_all_at(&[!byte[0]], len - 100)?;
    let log = Log::open(dir.path(), 1, false)?;
    for (slot, truth) in truth(&log)? {
        let dead = log.index().dead(slot);
        assert!(dead.records >= truth.records && dead.bytes >= truth.bytes, "slot {slot}");
        // Small values applied from the hint are counted again by the replay.
        if slot == 0 {
            assert!(dead.records > truth.records, "the hint was not partly applied");
        }
    }
    Merge::run(&log, 1, Pick { percent: None, limit: 64 << 20 }, 64, || Ok(()))?;
    check(&log, "after compacting")
}
