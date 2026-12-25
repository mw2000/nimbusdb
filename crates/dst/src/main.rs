//! Seeded model checking with virtual time and simulated torn disk writes.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fastrand::Rng;
use nimbusdb::{Options, Rows};

fn simulate(seed: u64, steps: usize) -> io::Result<()> {
    let mut rng = Rng::with_seed(seed);
    let time = Arc::new(AtomicU64::new(1));
    let clock = time.clone();
    let options = Options {
        clock: Arc::new(move || clock.load(Ordering::Relaxed)),
        segment_bytes: rng.u64(128..1024),
        sync_on_commit: false,
    };
    let dir = tempfile::tempdir()?;
    let open = || options.clone().open(dir.path());
    let mut db = open()?;
    let mut model = BTreeMap::new();
    let mut now = 1;
    for step in 0..steps {
        let key = [rng.u8(0..24)];
        let mut value = vec![0; rng.usize(0..96)];
        rng.fill(&mut value);
        match rng.u8(0..16) {
            0 => db.compact()?,
            1 => {
                drop(db);
                db = open()?;
            }
            2 | 3 => {
                now += rng.u64(1..12);
                time.store(now, Ordering::Relaxed);
                model.retain(|_, (_, expiry)| *expiry > now);
            }
            4 | 5 => {
                db.delete(&key)?;
                model.remove(&key);
            }
            6..=9 => {
                let mut candidate = model.clone();
                let mut batch = db.batch();
                for _ in 0..rng.usize(1..9) {
                    let k = [rng.u8(0..24)];
                    if rng.bool() {
                        batch.delete(&k)?;
                        candidate.remove(&k);
                    } else {
                        batch.set_with_ttl(&k, &value, Duration::from_nanos(17))?;
                        candidate.insert(k, (value.clone(), now + 17));
                    }
                    assert_eq!(
                        batch.get(&k)?,
                        candidate.get(&k).map(|(v, _)| v.clone()),
                        "seed={seed} step={step}"
                    );
                }
                if rng.bool() {
                    batch.commit()?;
                    model = candidate;
                } else {
                    batch.rollback();
                }
            }
            10 => {
                // Sync the prefix, then persist only a random prefix of the next commit.
                db.sync()?;
                let mut batch = db.batch();
                batch.set(&key, &value)?;
                batch.set(b"uncommitted", b"sentinel")?;
                batch.commit()?;
                drop(db);
                let last = fs::read_dir(dir.path())?
                    .map(|e| e.map(|e| e.path()))
                    .collect::<io::Result<Vec<_>>>()?
                    .into_iter()
                    .max()
                    .expect("active file");
                let file = File::options().write(true).open(last)?;
                let frame_len =
                    16 + 12 + 1 + value.len() + 12 + b"uncommitted".len() + b"sentinel".len();
                file.set_len(file.metadata()?.len() - rng.u64(1..=frame_len as u64))?;
                drop(file);
                db = open()?;
            }
            _ => {
                let ttl = rng.u64(0..32);
                db.set_with_ttl(&key, &value, Duration::from_nanos(ttl))?;
                if ttl == 0 {
                    model.remove(&key);
                } else {
                    model.insert(key, (value, now + ttl));
                }
            }
        }
        let expected: Rows = model.iter().map(|(k, (v, _))| (k.to_vec(), v.clone())).collect();
        assert_eq!(db.scan(b"")?, expected, "seed={seed} step={step}");
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let seed = args.next().as_deref().unwrap_or("1").parse()?;
    let steps = args.next().as_deref().unwrap_or("10000").parse()?;
    writeln!(io::stdout(), "sim seed={seed} steps={steps}")?;
    simulate(seed, steps)?;
    Ok(())
}

#[test]
fn replayable_histories() -> io::Result<()> {
    for seed in [0, 1, 42, u64::MAX] {
        simulate(seed, 500)?;
    }
    Ok(())
}
