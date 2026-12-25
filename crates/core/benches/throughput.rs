//! Wall-clock microbenchmarks on a fresh directory. Writes include a final sync.

use std::hint::black_box;
use std::io::{self, Write};
use std::time::Instant;

use nimbusdb::Db;

fn report(label: &str, start: Instant, count: u32) -> io::Result<()> {
    let elapsed = start.elapsed();
    writeln!(
        io::stdout(),
        "{label:12} {:9.0} ops/s   {elapsed:?}",
        f64::from(count) / elapsed.as_secs_f64()
    )
}

fn main() -> io::Result<()> {
    const N: u32 = 131_072;
    for size in [16, 256, 4096] {
        let count = if size == 4096 { N / 4 } else { N };
        let dir = tempfile::tempdir()?;
        let db = Db::open(dir.path())?;
        let value = vec![42; size];
        writeln!(io::stdout(), "{count} keys, {size} bytes/value")?;
        let start = Instant::now();
        for i in 0..count {
            db.set(&i.to_le_bytes(), &value)?;
        }
        db.sync()?;
        report("insert", start, count)?;
        let start = Instant::now();
        for i in 0..count {
            db.set(&i.to_le_bytes(), &value)?;
        }
        db.sync()?;
        report("overwrite", start, count)?;
        let start = Instant::now();
        for i in (0..count).step_by(128) {
            let mut batch = db.batch();
            for j in i..i + 128 {
                batch.set(&j.to_le_bytes(), &value)?;
            }
            batch.commit()?;
        }
        db.sync()?;
        report("batch 128", start, count)?;
        drop(db);
        let start = Instant::now();
        let db = Db::open(dir.path())?;
        report("replay", start, 3 * count)?;
        let mut out = Vec::new();
        let start = Instant::now();
        for i in 0..count {
            let key = i.wrapping_mul(2_654_435_761) % count;
            assert!(db.get_into(&key.to_le_bytes(), &mut out)?);
            black_box(&out);
        }
        report("random read", start, count)?;
        assert_eq!(out, value);
        let start = Instant::now();
        db.compact()?;
        report("compact", start, count)?;
    }
    Ok(())
}
