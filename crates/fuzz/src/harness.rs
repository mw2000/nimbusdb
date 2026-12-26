//! The harness: exhaustive cut points, then seeded mutations of a valid frame.

use std::fs;
use std::io::{self, ErrorKind};
use std::sync::Arc;

use fastrand::Rng;
use nimbusdb::Options;

/// Fuzz recovery from a damaged hint: cut it at every point, then apply
/// `cases` random byte changes. Hints are advisory, so opening must always
/// succeed with exactly the committed data.
/// # Errors
/// Returns recovery or assertion failures.
pub fn fuzz_hints(seed: u64, cases: usize) -> io::Result<()> {
    let mut rng = Rng::with_seed(seed);
    let dir = tempfile::tempdir()?;
    let options = Options { clock: Arc::new(|| 123), ..Options::default() };
    let open = || options.clone().open(dir.path());
    let db = open()?;
    db.set(b"disk", &[1; 900])?;
    db.set(b"inline", &[2; 9])?;
    db.set(b"", &[3; 400])?;
    db.compact()?;
    let expected = db.scan(b"")?;
    drop(db);
    let path = dir.path().join("00000000000000000001.00000000000000000001.part.hint");
    let hint = fs::read(&path)?;
    let check = |bytes: &[u8], what: &str| -> io::Result<()> {
        fs::remove_file(&path)?;
        fs::write(&path, bytes)?;
        assert_eq!(open()?.scan(b"")?, expected, "seed={seed} {what}");
        Ok(())
    };
    for cut in 0..=hint.len() {
        check(&hint[..cut], &format!("cut={cut}"))?;
    }
    for case in 0..cases {
        let mut input = hint.clone();
        for _ in 0..rng.usize(1..6) {
            let i = rng.usize(..input.len());
            input[i] = rng.u8(..);
        }
        check(&input, &format!("case={case}"))?;
    }
    Ok(())
}

/// Fuzz recovery from a known prefix and frame: every cut point first, then
/// `cases` random mutations. Accepted corruption must recover to a stable
/// snapshot; rejected corruption must be left untouched on disk.
/// # Errors
/// Returns recovery or assertion failures.
pub fn fuzz(seed: u64, cases: usize) -> io::Result<()> {
    let mut rng = Rng::with_seed(seed);
    let dir = tempfile::tempdir()?;
    let options = Options { clock: Arc::new(|| 123), ..Options::default() };
    let open = || options.clone().open(dir.path());
    let db = open()?;
    let path = dir.path().join("00000000000000000001.log");
    db.set(b"a", b"original")?;
    let prefix = fs::read(&path)?;
    let before = db.scan(b"")?;
    let mut batch = db.batch();
    batch.delete(b"a")?;
    batch.set(b"", b"")?;
    batch.set(b"b\xff", &[7; 97])?;
    batch.commit()?;
    let after = db.scan(b"")?;
    drop(db);
    let frame = fs::read(&path)?.split_off(prefix.len());
    // Exhaustively check every possible cut point before random mutations.
    for cut in 0..=frame.len() {
        fs::write(&path, [&prefix[..], &frame[..cut]].concat())?;
        let recovered = open()?.scan(b"")?;
        assert_eq!(&recovered, if cut == frame.len() { &after } else { &before }, "cut={cut}");
        if cut < frame.len() {
            assert_eq!(fs::read(&path)?, prefix);
        }
    }
    for case in 0..cases {
        let mut input = frame.clone();
        let mode = rng.u8(0..4);
        match mode {
            0 => {
                let pos = rng.usize(..input.len());
                input[pos] ^= 1 << rng.u8(0..8);
            }
            1 => {
                input.resize(rng.usize(0..1024), 0);
                rng.fill(&mut input);
            }
            _ => {
                // Repair framing to reach record parsing, including untrusted lengths.
                if mode == 2 {
                    input.resize(rng.usize(28..1024), 0);
                    rng.fill(&mut input[16..]);
                } else {
                    for _ in 0..rng.usize(1..8) {
                        let i = rng.usize(16..input.len());
                        input[i] = rng.u8(..);
                    }
                }
                let len = u32::try_from(input.len() - 16).expect("small input");
                let crc = crc32fast::hash(&input[16..]);
                input[4..8].copy_from_slice(&len.to_le_bytes());
                input[8..12].copy_from_slice(&(!len).to_le_bytes());
                input[12..16].copy_from_slice(&crc.to_le_bytes());
            }
        }
        let bytes = [&prefix[..], &input].concat();
        fs::write(&path, &bytes)?;
        match open() {
            Ok(db) => {
                assert_ne!(mode, 0, "accepted single bit flip seed={seed} case={case}");
                let snapshot = db.scan(b"")?;
                drop(db);
                assert_eq!(open()?.scan(b"")?, snapshot, "seed={seed} case={case}");
            }
            Err(e) if e.kind() == ErrorKind::InvalidData => {
                assert_eq!(fs::read(&path)?, bytes, "rewrote corruption seed={seed} case={case}");
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{fuzz, fuzz_hints};
    use std::io;

    #[test]
    fn adversarial_recovery() -> io::Result<()> {
        fuzz(713, 2000)
    }

    #[test]
    fn damaged_hints() -> io::Result<()> {
        fuzz_hints(713, 500)
    }
}
