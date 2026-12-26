//! What a process can learn about itself: latency, memory, CPU time and I/O.

use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::Duration;
use std::{fs, io};

use crate::engine::Result;

/// Every latency of one phase, in nanoseconds.
#[derive(Default)]
pub struct Latency {
    samples: Vec<u32>,
}

impl Latency {
    /// Record one call.
    pub fn record(&mut self, elapsed: Duration) {
        self.samples.push(u32::try_from(elapsed.as_nanos()).unwrap_or(u32::MAX));
    }

    /// Add the samples of another thread.
    pub fn merge(&mut self, other: Self) {
        self.samples.extend(other.samples);
    }

    /// The number of samples.
    #[must_use]
    pub fn count(&self) -> usize {
        self.samples.len()
    }

    /// The exact quantiles at each of `per_mille`, in microseconds.
    pub fn quantiles<const N: usize>(&mut self, per_mille: [usize; N]) -> [f64; N] {
        self.samples.sort_unstable();
        per_mille.map(|q| {
            let last = self.samples.len().saturating_sub(1);
            let sample = self.samples.get(last * q / 1000).copied().unwrap_or_default();
            f64::from(sample) / 1e3
        })
    }
}

/// Counters the kernel keeps for this process.
pub struct Probe;

impl Probe {
    /// Private memory in use, in bytes. Mapped files do not count.
    /// # Errors
    /// Returns failures to read `/proc`.
    pub fn memory() -> Result<u64> {
        Ok(Self::field("/proc/self/status", "RssAnon:")? * 1024)
    }

    /// Bytes this process caused to be written to storage.
    /// # Errors
    /// Returns failures to read `/proc`.
    pub fn written() -> Result<u64> {
        Self::field("/proc/self/io", "write_bytes:")
    }

    /// Bytes the files in `dir` take up on disk. Files deleted while it
    /// counts are skipped.
    /// # Errors
    /// Returns failures to read the directory.
    pub fn disk(dir: &Path) -> Result<u64> {
        let mut used = 0;
        for entry in fs::read_dir(dir)? {
            match entry?.metadata() {
                Ok(metadata) => used += metadata.blocks() * 512,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(used)
    }

    /// CPU time of every thread, including ones that have ended.
    /// # Errors
    /// Returns failures to read `/proc`.
    pub fn cpu() -> Result<Duration> {
        let stat = fs::read_to_string("/proc/self/stat")?;
        // Fields 14 and 15, counted after the parenthesized command name.
        let fields = stat.rsplit_once(')').ok_or("malformed stat")?.1;
        let ticks = fields.split_whitespace().skip(11).take(2);
        let ticks = ticks.map(str::parse::<u64>).sum::<std::result::Result<u64, _>>()?;
        Ok(Duration::from_millis(ticks * 10))
    }

    /// One numeric field of a `/proc` file.
    /// # Errors
    /// Returns failures to read `/proc`.
    pub fn field(path: &str, name: &str) -> Result<u64> {
        let text = fs::read_to_string(path)?;
        let line = text.lines().find_map(|line| line.strip_prefix(name)).ok_or("no field")?;
        Ok(line.split_whitespace().next().ok_or("empty field")?.parse()?)
    }
}
