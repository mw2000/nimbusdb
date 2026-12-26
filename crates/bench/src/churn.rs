//! Overwrites several times the live data while compacting often, to compare
//! the bytes compaction writes with the disk it leaves in use.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use fastrand::Rng;

use crate::engine::Result;
use crate::probe::Probe;
use crate::workload::{Access, Workload, Zipf};

/// When a churn run compacts.
#[derive(Clone, Copy)]
pub enum Policy {
    /// Never; the engine reclaims space by itself, if at all.
    Own,
    /// Fully, after every `interval` bytes asked for.
    Full {
        /// Bytes asked for between compactions.
        interval: u64,
    },
    /// Only files at least `percent` dead, each time a log fills.
    Above {
        /// The share of dead bytes that makes a file worth rewriting.
        percent: u8,
    },
}

/// What one churn run measured. Disk figures are divided by the live data,
/// `keys × (16 + value)` bytes.
#[derive(Clone, Copy)]
pub struct Outcome {
    /// Bytes written over bytes asked for, leaving out load and warm-up.
    pub written: f64,
    /// The highest disk use outside the compactions the run asked for.
    pub disk: f64,
    /// The highest disk use during them.
    pub compacting: f64,
    /// Disk use right after the load, which is what the log takes.
    pub logged: f64,
    /// Disk use once the load is compacted, where the run starts.
    pub start: f64,
    /// How many times the run compacted.
    pub compactions: u32,
}

impl Outcome {
    /// Print the measurements under `phase`.
    pub fn report(&self, phase: &str) {
        Workload::report(phase, "written/asked", self.written);
        Workload::report(phase, "disk/live", self.disk);
        if self.compactions > 0 {
            Workload::report(phase, "disk/live, compacting", self.compacting);
            Workload::report(phase, "compactions", f64::from(self.compactions));
        }
    }
}

/// The highest disk use of one directory, sampled about every millisecond.
pub struct Gauge<'a> {
    dir: &'a Path,
    /// Set while a compaction the run asked for is in progress.
    compacting: AtomicBool,
    /// Ends [`Gauge::watch`].
    stop: AtomicBool,
    /// The peaks outside and during compactions.
    peaks: [AtomicU64; 2],
}

impl<'a> Gauge<'a> {
    /// A gauge of `dir` that has seen nothing yet.
    #[must_use]
    pub fn new(dir: &'a Path) -> Self {
        Self {
            dir,
            compacting: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            peaks: [AtomicU64::new(0), AtomicU64::new(0)],
        }
    }

    /// Measure once. A sample that overlaps a compaction counts toward it.
    /// # Errors
    /// Returns failures to read the directory.
    pub fn sample(&self) -> Result<()> {
        let before = self.compacting.load(Ordering::SeqCst);
        let used = Probe::disk(self.dir)?;
        let during = before || self.compacting.load(Ordering::SeqCst);
        self.peaks[usize::from(during)].fetch_max(used, Ordering::Relaxed);
        Ok(())
    }

    /// Sample until [`Gauge::stop`].
    /// # Errors
    /// Returns failures to read the directory.
    pub fn watch(&self) -> Result<()> {
        while !self.stop.load(Ordering::Relaxed) {
            self.sample()?;
            thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    /// End [`Gauge::watch`].
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// Run `compact`, sampling just before so the outside peak is exact.
    /// # Errors
    /// Returns failures to read the directory or `compact`'s failure.
    pub fn compact<T>(&self, compact: impl FnOnce() -> Result<T>) -> Result<T> {
        self.sample()?;
        self.compacting.store(true, Ordering::SeqCst);
        let result = compact();
        self.compacting.store(false, Ordering::SeqCst);
        result
    }

    /// Forget the peaks so far.
    pub fn reset(&self) {
        for peak in &self.peaks {
            peak.store(0, Ordering::Relaxed);
        }
    }

    /// The highest use seen outside and during compactions, in bytes.
    #[must_use]
    pub fn peaks(&self) -> [u64; 2] {
        self.peaks.each_ref().map(|peak| peak.load(Ordering::Relaxed))
    }
}

impl Workload {
    /// How many times a churn run overwrites the live data.
    pub const CHURN: u32 = 8;

    /// How many times it does so first, unmeasured. After a load every file
    /// is equally old, so at first they all fill with dead data together.
    pub const WARMUP: u32 = 4;

    /// The setting the plan proposes for selective compaction.
    pub const ABOVE: u8 = 50;

    /// The bytes asked for to store every key once.
    #[must_use]
    pub fn live(&self) -> u64 {
        u64::from(self.keys) * (16 + self.value as u64)
    }

    /// The file size for churn runs: about 64 files of live data, as in the
    /// plan's simulation, but never above the engines' 64 MiB.
    #[must_use]
    pub fn segment(&self) -> u64 {
        (self.live() / 64).clamp(64 << 10, 64 << 20)
    }

    /// For each access pattern, compact selectively if the engine can, then
    /// fully at the interval that uses as much disk. Without selective
    /// compaction, full compaction aims for the disk use the plan's
    /// simulation found, relative to the compacted load. Engines that
    /// compact by themselves run once as they are.
    /// # Errors
    /// Returns the engine's failure.
    pub fn churn(&self) -> Result<()> {
        for (access, name, simulated) in
            [(Access::Uniform, "uniform", 1.4), (Access::Skewed, "skewed", 1.5)]
        {
            let phase = format!("{name} churn");
            if !self.kind.manual() {
                self.churn_run(access, Policy::Own)?.ok_or("cannot churn")?.report(&phase);
                continue;
            }
            let selective = self.churn_run(access, Policy::Above { percent: Self::ABOVE })?;
            if let Some(selective) = &selective {
                selective.report(&format!("{phase}, selective {}%", Self::ABOVE));
            }
            let target = selective.map(|selective| selective.disk);
            let (full, interval, miss) = self.matched(access, target, simulated)?;
            full.report(&phase);
            #[expect(clippy::cast_precision_loss, reason = "sizes stay far below 2^52")]
            Self::report(&phase, "interval/live", interval as f64 / self.live() as f64);
            Self::report(&phase, "disk vs target %", miss * 100.0);
        }
        Ok(())
    }

    /// Compact fully at intervals until disk use is within 1% of `target`,
    /// or `simulated` times the compacted load, in at most four runs and
    /// at most once per log. Returns the closest run, its interval and how
    /// far its disk use missed.
    /// # Errors
    /// Returns the engine's failure.
    #[expect(clippy::cast_precision_loss, reason = "sizes stay far below 2^52")]
    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "positive")]
    pub fn matched(
        &self,
        access: Access,
        target: Option<f64>,
        simulated: f64,
    ) -> Result<(Outcome, u64, f64)> {
        let live = self.live() as f64;
        let (record, writes) = (16 + self.value as u64, self.churn_writes());
        // Right if each byte asked for took one byte on disk.
        let mut interval = live * (target.unwrap_or(simulated) - 1.0);
        let mut best: Option<(Outcome, u64, f64)> = None;
        for _ in 0..4 {
            let every = (interval as u64).clamp(record, writes * record);
            let policy = Policy::Full { interval: every };
            let run = self.churn_run(access, policy)?.ok_or("cannot compact")?;
            let target = target.unwrap_or(simulated * run.start);
            let miss = run.disk / target - 1.0;
            if best.as_ref().is_none_or(|best| miss.abs() < best.2.abs()) {
                best = Some((run, every, miss));
            }
            if miss.abs() <= 0.01 {
                break;
            }
            // Disk use grows in proportion to the bytes since the last
            // compaction. Never compact more often than the selective run.
            interval = every as f64 * (target - run.start) / (run.disk - run.start).max(1e-3);
            interval = interval.max(self.segment() as f64 / run.logged);
        }
        Ok(best.expect("ran at least once"))
    }

    /// The overwrites in one churn run.
    #[must_use]
    pub fn churn_writes(&self) -> u64 {
        u64::from(self.keys) * u64::from(Self::CHURN)
    }

    /// Load and compact, then overwrite [`Workload::CHURN`] times as many
    /// keys as there are, after a warm-up of [`Workload::WARMUP`] times as
    /// many. `access` picks the keys and `policy` when to compact. Returns
    /// `None` if the engine cannot compact that way.
    /// # Errors
    /// Returns the engine's failure.
    #[expect(clippy::cast_precision_loss, reason = "sizes stay far below 2^52")]
    pub fn churn_run(&self, access: Access, policy: Policy) -> Result<Option<Outcome>> {
        let dir = tempfile::tempdir()?;
        let db = self.kind.open_sized(dir.path(), false, self.segment())?;
        self.load(&*db)?;
        let logged = Probe::disk(dir.path())?;
        db.compact()?;
        let start = Probe::disk(dir.path())?;
        let record = 16 + self.value as u64;
        let every = match policy {
            Policy::Own => u64::MAX,
            Policy::Full { interval } => interval / record,
            Policy::Above { percent } => {
                if !db.compact_above(percent)? {
                    return Ok(None);
                }
                // Writes that fill one log, at the size the load took.
                self.segment() * u64::from(self.keys) / logged
            }
        }
        .max(1);
        let gauge = Gauge::new(dir.path());
        let zipf = Zipf::new(self.keys);
        let mut rng = Rng::with_seed(11);
        let mut value = vec![0; self.value];
        rng.fill(&mut value);
        let warmup = u64::from(self.keys) * u64::from(Self::WARMUP);
        let (mut written, mut compactions) = (0, 0);
        thread::scope(|scope| {
            let watch = scope.spawn(|| gauge.watch());
            let run = (|| -> Result<()> {
                for write in 1..=warmup + self.churn_writes() {
                    value[0] = value[0].wrapping_add(1);
                    db.set(&Self::key(access.pick(&mut rng, self.keys, &zipf)), &value)?;
                    if write % every == 0 {
                        gauge.compact(|| match policy {
                            Policy::Above { percent } => db.compact_above(percent).map(drop),
                            _ => db.compact(),
                        })?;
                        compactions += 1;
                    }
                    if write == warmup {
                        db.sync()?;
                        gauge.reset();
                        (written, compactions) = (Probe::written()?, 0);
                    }
                }
                db.sync()?;
                gauge.sample()
            })();
            gauge.stop();
            watch.join().expect("gauge panicked")?;
            run
        })?;
        drop(db);
        let written = (Probe::written()? - written) as f64;
        let [disk, compacting] = gauge.peaks().map(|peak| peak as f64 / self.live() as f64);
        Ok(Some(Outcome {
            written: written / (self.churn_writes() * record) as f64,
            disk,
            compacting,
            logged: logged as f64 / self.live() as f64,
            start: start as f64 / self.live() as f64,
            compactions,
        }))
    }
}
