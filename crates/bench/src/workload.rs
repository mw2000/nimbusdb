//! The workloads. Keys are 16 bytes and visited in a scattered order, values
//! are random bytes, and every choice comes from a fixed seed.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use fastrand::Rng;

use crate::engine::{Engine, Kind, Result};
use crate::probe::{Latency, Probe};

/// How a phase picks keys.
#[derive(Clone, Copy)]
pub enum Access {
    /// Every key equally often.
    Uniform,
    /// A few keys most of the time: Zipf with exponent 0.99, as in YCSB.
    Skewed,
}

impl Access {
    /// The next key id, below `zipf`'s count for skewed access.
    pub fn pick(self, rng: &mut Rng, keys: u32, zipf: &Zipf) -> u32 {
        match self {
            Self::Uniform => rng.u32(..keys),
            Self::Skewed => zipf.sample(rng),
        }
    }
}

/// The generator from "Quickly Generating Billion-Record Synthetic Databases".
#[derive(Clone, Copy)]
pub struct Zipf {
    count: f64,
    zeta: f64,
    eta: f64,
}

impl Zipf {
    const THETA: f64 = 0.99;

    /// A distribution over `count` ranks.
    #[must_use]
    pub fn new(count: u32) -> Self {
        let zeta = (1..=count).map(|i| f64::from(i).powf(-Self::THETA)).sum::<f64>();
        let two = 1.0 + 0.5f64.powf(Self::THETA);
        let count = f64::from(count);
        let eta = (1.0 - (2.0 / count).powf(1.0 - Self::THETA)) / (1.0 - two / zeta);
        Self { count, zeta, eta }
    }

    /// A rank, zero being the most popular.
    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "rank < count")]
    pub fn sample(&self, rng: &mut Rng) -> u32 {
        let u = rng.f64();
        let uz = u * self.zeta;
        if uz < 1.0 {
            return 0;
        }
        if uz < 1.0 + 0.5f64.powf(Self::THETA) {
            return 1;
        }
        let power = (self.eta * u - self.eta + 1.0).powf(1.0 / (1.0 - Self::THETA));
        ((self.count * power) as u32).min(self.count as u32 - 1)
    }
}

/// One timed phase.
#[derive(Clone, Copy)]
pub struct Plan {
    /// The name in the report.
    pub name: &'static str,
    /// Concurrent callers.
    pub threads: u64,
    /// The percentage of calls that write.
    pub writes: u8,
    /// How keys are picked.
    pub access: Access,
    /// Calls per second and thread, or zero for as many as possible. Latency
    /// at a fixed rate counts from when a call was due, so stalls show in full.
    pub rate: u32,
}

/// One engine under one data set.
pub struct Workload {
    /// The engine under test.
    pub kind: Kind,
    /// Distinct keys.
    pub keys: u32,
    /// Value length.
    pub value: usize,
    /// How long each timed phase runs.
    pub time: Duration,
}

impl Workload {
    /// The 16-byte key for `id`: a scattered prefix, then the id itself.
    #[must_use]
    pub fn key(id: u32) -> [u8; 16] {
        let mut key = [b'k'; 16];
        key[..8].copy_from_slice(&u64::from(id).wrapping_mul(0x9e37_79b9_7f4a_7c15).to_be_bytes());
        key[12..].copy_from_slice(&id.to_be_bytes());
        key
    }

    /// Print one measurement for the parent process to collect.
    #[expect(clippy::print_stdout, reason = "the child reports through its output")]
    pub fn report(phase: &str, metric: &str, value: f64) {
        println!("{phase}\t{metric}\t{value}");
    }

    /// Run `plan` until `stop`, reporting throughput, CPU time and latency.
    /// # Errors
    /// Returns the engine's failure.
    #[expect(clippy::cast_precision_loss, reason = "counts stay far below 2^52")]
    pub fn phase(&self, db: &dyn Engine, plan: Plan, stop: &AtomicBool) -> Result<()> {
        let zipf = Zipf::new(self.keys);
        let (cpu, start) = (Probe::cpu()?, Instant::now());
        let mut latency = Latency::default();
        thread::scope(|scope| {
            let workers: Vec<_> = (0..plan.threads)
                .map(|worker| {
                    scope.spawn(move || -> Result<Latency> {
                        let mut rng = Rng::with_seed(worker + 1);
                        let mut latency = Latency::default();
                        let mut value = vec![0; self.value];
                        rng.fill(&mut value);
                        let mut out = Vec::new();
                        let mut due = Instant::now();
                        while !stop.load(Ordering::Relaxed) {
                            let key = Self::key(plan.access.pick(&mut rng, self.keys, &zipf));
                            let write = rng.u8(..100) < plan.writes;
                            value[0] = value[0].wrapping_add(1);
                            let mut start = Instant::now();
                            if plan.rate > 0 {
                                due += Duration::from_secs(1) / plan.rate;
                                while Instant::now() < due {
                                    std::hint::spin_loop();
                                }
                                start = due;
                            }
                            if write {
                                db.set(&key, &value)?;
                            } else {
                                assert!(db.get(&key, &mut out)?, "lost a key");
                            }
                            latency.record(start.elapsed());
                        }
                        Ok(latency)
                    })
                })
                .collect();
            for worker in workers {
                latency.merge(worker.join().expect("worker panicked")?);
            }
            Result::Ok(())
        })?;
        let (elapsed, cpu) = (start.elapsed(), Probe::cpu()?.saturating_sub(cpu));
        let count = latency.count() as f64;
        if plan.rate == 0 {
            Self::report(plan.name, "kops/s", count / elapsed.as_secs_f64() / 1e3);
            Self::report(plan.name, "cpu us/op", cpu.as_secs_f64() * 1e6 / count);
        }
        let [p50, p99, p999, max] = latency.quantiles([500, 990, 999, 1000]);
        for (metric, value) in
            [("p50 us", p50), ("p99 us", p99), ("p99.9 us", p999), ("max us", max)]
        {
            Self::report(plan.name, metric, value);
        }
        Ok(())
    }

    /// Run `plan` for the configured time.
    /// # Errors
    /// Returns the engine's failure.
    pub fn timed(&self, db: &dyn Engine, plan: Plan) -> Result<()> {
        let stop = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                thread::sleep(self.time);
                stop.store(true, Ordering::Relaxed);
            });
            self.phase(db, plan, &stop)
        })
    }

    /// Write every key once, in scattered order.
    /// # Errors
    /// Returns the engine's failure.
    pub fn load(&self, db: &dyn Engine) -> Result<()> {
        let mut rng = Rng::with_seed(7);
        let mut value = vec![0; self.value];
        for id in 0..self.keys {
            rng.fill(&mut value[..self.value.min(16)]);
            db.set(&Self::key(id), &value)?;
        }
        db.sync()
    }

    /// Everything that does not wait for the disk on each write.
    /// # Errors
    /// Returns the engine's failure.
    #[expect(clippy::cast_precision_loss, reason = "counts stay far below 2^52")]
    pub fn buffered(&self) -> Result<()> {
        use Access::{Skewed, Uniform};
        let dir = tempfile::tempdir()?;
        let db = self.kind.open(dir.path(), false)?;
        let memory = Probe::memory()?;
        let (cpu, start) = (Probe::cpu()?, Instant::now());
        self.load(&*db)?;
        let elapsed = start.elapsed().as_secs_f64();
        let keys = f64::from(self.keys);
        Self::report("load", "kops/s", keys / elapsed / 1e3);
        Self::report("load", "cpu us/op", (Probe::cpu()? - cpu).as_secs_f64() * 1e6 / keys);
        Self::report("load", "bytes/key", Probe::memory()?.saturating_sub(memory) as f64 / keys);
        for plan in [
            Plan { name: "read, 1 thread", threads: 1, writes: 0, access: Uniform, rate: 0 },
            Plan { name: "read, 4 threads", threads: 4, writes: 0, access: Uniform, rate: 0 },
            Plan { name: "skewed read, 4 threads", threads: 4, writes: 0, access: Skewed, rate: 0 },
            Plan { name: "50% write, 4 threads", threads: 4, writes: 50, access: Uniform, rate: 0 },
            Plan {
                name: "skewed 50% write, 4 threads",
                threads: 4,
                writes: 50,
                access: Skewed,
                rate: 0,
            },
        ] {
            self.timed(&*db, plan)?;
        }
        Ok(())
    }

    /// Overwrite as many random keys as there are keys.
    /// # Errors
    /// Returns the engine's failure.
    pub fn overwrite(&self, db: &dyn Engine, seed: u64) -> Result<()> {
        let mut rng = Rng::with_seed(seed);
        let value = vec![7; self.value];
        for _ in 0..self.keys {
            db.set(&Self::key(rng.u32(..self.keys)), &value)?;
        }
        db.sync()
    }

    /// Open the store in `dir`, reporting the time until the first read.
    /// # Errors
    /// Returns the engine's failure.
    #[expect(clippy::cast_precision_loss, reason = "counts stay far below 2^52")]
    pub fn reopen(&self, dir: &Path, phase: &str) -> Result<Box<dyn Engine>> {
        let (start, memory) = (Instant::now(), Probe::memory()?);
        let db = self.kind.open(dir, false)?;
        assert!(db.get(&Self::key(0), &mut Vec::new())?, "lost a key");
        Self::report(phase, "ms", start.elapsed().as_secs_f64() * 1e3);
        let memory = Probe::memory()?.saturating_sub(memory);
        Self::report(phase, "bytes/key", memory as f64 / f64::from(self.keys));
        Ok(db)
    }

    /// Prepare a store in one process, so that [`Workload::recovery`] in
    /// another sees no memory left over from filling it.
    /// # Errors
    /// Returns the engine's failure.
    pub fn prepare(&self, dir: &Path) -> Result<()> {
        let db = self.kind.open(dir, false)?;
        self.load(&*db)?;
        self.overwrite(&*db, 3)
    }

    /// Reopen a store that is half garbage and compact it under load.
    /// # Errors
    /// Returns the engine's failure.
    pub fn recovery(&self, dir: &Path) -> Result<()> {
        let db = self.reopen(dir, "reopen, half garbage")?;
        if !self.kind.compacts() {
            return Ok(());
        }
        let stop = AtomicBool::new(false);
        let plan = Plan {
            name: "20k/s, 50% write, compacting",
            threads: 2,
            writes: 50,
            access: Access::Uniform,
            rate: 10_000,
        };
        thread::scope(|scope| {
            let compact = scope.spawn(|| {
                let start = Instant::now();
                let result = db.compact();
                Self::report("compaction under load", "ms", start.elapsed().as_secs_f64() * 1e3);
                stop.store(true, Ordering::Relaxed);
                result
            });
            self.phase(&*db, plan, &stop)?;
            compact.join().expect("compaction panicked")
        })?;
        let start = Instant::now();
        db.compact()?;
        Self::report("compaction, idle", "ms", start.elapsed().as_secs_f64() * 1e3);
        db.sync()
    }

    /// Load, overwrite every key three times at random, compacting after each
    /// pass, and compare the bytes written with the bytes asked for.
    /// # Errors
    /// Returns the engine's failure.
    #[expect(clippy::cast_precision_loss, reason = "counts stay far below 2^52")]
    pub fn amplification(&self) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = self.kind.open(dir.path(), false)?;
        let written = Probe::written()?;
        self.load(&*db)?;
        for seed in 1..=3 {
            self.overwrite(&*db, seed)?;
            db.compact()?;
        }
        db.sync()?;
        drop(db);
        let asked = 4 * u64::from(self.keys) * (16 + self.value as u64);
        let ratio = (Probe::written()? - written) as f64 / asked as f64;
        Self::report("load and 3 overwrites", "written/asked", ratio);
        Ok(())
    }

    /// Writes that each wait for the disk.
    /// # Errors
    /// Returns the engine's failure.
    pub fn durable(&self) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = self.kind.open(dir.path(), true)?;
        let access = Access::Uniform;
        for plan in [
            Plan { name: "durable write, 1 thread", threads: 1, writes: 100, access, rate: 0 },
            Plan { name: "durable write, 4 threads", threads: 4, writes: 100, access, rate: 0 },
            Plan { name: "durable write, 16 threads", threads: 16, writes: 100, access, rate: 0 },
        ] {
            self.timed(&*db, plan)?;
        }
        for id in 0..self.keys.min(1000) {
            db.set(&Self::key(id), &vec![1; self.value])?;
        }
        let small = Self { keys: self.keys.min(1000), ..*self };
        let plan =
            Plan { name: "durable 5% write, 4 threads", threads: 4, writes: 5, access, rate: 0 };
        small.timed(&*db, plan)
    }
}
