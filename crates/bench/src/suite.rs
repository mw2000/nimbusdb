//! Runs each engine in a fresh process, interleaved over several rounds, and
//! prints the medians as Markdown tables.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use crate::engine::{Kind, Result};
use crate::workload::Workload;

/// The measurements for one value size.
#[derive(Default)]
pub struct Suite {
    /// The order in which rows first appeared.
    rows: Vec<(String, String)>,
    /// Every round's value by row and engine.
    cells: BTreeMap<(usize, &'static str), Vec<f64>>,
}

impl Suite {
    /// The engine groups a child process can run.
    pub const GROUPS: [&str; 5] = ["buffered", "recovery", "amplification", "churn", "durable"];

    /// Run one group in this process.
    /// # Errors
    /// Returns an unknown name or the engine's failure.
    pub fn child(engine: &str, group: &str, dir: &Path, keys: u32, value: usize) -> Result<()> {
        let kind = Kind::ALL.into_iter().find(|kind| kind.name() == engine).ok_or("engine?")?;
        let workload = Workload { kind, keys, value, time: Duration::from_secs(2) };
        match group {
            "buffered" => workload.buffered(),
            "prepare" => workload.prepare(dir),
            "recovery" => workload.recovery(dir),
            "reopen" => workload.reopen(dir, "reopen, compacted").map(drop),
            "amplification" => workload.amplification(),
            "churn" => workload.churn(),
            "durable" => workload.durable(),
            _ => Err("group?".into()),
        }
    }

    /// Measure `kinds` for `rounds` rounds.
    /// # Errors
    /// Returns the first failed child.
    pub fn run(
        &mut self,
        kinds: &[Kind],
        groups: &[&str],
        keys: u32,
        value: usize,
        rounds: usize,
    ) -> Result<()> {
        for round in 0..rounds {
            for group in groups {
                for i in 0..kinds.len() {
                    // Start each round with another engine.
                    let kind = kinds[(i + round) % kinds.len()];
                    let dir = tempfile::tempdir()?;
                    let steps: &[&str] = match *group {
                        "recovery" if kind.compacts() => &["prepare", "recovery", "reopen"],
                        "recovery" => &["prepare", "recovery"],
                        _ => &[*group],
                    };
                    for step in steps {
                        let output = Command::new(std::env::current_exe()?)
                            .args(["child", kind.name(), step])
                            .arg(dir.path())
                            .args([keys.to_string(), value.to_string()])
                            .output()?;
                        if !output.status.success() {
                            let error = String::from_utf8_lossy(&output.stderr).into_owned();
                            return Err(format!("{} {step}: {error}", kind.name()).into());
                        }
                        self.collect(kind, &String::from_utf8(output.stdout)?)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Add the output of one child.
    /// # Errors
    /// Returns malformed output.
    pub fn collect(&mut self, kind: Kind, output: &str) -> Result<()> {
        for line in output.lines() {
            let mut parts = line.split('\t').map(str::to_owned);
            let mut next = || parts.next().ok_or("malformed measurement");
            let (row, value) = ((next()?, next()?), next()?.parse()?);
            let place = self.rows.iter().position(|known| *known == row).unwrap_or_else(|| {
                self.rows.push(row);
                self.rows.len() - 1
            });
            self.cells.entry((place, kind.name())).or_default().push(value);
        }
        Ok(())
    }

    /// Print the median of each row and engine.
    #[expect(clippy::print_stdout, reason = "this is the report")]
    pub fn print(&mut self, kinds: &[Kind]) {
        print!("| Phase | Metric |");
        for kind in kinds {
            print!(" {} |", kind.name());
        }
        println!("\n|---|---|{}", "---:|".repeat(kinds.len()));
        for (place, (phase, metric)) in self.rows.iter().enumerate() {
            print!("| {phase} | {metric} |");
            for kind in kinds {
                match self.cells.get_mut(&(place, kind.name())) {
                    Some(values) => {
                        values.sort_unstable_by(f64::total_cmp);
                        let median = values[values.len() / 2];
                        let digits = if median < 10.0 { 2 } else { usize::from(median < 100.0) };
                        print!(" {median:.digits$} |");
                    }
                    None => print!(" |"),
                }
            }
            println!();
        }
    }
}
