//! Command line arguments for the fuzzer binary.

use std::io;

use crate::harness::{fuzz, fuzz_hints};

/// Usage text printed when arguments are missing or malformed.
pub const USAGE: &str = "usage: fuzz [seed] [cases]";

/// Parsed fuzzer arguments.
pub struct Args {
    /// Random seed; every run is reproducible from it alone.
    pub seed: u64,
    /// Random mutation cases per run, after the exhaustive cut-point sweep.
    pub cases: usize,
}

impl Args {
    /// Parse `[seed] [cases]` with the defaults `1` and `10000`.
    /// # Errors
    /// Returns a message when an argument does not parse.
    pub fn parse(args: Vec<String>) -> Result<Self, String> {
        let mut args = args.into_iter();
        let seed = args
            .next()
            .as_deref()
            .unwrap_or("1")
            .parse()
            .map_err(|error| format!("seed: {error}"))?;
        let cases = args
            .next()
            .as_deref()
            .unwrap_or("10000")
            .parse()
            .map_err(|error| format!("cases: {error}"))?;
        Ok(Self { seed, cases })
    }

    /// Run one fuzzing campaign.
    /// # Errors
    /// Returns recovery or assertion failures.
    pub fn run(&self) -> io::Result<()> {
        fuzz(self.seed, self.cases)?;
        fuzz_hints(self.seed, self.cases)
    }
}
