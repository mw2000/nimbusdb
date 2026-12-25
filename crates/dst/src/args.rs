//! Command line arguments for the simulator binary.

use std::io;

use crate::simulation::Simulation;

/// Usage text printed when arguments are missing or malformed.
pub const USAGE: &str = "usage: sim [seed] [steps]";

/// Parsed simulator arguments.
pub struct Args {
    /// Random seed; every run is reproducible from it alone.
    pub seed: u64,
    /// Modeled steps per run.
    pub steps: usize,
}

impl Args {
    /// Parse `[seed] [steps]` with the defaults `1` and `10000`.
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
        let steps = args
            .next()
            .as_deref()
            .unwrap_or("10000")
            .parse()
            .map_err(|error| format!("steps: {error}"))?;
        Ok(Self { seed, steps })
    }

    /// Run one simulation.
    /// # Errors
    /// Returns model or storage assertion failures.
    pub fn run(&self) -> io::Result<()> {
        Simulation::new(self.seed)?.run(self.steps)
    }
}
