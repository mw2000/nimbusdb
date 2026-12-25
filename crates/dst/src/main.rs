//! Runs the simulation the command line asks for.

use std::io::{self, Write};

use nimbusdb_dst::{Args, USAGE};

fn main() -> io::Result<()> {
    let args = match Args::parse(std::env::args().skip(1).collect()) {
        Ok(args) => args,
        Err(message) => {
            writeln!(io::stderr(), "{message}\n\n{USAGE}")?;
            return Err(io::Error::other("bad arguments"));
        }
    };
    writeln!(io::stdout(), "sim seed={} steps={}", args.seed, args.steps)?;
    args.run()
}
