//! Runs the fuzzing campaign the command line asks for.

use std::io::{self, Write};

use nimbusdb_fuzz::{Args, USAGE};

fn main() -> io::Result<()> {
    let args = match Args::parse(std::env::args().skip(1).collect()) {
        Ok(args) => args,
        Err(message) => {
            writeln!(io::stderr(), "{message}\n\n{USAGE}")?;
            return Err(io::Error::other("bad arguments"));
        }
    };
    writeln!(io::stdout(), "fuzz seed={} cases={}", args.seed, args.cases)?;
    args.run()
}
