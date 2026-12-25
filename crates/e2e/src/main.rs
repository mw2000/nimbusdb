//! Runs the end-to-end scenarios, or the child half of the crash scenario.

use std::io::{self, Write};
use std::path::Path;

use nimbusdb_e2e::Scenarios;

fn main() -> io::Result<()> {
    if let Some(path) = std::env::var_os("NIMBUS_E2E_CHILD_DIR") {
        return Scenarios::child(Path::new(&path));
    }
    Scenarios.run_all()?;
    writeln!(
        io::stdout(),
        "passed: killed writer, exclusive lock, concurrent snapshots, checkpoint recovery"
    )
}
