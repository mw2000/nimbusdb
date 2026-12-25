//! Seeded model checking with virtual time and simulated torn disk writes.

mod args;
pub use args::{Args, USAGE};

mod simulation;
pub use simulation::{Model, Simulation};
