//! Seeded stable-Rust mutation fuzzing for the production recovery path.

mod args;
pub use args::{Args, USAGE};

mod harness;
pub use harness::{fuzz, fuzz_hints};
