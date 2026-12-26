//! Benchmarks of `NimbusDB` against its earlier self and other embedded stores.
//! Every engine runs the same seeded workload in a process of its own.

mod churn;
pub use churn::{Gauge, Outcome, Policy};

mod engine;
pub use engine::{Before, Engine, Kind, Lmdb, Nimbus, Redb, Result, Rocks};

mod probe;
pub use probe::{Latency, Probe};

mod suite;
pub use suite::Suite;

mod workload;
pub use workload::{Access, Plan, Workload, Zipf};
