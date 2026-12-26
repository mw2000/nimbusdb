//! Metrics and spans for every public database operation.

use std::io;
use std::sync::LazyLock;
use std::time::Instant;

use metrics::{Counter, Histogram};
use tracing::Span;

const OPERATIONS: &str = "nimbusdb.operations_total";
const OPERATION_SECONDS: &str = "nimbusdb.operation_duration_seconds";
const READS: &str = "nimbusdb.reads_total";
const WATCH_OVERFLOWS: &str = "nimbusdb.watch_overflows_total";

static DESCRIBE: LazyLock<()> = LazyLock::new(|| {
    metrics::describe_counter!(OPERATIONS, "Completed database operations by outcome");
    metrics::describe_histogram!(
        OPERATION_SECONDS,
        metrics::Unit::Seconds,
        "Operation latency including lock waits"
    );
    metrics::describe_counter!(READS, "Point reads by hit or miss");
    metrics::describe_counter!(WATCH_OVERFLOWS, "Subscriptions lost to full queues");
});

/// The outcomes and latency of one public operation.
pub struct Meter {
    name: &'static str,
    ok: Counter,
    error: Counter,
    seconds: Histogram,
}

impl Meter {
    /// Register the metrics of the operation called `name`.
    #[must_use]
    pub fn new(name: &'static str) -> Self {
        LazyLock::force(&DESCRIBE);
        Self {
            name,
            ok: metrics::counter!(OPERATIONS, "operation" => name, "outcome" => "ok"),
            error: metrics::counter!(OPERATIONS, "operation" => name, "outcome" => "error"),
            seconds: metrics::histogram!(OPERATION_SECONDS, "operation" => name),
        }
    }

    /// Run `work` inside `span`, recording its latency and outcome. Errors
    /// mark the span `ERROR` and emit an error event.
    /// # Errors
    /// Returns the error from `work` unchanged.
    pub fn measure<T>(&self, span: Span, work: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        let span = span.entered();
        let start = Instant::now();
        let result = work();
        self.seconds.record(start.elapsed().as_secs_f64());
        if let Err(error) = &result {
            self.error.increment(1);
            span.record("otel.status_code", "ERROR");
            tracing::error!(operation = self.name, error.kind = ?error.kind(), "Database operation failed");
        } else {
            self.ok.increment(1);
        }
        result
    }
}

/// The instrumentation boundary: one meter per public operation. Handles are
/// registered once, when the database opens, because looking them up costs
/// more than a cached read. Install a recorder before that.
pub struct Observe {
    /// [`crate::Db::set`] and [`crate::Db::set_with_ttl`].
    pub set: Meter,
    /// [`crate::Db::delete`].
    pub delete: Meter,
    /// [`crate::Batch::commit`].
    pub batch: Meter,
    /// [`crate::Db::get`] and [`crate::Db::get_into`].
    pub get: Meter,
    /// [`crate::Db::keys`].
    pub keys: Meter,
    /// [`crate::Db::scan`].
    pub scan: Meter,
    /// [`crate::Db::sync`].
    pub sync: Meter,
    /// [`crate::Db::seal`].
    pub seal: Meter,
    /// [`crate::Db::compact`].
    pub compact: Meter,
    /// Point reads that found a live value.
    pub hits: Counter,
    /// Point reads that did not.
    pub misses: Counter,
}

impl Default for Observe {
    fn default() -> Self {
        Self::new()
    }
}

impl Observe {
    /// Register every metric with the current recorder.
    #[must_use]
    pub fn new() -> Self {
        Self {
            set: Meter::new("set"),
            delete: Meter::new("delete"),
            batch: Meter::new("batch"),
            get: Meter::new("get"),
            keys: Meter::new("keys"),
            scan: Meter::new("scan"),
            sync: Meter::new("sync"),
            seal: Meter::new("seal"),
            compact: Meter::new("compact"),
            hits: metrics::counter!(READS, "result" => "hit"),
            misses: metrics::counter!(READS, "result" => "miss"),
        }
    }

    /// Count a watch disconnect caused by a full queue.
    pub fn overflow() {
        metrics::counter!(WATCH_OVERFLOWS).increment(1);
        tracing::warn!("Watch queue full; subscriber must rescan");
    }
}
