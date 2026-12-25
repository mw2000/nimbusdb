//! Metrics and spans for every public database operation.

use std::io;
use std::sync::LazyLock;
use std::time::Instant;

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

/// The instrumentation boundary. Measure wraps a public operation in its span
/// and records its latency and outcome; counters and histograms are described
/// on first use so a recorder installed before opening the database sees them.
pub struct Observe;

impl Observe {
    /// Run `work` inside `span`, recording latency and ok/error outcome for
    /// `op`. Errors mark the span `ERROR` and emit an error event.
    /// # Errors
    /// Returns the error from `work` unchanged.
    pub fn measure<T>(
        op: &'static str,
        span: Span,
        work: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        LazyLock::force(&DESCRIBE);
        let span = span.entered();
        let start = Instant::now();
        let result = work();
        metrics::histogram!(OPERATION_SECONDS, "operation" => op)
            .record(start.elapsed().as_secs_f64());
        if let Err(error) = &result {
            metrics::counter!(OPERATIONS, "operation" => op, "outcome" => "error").increment(1);
            span.record("otel.status_code", "ERROR");
            tracing::error!(operation = op, error.kind = ?error.kind(), "Database operation failed");
        } else {
            metrics::counter!(OPERATIONS, "operation" => op, "outcome" => "ok").increment(1);
        }
        result
    }

    /// Count a point read hit or miss.
    pub fn read(hit: bool) {
        metrics::counter!(READS, "result" => if hit { "hit" } else { "miss" }).increment(1);
    }

    /// Count a watch disconnect caused by a full queue.
    pub fn overflow() {
        metrics::counter!(WATCH_OVERFLOWS).increment(1);
        tracing::warn!("Watch queue full; subscriber must rescan");
    }
}
