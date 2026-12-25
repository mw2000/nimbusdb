//! Run a workload with tracing, metrics and optional OTLP span export enabled.
//!
//! Set `RUST_LOG` to control log output (default `info`), `OTEL_FILTER` to
//! filter the spans exported to `OTEL_EXPORTER_OTLP_ENDPOINT`, and
//! `NIMBUSDB_METRICS_PORT` to choose the Prometheus port (default 9000). The
//! process holds its exporters open until stdin closes, so you can scrape the
//! port and see spans leave, then end with Ctrl-D.

use std::io::{self, Read};
use std::path::PathBuf;

use metrics_exporter_prometheus::PrometheusBuilder;
use opentelemetry::KeyValue;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::{Resource, trace::SdkTracerProvider};
use tracing::info;
use tracing_subscriber::{EnvFilter, Layer as _, layer::SubscriberExt, util::SubscriberInitExt};

use nimbusdb::Db;

/// Install the fmt layer, plus the OpenTelemetry layer when an OTLP endpoint
/// is configured. Return the provider so the caller can flush on shutdown.
/// # Errors
/// Returns exporter failures.
fn init_tracing() -> io::Result<Option<SdkTracerProvider>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let registry = tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_filter(filter.clone()));
    let endpoint = std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT");
    let Some(endpoint) = endpoint else {
        registry.init();
        return Ok(None);
    };
    let _ = endpoint;
    let otel_filter = match std::env::var("OTEL_FILTER") {
        Ok(value) if !value.is_empty() => EnvFilter::new(value),
        _ => filter,
    };
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()
        .map_err(|error| io::Error::other(error.to_string()))?;
    let provider = SdkTracerProvider::builder()
        .with_resource(
            Resource::builder()
                .with_service_name(env!("CARGO_PKG_NAME"))
                .with_attribute(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")))
                .build(),
        )
        .with_batch_exporter(exporter)
        .build();
    registry
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("nimbusdb"))
                .with_filter(otel_filter),
        )
        .init();
    Ok(Some(provider))
}

/// Install the Prometheus exporter described by the metrics themselves.
/// # Errors
/// Returns a busy or reserved port.
fn init_metrics() -> io::Result<u16> {
    let port: u16 = std::env::var("NIMBUSDB_METRICS_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .unwrap_or(9000);
    PrometheusBuilder::new()
        .with_http_listener(([0, 0, 0, 0], port))
        .install()
        .map_err(|error| io::Error::other(error.to_string()))?;
    Ok(port)
}

fn main() -> io::Result<()> {
    let provider = init_tracing()?;
    let port = init_metrics()?;
    let dir: PathBuf = std::env::args_os().nth(1).map_or_else(|| "data".into(), PathBuf::from);
    let db = Db::open(&dir)?;
    info!(port, dir = %dir.display(), "NimbusDB telemetry example ready");

    db.set(b"user:7", b"Ada")?;
    db.sync()?;
    let mut batch = db.batch();
    batch.set(b"user:8", b"Grace")?;
    batch.set_with_ttl(b"user:9", b"Knuth", std::time::Duration::from_secs(60))?;
    batch.commit()?;
    assert_eq!(db.get(b"user:8")?, Some(b"Grace".to_vec()));
    db.delete(b"user:7")?;
    db.compact()?;
    info!(keys = db.keys(b"")?.len(), port, "Workload complete; scrape the metrics port");

    // Hold the exporters open until stdin closes, so the port can be scraped
    // and exported spans have time to flush.
    let mut held = String::new();
    io::stdin().read_to_string(&mut held)?;
    drop(db);
    if let Some(provider) = provider {
        provider.shutdown().map_err(|error| io::Error::other(error.to_string()))?;
    }
    Ok(())
}
