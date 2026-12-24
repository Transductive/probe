mod activity;
mod catalog;
mod catalog_http;
mod engine;
mod engine_runtime;
mod flight;
mod http;
mod results;
#[cfg(test)]
mod tests;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use arrow_flight::flight_service_server::FlightServiceServer;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::{Resource, logs::SdkLoggerProvider, metrics::SdkMeterProvider};
use tokio::net::TcpListener;
use tracing_subscriber::{filter::filter_fn, prelude::*};

use activity::QueryClient;
use catalog::Catalogs;
use engine::{
    AdmissionConfig, EnginePool, EngineResources, Policy, QueryRequest, SaturationPolicy,
};
use results::{Batches, Cursors, Preview};

pub struct App {
    pool: EnginePool,
    cursors: Cursors,
    inline_rows: usize,
    inline_bytes: usize,
}

impl App {
    async fn preview(
        &self,
        request: QueryRequest,
        transport: &'static str,
        check_json: bool,
        client: QueryClient,
    ) -> Result<Preview> {
        let stream = self.pool.execute(request, transport, client).await?;
        Batches::new(stream)
            .preview(self.inline_rows, self.inline_bytes, check_json)
            .await
    }
}

fn env<T: std::str::FromStr>(key: &str, default: T) -> Result<T> {
    match std::env::var(key) {
        Ok(value) => value
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid value for {key}")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

fn metrics() -> Result<SdkMeterProvider> {
    let mut builder = SdkMeterProvider::builder()
        .with_resource(Resource::builder().with_service_name("probe").build());
    if std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_some()
        || std::env::var_os("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").is_some()
    {
        let exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_tonic()
            .build()?;
        builder = builder.with_periodic_exporter(exporter);
    }
    let provider = builder.build();
    opentelemetry::global::set_meter_provider(provider.clone());
    Ok(provider)
}

fn logging() -> Result<Option<SdkLoggerProvider>> {
    let provider = if std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_some()
        || std::env::var_os("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT").is_some()
    {
        Some(
            SdkLoggerProvider::builder()
                .with_resource(Resource::builder().with_service_name("probe").build())
                .with_batch_exporter(
                    opentelemetry_otlp::LogExporter::builder()
                        .with_tonic()
                        .build()?,
                )
                .build(),
        )
    } else {
        None
    };
    // Only forward Probe events to avoid feedback from the OTLP exporter itself.
    let otel = provider.as_ref().map(|provider| {
        OpenTelemetryTracingBridge::new(provider)
            .with_filter(filter_fn(|metadata| metadata.target().starts_with("probe")))
    });
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with(tracing_subscriber::fmt::layer())
        .with(otel)
        .init();
    Ok(provider)
}

#[tokio::main]
async fn main() -> Result<()> {
    let logger = logging()?;
    let provider = metrics()?;
    let policy = match env("PROBE_POOL_POLICY", "round_robin".to_owned())?.as_str() {
        "round_robin" => Policy::RoundRobin,
        "least_used" => Policy::LeastUsed,
        _ => anyhow::bail!("PROBE_POOL_POLICY must be round_robin or least_used"),
    };
    let ttl = env("PROBE_CURSOR_TTL_SECONDS", 60_u64)?;
    let capacity = env("PROBE_CURSOR_CAPACITY", 128_usize)?;
    let saturation_policy = match env("PROBE_SATURATION_POLICY", "queue".to_owned())?.as_str() {
        "queue" => SaturationPolicy::Queue,
        "reject" => SaturationPolicy::Reject,
        "queue_with_deadline" => SaturationPolicy::QueueWithDeadline,
        _ => anyhow::bail!("PROBE_SATURATION_POLICY must be queue, reject, or queue_with_deadline"),
    };
    let admission = AdmissionConfig {
        enabled: env("PROBE_ADMISSION_ENABLED", true)?,
        concurrency_per_engine: env("PROBE_ENGINE_CONCURRENCY", 1_usize)?,
        queue_capacity: env("PROBE_QUEUE_CAPACITY", 64_usize)?,
        saturation_policy,
        queue_deadline: Duration::from_millis(env("PROBE_QUEUE_DEADLINE_MS", 30_000_u64)?),
        resources: EngineResources {
            cpu_threads: env("PROBE_ENGINE_CPU_THREADS", 2_usize)?,
            memory_bytes: env("PROBE_ENGINE_MEMORY_BYTES", 512 * 1024 * 1024_usize)?,
            cpu_threshold: env("PROBE_ENGINE_CPU_THRESHOLD", 0.85_f64)?,
            memory_threshold: env("PROBE_ENGINE_MEMORY_THRESHOLD", 0.85_f64)?,
        },
    };
    ensure!(
        ttl > 0 && capacity > 0,
        "cursor TTL and capacity must be positive"
    );
    let app = Arc::new(App {
        pool: EnginePool::new(
            env("PROBE_POOL_SIZE", 3_usize)?,
            policy,
            Catalogs::load().await?,
            admission,
        )
        .await?,
        cursors: Cursors::new(Duration::from_secs(ttl), capacity),
        inline_rows: env("PROBE_INLINE_ROWS", 1000_usize)?,
        inline_bytes: env("PROBE_INLINE_BYTES", 1024 * 1024_usize)?,
    });
    let cleanup = app.clone();
    let janitor = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(250));
        loop {
            interval.tick().await;
            cleanup.pool.sample_resources();
            cleanup.cursors.expire();
        }
    });
    let http_addr: SocketAddr = env("PROBE_HTTP_ADDR", "127.0.0.1:8080".parse()?)?;
    let flight_addr: SocketAddr = env("PROBE_FLIGHT_ADDR", "127.0.0.1:50051".parse()?)?;
    let listener = TcpListener::bind(http_addr)
        .await
        .context("bind HTTP listener")?;
    tracing::info!(%http_addr, %flight_addr, "Probe listening");
    let ui_dir = env("PROBE_UI_DIR", "web/dist".to_owned())?;
    let router =
        http::router(app.clone()).fallback_service(tower_http::services::ServeDir::new(ui_dir));
    let http = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    );
    let flight = tonic::transport::Server::builder()
        .add_service(FlightServiceServer::new(flight::Flight(app)))
        .serve(flight_addr);
    let result = tokio::select! {
        result = http => result.context("HTTP server"),
        result = flight => result.context("Flight server"),
        result = tokio::signal::ctrl_c() => result.context("shutdown signal"),
    };
    janitor.abort();
    provider.shutdown()?;
    if let Some(logger) = logger {
        logger.shutdown()?;
    }
    result
}
