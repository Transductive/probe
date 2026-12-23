mod catalog;
mod engine;
mod flight;
mod http;
mod results;
#[cfg(test)]
mod tests;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use arrow_flight::flight_service_server::FlightServiceServer;
use opentelemetry_sdk::{Resource, metrics::SdkMeterProvider};
use tokio::net::TcpListener;

use catalog::Catalogs;
use engine::{EnginePool, Policy, QueryRequest};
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
    ) -> Result<Preview> {
        let stream = self.pool.execute(request, transport).await?;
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
        .with_resource(Resource::builder().with_service_name("memo").build());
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

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let provider = metrics()?;
    let policy = match env("MEMO_POOL_POLICY", "round_robin".to_owned())?.as_str() {
        "round_robin" => Policy::RoundRobin,
        "least_used" => Policy::LeastUsed,
        _ => anyhow::bail!("MEMO_POOL_POLICY must be round_robin or least_used"),
    };
    let ttl = env("MEMO_CURSOR_TTL_SECONDS", 60_u64)?;
    let capacity = env("MEMO_CURSOR_CAPACITY", 128_usize)?;
    ensure!(
        ttl > 0 && capacity > 0,
        "cursor TTL and capacity must be positive"
    );
    let app = Arc::new(App {
        pool: EnginePool::new(
            env("MEMO_POOL_SIZE", 3_usize)?,
            policy,
            Catalogs::load().await?,
        )?,
        cursors: Cursors::new(Duration::from_secs(ttl), capacity),
        inline_rows: env("MEMO_INLINE_ROWS", 1000_usize)?,
        inline_bytes: env("MEMO_INLINE_BYTES", 1024 * 1024_usize)?,
    });
    let cleanup = app.clone();
    let janitor = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            interval.tick().await;
            cleanup.cursors.expire();
        }
    });
    let http_addr: SocketAddr = env("MEMO_HTTP_ADDR", "127.0.0.1:8080".parse()?)?;
    let flight_addr: SocketAddr = env("MEMO_FLIGHT_ADDR", "127.0.0.1:50051".parse()?)?;
    let listener = TcpListener::bind(http_addr)
        .await
        .context("bind HTTP listener")?;
    tracing::info!(%http_addr, %flight_addr, "Memo listening");
    let http = axum::serve(listener, http::router(app.clone()));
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
    result
}
