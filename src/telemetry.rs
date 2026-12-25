//! Executable OpenTelemetry initialization and flush on shutdown.
//!
//! Metrics, traces, and logs can export through configured OTLP endpoints.

use anyhow::Result;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::{
    Resource, logs::SdkLoggerProvider, metrics::SdkMeterProvider, trace::SdkTracerProvider,
};
use tracing_subscriber::{filter::filter_fn, prelude::*};

use crate::settings::env;

pub struct Telemetry {
    logger: Option<SdkLoggerProvider>,
    metrics: Option<SdkMeterProvider>,
    traces: Option<SdkTracerProvider>,
}

impl Telemetry {
    pub fn init(backend_uuid: uuid::Uuid) -> Result<Self> {
        let resource = Resource::builder()
            .with_service_name(env("OTEL_SERVICE_NAME", "probe".to_owned())?)
            .with_attribute(opentelemetry::KeyValue::new(
                "service.instance.id",
                backend_uuid.to_string(),
            ))
            .with_attribute(opentelemetry::KeyValue::new(
                "probe.backend.uuid",
                backend_uuid.to_string(),
            ))
            .build();
        Ok(Self {
            logger: logging(resource.clone())?,
            metrics: metrics(resource.clone())?,
            traces: traces(resource)?,
        })
    }

    pub fn shutdown(self) -> Result<()> {
        let metrics_result = self.metrics.map(|provider| provider.shutdown());
        let logs_result = self.logger.map(|provider| provider.shutdown());
        let traces_result = self.traces.map(|provider| provider.shutdown());
        metrics_result.transpose()?;
        logs_result.transpose()?;
        traces_result.transpose()?;
        Ok(())
    }
}

fn traces(resource: Resource) -> Result<Option<SdkTracerProvider>> {
    if !otlp_enabled("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") {
        return Ok(None);
    }
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .build()?;
    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    Ok(Some(provider))
}

fn otlp_enabled(signal_endpoint: &str) -> bool {
    [signal_endpoint, "OTEL_EXPORTER_OTLP_ENDPOINT"]
        .iter()
        .any(|key| std::env::var(key).is_ok_and(|value| !value.trim().is_empty()))
}

fn metrics(resource: Resource) -> Result<Option<SdkMeterProvider>> {
    if !otlp_enabled("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") {
        return Ok(None);
    }
    let exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_tonic()
        .build()?;
    let provider = SdkMeterProvider::builder()
        .with_resource(resource)
        .with_periodic_exporter(exporter)
        .build();
    opentelemetry::global::set_meter_provider(provider.clone());
    Ok(Some(provider))
}

fn logging(resource: Resource) -> Result<Option<SdkLoggerProvider>> {
    let provider = if otlp_enabled("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT") {
        Some(
            SdkLoggerProvider::builder()
                .with_resource(resource)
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
