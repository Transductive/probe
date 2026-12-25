//! Probe executable composition and graceful shutdown.
//!
//! Wire the embedded backend to the shared ingress, start fleet polling, then
//! coordinate admission drain, result delivery, server shutdown, and telemetry flush.

mod settings;
mod telemetry;

use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use probe::{
    ingress::Ingress,
    local::{LocalBackend, TrackingAllocator},
};
use tokio_util::sync::CancellationToken;

use settings::Settings;
use telemetry::Telemetry;

#[global_allocator]
static ALLOCATOR: TrackingAllocator = TrackingAllocator;

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = terminate.recv() => {},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    TrackingAllocator::mark_installed();
    let settings = Settings::load()?;
    let telemetry = Telemetry::init(settings.local.backend_uuid)?;
    let backend = Arc::new(LocalBackend::new(settings.local).await?);
    let monitor = Arc::new(settings.backend_monitor);
    let ingress = Ingress::new(
        backend.clone(),
        backend.clone(),
        backend.clone(),
        settings.admin,
    )
    .with_result_budget(backend.result_budget())
    .with_limits(settings.ingress_limits)?
    .with_websocket_origins(&settings.websocket_origins)?
    .with_backend_monitor(monitor.clone());
    let polling = tokio::spawn({
        let monitor = monitor.clone();
        async move { monitor.run().await }
    });

    let close = CancellationToken::new();
    let servers = ingress.serve(settings.listeners, close.clone());
    let drain_timeout = settings.drain_timeout;
    let drain = async {
        shutdown_signal().await.context("shutdown signal")?;
        backend.start_draining();
        tracing::info!(?drain_timeout, "Draining Probe");
        let deadline = tokio::time::Instant::now() + drain_timeout;
        let idle = async {
            loop {
                backend.wait_for_idle().await;
                if !ingress.work_in_flight()
                    && !backend.has_pending_cursors()
                    && !backend.has_pending_catalog_writes()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        };
        if tokio::time::timeout_at(deadline, idle).await.is_err() {
            tracing::warn!("Drain deadline reached, cancelling remaining queries");
            backend.cancel_running();
        }
        Ok::<_, anyhow::Error>(deadline)
    };
    tokio::pin!(servers);
    let result = tokio::select! {
        result = &mut servers => result,
        result = drain => {
            close.cancel();
            // Use the remaining drain budget for closing connections after all
            // engine and result work has completed. Bound forced cleanup as well.
            let remaining = result.as_ref().map_or(Duration::ZERO, |deadline| deadline.saturating_duration_since(tokio::time::Instant::now()));
            let closed = tokio::time::timeout(remaining.max(Duration::from_secs(1)), &mut servers).await;
            result.map(|_| ()).and(closed.unwrap_or(Ok(())))
        }
    };

    polling.abort();
    let _ = polling.await;
    monitor.persist().await;
    telemetry.shutdown()?;
    result
}
