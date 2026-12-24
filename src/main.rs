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
    .with_backend_monitor(monitor.clone());
    let polling = tokio::spawn({
        let monitor = monitor.clone();
        async move { monitor.run().await }
    });

    let maintenance = backend.clone();
    let janitor = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(250));
        loop {
            interval.tick().await;
            maintenance.maintain();
        }
    });

    let close = CancellationToken::new();
    let servers = ingress.serve(settings.listeners, close.clone());
    let drain_timeout = settings.drain_timeout;
    let drain = async {
        shutdown_signal().await.context("shutdown signal")?;
        backend.start_draining();
        tracing::info!(?drain_timeout, "Draining Probe");
        if tokio::time::timeout(drain_timeout, backend.wait_for_idle())
            .await
            .is_err()
        {
            tracing::warn!("Drain deadline reached, cancelling remaining queries");
            backend.cancel_running();
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::pin!(servers);
    let result = tokio::select! {
        result = &mut servers => result,
        result = drain => {
            close.cancel();
            // Bound transport shutdown since peers may leave connections idle.
            let closed = tokio::time::timeout(Duration::from_secs(1), &mut servers).await;
            result.and(closed.unwrap_or(Ok(())))
        }
    };

    janitor.abort();
    polling.abort();
    let _ = polling.await;
    monitor.persist().await;
    telemetry.shutdown()?;
    result
}
