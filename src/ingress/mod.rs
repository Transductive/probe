//! Public protocol adapters. An ingress can serve any implementation of the
//! service ports, including one in another process.

#[cfg(feature = "monitor")]
mod backend_monitor;
mod catalog_http;
pub mod flight;
mod graphql;
mod http;
mod response;
#[cfg(feature = "monitor")]
mod scaling;
#[cfg(test)]
mod tests;

#[cfg(feature = "monitor")]
pub use backend_monitor::BackendMonitor;
#[cfg(feature = "monitor")]
pub use scaling::ScalingPolicy;

use std::{net::SocketAddr, path::PathBuf, sync::Arc};

use anyhow::{Context, Result, ensure};
use arrow_flight::flight_service_server::FlightServiceServer;
use axum::{
    Extension, Json, Router,
    extract::ConnectInfo,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower_http::services::ServeDir;

use crate::contract::{
    AdminService, CatalogService, ErrorKind, QueryClient, QueryService, ServiceError,
};

#[derive(Clone, Default, Serialize)]
pub struct AdminConfig {
    grafana_url: Option<String>,
}

impl AdminConfig {
    pub fn new(grafana_enabled: bool, grafana_url: &str) -> Result<Self> {
        if !grafana_enabled {
            return Ok(Self::default());
        }
        let url = url::Url::parse(grafana_url)
            .context("PROBE_GRAFANA_URL must be an absolute HTTP or HTTPS URL")?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none(),
            "PROBE_GRAFANA_URL must be an absolute HTTP or HTTPS URL without credentials"
        );
        Ok(Self {
            grafana_url: Some(url.into()),
        })
    }
}

#[derive(Clone)]
struct IngressState {
    queries: Arc<dyn QueryService>,
    catalogs: Arc<dyn CatalogService>,
    admin: Arc<dyn AdminService>,
    admin_config: AdminConfig,
}

pub struct ListenerConfig {
    pub http: SocketAddr,
    pub flight: SocketAddr,
    pub ui_dir: PathBuf,
}

pub struct Ingress {
    state: IngressState,
    #[cfg(feature = "monitor")]
    backend_monitor: Option<Arc<BackendMonitor>>,
}

impl Ingress {
    pub fn new(
        queries: Arc<dyn QueryService>,
        catalogs: Arc<dyn CatalogService>,
        admin: Arc<dyn AdminService>,
        admin_config: AdminConfig,
    ) -> Self {
        Self {
            state: IngressState {
                queries,
                catalogs,
                admin,
                admin_config,
            },
            #[cfg(feature = "monitor")]
            backend_monitor: None,
        }
    }

    #[cfg(feature = "monitor")]
    pub fn with_backend_monitor(mut self, monitor: Arc<BackendMonitor>) -> Self {
        self.backend_monitor = Some(monitor);
        self
    }

    pub fn http_router(&self) -> Router {
        let router = http::router(self.state.clone());
        #[cfg(feature = "monitor")]
        let router = match &self.backend_monitor {
            Some(monitor) => router.merge(monitor.clone().router()),
            None => router,
        };
        router
    }

    pub async fn serve(&self, config: ListenerConfig, close: CancellationToken) -> Result<()> {
        let listener = TcpListener::bind(config.http)
            .await
            .context("bind HTTP listener")?;
        tracing::info!(http_addr = %config.http, flight_addr = %config.flight, "Probe listening");
        let router = self
            .http_router()
            .fallback_service(ServeDir::new(config.ui_dir));
        let http = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(close.clone().cancelled_owned());
        let flight = tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(flight::Flight::new(
                self.state.queries.clone(),
            )))
            .serve_with_shutdown(config.flight, close.cancelled_owned());
        tokio::try_join!(async { http.await.context("HTTP server") }, async {
            flight.await.context("Flight server")
        },)?;
        Ok(())
    }
}

fn query_client(
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: &HeaderMap,
) -> QueryClient {
    QueryClient::new(
        peer.map(|Extension(ConnectInfo(address))| address),
        headers
            .get("x-probe-client-id")
            .and_then(|value| value.to_str().ok()),
        headers
            .get(header::USER_AGENT)
            .and_then(|value| value.to_str().ok()),
    )
}

fn http_error(error: ServiceError) -> Response {
    let status = match error.kind {
        ErrorKind::InvalidArgument | ErrorKind::Cancelled => StatusCode::BAD_REQUEST,
        ErrorKind::InvalidPayload => StatusCode::UNPROCESSABLE_ENTITY,
        ErrorKind::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        ErrorKind::CursorCapacity | ErrorKind::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        ErrorKind::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
        ErrorKind::NotFound => StatusCode::NOT_FOUND,
        ErrorKind::Conflict => StatusCode::CONFLICT,
        ErrorKind::Upstream => StatusCode::BAD_GATEWAY,
        ErrorKind::Unsupported => StatusCode::NOT_IMPLEMENTED,
        ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
    };
    failure(status, error.message)
}

fn failure(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({"error": message.into()}))).into_response()
}
