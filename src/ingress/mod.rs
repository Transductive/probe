//! Public protocol adapters. An ingress can serve any implementation of the
//! service ports, including one in another process.
//!
//! Separate permit groups bound submissions, cursor redemption, administration,
//! static UI files, and event streams. A queued SQL request therefore cannot
//! consume the capacity required to redeem a cursor and free an engine.

#[cfg(feature = "monitor")]
mod backend_monitor;
mod catalog_http;
mod connection;
pub mod flight;
mod graphql;
mod http;
mod idle_stream;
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
    body::Body,
    extract::{ConnectInfo, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tower_http::services::ServeDir;

use crate::contract::{
    AdminService, CatalogService, ErrorKind, IngressRequestKind, QueryClient, QueryService,
    ServiceError,
};
use crate::limits::{ResultBudget, ResultLimits};

/// Independent ingress capacity limits and deadlines.
///
/// These limits protect transport work before it reaches backend admission.
#[derive(Clone, Copy)]
pub struct IngressLimits {
    /// Concurrent HTTP, GraphQL and Flight query submissions and schema calls.
    pub requests: usize,
    /// Concurrent cursor redemption streams, independent of query submissions.
    pub cursor_requests: usize,
    /// Concurrent catalog and administrative requests.
    pub admin_requests: usize,
    /// Concurrent static UI, documentation, and unmatched-route requests.
    pub ui_requests: usize,
    /// Concurrent admin event streams (SSE).
    pub event_streams: usize,
    /// Concurrent upgraded GraphQL WebSocket connections.
    pub websocket_connections: usize,
    /// Maximum admitted operations per GraphQL WebSocket connection.
    pub websocket_operations: usize,
    /// Idle deadline for result delivery and blocked transport writes.
    pub delivery_idle: std::time::Duration,
    /// Deadline for request body upload and WebSocket initialization.
    pub request_body_timeout: std::time::Duration,
    /// Maximum accepted HTTP connections, including incomplete headers.
    pub http_connections: usize,
    /// Maximum accepted Arrow Flight gRPC connections.
    pub flight_connections: usize,
    /// Deadline for a new connection to complete its initial headers.
    pub connection_header_timeout: std::time::Duration,
    /// Deadline for an idle connection with no active requests.
    pub connection_idle_timeout: std::time::Duration,
}

impl Default for IngressLimits {
    fn default() -> Self {
        Self {
            requests: 128,
            cursor_requests: 128,
            admin_requests: 16,
            ui_requests: 32,
            event_streams: 16,
            websocket_connections: 32,
            websocket_operations: 8,
            delivery_idle: std::time::Duration::from_secs(30),
            request_body_timeout: std::time::Duration::from_secs(30),
            http_connections: 512,
            flight_connections: 512,
            connection_header_timeout: std::time::Duration::from_secs(10),
            connection_idle_timeout: std::time::Duration::from_secs(60),
        }
    }
}

/// Optional observability links advertised to the admin console.
#[derive(Clone, Default, Serialize)]
pub struct AdminConfig {
    grafana_url: Option<String>,
}

impl AdminConfig {
    /// Configure a Grafana URL when observability is enabled.
    ///
    /// # Errors
    ///
    /// Rejects enabled Grafana URLs that are not absolute HTTP(S) URLs or that
    /// contain credentials.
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
    budget: Arc<ResultBudget>,
    requests: Arc<Semaphore>,
    request_capacity: usize,
    cursor_requests: Arc<Semaphore>,
    cursor_capacity: usize,
    admin_requests: Arc<Semaphore>,
    ui_requests: Arc<Semaphore>,
    event_streams: Arc<Semaphore>,
    control_requests: Arc<Semaphore>,
    websocket_connections: Arc<Semaphore>,
    websocket_operations: usize,
    delivery_idle: std::time::Duration,
    request_body_timeout: std::time::Duration,
    websocket_origins: Arc<Vec<String>>,
}

/// Listener addresses and static asset directory for the protocol servers.
pub struct ListenerConfig {
    /// HTTP/1.1 and HTTP/2 SQL, GraphQL, console, and management listener.
    pub http: SocketAddr,
    /// HTTP/2 gRPC listener for native Arrow Flight.
    pub flight: SocketAddr,
    /// Directory containing the built admin console assets.
    pub ui_dir: PathBuf,
}

/// Shared ingress composition root for HTTP, GraphQL, and Arrow Flight.
///
/// Inject the required service ports using [`Self::new`]. An embedded backend
/// should share its result budget using [`Self::with_result_budget`].
pub struct Ingress {
    state: IngressState,
    limits: IngressLimits,
    #[cfg(feature = "monitor")]
    backend_monitor: Option<Arc<BackendMonitor>>,
}

impl Ingress {
    /// Construct protocol adapters around the supplied service implementations.
    pub fn new(
        queries: Arc<dyn QueryService>,
        catalogs: Arc<dyn CatalogService>,
        admin: Arc<dyn AdminService>,
        admin_config: AdminConfig,
    ) -> Self {
        Self {
            limits: IngressLimits::default(),
            state: IngressState {
                queries,
                catalogs,
                admin,
                admin_config,
                budget: ResultBudget::new(ResultLimits::default()).unwrap(),
                requests: Arc::new(Semaphore::new(IngressLimits::default().requests)),
                request_capacity: IngressLimits::default().requests,
                cursor_requests: Arc::new(Semaphore::new(IngressLimits::default().cursor_requests)),
                cursor_capacity: IngressLimits::default().cursor_requests,
                admin_requests: Arc::new(Semaphore::new(IngressLimits::default().admin_requests)),
                ui_requests: Arc::new(Semaphore::new(IngressLimits::default().ui_requests)),
                event_streams: Arc::new(Semaphore::new(IngressLimits::default().event_streams)),
                control_requests: Arc::new(Semaphore::new(8)),
                websocket_connections: Arc::new(Semaphore::new(
                    IngressLimits::default().websocket_connections,
                )),
                websocket_operations: IngressLimits::default().websocket_operations,
                delivery_idle: IngressLimits::default().delivery_idle,
                request_body_timeout: IngressLimits::default().request_body_timeout,
                websocket_origins: Arc::new(Vec::new()),
            },
            #[cfg(feature = "monitor")]
            backend_monitor: None,
        }
    }

    /// Use the supplied shared result budget across all protocol adapters.
    pub fn with_result_budget(mut self, budget: Arc<ResultBudget>) -> Self {
        self.state.budget = budget;
        self
    }

    /// Configure independent request capacity and connection deadlines.
    ///
    /// # Errors
    ///
    /// Rejects zero, overflowing, or invalid semaphore and deadline limits.
    pub fn with_limits(mut self, limits: IngressLimits) -> Result<Self> {
        ensure!(
            [
                limits.requests,
                limits.cursor_requests,
                limits.admin_requests,
                limits.ui_requests,
                limits.event_streams,
                limits.websocket_connections,
                limits.websocket_operations,
                limits.http_connections,
                limits.flight_connections
            ]
            .into_iter()
            .all(|limit| limit > 0 && limit <= Semaphore::MAX_PERMITS)
                && !limits.delivery_idle.is_zero()
                && !limits.request_body_timeout.is_zero()
                && !limits.connection_header_timeout.is_zero()
                && !limits.connection_idle_timeout.is_zero()
                && std::time::Instant::now()
                    .checked_add(limits.connection_header_timeout)
                    .is_some()
                && std::time::Instant::now()
                    .checked_add(limits.connection_idle_timeout)
                    .is_some(),
            "ingress limits must be positive and within semaphore bounds"
        );
        self.state.requests = Arc::new(Semaphore::new(limits.requests));
        self.state.request_capacity = limits.requests;
        self.state.cursor_requests = Arc::new(Semaphore::new(limits.cursor_requests));
        self.state.cursor_capacity = limits.cursor_requests;
        self.state.admin_requests = Arc::new(Semaphore::new(limits.admin_requests));
        self.state.ui_requests = Arc::new(Semaphore::new(limits.ui_requests));
        self.state.event_streams = Arc::new(Semaphore::new(limits.event_streams));
        self.state.websocket_connections = Arc::new(Semaphore::new(limits.websocket_connections));
        self.state.websocket_operations = limits.websocket_operations;
        self.state.delivery_idle = limits.delivery_idle;
        self.state.request_body_timeout = limits.request_body_timeout;
        self.limits = limits;
        Ok(self)
    }

    /// Allow additional comma-separated HTTP(S) origins for GraphQL WebSockets.
    /// The same origin is allowed automatically, as are clients without an Origin header.
    pub fn with_websocket_origins(mut self, origins: &str) -> Result<Self> {
        self.state.websocket_origins = Arc::new(
            origins
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(|value| {
                    let url = url::Url::parse(value).context("invalid WebSocket Origin")?;
                    ensure!(
                        matches!(url.scheme(), "http" | "https")
                            && url.host_str().is_some()
                            && url.path() == "/"
                            && url.username().is_empty()
                            && url.password().is_none()
                            && url.query().is_none()
                            && url.fragment().is_none(),
                        "WebSocket Origins must be HTTP or HTTPS origins"
                    );
                    Ok(url.origin().ascii_serialization())
                })
                .collect::<Result<Vec<_>>>()?,
        );
        Ok(self)
    }

    #[cfg(feature = "monitor")]
    /// Expose the supplied backend monitor's advisory fleet observations.
    pub fn with_backend_monitor(mut self, monitor: Arc<BackendMonitor>) -> Self {
        self.backend_monitor = Some(monitor);
        self
    }

    fn routes(&self) -> Router {
        let router = http::router(self.state.clone());
        #[cfg(feature = "monitor")]
        let router = match &self.backend_monitor {
            Some(monitor) => router.merge(monitor.clone().router()),
            None => router,
        };
        router
    }

    /// Build an Axum router containing the API routes and ingress request limits.
    /// Static file serving and connection limits are installed by [`Self::serve`].
    pub fn http_router(&self) -> Router {
        self.routes().layer(middleware::from_fn_with_state(
            self.state.clone(),
            limit_http,
        ))
    }

    /// Check for admitted ingress submission or cursor delivery work during drain.
    pub fn work_in_flight(&self) -> bool {
        let limits = &self.state;
        limits.requests.available_permits() < limits.request_capacity
            || limits.cursor_requests.available_permits() < limits.cursor_capacity
    }

    /// Bind and serve the HTTP and Flight listeners until the close token is cancelled.
    ///
    /// Callers coordinate backend drain before cancelling the token. Listener
    /// setup or server failures are returned to the caller.
    pub async fn serve(&self, config: ListenerConfig, close: CancellationToken) -> Result<()> {
        let listener = connection::DeadlineListener::new(
            TcpListener::bind(config.http)
                .await
                .context("bind HTTP listener")?,
            self.limits.http_connections,
            self.limits.connection_header_timeout,
            self.limits.connection_idle_timeout,
            "http",
        );
        let mut flight_listener = connection::DeadlineListener::new(
            TcpListener::bind(config.flight)
                .await
                .context("bind Flight listener")?,
            self.limits.flight_connections,
            self.limits.connection_header_timeout,
            self.limits.connection_idle_timeout,
            "flight",
        );
        let incoming = async_stream::stream! {
            loop {
                let (io, _) = axum::serve::Listener::accept(&mut flight_listener).await;
                yield Ok::<_, std::io::Error>(io);
            }
        };
        tracing::info!(http_addr = %config.http, flight_addr = %config.flight, "Probe listening");
        let router = self
            .routes()
            .fallback_service(ServeDir::new(config.ui_dir))
            .layer(middleware::from_fn_with_state(
                self.state.clone(),
                limit_http,
            ));
        let http = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<connection::ConnectionInfo>(),
        )
        .with_graceful_shutdown(close.clone().cancelled_owned());
        let flight = tonic::transport::Server::builder()
            .layer(connection::FlightConnectionLayer::new(
                self.state.delivery_idle,
                self.state.request_body_timeout,
            ))
            .add_service(FlightServiceServer::new(flight::Flight::with_limits(
                self.state.queries.clone(),
                self.state.requests.clone(),
                self.state.cursor_requests.clone(),
                self.state.budget.clone(),
                self.state.delivery_idle,
            )))
            .serve_with_incoming_shutdown(incoming, close.cancelled_owned());
        tokio::try_join!(async { http.await.context("HTTP server") }, async {
            flight.await.context("Flight server")
        },)?;
        Ok(())
    }
}

async fn limit_http(
    State(state): State<IngressState>,
    mut request: Request,
    next: Next,
) -> Response {
    use futures::StreamExt;
    let connection = request
        .extensions()
        .get::<ConnectInfo<connection::ConnectionInfo>>()
        .map(|info| info.0.clone());
    let connection_request = connection
        .as_ref()
        .map(connection::ConnectionInfo::begin_request);
    if let Some(info) = &connection {
        request.extensions_mut().insert(ConnectInfo(info.peer));
    }
    let path = request.uri().path();
    if path == "/health" {
        return next.run(request).await;
    }
    let sensitive = path == "/graphql"
        || path.starts_with("/v1/query")
        || path.starts_with("/v1/queries/")
        || path.starts_with("/v1/cursors/")
        || path.starts_with("/v1/admin");
    let idle = state.delivery_idle;
    let requests = if request.method() == axum::http::Method::POST
        && path.starts_with("/v1/admin/queries/")
        && path.ends_with("/cancel")
    {
        state.control_requests
    } else if path.starts_with("/v1/cursors/") {
        state.cursor_requests
    } else if path == "/v1/admin/events" {
        state.event_streams
    } else if (path == "/graphql" && request.method() == axum::http::Method::POST)
        || path == "/v1/query"
    {
        state.requests
    } else if path == "/docs"
        || path.starts_with("/docs/")
        || request
            .extensions()
            .get::<axum::extract::MatchedPath>()
            .is_none()
    {
        state.ui_requests
    } else {
        state.admin_requests
    };
    let Ok(permit) = requests.try_acquire_owned() else {
        let kind = if request.method() == axum::http::Method::POST
            && matches!(path, "/v1/query" | "/graphql")
        {
            IngressRequestKind::Submission
        } else if request.method() == axum::http::Method::GET && path.starts_with("/v1/cursors/") {
            IngressRequestKind::Cursor
        } else {
            IngressRequestKind::Other
        };
        state.queries.ingress_rejected(
            kind,
            if path == "/graphql" {
                "graphql"
            } else {
                "http"
            },
        );
        return failure(
            StatusCode::TOO_MANY_REQUESTS,
            "ingress request capacity exhausted",
        );
    };
    let request = if matches!(
        *request.method(),
        axum::http::Method::POST
            | axum::http::Method::PUT
            | axum::http::Method::PATCH
            | axum::http::Method::DELETE
    ) {
        let (parts, body) = request.into_parts();
        let bytes = match tokio::time::timeout(
            state.request_body_timeout,
            axum::body::to_bytes(body, 2 * 1024 * 1024),
        )
        .await
        {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(_)) => {
                return failure(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request body exceeds limit or could not be read",
                );
            }
            Err(_) => {
                return failure(
                    StatusCode::REQUEST_TIMEOUT,
                    "request body deadline exceeded",
                );
            }
        };
        Request::from_parts(parts, Body::from(bytes))
    } else {
        request
    };
    let mut response = next.run(request).await;
    if response.status() == StatusCode::SWITCHING_PROTOCOLS
        && let Some(connection) = &connection
    {
        connection.upgraded();
    }
    if sensitive {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    }
    let (parts, body) = response.into_parts();
    let stream = async_stream::stream! {
        let _permit = permit;
        let _connection_request = connection_request;
        let mut body = body.into_data_stream();
        while let Some(frame) = body.next().await {
            yield frame;
        }
    };
    // Every response holding an ingress permit must release it if the peer
    // stops polling, including administrative responses and SSE subscribers.
    let body = Body::from_stream(idle_stream::IdleStream::new(
        stream,
        idle,
        connection.map(|info| info.abort),
        || {
            Err(axum::Error::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "HTTP response delivery idle deadline exceeded",
            )))
        },
    ));
    Response::from_parts(parts, body)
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
    .with_trace_headers(
        headers
            .get("traceparent")
            .and_then(|value| value.to_str().ok()),
        headers
            .get("tracestate")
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
