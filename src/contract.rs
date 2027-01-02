//! Inbound service ports. These types contain Arrow batches and request data,
//! with no dependency on a transport server, query engine, or catalog SDK.
//!
//! Implement [`QueryService`], [`CatalogService`], and [`AdminService`] to supply
//! an alternative backend. Preserve the single-consumer ownership and cursor
//! publication contracts across process boundaries. Transport adapters translate
//! [`ServiceError`] into the appropriate protocol status.

use std::{collections::HashMap, net::SocketAddr, pin::Pin};

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use async_trait::async_trait;
use futures::Stream;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Read-only SQL with a separately supplied catalog and database namespace.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct QueryRequest {
    /// Registered catalog name used as the default catalog for planning.
    pub catalog: String,
    /// Default database namespace within the catalog.
    pub database: String,
    /// Single read-only SQL statement.
    pub sql: String,
    /// Optional query-result cache policy shared across all query transports.
    #[serde(default)]
    pub cache: QueryCacheOptions,
}

/// Client-selected policy for exact-query result caching.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct QueryCacheOptions {
    /// On a miss, retain a successfully completed result for this many seconds.
    /// An omitted TTL permits existing cache hits without populating the cache.
    pub ttl_seconds: Option<u64>,
    /// Skip cache lookup and insertion, even when a matching result exists.
    #[serde(default)]
    pub bypass: bool,
}

/// Per-query outcome of the optional result cache population attempt.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheStatus {
    /// The caller did not request population and the query missed the cache.
    #[default]
    NotRequested,
    /// The caller explicitly skipped cache lookup and population.
    Bypassed,
    /// The query is replaying a completed cached result.
    Hit,
    /// The query may publish a manifest on successful iterator exhaustion.
    Pending,
    /// The complete result manifest was successfully published.
    Stored,
    /// The requested population was not completed.
    Rejected,
}

impl CacheStatus {
    /// Stable protocol metadata value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotRequested => "not_requested",
            Self::Bypassed => "bypassed",
            Self::Hit => "hit",
            Self::Pending => "pending",
            Self::Stored => "stored",
            Self::Rejected => "rejected",
        }
    }
}

/// Machine-readable cause of a rejected cache population attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheRejectionReason {
    /// The backend's cache is disabled.
    Disabled,
    /// The complete result exceeds the combined cache tier capacity.
    CapacityExhausted,
    /// An individual schema or batch entry exceeds the encoded entry ceiling.
    EntryTooLarge,
    /// The shared result workspace budget could not accommodate the capture.
    MemoryPressure,
    /// Native IPC serialization or the cache capture worker failed.
    EncodingFailed,
    /// Foyer could not retain every required entry until manifest publication.
    EvictedBeforeCompletion,
    /// The catalog namespace changed during the capture.
    CatalogChanged,
    /// Another execution already published a valid result for the same key.
    Superseded,
    /// The query failed or was rejected before successful execution.
    QueryFailed,
    /// Query execution was cancelled.
    Cancelled,
    /// The iterator was abandoned before successful exhaustion.
    IncompleteResult,
    /// A schema-only request does not materialize a result.
    SchemaOnly,
}

impl CacheRejectionReason {
    /// Stable protocol metadata value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::CapacityExhausted => "capacity_exhausted",
            Self::EntryTooLarge => "entry_too_large",
            Self::MemoryPressure => "memory_pressure",
            Self::EncodingFailed => "encoding_failed",
            Self::EvictedBeforeCompletion => "evicted_before_completion",
            Self::CatalogChanged => "catalog_changed",
            Self::Superseded => "superseded",
            Self::QueryFailed => "query_failed",
            Self::Cancelled => "cancelled",
            Self::IncompleteResult => "incomplete_result",
            Self::SchemaOnly => "schema_only",
        }
    }
}

/// Cache population status, independent of SQL execution and result delivery.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct CachePopulation {
    /// Current or terminal cache population outcome.
    pub status: CacheStatus,
    /// Present when population was rejected.
    pub reason: Option<CacheRejectionReason>,
    /// Original client-requested TTL, if supplied.
    pub requested_ttl_seconds: Option<u64>,
}

impl CachePopulation {
    /// Initial state before a cache lookup or execution is attempted.
    pub fn requested(options: QueryCacheOptions) -> Self {
        let status = if options.bypass {
            CacheStatus::Bypassed
        } else if options.ttl_seconds.is_some() {
            CacheStatus::Pending
        } else {
            CacheStatus::NotRequested
        };
        Self {
            status,
            reason: None,
            requested_ttl_seconds: options.ttl_seconds,
        }
    }

    /// Record rejection of a pending population attempt.
    pub fn reject(&mut self, reason: CacheRejectionReason) {
        if self.status == CacheStatus::Pending {
            self.status = CacheStatus::Rejected;
            self.reason = Some(reason);
        }
    }
}

/// Execution lifecycle reported by the query status endpoint and inspector.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryStatus {
    /// Request received by the backend.
    Received,
    /// Waiting for admission.
    Queued,
    /// Preparing the query plan.
    Planning,
    /// Producing or replaying result batches.
    Streaming,
    /// Waiting for a result cursor to be claimed.
    AwaitingCursor,
    /// Execution completed successfully.
    Completed,
    /// Execution failed.
    Failed,
    /// Execution was cancelled.
    Cancelled,
    /// Query was rejected before execution.
    Rejected,
}

/// Delivery lifecycle separate from execution and cache population.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    /// No result delivery was initiated.
    NotStarted,
    /// Delivery awaits the transport.
    Pending,
    /// Waiting for cursor redemption.
    AwaitingCursor,
    /// Result is being delivered.
    Streaming,
    /// Result delivery completed.
    Completed,
    /// Delivery ended before successful completion.
    Interrupted,
    /// The cursor was abandoned.
    Abandoned,
}

/// Lightweight client-visible status of an active or retained query.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct QueryProgress {
    /// Unique query identifier returned by every query transport.
    pub query_id: String,
    /// Current execution state.
    pub status: QueryStatus,
    /// Current result delivery state.
    pub delivery_status: DeliveryStatus,
    /// Independent cache population outcome.
    pub cache: CachePopulation,
}

/// Request attribution, fairness identity, and optional W3C trace propagation.
///
/// Client identifiers are caller-supplied labels in a trusted network.
#[derive(Clone, Default, Deserialize, Serialize)]
pub struct QueryClient {
    /// Observed peer address, including its port when known.
    pub remote_addr: Option<String>,
    /// Optional client-supplied fairness and inspection label.
    pub client_id: Option<String>,
    /// Optional bounded user-agent label.
    pub user_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional W3C trace parent header.
    pub traceparent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional W3C trace state header.
    pub tracestate: Option<String>,
}

impl QueryClient {
    /// Capture bounded client labels and the observed peer address.
    pub fn new(
        peer: Option<SocketAddr>,
        client_id: Option<&str>,
        user_agent: Option<&str>,
    ) -> Self {
        Self {
            remote_addr: peer.map(|address| address.to_string()),
            client_id: client_id.map(|value| value.chars().take(256).collect()),
            user_agent: user_agent.map(|value| value.chars().take(512).collect()),
            traceparent: None,
            tracestate: None,
        }
    }

    /// Attach bounded W3C trace headers for backend extraction.
    pub fn with_trace_headers(mut self, parent: Option<&str>, state: Option<&str>) -> Self {
        self.traceparent = parent.filter(|value| value.len() <= 512).map(str::to_owned);
        self.tracestate = state.filter(|value| value.len() <= 512).map(str::to_owned);
        self
    }

    /// Fairness identity for the trusted-network ingress, independent of peer port.
    pub fn admission_key(&self) -> String {
        if let Some(id) = self.client_id.as_deref().filter(|id| !id.is_empty()) {
            return format!("client:{id}");
        }
        if let Some(peer) = self
            .remote_addr
            .as_deref()
            .and_then(|peer| peer.parse::<SocketAddr>().ok())
        {
            return format!("peer:{}", peer.ip());
        }
        "anonymous".to_owned()
    }
}

/// Protocol attribution for query origin and result delivery.
#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryChannel {
    /// HTTP SQL and cursor delivery.
    Http,
    /// GraphQL query delivery.
    Graphql,
    /// GraphQL batch subscription delivery.
    GraphqlSubscription,
    /// Arrow Flight gRPC delivery.
    Flight,
}

impl DeliveryChannel {
    /// All supported result delivery channels.
    pub const ALL: [Self; 4] = [
        Self::Http,
        Self::Graphql,
        Self::GraphqlSubscription,
        Self::Flight,
    ];

    /// Stable transport label used by telemetry and the console.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Graphql => "graphql",
            Self::GraphqlSubscription => "graphql_subscription",
            Self::Flight => "flight",
        }
    }

    /// Separate telemetry label for schema-only planning work.
    pub fn schema_transport(self) -> &'static str {
        match self {
            Self::Http => "http_schema",
            Self::Graphql => "graphql_schema",
            Self::GraphqlSubscription => "graphql_subscription_schema",
            Self::Flight => "flight_schema",
        }
    }
}

/// A query request with its originating protocol and client attribution.
#[derive(Deserialize, Serialize)]
pub struct QueryCall {
    /// SQL and namespace selection.
    pub request: QueryRequest,
    /// Protocol submitting the query.
    pub origin: DeliveryChannel,
    /// Client attribution and trace context.
    pub client: QueryClient,
}

/// Encoding used to estimate the inline preview size before delivery.
#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PreviewEncoding {
    /// Canonical JSON row array.
    Json,
    /// Newline-delimited JSON rows.
    Ndjson,
    /// Native Arrow IPC.
    Arrow,
}

/// Stable error categories used to map backend failures to protocol statuses.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// Invalid query or request argument.
    InvalidArgument,
    /// Malformed or unsupported request payload.
    InvalidPayload,
    /// Configured resource or capacity limit reached.
    ResourceExhausted,
    /// Cursor registry capacity reached.
    CursorCapacity,
    /// Backend or dependency temporarily unavailable.
    Unavailable,
    /// Configured operation deadline exceeded.
    DeadlineExceeded,
    /// Operation cancelled by the caller or owner.
    Cancelled,
    /// Requested identifier or object does not exist.
    NotFound,
    /// Requested operation conflicts with existing state.
    Conflict,
    /// Failure reported by an upstream dependency.
    Upstream,
    /// Requested operation is unsupported.
    Unsupported,
    /// Unexpected internal error.
    Internal,
}

/// Transport-independent failure with a category and caller-facing message.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ServiceError {
    /// Machine-readable failure category.
    pub kind: ErrorKind,
    /// Human-readable description of the failure.
    pub message: String,
}

impl ServiceError {
    /// Construct a classified service failure.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ServiceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ServiceError {}

/// Result returned by a Probe service port.
pub type ServiceResult<T> = Result<T, ServiceError>;

/// One consumer owns the stream. Dropping the source releases or cancels its
/// upstream work. Delivery is attributed only after the ingress has encoded it.
#[async_trait]
pub trait BatchSource: Send {
    /// Pull the next Arrow batch. `None` indicates that the stream is exhausted.
    async fn next(&mut self) -> Option<ServiceResult<RecordBatch>>;
    /// Check for cancellation before publishing an encoded result.
    fn is_cancelled(&self) -> bool {
        false
    }
    /// Latest per-query cache outcome when the backend can update it in place.
    fn cache_population(&self) -> Option<CachePopulation> {
        None
    }
    /// Mark the beginning of delivery on the claiming protocol.
    fn begin_delivery(&mut self, _channel: DeliveryChannel) {}
    /// Record successfully emitted rows and batches once per delivered chunk.
    fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize);
    /// Mark successful exhaustion and delivery of the source.
    fn finish_delivery(&mut self, _channel: DeliveryChannel) {}
    /// Promote an untouched inline preview to a cursor without reexecuting SQL.
    async fn into_cursor(self: Box<Self>) -> ServiceResult<QueryCursor> {
        Err(ServiceError::new(
            ErrorKind::Unsupported,
            "inline cursor promotion is unavailable",
        ))
    }
}

/// An owned batch iterator with its immutable Arrow schema and execution identity.
pub struct QueryBatches {
    /// Unique identity of the submitted query.
    pub query_id: String,
    /// Zero-based position of its engine in the current backend pool.
    pub engine_id: Option<usize>,
    /// Lifetime identity of the assigned engine.
    pub engine_uuid: Option<Uuid>,
    /// Lifetime identity of the backend owning the execution.
    pub backend_uuid: Uuid,
    /// Whether the query was served from the shared result cache.
    pub cache_hit: bool,
    /// Cache population outcome when the batch iterator was opened.
    pub cache: CachePopulation,
    /// Native Arrow output schema, shared by the returned batches.
    pub schema: SchemaRef,
    /// Exclusive owner of the demand-driven batch iterator.
    pub source: Box<dyn BatchSource>,
}

/// Stable query and engine identifiers for the lifetime of an execution.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryIdentity {
    /// Unique identity of the submitted query.
    pub query_id: String,
    /// Zero-based engine position within the backend pool.
    pub engine_id: Option<usize>,
    /// Engine UUID, stable for the lifetime of that engine instance.
    pub engine_uuid: Option<Uuid>,
    /// Backend UUID, stable for the lifetime of that backend instance.
    pub backend_uuid: Uuid,
    /// Whether execution was satisfied by a cached result without an engine.
    #[serde(default)]
    pub cache_hit: bool,
    /// Cache population outcome at the time this identity was captured.
    #[serde(default)]
    pub cache: CachePopulation,
}

/// Output schema obtained by planning without executing the batch iterator.
pub struct QuerySchema {
    /// Native Arrow schema produced by logical planning.
    pub schema: SchemaRef,
    /// Identity of the schema-only planning operation.
    pub identity: QueryIdentity,
}

impl QueryBatches {
    /// Latest available cache population state for this result.
    pub fn cache_population(&self) -> CachePopulation {
        self.source.cache_population().unwrap_or(self.cache)
    }

    /// Copy the lightweight execution identity without consuming the source.
    pub fn identity(&self) -> QueryIdentity {
        QueryIdentity {
            query_id: self.query_id.clone(),
            engine_id: self.engine_id,
            engine_uuid: self.engine_uuid,
            backend_uuid: self.backend_uuid,
            cache_hit: self.cache_hit,
            cache: self.cache_population(),
        }
    }
}

/// The token is opaque to the protocols. HTTP and Flight must publish and
/// redeem the same identifier, including when a different protocol claims it.
pub struct QueryCursor {
    /// Opaque single-use token shared by HTTP and Flight.
    pub token: String,
    /// Native Arrow schema of the pending iterator.
    pub schema: SchemaRef,
    /// Identity of the original query execution.
    pub identity: QueryIdentity,
    /// Lease controlling cursor publication and rollback.
    pub publication: CursorPublication,
}

/// A newly issued cursor remains provisional until the ingress publishes its
/// ticket. Dropping the publication lease revokes the unpublished cursor.
pub struct CursorPublication {
    publish: Option<Box<dyn FnOnce() + Send>>,
    revoke: Option<Box<dyn FnOnce() + Send>>,
}

impl CursorPublication {
    /// Create a provisional lease with rollback on drop.
    pub fn new(revoke: impl FnOnce() + Send + 'static) -> Self {
        Self {
            publish: None,
            revoke: Some(Box::new(revoke)),
        }
    }

    /// Create a lease that starts cursor expiry on publication and revokes it
    /// if dropped before publication.
    pub fn with_publish(
        publish: impl FnOnce() + Send + 'static,
        revoke: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            publish: Some(Box::new(publish)),
            revoke: Some(Box::new(revoke)),
        }
    }

    /// Commit the publication after the transport has successfully emitted its ticket.
    pub fn publish(mut self) {
        self.revoke.take();
        if let Some(publish) = self.publish.take() {
            publish();
        }
    }
}

impl Drop for CursorPublication {
    fn drop(&mut self) {
        if let Some(revoke) = self.revoke.take() {
            revoke();
        }
    }
}

/// Buffered prefix and original stream eligible for an inline response.
///
/// The ingress must also account for envelope overhead before choosing inline
/// delivery. It may promote the untouched source to a cursor.
pub struct InlinePreview {
    /// Original iterator, including any buffered preview batches.
    pub batches: QueryBatches,
    /// Size of the canonical JSON rows array, including its brackets.
    pub json_rows_bytes: Option<usize>,
    /// Maximum intended inline response size in bytes, including envelope overhead.
    pub inline_bytes_limit: usize,
}

/// The backend's initial result delivery decision.
pub enum QueryPreview {
    /// Bounded preview eligible for inline delivery.
    Inline(InlinePreview),
    /// Provisional cursor for the original execution.
    Cursor(QueryCursor),
}

/// Ingress capacity rejection categories used by workload and scaling metrics.
#[derive(Clone, Copy)]
pub enum IngressRequestKind {
    /// New data-query submission.
    Submission,
    /// Cursor redemption.
    Cursor,
    /// Schema-only query planning request.
    Metadata,
    /// Other ingress requests.
    Other,
}

impl IngressRequestKind {
    /// Stable rejection category for telemetry.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Submission => "submission",
            Self::Cursor => "cursor",
            Self::Metadata => "metadata",
            Self::Other => "other",
        }
    }
}

/// Read-only execution and single-use result ownership boundary.
///
/// Implementations enforce their query policies and own admitted work until
/// its result source completes, is cancelled, or is dropped. A cursor token
/// must resolve to its original iterator regardless of the claiming protocol.
#[async_trait]
pub trait QueryService: Send + Sync {
    /// Attribute ingress rejections that occurred before backend admission.
    fn ingress_rejected(&self, _kind: IngressRequestKind, _transport: &'static str) {}
    /// Admit once and inspect a bounded prefix for the requested inline encoding.
    async fn preview(
        &self,
        call: QueryCall,
        encoding: PreviewEncoding,
    ) -> ServiceResult<QueryPreview>;
    /// Open a direct, demand-driven result stream.
    async fn stream(&self, call: QueryCall) -> ServiceResult<QueryBatches>;
    /// Issue a provisional cursor for the original query execution.
    async fn open_cursor(&self, call: QueryCall) -> ServiceResult<QueryCursor>;
    /// Atomically redeem a cursor at most once, transferring its result ownership.
    async fn claim_cursor(&self, token: &str) -> ServiceResult<QueryBatches>;
    /// Admit planning work and describe the output schema without producing rows.
    async fn schema(&self, call: QueryCall) -> ServiceResult<QuerySchema>;
    /// Inspect a query's execution, delivery, and cache outcome by its ID.
    async fn query_status(&self, _id: &str) -> ServiceResult<QueryProgress> {
        Err(ServiceError::new(
            ErrorKind::Unsupported,
            "query status is unavailable",
        ))
    }
}

/// Supported Iceberg catalog connection types.
#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogKind {
    /// Iceberg REST catalog.
    Rest,
    /// AWS Glue Iceberg catalog.
    Glue,
}

impl CatalogKind {
    /// Catalog type label used in configuration and diagnostics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rest => "rest",
            Self::Glue => "glue",
        }
    }
}

/// Named catalog connection with native catalog and storage properties.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogConfig {
    /// Unique registered catalog name.
    pub name: String,
    /// Iceberg catalog implementation.
    pub kind: CatalogKind,
    #[serde(default)]
    /// Native catalog and storage options, which may contain credentials.
    pub properties: HashMap<String, String>,
}

/// Catalog discovery response containing readiness and dependency health.
#[derive(Deserialize, Serialize)]
pub struct CatalogSummary {
    /// Registered name.
    pub name: String,
    /// Catalog implementation label.
    pub kind: String,
    /// Configuration source, such as boot or runtime registration.
    pub source: String,
    #[serde(default = "catalog_ready", skip_serializing_if = "catalog_is_ready")]
    /// Whether the catalog's clients are available for use.
    pub ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Metadata call circuit and concurrency state, when available.
    pub circuit: Option<CatalogCircuitLoad>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Object storage circuit and concurrency state, when available.
    pub storage_circuit: Option<CatalogCircuitLoad>,
}

/// Circuit breaker state and concurrent call capacity for a catalog dependency.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CatalogCircuitLoad {
    /// Circuit state: closed, open, or half-open.
    pub state: String,
    /// Consecutive qualifying failures.
    pub consecutive_failures: usize,
    /// Remaining cooldown in milliseconds, when the circuit is open.
    pub retry_after_ms: Option<u64>,
    /// Current calls holding a circuit permit.
    pub in_flight: usize,
    /// Configured concurrent-call ceiling.
    pub max_in_flight: usize,
    /// Consecutive qualifying failures required to open the circuit.
    pub failure_threshold: usize,
}

fn catalog_ready() -> bool {
    true
}
fn catalog_is_ready(ready: &bool) -> bool {
    *ready
}

/// Request to create an Iceberg namespace within an existing catalog.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CreateDatabase {
    /// Namespace name.
    pub name: String,
    #[serde(default)]
    /// Native namespace properties.
    pub properties: HashMap<String, String>,
}

/// Create a new empty table or register an existing Iceberg metadata file.
#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub enum TableRequest {
    /// Create a new table.
    Create(CreateTable),
    /// Register existing Iceberg metadata.
    Register(RegisterTable),
}

/// Native Iceberg table creation request using Iceberg schema JSON.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTable {
    /// New table name.
    pub name: String,
    /// Native Iceberg schema JSON.
    pub schema: Value,
    /// Optional table storage location.
    pub location: Option<String>,
    /// Optional native Iceberg partition specification.
    pub partition_spec: Option<Value>,
    /// Optional native Iceberg sort order.
    pub sort_order: Option<Value>,
    #[serde(default)]
    /// Native Iceberg table properties.
    pub properties: HashMap<String, String>,
}

/// Register an existing table at its Iceberg metadata location.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterTable {
    /// Name to register in the target namespace.
    pub name: String,
    /// URI of the existing Iceberg metadata JSON file.
    pub metadata_location: String,
}

/// Catalog discovery and management boundary, separate from SQL execution.
#[async_trait]
pub trait CatalogService: Send + Sync {
    /// List registered catalogs without exposing their connection secrets.
    async fn catalogs(&self) -> ServiceResult<Vec<CatalogSummary>>;
    /// Connect and register a named catalog.
    async fn add_catalog(&self, config: CatalogConfig) -> ServiceResult<CatalogSummary>;
    /// Remove a catalog from the service registry.
    async fn remove_catalog(&self, _catalog: &str) -> ServiceResult<()> {
        Err(ServiceError::new(
            ErrorKind::Unsupported,
            "catalog removal is not supported",
        ))
    }
    /// List database namespaces within a catalog.
    async fn databases(&self, catalog: &str) -> ServiceResult<Vec<String>>;
    /// Create a database namespace.
    async fn add_database(&self, catalog: &str, request: CreateDatabase) -> ServiceResult<()>;
    /// List tables in an existing namespace.
    async fn tables(&self, catalog: &str, database: &str) -> ServiceResult<Vec<String>>;
    /// Create or register a table and return its name.
    async fn add_table(
        &self,
        catalog: &str,
        database: &str,
        request: TableRequest,
    ) -> ServiceResult<String>;
}

/// Live admin console event. A resync replaces state after missed activity events.
pub enum AdminEvent {
    /// Full structured snapshot.
    Snapshot(Value),
    /// Incremental query flow event.
    Activity(Value),
    /// Full structured replacement state after missed events.
    Resync(Value),
    /// Shared, pre-serialized full snapshot.
    SnapshotText(std::sync::Arc<str>),
    /// Shared, pre-serialized resynchronization snapshot.
    ResyncText(std::sync::Arc<str>),
}

/// Owned asynchronous stream of admin observations.
pub type AdminEvents = Pin<Box<dyn Stream<Item = AdminEvent> + Send>>;

/// Runtime implementation advertised by an engine.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum EngineKind {
    #[serde(rename = "datafusion")]
    /// Apache DataFusion.
    DataFusion,
}

/// Capacity dimensions currently preventing admission.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EngineSaturationReason {
    /// Concurrent reservation ceiling reached.
    Concurrency,
    /// Memory pressure threshold reached.
    Memory,
    /// CPU pressure threshold reached.
    Cpu,
    /// Spill or filesystem pressure threshold reached.
    Disk,
}

/// Engine selection policy applied among engines eligible for admission.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    /// Rotate among eligible engines.
    RoundRobin,
    /// Prefer the eligible engine with the lowest resource pressure, breaking ties by active queries.
    LeastUsed,
}

/// Behavior when all eligible engine or backend resources are saturated.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SaturationPolicy {
    /// Wait in the bounded queue until eligible or cancelled.
    Queue,
    /// Reject immediately when no engine can accept the request.
    Reject,
    #[default]
    /// Wait in the bounded queue until eligible, cancelled, or the queue deadline expires.
    QueueWithDeadline,
}

/// Admission queue occupancy, limits, and cumulative rejection count.
#[derive(Debug, Deserialize, Serialize)]
pub struct AdmissionLoad {
    /// Whether saturation-based admission is enabled.
    pub enabled: bool,
    /// Behavior when resources are saturated.
    pub saturation_policy: SaturationPolicy,
    /// Number of engines currently at a saturation threshold.
    pub saturated_engines: usize,
    /// Number of engines temporarily awaiting a fresh CPU sample.
    pub sampling_engines: usize,
    /// Configured queue wait deadline, in milliseconds.
    pub queue_deadline_ms: u128,
    /// Current number of queued requests.
    pub queued: usize,
    /// Maximum number of pending queue entries in the backend.
    pub queue_capacity: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Independent queue ceiling per fairness identity, if reported.
    pub client_queue_capacity: Option<usize>,
    /// Admission provider label.
    pub queue_backend: String,
    /// Configured upper bound on concurrent engine reservations.
    pub concurrency_per_engine: usize,
    /// Engine CPU utilization threshold, as a fraction.
    pub cpu_threshold: f64,
    /// Engine memory utilization threshold, as a fraction.
    pub memory_threshold: f64,
    /// Cumulative admission rejections.
    pub rejected: u64,
}

/// Current resource state of one engine, identified for its lifetime by `uuid`.
#[derive(Debug, Deserialize, Serialize)]
pub struct EngineLoad {
    /// Zero-based engine position within its backend pool.
    pub id: usize,
    /// Random UUID identifying this engine instance until restart.
    pub uuid: Uuid,
    /// Engine implementation.
    pub kind: EngineKind,
    /// Current engine reservations, including demand waits while execution remains live.
    pub active_queries: usize,
    /// Cumulative admitted data queries on this engine.
    pub total_queries: u64,
    /// Configured concurrent reservation ceiling.
    pub concurrency_limit: usize,
    /// DataFusion session target partition count.
    pub target_partitions: usize,
    /// DataFusion session batch row target.
    pub batch_size: usize,
    /// Bytes reserved through the DataFusion memory pool.
    pub memory_reserved_bytes: usize,
    /// Configured native memory pool limit in bytes.
    pub memory_limit_bytes: usize,
    /// Native memory pool utilization as a fraction.
    pub memory_utilization: f64,
    /// Configured memory saturation threshold as a fraction.
    pub memory_threshold: f64,
    /// Configured engine runtime worker thread count.
    pub cpu_threads: usize,
    /// Worker threads included in the latest CPU measurement.
    pub cpu_sampled_threads: usize,
    /// Cumulative measured worker CPU time in seconds.
    pub cpu_seconds: f64,
    /// Sampled worker CPU utilization, or absent before a valid interval.
    pub cpu_utilization: Option<f64>,
    /// Configured CPU saturation threshold as a fraction.
    pub cpu_threshold: f64,
    /// Combined normalized resource pressure used for routing.
    pub resource_pressure: f64,
    /// Whether admission waits for a fresh CPU measurement.
    pub awaiting_cpu_sample: bool,
    /// Combined concurrency and resource saturation score.
    pub saturation: f64,
    /// Whether a resource or concurrency threshold is exceeded.
    pub saturated: bool,
    /// Currently triggered engine saturation dimensions.
    pub saturation_reasons: Vec<EngineSaturationReason>,
    /// Whether the engine is presently eligible for admission.
    pub accepting_queries: bool,
    #[serde(default)]
    /// Tracked bytes of retained result batches associated with the engine.
    pub buffered_result_bytes: u64,
    #[serde(default)]
    /// Native cache and spill metrics plus Iceberg I/O measurements.
    pub storage: EngineStorageLoad,
}

/// Current occupancy of one DataFusion cache.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct CacheLoad {
    /// Current measured cache occupancy in bytes.
    pub bytes: u64,
    /// Native cache size limit in bytes.
    pub limit_bytes: u64,
    /// Current cache entry count.
    pub entries: u64,
}

/// Cache, spill, and Iceberg storage I/O measurements.
///
/// Per-engine values and their pool aggregate use the same shape.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct EngineStorageLoad {
    /// DataFusion file metadata cache occupancy.
    pub metadata_cache: CacheLoad,
    /// DataFusion file statistics cache occupancy.
    pub statistics_cache: CacheLoad,
    /// DataFusion file listing cache occupancy.
    pub file_list_cache: CacheLoad,
    /// Whether native DataFusion spill storage is enabled.
    pub spilling_enabled: bool,
    /// Current measured native spill usage in bytes.
    pub spill_bytes: u64,
    /// Native logical spill quota in bytes.
    pub spill_limit_bytes: u64,
    /// Current native spill file count.
    pub spill_files: usize,
    #[serde(default)]
    /// Active storage calls holding I/O capacity.
    pub io_in_flight: usize,
    #[serde(default)]
    /// Configured concurrent storage operation limit.
    pub io_limit: usize,
    #[serde(default)]
    /// Storage operations waiting for admission.
    pub io_waiting: usize,
    #[serde(default)]
    /// Operations waiting on shared catalog or pool I/O capacity.
    pub io_shared_waiting: usize,
    #[serde(default)]
    /// Catalog storage circuits currently open.
    pub io_circuits_open: usize,
}

/// Shared spill filesystem capacity and the effective pool-wide spill budget.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct DiskLoad {
    /// Total spill filesystem capacity, when measurable.
    pub filesystem_capacity_bytes: Option<u64>,
    /// Available bytes on the shared spill filesystem, when measurable.
    pub filesystem_available_bytes: Option<u64>,
    /// Configured filesystem free-space reserve.
    pub minimum_free_bytes: u64,
    /// Effective pool-wide logical spill budget.
    pub spill_budget_bytes: u64,
    /// Remaining logical spill budget constrained by available filesystem space.
    pub spill_headroom_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional threshold used to stop new admissions before quota exhaustion.
    pub spill_admission_limit_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Remaining bytes before the pool spill admission threshold.
    pub spill_admission_headroom_bytes: Option<u64>,
    /// Whether shared disk pressure prevents admission.
    pub saturated: bool,
}

/// Resource constraint scope reported by the host or container sampler.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResourceScope {
    /// Current Linux control group.
    Cgroup,
    /// Ancestor Linux control group.
    ParentCgroup,
    /// Host-level constraint.
    Host,
    /// CPU affinity constraint.
    CpuAffinity,
}

/// CPU consumption measured over a sampling interval, expressed in cores.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct CpuLoad {
    /// Scope of the sampled CPU constraint.
    pub scope: ResourceScope,
    /// CPU time consumed per wall-second, in core equivalents.
    pub used_cores: f64,
    /// Effective available cores, including fractional quotas.
    pub limit_cores: f64,
    /// Measured CPU usage divided by the effective core limit.
    pub utilization: f64,
    /// Fraction of scheduler periods throttled, when available.
    pub throttled_period_fraction: Option<f64>,
}

/// Memory usage and admission pressure for a resource constraint.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct MemoryLoad {
    /// Scope of the sampled memory constraint.
    pub scope: ResourceScope,
    /// Reported total usage in bytes.
    pub used_bytes: u64,
    /// Usage used for saturation, accounting for reclaimable memory where available.
    pub pressure_bytes: u64,
    /// Effective memory limit in bytes.
    pub limit_bytes: u64,
    /// Pressure bytes divided by the effective memory limit.
    pub utilization: f64,
}

/// Process memory detail, with unavailable platform measurements represented by `None`.
///
/// RSS, allocator accounting, and other fields describe overlapping views of
/// the process and should not be added together.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct ProcessMemoryLoad {
    /// Resident set size in bytes.
    pub rss_bytes: Option<u64>,
    /// Peak resident set size in bytes.
    pub peak_rss_bytes: Option<u64>,
    /// Resident anonymous pages, when reported.
    pub anonymous_rss_bytes: Option<u64>,
    /// Resident file-backed pages, when reported.
    pub file_rss_bytes: Option<u64>,
    /// Resident shared pages, when reported.
    pub shared_rss_bytes: Option<u64>,
    /// Process swap usage, when reported.
    pub swap_bytes: Option<u64>,
    /// Private committed memory, when reported.
    pub private_committed_bytes: Option<u64>,
    /// Live allocations tracked by the optional Probe allocator.
    pub rust_heap_live_bytes: Option<u64>,
}

/// Linux control-group memory breakdown, including the filesystem page cache.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct CgroupMemoryLoad {
    /// Current cgroup-charged memory usage.
    pub current_bytes: Option<u64>,
    /// Configured cgroup memory limit, when finite.
    pub limit_bytes: Option<u64>,
    /// Charged anonymous memory.
    pub anonymous_bytes: Option<u64>,
    /// Charged file-backed cache memory.
    pub file_cache_bytes: Option<u64>,
    /// Inactive file-backed pages, used when estimating reclaimable memory.
    pub inactive_file_bytes: Option<u64>,
    /// Charged file-backed mapped memory.
    pub mapped_file_bytes: Option<u64>,
    /// Charged shared memory.
    pub shared_bytes: Option<u64>,
    /// Charged kernel memory.
    pub kernel_bytes: Option<u64>,
}

/// Backend-level measurements take precedence over an individual engine's load.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct BackendResourceLoad {
    /// Most constraining available backend CPU measurement.
    pub cpu: Option<CpuLoad>,
    /// Most constraining available backend memory measurement.
    pub memory: Option<MemoryLoad>,
    /// All observed CPU constraints and their scopes.
    pub cpu_constraints: Vec<CpuLoad>,
    /// All observed memory constraints and their scopes.
    pub memory_constraints: Vec<MemoryLoad>,
    /// Configured backend CPU saturation threshold.
    pub cpu_threshold: f64,
    /// Configured backend memory saturation threshold.
    pub memory_threshold: f64,
    /// Estimated remaining CPU headroom before the threshold.
    pub cpu_headroom_cores: Option<f64>,
    /// Estimated remaining memory headroom before the threshold.
    pub memory_headroom_bytes: Option<u64>,
    /// Process-level memory measurements.
    pub process: ProcessMemoryLoad,
    /// Optional cgroup-level memory breakdown.
    pub cgroup: Option<CgroupMemoryLoad>,
    /// Sum of native engine memory pool reservations.
    pub datafusion_reserved_bytes: u64,
    /// Sum of native engine memory pool limits.
    pub datafusion_memory_limit_bytes: u64,
    /// Sum of tracked retained result batch bytes across engines.
    pub buffered_result_bytes: u64,
    /// Aggregate engine cache, spill, and storage I/O measurements.
    pub storage: EngineStorageLoad,
    #[serde(default)]
    /// Optional shared filesystem and spill budget measurements.
    pub disk: Option<DiskLoad>,
    #[serde(default)]
    /// Optional identity used to avoid double-counting shared backend capacity.
    pub resource_domain: Option<String>,
    /// Whether a shared backend resource prevents admission.
    pub saturated: bool,
    /// Triggered shared resource saturation dimensions.
    pub saturation_reasons: Vec<EngineSaturationReason>,
    /// Whether the backend is currently eligible for admission.
    pub accepting_queries: bool,
}

/// Effective backend capacity and measured consumption for fleet aggregation.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct BackendCapacity {
    /// Effective CPU capacity in core equivalents.
    pub cpu_limit_cores: f64,
    /// Measured CPU usage in core equivalents.
    pub cpu_used_cores: f64,
    /// Effective memory capacity.
    pub memory_limit_bytes: u64,
    /// Measured memory usage at the effective backend memory constraint.
    pub memory_used_bytes: u64,
}

/// Upper bounds, in microseconds, of the finite workload histogram buckets.
pub const LATENCY_BOUNDS_MICROS: [u64; 15] = [
    1_000,
    5_000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    30_000_000,
    60_000_000,
    120_000_000,
];

/// Non-cumulative histogram buckets, with a final overflow bucket.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct LatencyHistogram {
    /// Counts in mutually exclusive intervals, including the final overflow bucket.
    pub buckets: [u64; 16],
    /// Cumulative duration of observations in microseconds.
    pub sum_micros: u64,
}

/// Cumulative data-query counters for the lifetime of the backend UUID.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct WorkloadCounters {
    /// Cumulative data-query submissions, including ingress capacity rejections.
    pub submitted: u64,
    /// Cumulative admitted data queries.
    pub admitted: u64,
    /// Cumulative successfully completed executions.
    pub completed: u64,
    /// Cumulative failed data queries.
    pub failed: u64,
    /// Cumulative cancelled data queries.
    pub cancelled: u64,
    /// Cumulative capacity-related query rejections.
    pub capacity_rejected: u64,
    /// Cumulative unavailable-related query rejections.
    pub unavailable_rejected: u64,
    #[serde(default)]
    /// Subset rejected by submission ingress capacity.
    pub ingress_query_rejected: u64,
    #[serde(default)]
    /// Cursor redemption requests rejected by ingress capacity.
    pub ingress_cursor_rejected: u64,
    #[serde(default)]
    /// Other requests rejected by ingress capacity.
    pub ingress_other_rejected: u64,
    #[serde(default)]
    /// Queries rejected because catalog capacity was busy.
    pub catalog_busy_rejected: u64,
    #[serde(default)]
    /// Queries rejected because a catalog was unavailable.
    pub catalog_unavailable_rejected: u64,
    /// Cumulative rows produced by execution.
    pub rows: u64,
    /// Cumulative native record batches produced by execution.
    pub batches: u64,
    /// Cumulative measured Arrow batch memory size.
    pub arrow_bytes: u64,
    /// Rows produced by successfully completed executions.
    pub completed_rows: u64,
    /// Arrow batch bytes produced by successfully completed executions.
    pub completed_bytes: u64,
    #[serde(default)]
    /// Cumulative stable SQL fingerprint bucket counts for workload comparison.
    pub query_mix: [u64; 32],
}

/// Engine reservations partitioned by their current or cumulative phase.
///
/// The containing field determines whether values represent live slot counts
/// or accumulated phase duration in microseconds.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct SlotLoad {
    /// Time or active reservations associated with planning.
    pub planning: u64,
    /// Time or active reservations associated with execution.
    pub execution: u64,
    /// Time or active reservations waiting for cursor redemption.
    pub cursor_wait: u64,
    /// Time or active reservations waiting for consumer demand.
    pub delivery_wait: u64,
}

/// Cumulative query latency histograms and reservation-phase durations.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct WorkloadTiming {
    /// Elapsed time from submission to admission.
    pub admission_wait: LatencyHistogram,
    /// Time spent waiting in the bounded admission queue.
    pub queue_wait: LatencyHistogram,
    /// Time an admitted data query holds its engine reservation.
    pub slot_duration: LatencyHistogram,
    /// Data-query execution duration.
    pub execution: LatencyHistogram,
    /// Time to the first produced batch.
    pub first_batch: LatencyHistogram,
    /// Cumulative microseconds spent in each reservation phase.
    pub slot_micros: SlotLoad,
}

/// Backend workload observations used to derive rolling rates and scaling advice.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WorkloadLoad {
    /// Cumulative data-query outcomes and production counters.
    pub counters: WorkloadCounters,
    /// Current reservation counts by lifecycle phase.
    pub active_slots: SlotLoad,
    /// Cumulative data-query timing observations.
    pub timing: WorkloadTiming,
    /// Finite histogram bucket boundaries for interpreting timing.
    pub latency_bounds_micros: [u64; 15],
    #[serde(default)]
    /// Independent schema-only workload observations.
    pub metadata: MetadataLoad,
}

/// Schema-only planning workload and admission outcomes, separate from result rows.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct MetadataLoad {
    /// Cumulative schema-only submissions.
    pub submitted: u64,
    /// Cumulative admitted schema-only operations.
    pub admitted: u64,
    /// Current admitted schema-only operations.
    pub active: u64,
    /// Current schema-only operations waiting in the queue.
    pub queued: u64,
    /// Cumulative successfully completed schema-only operations.
    pub completed: u64,
    /// Cumulative failed schema-only operations.
    pub failed: u64,
    /// Cumulative cancelled schema-only operations.
    pub cancelled: u64,
    /// Cumulative capacity-related schema-only rejections.
    pub capacity_rejected: u64,
    /// Cumulative unavailable-related schema-only rejections.
    pub unavailable_rejected: u64,
    /// Schema-only requests rejected at ingress capacity.
    pub ingress_rejected: u64,
    /// Schema-only requests rejected by catalog capacity.
    pub catalog_busy_rejected: u64,
    /// Schema-only requests rejected by catalog availability.
    pub catalog_unavailable_rejected: u64,
    /// Cumulative schema-only fingerprint bucket counts.
    pub query_mix: [u64; 32],
    /// Schema-only admission latency histogram.
    pub admission_wait: LatencyHistogram,
    /// Schema-only queue latency histogram.
    pub queue_wait: LatencyHistogram,
    /// Schema-only engine reservation duration histogram.
    pub slot_duration: LatencyHistogram,
}

/// Backend discovery snapshot with pool-wide measurements and per-engine detail.
#[derive(Debug, Deserialize, Serialize)]
pub struct EnginePoolLoad {
    /// Lifetime identity used for discovery and counter-reset detection.
    pub backend_uuid: Uuid,
    /// Whether new admission has stopped for graceful shutdown.
    pub draining: bool,
    /// Active engine selection policy.
    pub policy: Policy,
    /// Per-engine observations and their lifetime identifiers.
    pub engines: Vec<EngineLoad>,
    /// Aggregate admission state and capacity.
    pub admission: AdmissionLoad,
    /// Effective backend CPU and memory capacity, if available.
    pub capacity: Option<BackendCapacity>,
    #[serde(default)]
    /// Shared backend resource measurements and aggregate engine memory and disk detail.
    pub resources: Option<BackendResourceLoad>,
    #[serde(default)]
    /// Optional aggregate workload counters and histograms.
    pub workload: Option<WorkloadLoad>,
    #[serde(default)]
    /// Optional execution configuration fingerprint used to compare scaling observations.
    pub configuration_fingerprint: Option<String>,
}

#[cfg(feature = "embedded")]
pub(crate) fn stable_fingerprint(parts: &[&str]) -> u64 {
    let mut hash = 0xcbf29ce484222325_u64;
    for part in parts {
        for byte in (part.len() as u64)
            .to_le_bytes()
            .into_iter()
            .chain(part.bytes())
        {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
        }
    }
    hash
}

/// Backend readiness, engine discovery, cancellation, and administration telemetry.
#[async_trait]
pub trait AdminService: Send + Sync {
    /// Whether the backend is ready to accept new work.
    async fn ready(&self) -> bool;
    /// Aggregate pool state and advertised engine identities.
    async fn engines(&self) -> ServiceResult<EnginePoolLoad>;
    /// Resolve a single currently advertised engine by UUID.
    async fn engine(&self, uuid: Uuid) -> ServiceResult<EngineLoad>;
    /// Current complete console snapshot.
    async fn snapshot(&self) -> ServiceResult<Value>;
    /// Inspect one active or retained query by its execution identity.
    async fn query_detail(&self, id: &str) -> ServiceResult<Value>;
    /// Request cancellation of queued, executing, or pending result work.
    async fn cancel_query(&self, _id: &str) -> ServiceResult<()> {
        Err(ServiceError::new(
            ErrorKind::Unsupported,
            "query cancellation is unavailable",
        ))
    }
    /// Subscribe to live console state and activity with resynchronization support.
    fn events(self: std::sync::Arc<Self>) -> AdminEvents;
}
