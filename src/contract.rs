//! Inbound service ports. These types contain Arrow batches and request data,
//! with no dependency on a transport server, query engine, or catalog SDK.

use std::{collections::HashMap, net::SocketAddr, pin::Pin};

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use async_trait::async_trait;
use futures::Stream;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct QueryRequest {
    pub catalog: String,
    pub database: String,
    pub sql: String,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct QueryClient {
    pub remote_addr: Option<String>,
    pub client_id: Option<String>,
    pub user_agent: Option<String>,
}

impl QueryClient {
    pub fn new(
        peer: Option<SocketAddr>,
        client_id: Option<&str>,
        user_agent: Option<&str>,
    ) -> Self {
        Self {
            remote_addr: peer.map(|address| address.to_string()),
            client_id: client_id.map(|value| value.chars().take(256).collect()),
            user_agent: user_agent.map(|value| value.chars().take(512).collect()),
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryChannel {
    Http,
    Graphql,
    GraphqlSubscription,
    Flight,
}

impl DeliveryChannel {
    pub const ALL: [Self; 4] = [
        Self::Http,
        Self::Graphql,
        Self::GraphqlSubscription,
        Self::Flight,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Graphql => "graphql",
            Self::GraphqlSubscription => "graphql_subscription",
            Self::Flight => "flight",
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct QueryCall {
    pub request: QueryRequest,
    pub origin: DeliveryChannel,
    pub client: QueryClient,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PreviewEncoding {
    Json,
    Arrow,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    InvalidArgument,
    InvalidPayload,
    ResourceExhausted,
    CursorCapacity,
    Unavailable,
    DeadlineExceeded,
    Cancelled,
    NotFound,
    Conflict,
    Upstream,
    Unsupported,
    Internal,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ServiceError {
    pub kind: ErrorKind,
    pub message: String,
}

impl ServiceError {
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

pub type ServiceResult<T> = Result<T, ServiceError>;

/// One consumer owns the stream. Dropping the source releases or cancels its
/// upstream work. Delivery is attributed only after the ingress has encoded it.
#[async_trait]
pub trait BatchSource: Send {
    async fn next(&mut self) -> Option<ServiceResult<RecordBatch>>;
    fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize);
}

pub struct QueryBatches {
    pub query_id: String,
    pub engine_id: usize,
    pub engine_uuid: Uuid,
    pub backend_uuid: Uuid,
    pub schema: SchemaRef,
    pub source: Box<dyn BatchSource>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryIdentity {
    pub query_id: String,
    pub engine_id: usize,
    pub engine_uuid: Uuid,
    pub backend_uuid: Uuid,
}

impl QueryBatches {
    pub fn identity(&self) -> QueryIdentity {
        QueryIdentity {
            query_id: self.query_id.clone(),
            engine_id: self.engine_id,
            engine_uuid: self.engine_uuid,
            backend_uuid: self.backend_uuid,
        }
    }
}

/// The token is opaque to the protocols. HTTP and Flight must publish and
/// redeem the same identifier, including when a different protocol claims it.
pub struct QueryCursor {
    pub token: String,
    pub schema: SchemaRef,
    pub identity: QueryIdentity,
}

pub enum QueryPreview {
    Inline(QueryBatches),
    Cursor(QueryCursor),
}

#[async_trait]
pub trait QueryService: Send + Sync {
    async fn preview(
        &self,
        call: QueryCall,
        encoding: PreviewEncoding,
    ) -> ServiceResult<QueryPreview>;
    async fn stream(&self, call: QueryCall) -> ServiceResult<QueryBatches>;
    async fn open_cursor(&self, call: QueryCall) -> ServiceResult<QueryCursor>;
    async fn claim_cursor(&self, token: &str) -> ServiceResult<QueryBatches>;
    async fn schema(&self, call: QueryCall) -> ServiceResult<SchemaRef>;
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogKind {
    Rest,
    Glue,
}

impl CatalogKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rest => "rest",
            Self::Glue => "glue",
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogConfig {
    pub name: String,
    pub kind: CatalogKind,
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

#[derive(Deserialize, Serialize)]
pub struct CatalogSummary {
    pub name: String,
    pub kind: String,
    pub source: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CreateDatabase {
    pub name: String,
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub enum TableRequest {
    Create(CreateTable),
    Register(RegisterTable),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTable {
    pub name: String,
    pub schema: Value,
    pub location: Option<String>,
    pub partition_spec: Option<Value>,
    pub sort_order: Option<Value>,
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterTable {
    pub name: String,
    pub metadata_location: String,
}

#[async_trait]
pub trait CatalogService: Send + Sync {
    async fn catalogs(&self) -> ServiceResult<Vec<CatalogSummary>>;
    async fn add_catalog(&self, config: CatalogConfig) -> ServiceResult<CatalogSummary>;
    async fn databases(&self, catalog: &str) -> ServiceResult<Vec<String>>;
    async fn add_database(&self, catalog: &str, request: CreateDatabase) -> ServiceResult<()>;
    async fn tables(&self, catalog: &str, database: &str) -> ServiceResult<Vec<String>>;
    async fn add_table(
        &self,
        catalog: &str,
        database: &str,
        request: TableRequest,
    ) -> ServiceResult<String>;
}

pub enum AdminEvent {
    Snapshot(Value),
    Activity(Value),
    Resync(Value),
}

pub type AdminEvents = Pin<Box<dyn Stream<Item = AdminEvent> + Send>>;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum EngineKind {
    #[serde(rename = "datafusion")]
    DataFusion,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EngineSaturationReason {
    Concurrency,
    Memory,
    Cpu,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    RoundRobin,
    LeastUsed,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SaturationPolicy {
    #[default]
    Queue,
    Reject,
    QueueWithDeadline,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct AdmissionLoad {
    pub enabled: bool,
    pub saturation_policy: SaturationPolicy,
    pub saturated_engines: usize,
    pub sampling_engines: usize,
    pub queue_deadline_ms: u128,
    pub queued: usize,
    pub queue_capacity: usize,
    pub queue_backend: String,
    pub concurrency_per_engine: usize,
    pub cpu_threshold: f64,
    pub memory_threshold: f64,
    pub rejected: u64,
}

/// Current resource state of one engine, identified for its lifetime by `uuid`.
#[derive(Debug, Deserialize, Serialize)]
pub struct EngineLoad {
    pub id: usize,
    pub uuid: Uuid,
    pub kind: EngineKind,
    pub active_queries: usize,
    pub total_queries: u64,
    pub concurrency_limit: usize,
    pub target_partitions: usize,
    pub batch_size: usize,
    pub memory_reserved_bytes: usize,
    pub memory_limit_bytes: usize,
    pub memory_utilization: f64,
    pub memory_threshold: f64,
    pub cpu_threads: usize,
    pub cpu_sampled_threads: usize,
    pub cpu_seconds: f64,
    pub cpu_utilization: Option<f64>,
    pub cpu_threshold: f64,
    pub resource_pressure: f64,
    pub awaiting_cpu_sample: bool,
    pub saturation: f64,
    pub saturated: bool,
    pub saturation_reasons: Vec<EngineSaturationReason>,
    pub accepting_queries: bool,
    #[serde(default)]
    pub buffered_result_bytes: u64,
    #[serde(default)]
    pub storage: EngineStorageLoad,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct CacheLoad {
    pub bytes: u64,
    pub limit_bytes: u64,
    pub entries: u64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct EngineStorageLoad {
    pub metadata_cache: CacheLoad,
    pub statistics_cache: CacheLoad,
    pub file_list_cache: CacheLoad,
    pub spilling_enabled: bool,
    pub spill_bytes: u64,
    pub spill_limit_bytes: u64,
    pub spill_files: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResourceScope {
    Cgroup,
    ParentCgroup,
    Host,
    CpuAffinity,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct CpuLoad {
    pub scope: ResourceScope,
    pub used_cores: f64,
    pub limit_cores: f64,
    pub utilization: f64,
    pub throttled_period_fraction: Option<f64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct MemoryLoad {
    pub scope: ResourceScope,
    pub used_bytes: u64,
    pub pressure_bytes: u64,
    pub limit_bytes: u64,
    pub utilization: f64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct ProcessMemoryLoad {
    pub rss_bytes: Option<u64>,
    pub peak_rss_bytes: Option<u64>,
    pub anonymous_rss_bytes: Option<u64>,
    pub file_rss_bytes: Option<u64>,
    pub shared_rss_bytes: Option<u64>,
    pub swap_bytes: Option<u64>,
    pub private_committed_bytes: Option<u64>,
    pub rust_heap_live_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct CgroupMemoryLoad {
    pub current_bytes: Option<u64>,
    pub limit_bytes: Option<u64>,
    pub anonymous_bytes: Option<u64>,
    pub file_cache_bytes: Option<u64>,
    pub inactive_file_bytes: Option<u64>,
    pub mapped_file_bytes: Option<u64>,
    pub shared_bytes: Option<u64>,
    pub kernel_bytes: Option<u64>,
}

/// Backend-level measurements take precedence over an individual engine's load.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct BackendResourceLoad {
    pub cpu: Option<CpuLoad>,
    pub memory: Option<MemoryLoad>,
    pub cpu_constraints: Vec<CpuLoad>,
    pub memory_constraints: Vec<MemoryLoad>,
    pub cpu_threshold: f64,
    pub memory_threshold: f64,
    pub cpu_headroom_cores: Option<f64>,
    pub memory_headroom_bytes: Option<u64>,
    pub process: ProcessMemoryLoad,
    pub cgroup: Option<CgroupMemoryLoad>,
    pub datafusion_reserved_bytes: u64,
    pub datafusion_memory_limit_bytes: u64,
    pub buffered_result_bytes: u64,
    pub storage: EngineStorageLoad,
    pub saturated: bool,
    pub saturation_reasons: Vec<EngineSaturationReason>,
    pub accepting_queries: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct BackendCapacity {
    pub cpu_limit_cores: f64,
    pub cpu_used_cores: f64,
    pub memory_limit_bytes: u64,
    pub memory_used_bytes: u64,
}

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
    pub buckets: [u64; 16],
    pub sum_micros: u64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct WorkloadCounters {
    pub submitted: u64,
    pub admitted: u64,
    pub completed: u64,
    pub failed: u64,
    pub cancelled: u64,
    pub capacity_rejected: u64,
    pub unavailable_rejected: u64,
    pub rows: u64,
    pub batches: u64,
    pub arrow_bytes: u64,
    pub completed_rows: u64,
    pub completed_bytes: u64,
    #[serde(default)]
    pub query_mix: [u64; 32],
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct SlotLoad {
    pub planning: u64,
    pub execution: u64,
    pub cursor_wait: u64,
    pub delivery_wait: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct WorkloadTiming {
    pub admission_wait: LatencyHistogram,
    pub queue_wait: LatencyHistogram,
    pub slot_duration: LatencyHistogram,
    pub execution: LatencyHistogram,
    pub first_batch: LatencyHistogram,
    pub slot_micros: SlotLoad,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WorkloadLoad {
    pub counters: WorkloadCounters,
    pub active_slots: SlotLoad,
    pub timing: WorkloadTiming,
    pub latency_bounds_micros: [u64; 15],
}

#[derive(Debug, Deserialize, Serialize)]
pub struct EnginePoolLoad {
    pub backend_uuid: Uuid,
    pub draining: bool,
    pub policy: Policy,
    pub engines: Vec<EngineLoad>,
    pub admission: AdmissionLoad,
    pub capacity: Option<BackendCapacity>,
    #[serde(default)]
    pub resources: Option<BackendResourceLoad>,
    #[serde(default)]
    pub workload: Option<WorkloadLoad>,
}

#[async_trait]
pub trait AdminService: Send + Sync {
    async fn ready(&self) -> bool;
    async fn engines(&self) -> ServiceResult<EnginePoolLoad>;
    async fn engine(&self, uuid: Uuid) -> ServiceResult<EngineLoad>;
    async fn snapshot(&self) -> ServiceResult<Value>;
    async fn query_detail(&self, id: &str) -> ServiceResult<Value>;
    fn events(self: std::sync::Arc<Self>) -> AdminEvents;
}
