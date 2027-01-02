//! In-process implementation. It owns query admission, engine reservations,
//! catalog clients, and the single-use cursor registry.
//!
//! [`LocalBackend`] implements all three service ports. Each admitted query
//! obtains a lease on one DataFusion engine, and the query worker only advances
//! its iterator when the consumer requests another batch. The same iterator can
//! be transferred to a pending cursor or directly to a protocol adapter.
//!
//! Schema-only requests consume planning capacity and report separate workload
//! counters. The snapshot sampler shares expensive observations across console
//! subscribers, while execution outcomes and admission counters update in place.

mod activity;
mod admin;
mod admission;
mod allocator;
mod capacity;
mod catalog;
mod catalog_circuit;
mod catalog_service;
mod engine;
mod engine_config;
mod engine_runtime;
mod iceberg_metadata;
mod iceberg_source;
mod profile;
mod query_cache;
mod query_tracing;
mod results;
mod storage_io;
mod storage_metrics;
#[cfg(test)]
mod tests;
mod workload;

use std::{sync::Arc, time::Duration};

use anyhow::{Result, ensure};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use tokio::sync::watch;
use tokio_util::task::AbortOnDropHandle;

use crate::contract::{
    BatchSource, CachePopulation, CacheRejectionReason, DeliveryChannel, ErrorKind,
    IngressRequestKind, InlinePreview, PreviewEncoding, QueryBatches, QueryCall, QueryCursor,
    QueryPreview, QueryProgress, QuerySchema, QueryService, ServiceError, ServiceResult,
};
use crate::limits::{ResultBudget, ResultLimits};

pub use activity::HistoryConfig;
pub use admission::{AdmissionQueue, AdmissionQueueConfig, QueueError, QueueTurn, RabbitMqConfig};
pub use allocator::TrackingAllocator;
pub use capacity::BackendResourceThresholds;
pub use catalog::{CatalogOperationsConfig, CatalogPaths};
pub use catalog_circuit::CatalogCircuitConfig;
pub use engine::{
    AdmissionConfig, EngineResources, Policy, QueryLimits, SaturationPolicy, SpillConfig,
};
pub use engine_config::DataFusionConfig;
pub use query_cache::QueryCacheConfig;
pub use storage_io::StorageIoConfig;

use catalog::Catalogs;
use engine::{AdmissionRejected, EnginePool, QueryStopped};
use query_cache::{CacheCapture, Lookup, QueryCache};
use results::{Batches, Cursors, Preview};

/// Boot-time configuration for the in-process backend.
pub struct LocalConfig {
    /// Identity advertised by this backend for its lifetime.
    pub backend_uuid: uuid::Uuid,
    /// Initial number of DataFusion engine instances in the pool.
    pub engine_count: usize,
    /// Policy for choosing among engines eligible for admission.
    pub routing: Policy,
    /// Admission queue, resource, spill, and execution limits.
    pub admission: AdmissionConfig,
    /// Native DataFusion session defaults and per-engine overrides.
    pub engine_config: DataFusionConfig,
    /// Boot and runtime catalog configuration and management limits.
    pub catalogs: CatalogPaths,
    /// Lifetime of an unclaimed cursor after successful ticket publication.
    pub cursor_ttl: Duration,
    /// Maximum number of pending cursors, including provisional ones.
    pub cursor_capacity: usize,
    /// Maximum number of rows considered for an inline preview.
    pub inline_rows: usize,
    /// Maximum bytes considered for an inline response, including its envelope.
    pub inline_bytes: usize,
    /// Shared batch, cursor, and encoding memory limits.
    pub result_limits: ResultLimits,
    /// Shared exact-query result cache capacity and TTL settings.
    pub query_cache: QueryCacheConfig,
    /// Completed query inspector history retention.
    pub history: HistoryConfig,
}

/// Embedded implementation of Probe's query, catalog, and administration ports.
///
/// The backend owns the engine pool and cursor registry. Share its
/// [`Self::result_budget`] with the ingress so delivery buffers participate in
/// the same memory accounting. Use [`Self::start_draining`] before closing
/// listeners to permit existing cursors and streams to complete.
///
/// # Example
///
/// Compose an Axum router using the embedded backend and shared result budget.
///
/// ```no_run
/// use std::{sync::Arc, time::Duration};
/// use probe::{
///     ingress::{AdminConfig, Ingress},
///     limits::ResultLimits,
///     local::{AdmissionConfig, CatalogPaths, DataFusionConfig, HistoryConfig,
///             LocalBackend, LocalConfig, Policy, QueryCacheConfig},
/// };
///
/// # async fn example() -> anyhow::Result<()> {
/// let backend = Arc::new(LocalBackend::new(LocalConfig {
///     backend_uuid: uuid::Uuid::new_v4(),
///     engine_count: 3,
///     routing: Policy::RoundRobin,
///     admission: AdmissionConfig::default(),
///     engine_config: DataFusionConfig::default(),
///     catalogs: CatalogPaths::default(),
///     cursor_ttl: Duration::from_secs(60),
///     cursor_capacity: 128,
///     inline_rows: 100,
///     inline_bytes: 1024 * 1024,
///     result_limits: ResultLimits::default(),
///     query_cache: QueryCacheConfig::default(),
///     history: HistoryConfig::default(),
/// }).await?);
///
/// let ingress = Ingress::new(
///     backend.clone(), backend.clone(), backend.clone(), AdminConfig::default(),
/// ).with_result_budget(backend.result_budget());
/// let router = ingress.http_router();
/// # let _ = router;
/// # Ok(())
/// # }
/// ```
pub struct LocalBackend {
    pool: Arc<EnginePool>,
    cursors: Arc<Cursors>,
    inline_rows: usize,
    inline_bytes: usize,
    result_budget: Arc<ResultBudget>,
    query_cache: Option<Arc<QueryCache>>,
    snapshots: watch::Receiver<Arc<str>>,
    _sampler: AbortOnDropHandle<()>,
}

impl LocalBackend {
    /// Validate the boot configuration, connect catalog clients, initialize the
    /// engine pool, and start periodic maintenance and resource sampling.
    pub async fn new(config: LocalConfig) -> Result<Self> {
        ensure!(
            !config.cursor_ttl.is_zero()
                && std::time::Instant::now()
                    .checked_add(config.cursor_ttl)
                    .is_some()
                && config.cursor_capacity > 0,
            "cursor TTL and capacity must be positive"
        );
        let budget = ResultBudget::new(config.result_limits)?;
        let query_cache = QueryCache::new(config.query_cache, &budget).await?;
        Ok(Self::with_pool_cache(
            EnginePool::new_with_history(
                config.backend_uuid,
                config.engine_count,
                config.routing,
                Catalogs::load(config.catalogs)?,
                config.engine_config,
                config.admission,
                config.history,
            )
            .await?,
            Cursors::new(config.cursor_ttl, config.cursor_capacity),
            config.inline_rows,
            config.inline_bytes,
            budget,
            query_cache,
        ))
    }

    #[cfg(test)]
    fn with_pool(
        pool: EnginePool,
        cursors: Cursors,
        inline_rows: usize,
        inline_bytes: usize,
    ) -> Self {
        Self::with_pool_budget(
            pool,
            cursors,
            inline_rows,
            inline_bytes,
            ResultBudget::new(ResultLimits::default()).unwrap(),
        )
    }

    #[cfg(test)]
    fn with_pool_budget(
        pool: EnginePool,
        cursors: Cursors,
        inline_rows: usize,
        inline_bytes: usize,
        result_budget: Arc<ResultBudget>,
    ) -> Self {
        Self::with_pool_cache(
            pool,
            cursors,
            inline_rows,
            inline_bytes,
            result_budget,
            None,
        )
    }

    fn with_pool_cache(
        pool: EnginePool,
        cursors: Cursors,
        inline_rows: usize,
        inline_bytes: usize,
        result_budget: Arc<ResultBudget>,
        query_cache: Option<Arc<QueryCache>>,
    ) -> Self {
        let pool = Arc::new(pool);
        let cursors = Arc::new(cursors);
        let (publisher, snapshots) = watch::channel(Arc::<str>::from(
            admin::snapshot(&pool, &cursors, &result_budget, query_cache.as_deref()).to_string(),
        ));
        let sampler = AbortOnDropHandle::new(tokio::spawn({
            let pool = pool.clone();
            let cursors = cursors.clone();
            let result_budget = result_budget.clone();
            let query_cache = query_cache.clone();
            async move {
                let mut interval = tokio::time::interval(Duration::from_millis(250));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut last = tokio::time::Instant::now();
                loop {
                    tokio::select! {
                        _ = interval.tick() => {
                            cursors.expire();
                            if let Some(cache) = &query_cache { cache.reap(); }
                            pool.sample_resources();
                        }
                        _ = pool.snapshot_changed() => {}
                    }
                    // Execution counters update immediately; expensive console snapshots
                    // are shared, coalesced, and unnecessary without an observer.
                    if publisher.receiver_count() <= 1 {
                        continue;
                    }
                    tokio::time::sleep_until(last + Duration::from_millis(100)).await;
                    publisher.send_replace(Arc::<str>::from(
                        admin::snapshot(&pool, &cursors, &result_budget, query_cache.as_deref())
                            .to_string(),
                    ));
                    last = tokio::time::Instant::now();
                }
            }
        }));
        Self {
            pool,
            cursors,
            inline_rows,
            inline_bytes,
            result_budget,
            query_cache,
            snapshots,
            _sampler: sampler,
        }
    }

    /// Obtain the shared memory budget for the backend and protocol adapters.
    pub fn result_budget(&self) -> Arc<ResultBudget> {
        self.result_budget.clone()
    }

    /// Refresh resource measurements and expire unclaimed cursors on demand.
    /// The backend also performs this maintenance automatically.
    pub fn maintain(&self) {
        self.cursors.expire();
        if let Some(cache) = &self.query_cache {
            cache.reap();
        }
        self.pool.sample_resources();
    }

    /// Stop new query admission and catalog writes, allowing admitted work to finish.
    pub fn start_draining(&self) {
        self.pool.start_draining();
    }

    /// Wait for active engine reservations to be released.
    /// Check pending cursors and catalog writes separately when draining.
    pub async fn wait_for_idle(&self) {
        self.pool.wait_for_idle().await;
    }

    /// Whether an unclaimed or provisional cursor is still retained.
    pub fn has_pending_cursors(&self) -> bool {
        self.cursors.pending() != 0
    }

    /// Whether a catalog management mutation is still in progress.
    pub fn has_pending_catalog_writes(&self) -> bool {
        self.pool.catalogs().active_writes() != 0
    }

    /// Cancel active queries and discard pending cursor ownership during forced drain.
    pub fn cancel_running(&self) {
        self.pool.cancel_running();
        self.cursors.clear();
    }

    async fn execute(&self, call: QueryCall) -> ServiceResult<Batches> {
        let mut population = CachePopulation::requested(call.request.cache);
        let capture_ticket = if let Some(cache) = &self.query_cache {
            match cache.lookup(&call.request, &self.result_budget).await? {
                Lookup::Hit(reader) => {
                    let (trace, backend_uuid, shutdown) = self
                        .pool
                        .begin_cached_query(call)
                        .map_err(|error| query_error(error, ErrorKind::InvalidArgument))?;
                    return Ok(Batches::cached(
                        reader,
                        trace,
                        backend_uuid,
                        shutdown,
                        self.result_budget.clone(),
                    ));
                }
                Lookup::Miss(ticket) => Some((cache.clone(), ticket)),
                Lookup::Bypass => None,
            }
        } else {
            population.reject(CacheRejectionReason::Disabled);
            None
        };
        let stream = self
            .pool
            .execute(call.request, call.origin.as_str(), call.client, population)
            .await
            .map_err(|error| query_error(error, ErrorKind::InvalidArgument))?;
        let capture = capture_ticket.and_then(|(cache, ticket)| {
            let trace = stream.cache_trace()?;
            CacheCapture::new(
                cache,
                ticket,
                &stream.schema(),
                self.result_budget.clone(),
                Some(trace),
            )
        });
        Ok(Batches::new(stream, self.result_budget.clone()).with_capture(capture))
    }

    fn invalidate_query_cache(&self) {
        if let Some(cache) = &self.query_cache {
            cache.invalidate();
        }
    }

    fn query_batches(&self, batches: Batches) -> QueryBatches {
        LocalBatchSource::build(batches, self.cursors.clone())
    }
}

fn issue_cursor(cursors: &Arc<Cursors>, batches: Batches) -> ServiceResult<QueryCursor> {
    let schema = batches.schema();
    let identity = batches.identity();
    let token = cursors
        .insert(batches)
        .map_err(|error| query_error(error, ErrorKind::CursorCapacity))?;
    let publish_cursors = cursors.clone();
    let revoke_cursors = cursors.clone();
    let publish_token = token.clone();
    let revoke_token = token.clone();
    Ok(QueryCursor {
        token,
        schema,
        identity,
        publication: crate::contract::CursorPublication::with_publish(
            move || publish_cursors.publish(&publish_token),
            move || revoke_cursors.revoke(&revoke_token),
        ),
    })
}

#[async_trait]
impl QueryService for LocalBackend {
    fn ingress_rejected(&self, kind: IngressRequestKind, transport: &'static str) {
        self.pool.ingress_rejected(kind, transport);
    }
    async fn preview(
        &self,
        call: QueryCall,
        encoding: PreviewEncoding,
    ) -> ServiceResult<QueryPreview> {
        let preview = self
            .execute(call)
            .await?
            .preview(self.inline_rows, self.inline_bytes, encoding)
            .await
            .map_err(|error| query_error(error, ErrorKind::InvalidArgument))?;
        match preview {
            Preview::Inline(batches, json_rows_bytes) => Ok(QueryPreview::Inline(InlinePreview {
                batches: self.query_batches(batches),
                json_rows_bytes,
                inline_bytes_limit: self
                    .inline_bytes
                    .min(self.result_budget.limits.encoded_bytes),
            })),
            Preview::Cursor(batches) => {
                issue_cursor(&self.cursors, batches).map(QueryPreview::Cursor)
            }
        }
    }

    async fn stream(&self, call: QueryCall) -> ServiceResult<QueryBatches> {
        self.execute(call)
            .await
            .map(|batches| self.query_batches(batches))
    }

    async fn open_cursor(&self, call: QueryCall) -> ServiceResult<QueryCursor> {
        issue_cursor(&self.cursors, self.execute(call).await?)
    }

    async fn claim_cursor(&self, token: &str) -> ServiceResult<QueryBatches> {
        self.cursors
            .take(token)
            .map(|batches| self.query_batches(batches))
            .ok_or_else(|| {
                ServiceError::new(
                    ErrorKind::NotFound,
                    "cursor missing, expired, or already consumed",
                )
            })
    }

    async fn schema(&self, call: QueryCall) -> ServiceResult<QuerySchema> {
        self.pool
            .schema(call.request, call.client, call.origin)
            .await
            .map_err(|error| query_error(error, ErrorKind::InvalidArgument))
    }

    async fn query_status(&self, id: &str) -> ServiceResult<QueryProgress> {
        self.pool.query_status(id).ok_or_else(|| {
            ServiceError::new(ErrorKind::NotFound, "query status is no longer available")
        })
    }
}

struct LocalBatchSource {
    batches: Batches,
    cursors: Arc<Cursors>,
}

impl LocalBatchSource {
    fn build(batches: Batches, cursors: Arc<Cursors>) -> QueryBatches {
        let identity = batches.identity();
        QueryBatches {
            schema: batches.schema(),
            query_id: identity.query_id,
            engine_id: identity.engine_id,
            engine_uuid: identity.engine_uuid,
            backend_uuid: identity.backend_uuid,
            cache_hit: identity.cache_hit,
            cache: identity.cache,
            source: Box::new(Self { batches, cursors }),
        }
    }
}

#[async_trait]
impl BatchSource for LocalBatchSource {
    async fn next(&mut self) -> Option<ServiceResult<RecordBatch>> {
        self.batches
            .next()
            .await
            .map(|result| result.map_err(|error| query_error(error, ErrorKind::Internal)))
    }

    fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize) {
        self.batches.delivered(channel, rows, batches);
    }

    fn is_cancelled(&self) -> bool {
        self.batches.is_cancelled()
    }

    fn cache_population(&self) -> Option<CachePopulation> {
        Some(self.batches.cache_population())
    }

    fn begin_delivery(&mut self, channel: DeliveryChannel) {
        self.batches.begin_delivery(channel);
    }

    fn finish_delivery(&mut self, channel: DeliveryChannel) {
        self.batches.finish_delivery(channel);
    }

    async fn into_cursor(self: Box<Self>) -> ServiceResult<QueryCursor> {
        issue_cursor(&self.cursors, self.batches)
    }
}

fn query_error(error: anyhow::Error, fallback: ErrorKind) -> ServiceError {
    if let Some(error) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<ServiceError>())
    {
        return error.clone();
    }
    let kind = match error.downcast_ref::<AdmissionRejected>() {
        Some(AdmissionRejected::Draining | AdmissionRejected::QueueUnavailable) => {
            ErrorKind::Unavailable
        }
        Some(_) => ErrorKind::ResourceExhausted,
        None => match error.downcast_ref::<QueryStopped>() {
            Some(QueryStopped::ExecutionDeadline | QueryStopped::StreamIdle) => {
                ErrorKind::DeadlineExceeded
            }
            Some(QueryStopped::Shutdown) => ErrorKind::Unavailable,
            Some(QueryStopped::ClientDisconnected | QueryStopped::UserCancelled) => {
                ErrorKind::Cancelled
            }
            None => fallback,
        },
    };
    ServiceError::new(kind, error.to_string())
}
