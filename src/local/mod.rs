//! In-process implementation. It owns query admission, engine reservations,
//! catalog clients, and the single-use cursor registry.

mod activity;
mod admin;
mod admission;
mod allocator;
mod capacity;
mod catalog;
mod catalog_service;
mod engine;
mod engine_config;
mod engine_runtime;
mod results;
mod storage_metrics;
#[cfg(test)]
mod tests;
mod workload;

use std::time::Duration;

use anyhow::{Result, ensure};
use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use async_trait::async_trait;

use crate::contract::{
    BatchSource, DeliveryChannel, ErrorKind, PreviewEncoding, QueryBatches, QueryCall, QueryCursor,
    QueryPreview, QueryService, ServiceError, ServiceResult,
};

pub use admission::{AdmissionQueue, AdmissionQueueConfig, QueueError, QueueTurn, RabbitMqConfig};
pub use allocator::TrackingAllocator;
pub use capacity::BackendResourceThresholds;
pub use catalog::{CatalogOperationsConfig, CatalogPaths};
pub use engine::{
    AdmissionConfig, EngineResources, Policy, QueryLimits, SaturationPolicy, SpillConfig,
};
pub use engine_config::DataFusionConfig;

use catalog::Catalogs;
use engine::{AdmissionRejected, EnginePool, QueryStopped};
use results::{Batches, Cursors, Preview};

pub struct LocalConfig {
    pub backend_uuid: uuid::Uuid,
    pub engine_count: usize,
    pub routing: Policy,
    pub admission: AdmissionConfig,
    pub engine_config: DataFusionConfig,
    pub catalogs: CatalogPaths,
    pub cursor_ttl: Duration,
    pub cursor_capacity: usize,
    pub inline_rows: usize,
    pub inline_bytes: usize,
}

pub struct LocalBackend {
    pool: EnginePool,
    cursors: Cursors,
    inline_rows: usize,
    inline_bytes: usize,
}

impl LocalBackend {
    pub async fn new(config: LocalConfig) -> Result<Self> {
        ensure!(
            !config.cursor_ttl.is_zero() && config.cursor_capacity > 0,
            "cursor TTL and capacity must be positive"
        );
        Ok(Self {
            pool: EnginePool::new(
                config.backend_uuid,
                config.engine_count,
                config.routing,
                Catalogs::load(config.catalogs)?,
                config.engine_config,
                config.admission,
            )
            .await?,
            cursors: Cursors::new(config.cursor_ttl, config.cursor_capacity),
            inline_rows: config.inline_rows,
            inline_bytes: config.inline_bytes,
        })
    }

    pub fn maintain(&self) {
        self.pool.sample_resources();
        self.cursors.expire();
    }

    pub fn start_draining(&self) {
        self.pool.start_draining();
    }

    pub async fn wait_for_idle(&self) {
        self.pool.wait_for_idle().await;
    }

    pub fn cancel_running(&self) {
        self.pool.cancel_running();
        self.cursors.clear();
    }

    async fn execute(&self, call: QueryCall) -> ServiceResult<Batches> {
        self.pool
            .execute(call.request, call.origin.as_str(), call.client)
            .await
            .map(Batches::new)
            .map_err(|error| query_error(error, ErrorKind::InvalidArgument))
    }

    fn issue_cursor(&self, batches: Batches) -> ServiceResult<QueryCursor> {
        let schema = batches.schema();
        let identity = batches.identity();
        let token = self
            .cursors
            .insert(batches)
            .map_err(|error| ServiceError::new(ErrorKind::CursorCapacity, error.to_string()))?;
        Ok(QueryCursor {
            token,
            schema,
            identity,
        })
    }
}

#[async_trait]
impl QueryService for LocalBackend {
    async fn preview(
        &self,
        call: QueryCall,
        encoding: PreviewEncoding,
    ) -> ServiceResult<QueryPreview> {
        let preview = self
            .execute(call)
            .await?
            .preview(
                self.inline_rows,
                self.inline_bytes,
                matches!(encoding, PreviewEncoding::Json),
            )
            .await
            .map_err(|error| query_error(error, ErrorKind::InvalidArgument))?;
        match preview {
            Preview::Inline(batches) => Ok(QueryPreview::Inline(batches.into())),
            Preview::Cursor(batches) => self.issue_cursor(batches).map(QueryPreview::Cursor),
        }
    }

    async fn stream(&self, call: QueryCall) -> ServiceResult<QueryBatches> {
        self.execute(call).await.map(Into::into)
    }

    async fn open_cursor(&self, call: QueryCall) -> ServiceResult<QueryCursor> {
        self.issue_cursor(self.execute(call).await?)
    }

    async fn claim_cursor(&self, token: &str) -> ServiceResult<QueryBatches> {
        self.cursors.take(token).map(Into::into).ok_or_else(|| {
            ServiceError::new(
                ErrorKind::NotFound,
                "cursor missing, expired, or already consumed",
            )
        })
    }

    async fn schema(&self, call: QueryCall) -> ServiceResult<SchemaRef> {
        Ok(self.execute(call).await?.schema())
    }
}

impl From<Batches> for QueryBatches {
    fn from(batches: Batches) -> Self {
        Self {
            schema: batches.schema(),
            query_id: batches.query_id().to_owned(),
            engine_id: batches.engine_id(),
            engine_uuid: batches.engine_uuid(),
            backend_uuid: batches.backend_uuid(),
            source: Box::new(batches),
        }
    }
}

#[async_trait]
impl BatchSource for Batches {
    async fn next(&mut self) -> Option<ServiceResult<RecordBatch>> {
        Batches::next(self)
            .await
            .map(|result| result.map_err(|error| query_error(error, ErrorKind::Internal)))
    }

    fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize) {
        Batches::delivered(self, channel, rows, batches);
    }
}

fn query_error(error: anyhow::Error, fallback: ErrorKind) -> ServiceError {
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
            Some(QueryStopped::ClientDisconnected) => ErrorKind::Cancelled,
            None => fallback,
        },
    };
    ServiceError::new(kind, error.to_string())
}
