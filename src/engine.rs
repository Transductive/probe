use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use datafusion::{
    arrow::{datatypes::SchemaRef, record_batch::RecordBatch},
    catalog::memory::MemoryCatalogProviderList,
    execution::{SendableRecordBatchStream, SessionStateBuilder, context::SQLOptions},
    prelude::SessionContext,
    sql::{parser::Statement, sqlparser::ast},
};
use futures::StreamExt;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, ObservableGauge, UpDownCounter},
};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::catalog::Catalogs;

#[derive(Clone, Deserialize)]
pub struct QueryRequest {
    pub catalog: String,
    pub database: String,
    pub sql: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    RoundRobin,
    LeastUsed,
}

#[derive(Clone, Copy, Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SaturationPolicy {
    #[default]
    Queue,
    Reject,
    QueueWithDeadline,
}

pub struct AdmissionConfig {
    pub enabled: bool,
    pub concurrency_per_engine: usize,
    pub queue_capacity: usize,
    pub saturation_policy: SaturationPolicy,
    pub queue_deadline: Duration,
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            concurrency_per_engine: 1,
            queue_capacity: 64,
            saturation_policy: SaturationPolicy::Queue,
            queue_deadline: Duration::from_secs(30),
        }
    }
}

#[derive(Serialize)]
pub struct EngineLoad {
    id: usize,
    active_queries: usize,
    total_queries: u64,
}

#[derive(Serialize)]
pub struct AdmissionLoad {
    enabled: bool,
    saturation_policy: SaturationPolicy,
    saturated_engines: usize,
    queue_deadline_ms: u128,
    queued: usize,
    queue_capacity: usize,
    concurrency_per_engine: usize,
    rejected: u64,
}

#[derive(Debug)]
pub enum AdmissionRejected {
    QueueFull,
    Saturated,
    Deadline,
}

impl AdmissionRejected {
    fn reason(&self) -> &'static str {
        match self {
            Self::QueueFull => "queue_full",
            Self::Saturated => "engines_saturated",
            Self::Deadline => "deadline",
        }
    }
}

impl std::fmt::Display for AdmissionRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::QueueFull => "query admission queue is full",
            Self::Saturated => "all query engines are saturated",
            Self::Deadline => "query admission deadline exceeded",
        })
    }
}

impl std::error::Error for AdmissionRejected {}

struct Engine {
    id: usize,
    context: SessionContext,
    active: AtomicUsize,
    total: AtomicU64,
}

struct Metrics {
    active: UpDownCounter<i64>,
    queries: Counter<u64>,
    duration: Histogram<f64>,
    planning: Histogram<f64>,
    first_batch: Histogram<f64>,
    rows: Counter<u64>,
    batches: Counter<u64>,
    bytes: Counter<u64>,
    queued: UpDownCounter<i64>,
    queue_wait: Histogram<f64>,
    rejected: Counter<u64>,
}

impl Metrics {
    fn new() -> Self {
        const LATENCY_SECONDS: &[f64] = &[
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
        ];
        let meter = opentelemetry::global::meter("probe");
        let metrics = Self {
            active: meter.i64_up_down_counter("probe.query.active").build(),
            queries: meter.u64_counter("probe.query.completed").build(),
            duration: meter
                .f64_histogram("probe.query.duration")
                .with_unit("s")
                .with_boundaries(LATENCY_SECONDS.to_vec())
                .build(),
            planning: meter
                .f64_histogram("probe.query.planning.duration")
                .with_unit("s")
                .with_boundaries(LATENCY_SECONDS.to_vec())
                .build(),
            first_batch: meter
                .f64_histogram("probe.query.first_batch.duration")
                .with_unit("s")
                .with_boundaries(LATENCY_SECONDS.to_vec())
                .build(),
            rows: meter.u64_counter("probe.query.rows").build(),
            batches: meter.u64_counter("probe.query.batches").build(),
            bytes: meter
                .u64_counter("probe.query.arrow_bytes")
                .with_unit("By")
                .build(),
            queued: meter.i64_up_down_counter("probe.query.queue.depth").build(),
            queue_wait: meter
                .f64_histogram("probe.query.queue.wait.duration")
                .with_unit("s")
                .with_boundaries(LATENCY_SECONDS.to_vec())
                .build(),
            rejected: meter.u64_counter("probe.query.queue.rejected").build(),
        };
        metrics.queued.add(0, &[]);
        metrics
    }
}

struct Lease {
    _admission: Option<OwnedSemaphorePermit>,
    engine: Arc<Engine>,
    metrics: Arc<Metrics>,
    attributes: [KeyValue; 2],
    started: Instant,
    outcome: &'static str,
    transport: &'static str,
    rows: u64,
    batches: u64,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.engine.active.fetch_sub(1, Ordering::Relaxed);
        self.metrics.active.add(-1, &self.attributes);
        let attrs = [
            self.attributes[0].clone(),
            self.attributes[1].clone(),
            KeyValue::new("outcome", self.outcome),
        ];
        self.metrics.queries.add(1, &attrs);
        let elapsed = self.started.elapsed().as_secs_f64();
        self.metrics.duration.record(elapsed, &attrs);
        tracing::info!(
            engine_id = self.engine.id,
            transport = self.transport,
            outcome = self.outcome,
            duration_seconds = elapsed,
            rows = self.rows,
            batches = self.batches,
            "Query completed"
        );
    }
}

struct Queued<'a> {
    _permit: OwnedSemaphorePermit,
    metrics: &'a Metrics,
}

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.metrics.queued.add(-1, &[]);
    }
}

pub struct EnginePool {
    engines: Vec<Arc<Engine>>,
    policy: Policy,
    next: Mutex<usize>,
    metrics: Arc<Metrics>,
    catalogs: Catalogs,
    slots: Arc<Semaphore>,
    waiting: Arc<Semaphore>,
    admission: AdmissionConfig,
    rejected: AtomicU64,
    _saturation: ObservableGauge<f64>,
}

impl EnginePool {
    pub fn new(
        size: usize,
        policy: Policy,
        catalogs: Catalogs,
        admission: AdmissionConfig,
    ) -> Result<Self> {
        ensure!(size > 0, "pool must contain at least one engine");
        ensure!(
            admission.concurrency_per_engine > 0,
            "engine concurrency must be positive"
        );
        let capacity = size
            .checked_mul(admission.concurrency_per_engine)
            .ok_or_else(|| anyhow::anyhow!("engine concurrency overflow"))?;
        ensure!(
            capacity <= Semaphore::MAX_PERMITS
                && admission.queue_capacity <= Semaphore::MAX_PERMITS,
            "admission capacity exceeds semaphore limit"
        );
        let engines: Vec<_> = (0..size)
            .map(|id| {
                Arc::new(Engine {
                    id,
                    context: SessionContext::new(),
                    active: AtomicUsize::new(0),
                    total: AtomicU64::new(0),
                })
            })
            .collect();
        let sampled_engines: Vec<_> = engines.iter().map(Arc::downgrade).collect();
        let concurrency_limit = admission.concurrency_per_engine as f64;
        let saturation = opentelemetry::global::meter("probe")
            .f64_observable_gauge("probe.engine.saturation")
            .with_callback(move |observer| {
                for engine in sampled_engines.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(
                        engine.active.load(Ordering::Relaxed) as f64 / concurrency_limit,
                        &[KeyValue::new("engine.id", engine.id as i64)],
                    );
                }
            })
            .build();
        Ok(Self {
            engines,
            policy,
            next: Mutex::new(0),
            metrics: Arc::new(Metrics::new()),
            catalogs,
            slots: Arc::new(Semaphore::new(capacity)),
            waiting: Arc::new(Semaphore::new(admission.queue_capacity)),
            admission,
            rejected: AtomicU64::new(0),
            _saturation: saturation,
        })
    }

    pub fn loads(&self) -> Vec<EngineLoad> {
        self.engines
            .iter()
            .map(|engine| EngineLoad {
                id: engine.id,
                active_queries: engine.active.load(Ordering::Relaxed),
                total_queries: engine.total.load(Ordering::Relaxed),
            })
            .collect()
    }

    pub fn policy(&self) -> Policy {
        self.policy
    }

    pub fn admission_load(&self) -> AdmissionLoad {
        AdmissionLoad {
            enabled: self.admission.enabled,
            saturation_policy: self.admission.saturation_policy,
            saturated_engines: self
                .engines
                .iter()
                .filter(|engine| {
                    engine.active.load(Ordering::Relaxed) >= self.admission.concurrency_per_engine
                })
                .count(),
            queue_deadline_ms: self.admission.queue_deadline.as_millis(),
            queued: self.admission.queue_capacity - self.waiting.available_permits(),
            queue_capacity: self.admission.queue_capacity,
            concurrency_per_engine: self.admission.concurrency_per_engine,
            rejected: self.rejected.load(Ordering::Relaxed),
        }
    }

    fn rejected(&self, transport: &'static str, error: AdmissionRejected) -> AdmissionRejected {
        self.rejected.fetch_add(1, Ordering::Relaxed);
        self.metrics.rejected.add(
            1,
            &[
                KeyValue::new("transport", transport),
                KeyValue::new("reason", error.reason()),
            ],
        );
        tracing::warn!(
            transport,
            reason = error.reason(),
            "Query admission rejected"
        );
        error
    }

    async fn admit(&self, transport: &'static str) -> Result<Option<OwnedSemaphorePermit>> {
        if !self.admission.enabled {
            return Ok(None);
        }
        let started = Instant::now();
        let attributes = [KeyValue::new("transport", transport)];
        let permit = match self.slots.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                if self.admission.saturation_policy == SaturationPolicy::Reject {
                    return Err(self
                        .rejected(transport, AdmissionRejected::Saturated)
                        .into());
                }
                let reservation = self
                    .waiting
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| self.rejected(transport, AdmissionRejected::QueueFull))?;
                self.metrics.queued.add(1, &[]);
                let _queued = Queued {
                    _permit: reservation,
                    metrics: &self.metrics,
                };
                let acquire = self.slots.clone().acquire_owned();
                if self.admission.saturation_policy == SaturationPolicy::QueueWithDeadline {
                    tokio::time::timeout(self.admission.queue_deadline, acquire)
                        .await
                        .map_err(|_| self.rejected(transport, AdmissionRejected::Deadline))??
                } else {
                    acquire.await?
                }
            }
        };
        self.metrics
            .queue_wait
            .record(started.elapsed().as_secs_f64(), &attributes);
        Ok(Some(permit))
    }

    fn lease(&self, transport: &'static str, admission: Option<OwnedSemaphorePermit>) -> Lease {
        let mut next = self.next.lock().expect("pool lock poisoned");
        let offset = *next;
        let mut available = (0..self.engines.len())
            .map(|i| (offset + i) % self.engines.len())
            .filter(|&i| {
                !self.admission.enabled
                    || self.engines[i].active.load(Ordering::Relaxed)
                        < self.admission.concurrency_per_engine
            });
        let index = match self.policy {
            Policy::RoundRobin => available.next(),
            Policy::LeastUsed => {
                available.min_by_key(|&i| self.engines[i].active.load(Ordering::Relaxed))
            }
        }
        .expect("admission permit guarantees engine capacity");
        *next = (index + 1) % self.engines.len();
        let engine = self.engines[index].clone();
        engine.active.fetch_add(1, Ordering::Relaxed);
        engine.total.fetch_add(1, Ordering::Relaxed);
        let attributes = [
            KeyValue::new("engine.id", engine.id as i64),
            KeyValue::new("transport", transport),
        ];
        self.metrics.active.add(1, &attributes);
        Lease {
            _admission: admission,
            engine,
            metrics: self.metrics.clone(),
            attributes,
            started: Instant::now(),
            outcome: "error",
            transport,
            rows: 0,
            batches: 0,
        }
    }

    pub async fn execute(
        &self,
        request: QueryRequest,
        transport: &'static str,
    ) -> Result<QueryStream> {
        ensure!(
            !request.catalog.is_empty() && !request.database.is_empty(),
            "catalog and database are required"
        );
        ensure!(!request.sql.trim().is_empty(), "SQL is required");
        let admission = self.admit(transport).await?;
        let mut lease = self.lease(transport, admission);
        let engine_state = lease.engine.context.state();
        let config = engine_state
            .config()
            .clone()
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema(&request.catalog, &request.database);
        // Preserve the engine's planner and runtime, with isolated request catalog resolution.
        let context = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(engine_state)
                .with_config(config)
                .with_catalog_list(Arc::new(MemoryCatalogProviderList::new()))
                .build(),
        );
        let state = context.state();
        let statement =
            state.sql_to_statement(&request.sql, &state.config().options().sql_parser.dialect)?;
        ensure!(
            matches!(statement, Statement::Statement(ref sql) if matches!(sql.as_ref(), ast::Statement::Query(_))),
            "only a single read-only SQL query is allowed"
        );
        let provider = self
            .catalogs
            .provider(&request.catalog, &request.database)
            .await?;
        context.register_catalog(&request.catalog, provider);
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        let plan = state.statement_to_plan(statement).await?;
        options.verify_plan(&plan)?;
        let dataframe = context.execute_logical_plan(plan).await?;
        let stream = dataframe.execute_stream().await?;
        lease
            .metrics
            .planning
            .record(lease.started.elapsed().as_secs_f64(), &lease.attributes);
        lease.outcome = "cancelled";
        Ok(QueryStream {
            stream,
            lease: Some(lease),
            first: true,
        })
    }
}

pub struct QueryStream {
    stream: SendableRecordBatchStream,
    lease: Option<Lease>,
    first: bool,
}

impl QueryStream {
    pub fn schema(&self) -> SchemaRef {
        self.stream.schema()
    }

    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if self.lease.is_none() {
            return None;
        }
        match self.stream.next().await {
            Some(Ok(batch)) => {
                if let Some(lease) = &mut self.lease {
                    if self.first {
                        lease
                            .metrics
                            .first_batch
                            .record(lease.started.elapsed().as_secs_f64(), &lease.attributes);
                        self.first = false;
                    }
                    lease
                        .metrics
                        .rows
                        .add(batch.num_rows() as u64, &lease.attributes);
                    lease.metrics.batches.add(1, &lease.attributes);
                    lease.rows += batch.num_rows() as u64;
                    lease.batches += 1;
                    lease
                        .metrics
                        .bytes
                        .add(batch.get_array_memory_size() as u64, &lease.attributes);
                }
                Some(Ok(batch))
            }
            Some(Err(error)) => {
                self.finish("error");
                Some(Err(error.into()))
            }
            None => {
                self.finish("success");
                None
            }
        }
    }

    fn finish(&mut self, outcome: &'static str) {
        if let Some(mut lease) = self.lease.take() {
            lease.outcome = outcome;
        }
    }
}
