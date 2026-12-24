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
    execution::{
        SendableRecordBatchStream, SessionStateBuilder, context::SQLOptions,
        runtime_env::RuntimeEnvBuilder,
    },
    prelude::{SessionConfig, SessionContext},
    sql::{parser::Statement, sqlparser::ast},
};
use futures::StreamExt;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, ObservableCounter, ObservableGauge, UpDownCounter},
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_util::task::AbortOnDropHandle;

use crate::{
    activity::{
        ActivityLog, ActivitySnapshot, DeliveryChannel, DeliveryTrace, FlowEvent, QueryClient,
        QueryDetail, QueryStatus, QueryTrace,
    },
    catalog::{CatalogClients, Catalogs},
    engine_runtime::EngineRuntime,
};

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
    pub resources: EngineResources,
}

#[derive(Clone, Copy)]
pub struct EngineResources {
    pub cpu_threads: usize,
    pub memory_bytes: usize,
    pub cpu_threshold: f64,
    pub memory_threshold: f64,
}

impl Default for EngineResources {
    fn default() -> Self {
        Self {
            cpu_threads: 2,
            memory_bytes: 512 * 1024 * 1024,
            cpu_threshold: 0.85,
            memory_threshold: 0.85,
        }
    }
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            concurrency_per_engine: 1,
            queue_capacity: 64,
            saturation_policy: SaturationPolicy::Queue,
            queue_deadline: Duration::from_secs(30),
            resources: EngineResources::default(),
        }
    }
}

#[derive(Serialize)]
pub struct EngineLoad {
    id: usize,
    active_queries: usize,
    total_queries: u64,
    memory_reserved_bytes: usize,
    memory_limit_bytes: usize,
    memory_utilization: f64,
    cpu_threads: usize,
    cpu_sampled_threads: usize,
    cpu_seconds: f64,
    cpu_utilization: Option<f64>,
    saturation: f64,
    saturated: bool,
    saturation_reasons: Vec<&'static str>,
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
    cpu_threshold: f64,
    memory_threshold: f64,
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
    runtime: EngineRuntime,
    resources: EngineResources,
    concurrency: usize,
}

impl Engine {
    fn load(&self) -> EngineLoad {
        let active_queries = self.active.load(Ordering::Relaxed);
        let memory_reserved_bytes = self.context.runtime_env().memory_pool.reserved();
        let memory_utilization = memory_reserved_bytes as f64 / self.resources.memory_bytes as f64;
        let cpu = self.runtime.cpu();
        let mut saturation_reasons = Vec::new();
        if active_queries >= self.concurrency {
            saturation_reasons.push("concurrency");
        }
        if memory_utilization >= self.resources.memory_threshold {
            saturation_reasons.push("memory");
        }
        if cpu
            .utilization
            .is_some_and(|value| value >= self.resources.cpu_threshold)
        {
            saturation_reasons.push("cpu");
        }
        let saturation = (active_queries as f64 / self.concurrency as f64)
            .max(memory_utilization / self.resources.memory_threshold)
            .max(cpu.utilization.unwrap_or(0.0) / self.resources.cpu_threshold);
        EngineLoad {
            id: self.id,
            active_queries,
            total_queries: self.total.load(Ordering::Relaxed),
            memory_reserved_bytes,
            memory_limit_bytes: self.resources.memory_bytes,
            memory_utilization,
            cpu_threads: self.resources.cpu_threads,
            cpu_sampled_threads: cpu.sampled_threads,
            cpu_seconds: cpu.seconds,
            cpu_utilization: cpu.utilization,
            saturation,
            saturated: saturation >= 1.0,
            saturation_reasons,
        }
    }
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
    reservation: Arc<ExecutionReservation>,
    engine: Arc<Engine>,
    metrics: Arc<Metrics>,
    attributes: [KeyValue; 2],
    started: Instant,
    outcome: &'static str,
    transport: &'static str,
    rows: u64,
    batches: u64,
    activity: Option<QueryTrace>,
}

struct ExecutionReservation {
    engine: Arc<Engine>,
    metrics: Arc<Metrics>,
    attributes: [KeyValue; 2],
    capacity_changed: Arc<Notify>,
}

impl Drop for ExecutionReservation {
    fn drop(&mut self) {
        self.engine.active.fetch_sub(1, Ordering::Relaxed);
        self.metrics.active.add(-1, &self.attributes);
        self.capacity_changed.notify_one();
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(trace) = &mut self.activity {
            trace.finish(match self.outcome {
                "success" => QueryStatus::Completed,
                "error" => QueryStatus::Failed,
                _ => QueryStatus::Cancelled,
            });
        }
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
    catalogs: Arc<CatalogClients>,
    policy: Policy,
    next: Mutex<usize>,
    metrics: Arc<Metrics>,
    admission_gate: tokio::sync::Mutex<()>,
    capacity_changed: Arc<Notify>,
    waiting: Arc<Semaphore>,
    admission: AdmissionConfig,
    rejected: AtomicU64,
    activity: Arc<ActivityLog>,
    _saturation: ObservableGauge<f64>,
    _memory: ObservableGauge<u64>,
    _memory_utilization: ObservableGauge<f64>,
    _cpu_utilization: ObservableGauge<f64>,
    _cpu_seconds: ObservableCounter<f64>,
    _memory_limit: ObservableGauge<u64>,
}

impl EnginePool {
    pub async fn new(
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
        ensure!(
            admission.queue_capacity <= Semaphore::MAX_PERMITS,
            "admission capacity exceeds semaphore limit"
        );
        let resources = admission.resources;
        ensure!(
            resources.cpu_threads > 0 && resources.memory_bytes > 0,
            "engine resource limits must be positive"
        );
        ensure!(
            resources.cpu_threshold > 0.0
                && resources.cpu_threshold <= 1.0
                && resources.memory_threshold > 0.0
                && resources.memory_threshold <= 1.0,
            "utilization thresholds must be in (0, 1]"
        );
        let mut engines = Vec::with_capacity(size);
        for id in 0..size {
            let runtime = EngineRuntime::new(id, resources.cpu_threads)?;
            let datafusion_runtime = RuntimeEnvBuilder::new()
                .with_memory_limit(resources.memory_bytes, 1.0)
                .build_arc()?;
            let context = SessionContext::new_with_config_rt(
                SessionConfig::new().with_target_partitions(resources.cpu_threads),
                datafusion_runtime,
            );
            engines.push(Arc::new(Engine {
                id,
                context,
                active: AtomicUsize::new(0),
                total: AtomicU64::new(0),
                runtime,
                resources,
                concurrency: admission.concurrency_per_engine,
            }));
        }
        let handles = engines
            .iter()
            .map(|engine| engine.runtime.handle().clone())
            .collect();
        let catalogs = Arc::new(CatalogClients::connect(catalogs, handles).await?);
        let sampled_engines: Vec<_> = engines.iter().map(Arc::downgrade).collect();
        let meter = opentelemetry::global::meter("probe");
        let samples = sampled_engines.clone();
        let saturation = meter
            .f64_observable_gauge("probe.engine.saturation")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(
                        engine.load().saturation,
                        &[KeyValue::new("engine.id", engine.id as i64)],
                    );
                }
            })
            .build();
        let samples = sampled_engines.clone();
        let memory = meter
            .u64_observable_gauge("probe.engine.memory.reserved")
            .with_unit("By")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(
                        engine.context.runtime_env().memory_pool.reserved() as u64,
                        &[KeyValue::new("engine.id", engine.id as i64)],
                    );
                }
            })
            .build();
        let samples = sampled_engines.clone();
        let memory_limit = meter
            .u64_observable_gauge("probe.engine.memory.limit")
            .with_unit("By")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(
                        engine.resources.memory_bytes as u64,
                        &[KeyValue::new("engine.id", engine.id as i64)],
                    );
                }
            })
            .build();
        let samples = sampled_engines.clone();
        let memory_utilization = meter
            .f64_observable_gauge("probe.engine.memory.utilization")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(
                        engine.load().memory_utilization,
                        &[KeyValue::new("engine.id", engine.id as i64)],
                    );
                }
            })
            .build();
        let samples = sampled_engines.clone();
        let cpu_utilization = meter
            .f64_observable_gauge("probe.engine.cpu.utilization")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(|engine| engine.upgrade()) {
                    if let Some(utilization) = engine.runtime.cpu().utilization {
                        observer
                            .observe(utilization, &[KeyValue::new("engine.id", engine.id as i64)]);
                    }
                }
            })
            .build();
        let cpu_seconds = meter
            .f64_observable_counter("probe.engine.cpu.time")
            .with_unit("s")
            .with_callback(move |observer| {
                for engine in sampled_engines.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(
                        engine.runtime.cpu().seconds,
                        &[KeyValue::new("engine.id", engine.id as i64)],
                    );
                }
            })
            .build();
        Ok(Self {
            engines,
            catalogs,
            policy,
            next: Mutex::new(0),
            metrics: Arc::new(Metrics::new()),
            admission_gate: tokio::sync::Mutex::new(()),
            capacity_changed: Arc::new(Notify::new()),
            waiting: Arc::new(Semaphore::new(admission.queue_capacity)),
            admission,
            rejected: AtomicU64::new(0),
            activity: Arc::new(ActivityLog::default()),
            _saturation: saturation,
            _memory: memory,
            _memory_utilization: memory_utilization,
            _cpu_utilization: cpu_utilization,
            _cpu_seconds: cpu_seconds,
            _memory_limit: memory_limit,
        })
    }

    pub fn loads(&self) -> Vec<EngineLoad> {
        self.engines.iter().map(|engine| engine.load()).collect()
    }

    pub fn catalogs(&self) -> &CatalogClients {
        &self.catalogs
    }

    pub fn sample_resources(&self) {
        for engine in &self.engines {
            engine.runtime.cpu();
        }
    }

    pub fn policy(&self) -> Policy {
        self.policy
    }

    pub fn activity(&self) -> ActivitySnapshot {
        self.activity.snapshot()
    }

    pub fn subscribe_activity(&self) -> tokio::sync::broadcast::Receiver<FlowEvent> {
        self.activity.subscribe()
    }

    pub fn query_detail(&self, id: &str) -> Option<QueryDetail> {
        self.activity.detail(id)
    }

    pub fn admission_load(&self) -> AdmissionLoad {
        AdmissionLoad {
            enabled: self.admission.enabled,
            saturation_policy: self.admission.saturation_policy,
            saturated_engines: self
                .engines
                .iter()
                .filter(|engine| engine.load().saturated)
                .count(),
            queue_deadline_ms: self.admission.queue_deadline.as_millis(),
            queued: self.admission.queue_capacity - self.waiting.available_permits(),
            queue_capacity: self.admission.queue_capacity,
            concurrency_per_engine: self.admission.concurrency_per_engine,
            cpu_threshold: self.admission.resources.cpu_threshold,
            memory_threshold: self.admission.resources.memory_threshold,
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

    async fn admit(&self, transport: &'static str, trace: Option<&QueryTrace>) -> Result<Lease> {
        if !self.admission.enabled {
            return Ok(self
                .try_lease(transport)
                .expect("non-admitted routing has capacity"));
        }
        let started = Instant::now();
        let attributes = [KeyValue::new("transport", transport)];
        let immediate = if self.admission.saturation_policy == SaturationPolicy::Reject {
            Some(
                self.try_lease(transport)
                    .ok_or_else(|| self.rejected(transport, AdmissionRejected::Saturated))?,
            )
        } else if let Ok(_gate) = self.admission_gate.try_lock() {
            self.try_lease(transport)
        } else {
            None
        };
        let lease = if let Some(lease) = immediate {
            lease
        } else {
            let reservation = self
                .waiting
                .clone()
                .try_acquire_owned()
                .map_err(|_| self.rejected(transport, AdmissionRejected::QueueFull))?;
            self.metrics.queued.add(1, &[]);
            if let Some(trace) = trace {
                trace.status(QueryStatus::Queued);
            }
            let _queued = Queued {
                _permit: reservation,
                metrics: &self.metrics,
            };
            let wait = async {
                let _gate = self.admission_gate.lock().await;
                loop {
                    let notified = self.capacity_changed.notified();
                    if let Some(lease) = self.try_lease(transport) {
                        return lease;
                    }
                    // Resource pressure can subside while queries remain active.
                    tokio::select! { _ = notified => {}, _ = tokio::time::sleep(Duration::from_millis(100)) => {} }
                }
            };
            if self.admission.saturation_policy == SaturationPolicy::QueueWithDeadline {
                tokio::time::timeout(self.admission.queue_deadline, wait)
                    .await
                    .map_err(|_| self.rejected(transport, AdmissionRejected::Deadline))?
            } else {
                wait.await
            }
        };
        self.metrics
            .queue_wait
            .record(started.elapsed().as_secs_f64(), &attributes);
        Ok(lease)
    }

    fn try_lease(&self, transport: &'static str) -> Option<Lease> {
        let mut next = self.next.lock().expect("pool lock poisoned");
        let offset = *next;
        let mut available = (0..self.engines.len())
            .map(|i| (offset + i) % self.engines.len())
            .map(|i| (i, self.engines[i].load()))
            .filter(|(_, load)| !self.admission.enabled || !load.saturated);
        let index = match self.policy {
            Policy::RoundRobin => available.next(),
            Policy::LeastUsed => {
                available.min_by(|(_, a), (_, b)| a.saturation.total_cmp(&b.saturation))
            }
        }?
        .0;
        *next = (index + 1) % self.engines.len();
        let engine = self.engines[index].clone();
        engine.active.fetch_add(1, Ordering::Relaxed);
        engine.total.fetch_add(1, Ordering::Relaxed);
        let attributes = [
            KeyValue::new("engine.id", engine.id as i64),
            KeyValue::new("transport", transport),
        ];
        self.metrics.active.add(1, &attributes);
        Some(Lease {
            reservation: Arc::new(ExecutionReservation {
                engine: engine.clone(),
                metrics: self.metrics.clone(),
                attributes: attributes.clone(),
                capacity_changed: self.capacity_changed.clone(),
            }),
            engine,
            metrics: self.metrics.clone(),
            attributes,
            started: Instant::now(),
            outcome: "error",
            transport,
            rows: 0,
            batches: 0,
            activity: None,
        })
    }

    pub async fn execute(
        &self,
        request: QueryRequest,
        transport: &'static str,
        client: QueryClient,
    ) -> Result<QueryStream> {
        ensure!(
            !request.catalog.is_empty() && !request.database.is_empty(),
            "catalog and database are required"
        );
        ensure!(!request.sql.trim().is_empty(), "SQL is required");
        let mut trace = self.activity.begin(
            transport,
            &request.catalog,
            &request.database,
            &request.sql,
            client,
        );
        let mut lease = match self.admit(transport, Some(&trace)).await {
            Ok(lease) => lease,
            Err(error) => {
                trace.finish(if error.is::<AdmissionRejected>() {
                    QueryStatus::Rejected
                } else {
                    QueryStatus::Failed
                });
                return Err(error);
            }
        };
        trace.assign(lease.engine.id);
        let query_id = trace.id();
        let delivery = trace.delivery_trace();
        lease.activity = Some(trace);
        lease.outcome = "cancelled";
        let context = lease.engine.context.clone();
        let catalogs = self.catalogs.clone();
        let engine_id = lease.engine.id;
        let reservation = lease.reservation.clone();
        let (schema_sender, schema_receiver) = oneshot::channel();
        let (batch_sender, batch_receiver) = mpsc::channel(1);
        let task = AbortOnDropHandle::new(lease.engine.runtime.handle().spawn(async move {
            let _reservation = reservation;
            match prepare_query(context, catalogs, engine_id, request).await {
                Ok(mut stream) => {
                    if schema_sender.send(Ok(stream.schema())).is_err() {
                        return;
                    }
                    // Reserve channel capacity before polling so a slow consumer propagates backpressure.
                    while let Ok(permit) = batch_sender.reserve().await {
                        match stream.next().await {
                            Some(batch) => {
                                let failed = batch.is_err();
                                permit.send(batch.map_err(Into::into));
                                if failed {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
                Err(error) => {
                    let _ = schema_sender.send(Err(error));
                }
            }
        }));
        let schema = match schema_receiver.await {
            Ok(Ok(schema)) => schema,
            Ok(Err(error)) => {
                lease.outcome = "error";
                return Err(error);
            }
            Err(error) => {
                lease.outcome = "error";
                return Err(error.into());
            }
        };
        lease
            .metrics
            .planning
            .record(lease.started.elapsed().as_secs_f64(), &lease.attributes);
        if let Some(trace) = &lease.activity {
            trace.status(QueryStatus::Streaming);
        }
        Ok(QueryStream {
            query_id,
            engine_id,
            delivery,
            schema,
            batches: batch_receiver,
            task,
            lease: Some(lease),
            first: true,
        })
    }
}

async fn prepare_query(
    base: SessionContext,
    catalogs: Arc<CatalogClients>,
    engine_id: usize,
    request: QueryRequest,
) -> Result<SendableRecordBatchStream> {
    let engine_state = base.state();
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
    let provider = catalogs
        .provider(engine_id, &request.catalog, &request.database)
        .await?;
    context.register_catalog(&request.catalog, provider);
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    let plan = state.statement_to_plan(statement).await?;
    options.verify_plan(&plan)?;
    let dataframe = context.execute_logical_plan(plan).await?;
    Ok(dataframe.execute_stream().await?)
}

pub struct QueryStream {
    pub query_id: String,
    pub engine_id: usize,
    delivery: DeliveryTrace,
    schema: SchemaRef,
    batches: mpsc::Receiver<Result<RecordBatch>>,
    task: AbortOnDropHandle<()>,
    lease: Option<Lease>,
    first: bool,
}

impl QueryStream {
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize) {
        self.delivery.record(channel, rows as u64, batches as u64);
    }

    pub fn mark_cursor(&self, waiting: bool) {
        if let Some(trace) = self
            .lease
            .as_ref()
            .and_then(|lease| lease.activity.as_ref())
        {
            trace.status(if waiting {
                QueryStatus::AwaitingCursor
            } else {
                QueryStatus::Streaming
            });
        }
    }

    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if self.lease.is_none() {
            return None;
        }
        match self.batches.recv().await {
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
                    if let Some(trace) = &mut lease.activity {
                        trace.batch(batch.num_rows() as u64);
                    }
                    lease
                        .metrics
                        .bytes
                        .add(batch.get_array_memory_size() as u64, &lease.attributes);
                }
                Some(Ok(batch))
            }
            Some(Err(error)) => {
                self.finish("error");
                Some(Err(error))
            }
            None => {
                if let Err(error) = (&mut self.task).await {
                    self.finish("error");
                    return Some(Err(error.into()));
                }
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

#[cfg(test)]
mod resource_tests {
    use super::*;
    use datafusion::execution::memory_pool::MemoryConsumer;

    #[tokio::test]
    async fn memory_pressure_rejects_admission_even_without_active_queries() {
        let pool = EnginePool::new(
            1,
            Policy::LeastUsed,
            Catalogs::load().await.unwrap(),
            AdmissionConfig {
                concurrency_per_engine: 4,
                saturation_policy: SaturationPolicy::Reject,
                resources: EngineResources {
                    memory_bytes: 1024 * 1024,
                    memory_threshold: 0.5,
                    ..EngineResources::default()
                },
                ..AdmissionConfig::default()
            },
        )
        .await
        .unwrap();
        let memory_pool = pool.engines[0].context.runtime_env().memory_pool.clone();
        let reservation = MemoryConsumer::new("pressure-test").register(&memory_pool);
        reservation.try_grow(600 * 1024).unwrap();
        let load = pool.engines[0].load();
        assert_eq!(load.active_queries, 0);
        assert_eq!(load.memory_reserved_bytes, 600 * 1024);
        assert!(load.saturated);
        assert!(matches!(
            pool.admit("test", None)
                .await
                .err()
                .unwrap()
                .downcast_ref::<AdmissionRejected>(),
            Some(AdmissionRejected::Saturated)
        ));
        drop(reservation);
        assert!(pool.admit("test", None).await.is_ok());
    }

    #[cfg(any(target_os = "linux", windows))]
    #[tokio::test]
    async fn cpu_pressure_is_attributed_to_its_engine_and_changes_routing() {
        let pool = EnginePool::new(
            2,
            Policy::RoundRobin,
            Catalogs::load().await.unwrap(),
            AdmissionConfig {
                concurrency_per_engine: 4,
                resources: EngineResources {
                    cpu_threads: 1,
                    cpu_threshold: 0.05,
                    ..EngineResources::default()
                },
                ..AdmissionConfig::default()
            },
        )
        .await
        .unwrap();
        let (started, running) = oneshot::channel();
        let busy = pool.engines[0].runtime.handle().spawn(async move {
            started.send(()).unwrap();
            let start = Instant::now();
            while start.elapsed() < Duration::from_millis(700) {
                std::hint::black_box(1234_u64.wrapping_mul(4567));
            }
        });
        running.await.unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        let hot = pool.engines[0].load();
        assert!(
            hot.cpu_utilization.unwrap() > 0.05,
            "CPU utilization: {:?}",
            hot.cpu_utilization
        );
        assert!(hot.saturated);
        assert!(!pool.engines[1].load().saturated);
        assert_eq!(pool.admit("test", None).await.unwrap().engine.id, 1);
        busy.await.unwrap();
    }
}
