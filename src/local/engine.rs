use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use datafusion::{
    arrow::{datatypes::SchemaRef, record_batch::RecordBatch},
    catalog::memory::MemoryCatalogProviderList,
    execution::{
        SendableRecordBatchStream, SessionStateBuilder,
        context::SQLOptions,
        disk_manager::{DiskManager, DiskManagerMode},
        runtime_env::RuntimeEnvBuilder,
    },
    prelude::SessionContext,
    sql::{parser::Statement, sqlparser::ast},
};
use futures::StreamExt;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, ObservableCounter, ObservableGauge, UpDownCounter},
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uuid::Uuid;

use crate::contract::{
    AdmissionLoad, BackendCapacity, BackendResourceLoad, DeliveryChannel, EngineKind, EngineLoad,
    EnginePoolLoad, EngineSaturationReason, EngineStorageLoad, QueryClient, QueryRequest,
};
pub use crate::contract::{Policy, SaturationPolicy};

use super::{
    activity::{
        ActivityLog, ActivitySnapshot, DeliveryTrace, FlowEvent, QueryDetail, QueryStatus,
        QueryTrace, SlotPhase,
    },
    admission::{AdmissionQueue, AdmissionQueueConfig, QueueError},
    capacity::{BackendResourceThresholds, CapacitySampler},
    catalog::{CatalogClients, Catalogs},
    engine_config::DataFusionConfig,
    engine_runtime::EngineRuntime,
    storage_metrics::{add_storage, sample_caches},
    workload::WorkloadTracker,
};

pub struct AdmissionConfig {
    pub enabled: bool,
    pub concurrency_per_engine: usize,
    pub queue_capacity: usize,
    pub queue: AdmissionQueueConfig,
    pub saturation_policy: SaturationPolicy,
    pub queue_deadline: Duration,
    pub resources: EngineResources,
    pub backend_thresholds: BackendResourceThresholds,
    pub spill: SpillConfig,
    pub query_limits: QueryLimits,
}

pub struct SpillConfig {
    pub enabled: bool,
    pub directory: Option<PathBuf>,
    pub limit_bytes: Option<u64>,
}

impl Default for SpillConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            directory: None,
            limit_bytes: None,
        }
    }
}

#[derive(Clone, Copy)]
pub struct QueryLimits {
    pub execution: Duration,
    pub stream_idle: Duration,
}

impl Default for QueryLimits {
    fn default() -> Self {
        Self {
            execution: Duration::from_secs(120),
            stream_idle: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryStopped {
    ExecutionDeadline,
    StreamIdle,
    Shutdown,
    ClientDisconnected,
}

impl QueryStopped {
    fn reason(self) -> &'static str {
        match self {
            Self::ExecutionDeadline => "execution_deadline",
            Self::StreamIdle => "stream_idle",
            Self::Shutdown => "shutdown",
            Self::ClientDisconnected => "client_disconnected",
        }
    }
}

impl std::fmt::Display for QueryStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ExecutionDeadline => "query execution deadline exceeded",
            Self::StreamIdle => "query result stream idle deadline exceeded",
            Self::Shutdown => "Probe is shutting down",
            Self::ClientDisconnected => "result client disconnected",
        })
    }
}

impl std::error::Error for QueryStopped {}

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
            concurrency_per_engine: 4,
            queue_capacity: 64,
            queue: AdmissionQueueConfig::Memory,
            saturation_policy: SaturationPolicy::Queue,
            queue_deadline: Duration::from_secs(30),
            resources: EngineResources::default(),
            backend_thresholds: BackendResourceThresholds::default(),
            spill: SpillConfig::default(),
            query_limits: QueryLimits::default(),
        }
    }
}

#[derive(Debug)]
pub enum AdmissionRejected {
    QueueFull,
    QueueUnavailable,
    Saturated,
    BackendSaturated,
    Sampling,
    Deadline,
    Draining,
}

impl AdmissionRejected {
    fn reason(&self) -> &'static str {
        match self {
            Self::QueueFull => "queue_full",
            Self::QueueUnavailable => "queue_unavailable",
            Self::Saturated => "engines_saturated",
            Self::BackendSaturated => "backend_saturated",
            Self::Sampling => "waiting_for_cpu_sample",
            Self::Deadline => "deadline",
            Self::Draining => "draining",
        }
    }
}

impl std::fmt::Display for AdmissionRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::QueueFull => "query admission queue is full",
            Self::QueueUnavailable => "query admission queue is unavailable",
            Self::Saturated => "all query engines are saturated",
            Self::BackendSaturated => "shared backend resources are saturated",
            Self::Sampling => "query engines with headroom are waiting for a fresh CPU sample",
            Self::Deadline => "query admission deadline exceeded",
            Self::Draining => "Probe is draining and is no longer admitting queries",
        })
    }
}

impl std::error::Error for AdmissionRejected {}

impl From<QueueError> for AdmissionRejected {
    fn from(error: QueueError) -> Self {
        match error {
            QueueError::Full => Self::QueueFull,
            QueueError::Unavailable => Self::QueueUnavailable,
        }
    }
}

struct Engine {
    id: usize,
    uuid: Uuid,
    backend_uuid: Uuid,
    metric_attributes: [KeyValue; 2],
    context: SessionContext,
    active: AtomicUsize,
    total: AtomicU64,
    runtime: EngineRuntime,
    resources: EngineResources,
    concurrency: usize,
    target_partitions: usize,
    batch_size: usize,
    admission_enabled: bool,
    draining: CancellationToken,
    last_admission: Mutex<Option<Instant>>,
    buffered_result_bytes: Arc<AtomicU64>,
    cached_storage: Mutex<EngineStorageLoad>,
}

impl Engine {
    fn load(&self) -> EngineLoad {
        let active_queries = self.active.load(Ordering::Relaxed);
        let memory_reserved_bytes = self.context.runtime_env().memory_pool.reserved();
        let memory_utilization = memory_reserved_bytes as f64 / self.resources.memory_bytes as f64;
        let cpu = self.runtime.cpu();
        let mut saturation_reasons = Vec::new();
        if active_queries >= self.concurrency {
            saturation_reasons.push(EngineSaturationReason::Concurrency);
        }
        if memory_utilization >= self.resources.memory_threshold {
            saturation_reasons.push(EngineSaturationReason::Memory);
        }
        if cpu
            .utilization
            .is_some_and(|value| value >= self.resources.cpu_threshold)
        {
            saturation_reasons.push(EngineSaturationReason::Cpu);
        }
        let resource_pressure = (memory_utilization / self.resources.memory_threshold)
            .max(cpu.utilization.unwrap_or(0.0) / self.resources.cpu_threshold);
        let saturation = resource_pressure.max(active_queries as f64 / self.concurrency as f64);
        let saturated = saturation >= 1.0;
        // An admission can add CPU load before the sampler can see it. Allow
        // at most one concurrency increase per sample while the engine is busy.
        let awaiting_cpu_sample = !saturated
            && active_queries > 0
            && cpu.sampled_threads > 0
            && self
                .last_admission
                .lock()
                .unwrap()
                .is_some_and(|at| at > cpu.sampled_at);
        EngineLoad {
            id: self.id,
            uuid: self.uuid,
            kind: EngineKind::DataFusion,
            active_queries,
            total_queries: self.total.load(Ordering::Relaxed),
            concurrency_limit: self.concurrency,
            target_partitions: self.target_partitions,
            batch_size: self.batch_size,
            memory_reserved_bytes,
            memory_limit_bytes: self.resources.memory_bytes,
            memory_utilization,
            memory_threshold: self.resources.memory_threshold,
            cpu_threads: self.resources.cpu_threads,
            cpu_sampled_threads: cpu.sampled_threads,
            cpu_seconds: cpu.seconds,
            cpu_utilization: cpu.utilization,
            cpu_threshold: self.resources.cpu_threshold,
            resource_pressure,
            awaiting_cpu_sample,
            saturation,
            saturated,
            saturation_reasons,
            accepting_queries: !self.draining.is_cancelled()
                && (!self.admission_enabled || (!saturated && !awaiting_cpu_sample)),
            buffered_result_bytes: self.buffered_result_bytes.load(Ordering::Relaxed),
            storage: EngineStorageLoad::default(),
        }
    }

    fn report(&self) -> EngineLoad {
        let mut load = self.load();
        load.storage = *self.cached_storage.lock().unwrap();
        let runtime = self.context.runtime_env();
        let disk = &runtime.disk_manager;
        let progress = disk.spilling_progress();
        load.storage.spilling_enabled = disk.tmp_files_enabled();
        load.storage.spill_bytes = progress.current_bytes;
        load.storage.spill_files = progress.active_files_count;
        load.storage.spill_limit_bytes = if load.storage.spilling_enabled {
            disk.max_temp_directory_size()
        } else {
            0
        };
        load
    }
}

struct Metrics {
    workload: WorkloadTracker,
    active: UpDownCounter<i64>,
    queries: Counter<u64>,
    duration: Histogram<f64>,
    planning: Histogram<f64>,
    first_batch: Histogram<f64>,
    slot_phase: Histogram<f64>,
    rows: Counter<u64>,
    batches: Counter<u64>,
    bytes: Counter<u64>,
    queued: UpDownCounter<i64>,
    queue_wait: Histogram<f64>,
    rejected: Counter<u64>,
}

struct BackendMetrics {
    _pressure: ObservableGauge<f64>,
    _memory: ObservableGauge<u64>,
    _spill: ObservableGauge<u64>,
}

impl BackendMetrics {
    fn new(capacity: &Arc<CapacitySampler>, engines: &[Weak<Engine>]) -> Self {
        let meter = opentelemetry::global::meter("probe");
        let sampler = Arc::downgrade(capacity);
        let pressure = meter
            .f64_observable_gauge("probe.backend.resource.utilization")
            .with_callback(move |observer| {
                if let Some(sampler) = sampler.upgrade() {
                    let report = sampler.load();
                    if let Some(cpu) = report.cpu {
                        observer.observe(cpu.utilization, &[KeyValue::new("resource", "cpu")]);
                    }
                    if let Some(memory) = report.memory {
                        observer
                            .observe(memory.utilization, &[KeyValue::new("resource", "memory")]);
                    }
                }
            })
            .build();
        let sampler = Arc::downgrade(capacity);
        let samples = engines.to_vec();
        let memory = meter
            .u64_observable_gauge("probe.backend.memory")
            .with_unit("By")
            .with_callback(move |observer| {
                let Some(sampler) = sampler.upgrade() else {
                    return;
                };
                let mut report = sampler.load();
                for engine in samples.iter().filter_map(Weak::upgrade) {
                    add_engine_memory(&mut report, &engine.report());
                }
                let process = report.process;
                let cgroup = report.cgroup.unwrap_or_default();
                let values = [
                    ("process_rss", process.rss_bytes),
                    ("rust_heap_live", process.rust_heap_live_bytes),
                    ("anonymous_rss", process.anonymous_rss_bytes),
                    ("file_rss", process.file_rss_bytes),
                    ("shared_rss", process.shared_rss_bytes),
                    ("private_committed", process.private_committed_bytes),
                    ("cgroup_current", cgroup.current_bytes),
                    ("cgroup_file_cache", cgroup.file_cache_bytes),
                    ("cgroup_anon", cgroup.anonymous_bytes),
                    ("cgroup_kernel", cgroup.kernel_bytes),
                    (
                        "pressure",
                        report.memory.map(|memory| memory.pressure_bytes),
                    ),
                    ("limit", report.memory.map(|memory| memory.limit_bytes)),
                    (
                        "datafusion_reserved",
                        Some(report.datafusion_reserved_bytes),
                    ),
                    ("result_buffers", Some(report.buffered_result_bytes)),
                    ("metadata_cache", Some(report.storage.metadata_cache.bytes)),
                    (
                        "statistics_cache",
                        Some(report.storage.statistics_cache.bytes),
                    ),
                    (
                        "file_list_cache",
                        Some(report.storage.file_list_cache.bytes),
                    ),
                ];
                for (kind, value) in values {
                    if let Some(value) = value {
                        observer.observe(value, &[KeyValue::new("kind", kind)]);
                    }
                }
            })
            .build();
        let samples = engines.to_vec();
        let spill = meter
            .u64_observable_gauge("probe.engine.spill")
            .with_unit("By")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(Weak::upgrade) {
                    observer.observe(
                        engine.report().storage.spill_bytes,
                        &engine.metric_attributes,
                    );
                }
            })
            .build();
        Self {
            _pressure: pressure,
            _memory: memory,
            _spill: spill,
        }
    }
}

impl Metrics {
    fn new() -> Self {
        const LATENCY_SECONDS: &[f64] = &[
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
        ];
        let meter = opentelemetry::global::meter("probe");
        let metrics = Self {
            workload: WorkloadTracker::default(),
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
            slot_phase: meter
                .f64_histogram("probe.query.slot.phase.duration")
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
    engine: Arc<Engine>,
    metrics: Arc<Metrics>,
    attributes: [KeyValue; 3],
    started: Instant,
    outcome: &'static str,
    transport: &'static str,
    rows: u64,
    batches: u64,
    bytes: u64,
    activity: Option<QueryTrace>,
    capacity_changed: Arc<Notify>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut phases = [Duration::ZERO; 4];
        let mut query_id = None;
        if let Some(trace) = &mut self.activity {
            query_id = Some(trace.id());
            let status = match self.outcome {
                "success" => QueryStatus::Completed,
                "error" | "execution_deadline" => QueryStatus::Failed,
                _ => QueryStatus::Cancelled,
            };
            let stop_reason = match self.outcome {
                "success" | "error" | "cancelled" => None,
                reason => Some(reason),
            };
            phases = trace.finish_with_reason(status, stop_reason);
            for (phase, duration) in SlotPhase::ALL.into_iter().zip(phases) {
                if !duration.is_zero() {
                    self.metrics.slot_phase.record(
                        duration.as_secs_f64(),
                        &[
                            self.attributes[0].clone(),
                            self.attributes[1].clone(),
                            self.attributes[2].clone(),
                            KeyValue::new("phase", phase.label()),
                        ],
                    );
                }
            }
        }
        let attrs = [
            self.attributes[0].clone(),
            self.attributes[1].clone(),
            self.attributes[2].clone(),
            KeyValue::new("outcome", self.outcome),
        ];
        self.metrics.queries.add(1, &attrs);
        let duration = self.started.elapsed();
        self.metrics.workload.finished(
            duration,
            phases,
            self.outcome == "success",
            self.rows,
            self.bytes,
        );
        let elapsed = duration.as_secs_f64();
        self.metrics.duration.record(elapsed, &attrs);
        tracing::info!(
            engine_id = self.engine.id,
            engine_uuid = %self.engine.uuid,
            backend_uuid = %self.engine.backend_uuid,
            query_id = query_id.as_deref().unwrap_or(""),
            transport = self.transport,
            outcome = self.outcome,
            duration_seconds = elapsed,
            rows = self.rows,
            batches = self.batches,
            "Query completed"
        );
        self.engine.active.fetch_sub(1, Ordering::Release);
        self.metrics.active.add(-1, &self.attributes);
        self.capacity_changed.notify_waiters();
    }
}

struct Queued<'a> {
    _permit: OwnedSemaphorePermit,
    metrics: &'a Metrics,
    started: Instant,
}

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.metrics.queued.add(-1, &[]);
        self.metrics.workload.queue_wait(self.started.elapsed());
    }
}

pub struct EnginePool {
    uuid: Uuid,
    engines: Vec<Arc<Engine>>,
    capacity: Arc<CapacitySampler>,
    last_cache_sample: Mutex<Instant>,
    catalogs: Arc<CatalogClients>,
    policy: Policy,
    next: Mutex<usize>,
    metrics: Arc<Metrics>,
    admission_gate: Mutex<()>,
    queue: Arc<dyn AdmissionQueue>,
    capacity_changed: Arc<Notify>,
    draining: CancellationToken,
    cancel_queries: CancellationToken,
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
    _slots: ObservableGauge<u64>,
    _backend_metrics: BackendMetrics,
}

impl EnginePool {
    pub async fn new(
        backend_uuid: Uuid,
        size: usize,
        policy: Policy,
        catalogs: Catalogs,
        engine_config: DataFusionConfig,
        admission: AdmissionConfig,
    ) -> Result<Self> {
        ensure!(size > 0, "pool must contain at least one engine");
        ensure!(
            !admission.query_limits.execution.is_zero()
                && !admission.query_limits.stream_idle.is_zero(),
            "execution and stream idle deadlines must be positive"
        );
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
        let backend_thresholds = admission.backend_thresholds;
        ensure!(
            backend_thresholds.cpu > 0.0
                && backend_thresholds.cpu <= 1.0
                && backend_thresholds.memory > 0.0
                && backend_thresholds.memory <= 1.0,
            "backend utilization thresholds must be in (0, 1]"
        );
        let capacity = Arc::new(CapacitySampler::new(backend_thresholds));
        if admission.spill.enabled
            && let Some(path) = &admission.spill.directory
        {
            std::fs::create_dir_all(path)
                .with_context(|| format!("create spill directory {}", path.display()))?;
        }
        let sessions = engine_config.sessions(size, resources.cpu_threads)?;
        let queue = admission
            .queue
            .connect(
                admission.queue_capacity,
                admission.enabled
                    && admission.queue_capacity > 0
                    && admission.saturation_policy != SaturationPolicy::Reject,
            )
            .await?;
        let draining = CancellationToken::new();
        let mut engines = Vec::with_capacity(size);
        for (id, session_config) in sessions.into_iter().enumerate() {
            let runtime = EngineRuntime::new(id, resources.cpu_threads)?;
            let mode = if !admission.spill.enabled {
                DiskManagerMode::Disabled
            } else if let Some(directory) = &admission.spill.directory {
                DiskManagerMode::Directories(vec![directory.clone()])
            } else {
                DiskManagerMode::OsTmpDirectory
            };
            let mut disk = DiskManager::builder().with_mode(mode);
            if let Some(limit) = admission.spill.limit_bytes {
                disk = disk.with_max_temp_directory_size(limit);
            }
            let datafusion_runtime = RuntimeEnvBuilder::new()
                .with_memory_limit(resources.memory_bytes, 1.0)
                .with_disk_manager_builder(disk)
                .build_arc()?;
            let cache_load = sample_caches(&datafusion_runtime);
            let target_partitions = session_config.target_partitions();
            let batch_size = session_config.batch_size();
            let context = SessionContext::new_with_config_rt(session_config, datafusion_runtime);
            let uuid = Uuid::new_v4();
            engines.push(Arc::new(Engine {
                id,
                uuid,
                backend_uuid,
                metric_attributes: [
                    KeyValue::new("engine.id", id as i64),
                    KeyValue::new("engine.uuid", uuid.to_string()),
                ],
                context,
                active: AtomicUsize::new(0),
                total: AtomicU64::new(0),
                runtime,
                resources,
                concurrency: admission.concurrency_per_engine,
                target_partitions,
                batch_size,
                admission_enabled: admission.enabled,
                draining: draining.clone(),
                last_admission: Mutex::new(None),
                buffered_result_bytes: Arc::new(AtomicU64::new(0)),
                cached_storage: Mutex::new(cache_load),
            }));
        }
        let handles = engines
            .iter()
            .map(|engine| engine.runtime.handle().clone())
            .collect();
        let catalogs = Arc::new(CatalogClients::connect(catalogs, handles).await?);
        let sampled_engines: Vec<_> = engines.iter().map(Arc::downgrade).collect();
        let backend_metrics = BackendMetrics::new(&capacity, &sampled_engines);
        let meter = opentelemetry::global::meter("probe");
        let activity = Arc::new(ActivityLog::default());
        let slots_activity = Arc::downgrade(&activity);
        let slot_engines = sampled_engines.clone();
        let slots = meter
            .u64_observable_gauge("probe.engine.slots")
            .with_callback(move |observer| {
                if let Some(activity) = slots_activity.upgrade() {
                    for (id, counts) in activity.slot_counts(size).into_iter().enumerate() {
                        let Some(engine) = slot_engines[id].upgrade() else {
                            continue;
                        };
                        for (phase, count) in SlotPhase::ALL.into_iter().zip(counts) {
                            observer.observe(
                                count,
                                &[
                                    engine.metric_attributes[0].clone(),
                                    engine.metric_attributes[1].clone(),
                                    KeyValue::new("phase", phase.label()),
                                ],
                            );
                        }
                    }
                }
            })
            .build();
        let samples = sampled_engines.clone();
        let saturation = meter
            .f64_observable_gauge("probe.engine.saturation")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(engine.load().saturation, &engine.metric_attributes);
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
                        &engine.metric_attributes,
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
                        &engine.metric_attributes,
                    );
                }
            })
            .build();
        let samples = sampled_engines.clone();
        let memory_utilization = meter
            .f64_observable_gauge("probe.engine.memory.utilization")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(engine.load().memory_utilization, &engine.metric_attributes);
                }
            })
            .build();
        let samples = sampled_engines.clone();
        let cpu_utilization = meter
            .f64_observable_gauge("probe.engine.cpu.utilization")
            .with_callback(move |observer| {
                for engine in samples.iter().filter_map(|engine| engine.upgrade()) {
                    if let Some(utilization) = engine.runtime.cpu().utilization {
                        observer.observe(utilization, &engine.metric_attributes);
                    }
                }
            })
            .build();
        let cpu_seconds = meter
            .f64_observable_counter("probe.engine.cpu.time")
            .with_unit("s")
            .with_callback(move |observer| {
                for engine in sampled_engines.iter().filter_map(|engine| engine.upgrade()) {
                    observer.observe(engine.runtime.cpu().seconds, &engine.metric_attributes);
                }
            })
            .build();
        Ok(Self {
            uuid: backend_uuid,
            engines,
            capacity,
            last_cache_sample: Mutex::new(Instant::now()),
            catalogs,
            policy,
            next: Mutex::new(0),
            metrics: Arc::new(Metrics::new()),
            admission_gate: Mutex::new(()),
            queue,
            capacity_changed: Arc::new(Notify::new()),
            draining,
            cancel_queries: CancellationToken::new(),
            waiting: Arc::new(Semaphore::new(admission.queue_capacity)),
            admission,
            rejected: AtomicU64::new(0),
            activity,
            _saturation: saturation,
            _memory: memory,
            _memory_utilization: memory_utilization,
            _cpu_utilization: cpu_utilization,
            _cpu_seconds: cpu_seconds,
            _memory_limit: memory_limit,
            _slots: slots,
            _backend_metrics: backend_metrics,
        })
    }

    #[cfg(test)]
    pub fn loads(&self) -> Vec<EngineLoad> {
        self.engine_reports(self.admission.enabled && self.capacity.saturated())
    }

    pub fn load(&self, uuid: Uuid) -> Option<EngineLoad> {
        let blocked = self.admission.enabled && self.capacity.saturated();
        self.engines
            .iter()
            .find(|engine| engine.uuid == uuid)
            .map(|engine| {
                let mut load = engine.report();
                load.accepting_queries &= !blocked;
                load
            })
    }

    fn engine_reports(&self, blocked: bool) -> Vec<EngineLoad> {
        self.engines
            .iter()
            .map(|engine| {
                let mut load = engine.report();
                load.accepting_queries &= !blocked;
                load
            })
            .collect()
    }

    pub fn status(&self) -> EnginePoolLoad {
        let mut resources = self.capacity.load();
        let engines = self.engine_reports(self.admission.enabled && resources.saturated);
        for engine in &engines {
            add_engine_memory(&mut resources, engine);
        }
        resources.accepting_queries = engines.iter().any(|engine| engine.accepting_queries);
        let capacity = legacy_capacity(&resources);
        EnginePoolLoad {
            backend_uuid: self.uuid,
            draining: self.is_draining(),
            policy: self.policy,
            admission: self.admission_load(&engines),
            engines,
            capacity,
            resources: Some(resources),
            workload: Some(
                self.metrics
                    .workload
                    .snapshot(&self.activity, self.engines.len()),
            ),
        }
    }

    pub fn catalogs(&self) -> &CatalogClients {
        &self.catalogs
    }

    pub fn sample_resources(&self) {
        for engine in &self.engines {
            engine.runtime.cpu();
        }
        self.capacity.refresh();
        let mut sampled = self.last_cache_sample.lock().unwrap();
        if sampled.elapsed() >= Duration::from_secs(5) {
            *sampled = Instant::now();
            for engine in &self.engines {
                let storage = sample_caches(&engine.context.runtime_env());
                *engine.cached_storage.lock().unwrap() = storage;
            }
        }
    }

    pub fn is_draining(&self) -> bool {
        self.draining.is_cancelled()
    }

    pub fn start_draining(&self) {
        let _admission = self.next.lock().expect("pool lock poisoned");
        self.draining.cancel();
    }

    pub fn cancel_running(&self) {
        self.cancel_queries.cancel();
    }

    pub async fn wait_for_idle(&self) {
        loop {
            let changed = self.capacity_changed.notified();
            if self
                .engines
                .iter()
                .all(|engine| engine.active.load(Ordering::Acquire) == 0)
            {
                return;
            }
            changed.await;
        }
    }

    pub async fn draining(&self) {
        self.draining.cancelled().await;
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

    fn admission_load(&self, engines: &[EngineLoad]) -> AdmissionLoad {
        let (saturated_engines, sampling_engines) =
            engines.iter().fold((0, 0), |(saturated, sampling), load| {
                (
                    saturated + usize::from(load.saturated),
                    sampling + usize::from(load.awaiting_cpu_sample && self.admission.enabled),
                )
            });
        AdmissionLoad {
            enabled: self.admission.enabled,
            saturation_policy: self.admission.saturation_policy,
            saturated_engines,
            sampling_engines,
            queue_deadline_ms: self.admission.queue_deadline.as_millis(),
            queued: self.admission.queue_capacity - self.waiting.available_permits(),
            queue_capacity: self.admission.queue_capacity,
            queue_backend: self.queue.name().to_owned(),
            concurrency_per_engine: self.admission.concurrency_per_engine,
            cpu_threshold: self.admission.resources.cpu_threshold,
            memory_threshold: self.admission.resources.memory_threshold,
            rejected: self.rejected.load(Ordering::Relaxed),
        }
    }

    fn rejected(&self, transport: &'static str, error: AdmissionRejected) -> AdmissionRejected {
        self.rejected.fetch_add(1, Ordering::Relaxed);
        self.metrics.workload.rejected(!matches!(
            error,
            AdmissionRejected::QueueUnavailable | AdmissionRejected::Draining
        ));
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
        let started = Instant::now();
        let lease = tokio::select! {
            biased;
            _ = self.draining() => Err(AdmissionRejected::Draining),
            lease = self.acquire(transport, trace) => lease,
        };
        self.metrics.workload.admission_wait(started.elapsed());
        lease.map_err(|error| self.rejected(transport, error).into())
    }

    async fn acquire(
        &self,
        transport: &'static str,
        trace: Option<&QueryTrace>,
    ) -> std::result::Result<Lease, AdmissionRejected> {
        if !self.admission.enabled {
            return Ok(self
                .try_lease(transport)?
                .expect("non-admitted routing has capacity"));
        }
        let started = Instant::now();
        let attributes = [KeyValue::new("transport", transport)];
        let reservation = {
            // Serialize the empty-queue fast path with reserving space so a
            // new arrival cannot bypass work that is already waiting.
            let _gate = self.admission_gate.lock().unwrap();
            let reject = self.admission.saturation_policy == SaturationPolicy::Reject;
            if (reject || self.waiting.available_permits() == self.admission.queue_capacity)
                && let Some(lease) = self.try_lease(transport)?
            {
                self.metrics
                    .queue_wait
                    .record(started.elapsed().as_secs_f64(), &attributes);
                return Ok(lease);
            }
            if reject {
                return Err(AdmissionRejected::Saturated);
            }
            self.waiting
                .clone()
                .try_acquire_owned()
                .map_err(|_| AdmissionRejected::QueueFull)?
        };
        self.metrics.queued.add(1, &[]);
        if let Some(trace) = trace {
            trace.status(QueryStatus::Queued);
        }
        let _queued = Queued {
            _permit: reservation,
            metrics: &self.metrics,
            started: Instant::now(),
        };
        let wait = async {
            let turn = self.queue.wait_turn().await?;
            loop {
                if turn.is_disconnected() {
                    return Err(AdmissionRejected::QueueUnavailable);
                }
                let notified = self.capacity_changed.notified();
                if let Some(lease) = self.try_lease(transport)? {
                    return Ok(lease);
                }
                // Resource pressure can subside while queries remain active.
                tokio::select! {
                    _ = turn.disconnected() => return Err(AdmissionRejected::QueueUnavailable),
                    _ = notified => {},
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {},
                }
            }
        };
        let lease = if self.admission.saturation_policy == SaturationPolicy::QueueWithDeadline {
            tokio::time::timeout(self.admission.queue_deadline, wait)
                .await
                .map_err(|_| AdmissionRejected::Deadline)??
        } else {
            wait.await?
        };
        self.metrics
            .queue_wait
            .record(started.elapsed().as_secs_f64(), &attributes);
        Ok(lease)
    }

    fn try_lease(
        &self,
        transport: &'static str,
    ) -> std::result::Result<Option<Lease>, AdmissionRejected> {
        let mut next = self.next.lock().expect("pool lock poisoned");
        if self.is_draining() {
            return Err(AdmissionRejected::Draining);
        }
        if self.admission.enabled {
            self.capacity.refresh();
            if self.capacity.saturated() {
                if self.admission.saturation_policy == SaturationPolicy::Reject {
                    return Err(AdmissionRejected::BackendSaturated);
                }
                return Ok(None);
            }
        }
        let offset = *next;
        let mut waiting_for_cpu = false;
        let mut available = (0..self.engines.len())
            .map(|i| (offset + i) % self.engines.len())
            .map(|i| (i, self.engines[i].load()))
            .filter(|(_, load)| {
                waiting_for_cpu |= load.awaiting_cpu_sample;
                load.accepting_queries
            });
        let chosen = match self.policy {
            Policy::RoundRobin => available.next(),
            Policy::LeastUsed => available.min_by(|(_, a), (_, b)| {
                a.resource_pressure
                    .total_cmp(&b.resource_pressure)
                    .then_with(|| a.active_queries.cmp(&b.active_queries))
            }),
        };
        let Some((index, _)) = chosen else {
            if self.admission.saturation_policy == SaturationPolicy::Reject && waiting_for_cpu {
                return Err(AdmissionRejected::Sampling);
            }
            return Ok(None);
        };
        *next = (index + 1) % self.engines.len();
        let engine = self.engines[index].clone();
        *engine.last_admission.lock().unwrap() = Some(Instant::now());
        engine.active.fetch_add(1, Ordering::Relaxed);
        engine.total.fetch_add(1, Ordering::Relaxed);
        let attributes = [
            engine.metric_attributes[0].clone(),
            engine.metric_attributes[1].clone(),
            KeyValue::new("transport", transport),
        ];
        self.metrics.active.add(1, &attributes);
        Ok(Some(Lease {
            engine,
            metrics: self.metrics.clone(),
            attributes,
            started: Instant::now(),
            outcome: "error",
            transport,
            rows: 0,
            batches: 0,
            bytes: 0,
            activity: None,
            capacity_changed: self.capacity_changed.clone(),
        }))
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
            self.uuid,
            transport,
            &request.catalog,
            &request.database,
            &request.sql,
            client,
        );
        let mut lease = match self.admit(transport, Some(&trace)).await {
            Ok(lease) => lease,
            Err(error) => {
                if let Some(rejection) = error.downcast_ref::<AdmissionRejected>() {
                    trace.finish_with_reason(QueryStatus::Rejected, Some(rejection.reason()));
                } else {
                    trace.finish(QueryStatus::Failed);
                }
                return Err(error);
            }
        };
        trace.assign(lease.engine.id, lease.engine.uuid);
        let engine_id = lease.engine.id;
        let engine_uuid = lease.engine.uuid;
        let backend_uuid = self.uuid;
        let buffered_result_bytes = lease.engine.buffered_result_bytes.clone();
        let query_id = trace.id();
        let delivery = trace.delivery_trace();
        lease.activity = Some(trace);
        lease.outcome = "cancelled";
        let demand = Arc::new(Notify::new());
        let (cursor, cursor_state) = watch::channel(false);
        let (schema_sender, schema_receiver) = oneshot::channel();
        let (batch_sender, batch_receiver) = mpsc::channel(1);
        let catalogs = self.catalogs.clone();
        let worker = QueryWorker {
            demand: demand.clone(),
            cursor: cursor_state,
            schema: schema_sender,
            batches: batch_sender,
            budget: ExecutionBudget {
                remaining: self.admission.query_limits.execution,
                cancellation: self.cancel_queries.clone(),
            },
            idle: self.admission.query_limits.stream_idle,
        };
        let handle = lease.engine.runtime.handle().clone();
        let task = AbortOnDropHandle::new(handle.spawn(async move {
            let result = worker.run(&mut lease, catalogs, request).await;
            lease.outcome = match &result {
                Ok(()) => "success",
                Err(error) => error
                    .downcast_ref::<QueryStopped>()
                    .map_or("error", |stop| stop.reason()),
            };
            drop(lease);
            result
        }));
        let schema = match schema_receiver.await {
            Ok(schema) => schema,
            Err(_) => {
                task.await??;
                anyhow::bail!("query finished before returning a schema");
            }
        };
        Ok(QueryStream {
            query_id,
            engine_id,
            engine_uuid,
            backend_uuid,
            delivery,
            schema,
            batches: batch_receiver,
            task: Some(task),
            demand,
            cursor,
            pending: false,
            buffered_result_bytes,
        })
    }
}

fn add_engine_memory(resources: &mut BackendResourceLoad, engine: &EngineLoad) {
    resources.datafusion_reserved_bytes = resources
        .datafusion_reserved_bytes
        .saturating_add(engine.memory_reserved_bytes as u64);
    resources.datafusion_memory_limit_bytes = resources
        .datafusion_memory_limit_bytes
        .saturating_add(engine.memory_limit_bytes as u64);
    resources.buffered_result_bytes = resources
        .buffered_result_bytes
        .saturating_add(engine.buffered_result_bytes);
    add_storage(&mut resources.storage, &engine.storage);
}

fn legacy_capacity(resources: &BackendResourceLoad) -> Option<BackendCapacity> {
    let cpu = resources
        .cpu_constraints
        .iter()
        .min_by(|a, b| a.limit_cores.total_cmp(&b.limit_cores))?;
    let memory = resources
        .memory_constraints
        .iter()
        .min_by_key(|memory| memory.limit_bytes)?;
    Some(BackendCapacity {
        cpu_limit_cores: cpu.limit_cores,
        cpu_used_cores: cpu.used_cores,
        memory_limit_bytes: memory.limit_bytes,
        memory_used_bytes: memory.used_bytes,
    })
}

struct ExecutionBudget {
    remaining: Duration,
    cancellation: CancellationToken,
}

impl ExecutionBudget {
    async fn run<T>(&mut self, work: impl Future<Output = T>) -> Result<T> {
        if self.remaining.is_zero() {
            return Err(QueryStopped::ExecutionDeadline.into());
        }
        let started = Instant::now();
        let result = tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => return Err(QueryStopped::Shutdown.into()),
            result = tokio::time::timeout(self.remaining, work) => result,
        };
        self.remaining = self.remaining.saturating_sub(started.elapsed());
        if self.remaining.is_zero() {
            return Err(QueryStopped::ExecutionDeadline.into());
        }
        result.map_err(|_| QueryStopped::ExecutionDeadline.into())
    }
}

struct QueryWorker {
    demand: Arc<Notify>,
    cursor: watch::Receiver<bool>,
    schema: oneshot::Sender<SchemaRef>,
    batches: mpsc::Sender<RecordBatch>,
    budget: ExecutionBudget,
    idle: Duration,
}

impl QueryWorker {
    async fn run(
        self,
        lease: &mut Lease,
        catalogs: Arc<CatalogClients>,
        request: QueryRequest,
    ) -> Result<()> {
        let Self {
            demand,
            mut cursor,
            schema,
            batches,
            mut budget,
            idle,
        } = self;
        let mut stream = budget
            .run(prepare_query(
                lease.engine.context.clone(),
                catalogs,
                lease.engine.id,
                request,
            ))
            .await??;
        lease
            .metrics
            .planning
            .record(lease.started.elapsed().as_secs_f64(), &lease.attributes);
        if let Some(trace) = &lease.activity {
            trace.slot_phase(SlotPhase::DeliveryWait);
            trace.status(QueryStatus::Streaming);
        }
        schema
            .send(stream.schema())
            .map_err(|_| QueryStopped::ClientDisconnected)?;
        loop {
            loop {
                let awaiting_cursor = *cursor.borrow_and_update();
                tokio::select! {
                    biased;
                    _ = budget.cancellation.cancelled() => return Err(QueryStopped::Shutdown.into()),
                    changed = cursor.changed() => changed.map_err(|_| QueryStopped::ClientDisconnected)?,
                    _ = demand.notified() => break,
                    _ = tokio::time::sleep(idle), if !awaiting_cursor => {
                        return Err(QueryStopped::StreamIdle.into());
                    }
                }
            }
            if let Some(trace) = &lease.activity {
                trace.slot_phase(SlotPhase::Execution);
            }
            let Some(batch) = budget.run(stream.next()).await? else {
                return Ok(());
            };
            let batch = batch?;
            lease.record_batch(&batch);
            if let Some(trace) = &lease.activity {
                trace.slot_phase(SlotPhase::DeliveryWait);
            }
            batches
                .send(batch)
                .await
                .map_err(|_| QueryStopped::ClientDisconnected)?;
        }
    }
}

impl Lease {
    fn record_batch(&mut self, batch: &RecordBatch) {
        if self.batches == 0 {
            self.metrics.workload.first_batch(self.started.elapsed());
            self.metrics
                .first_batch
                .record(self.started.elapsed().as_secs_f64(), &self.attributes);
        }
        let rows = batch.num_rows() as u64;
        self.metrics.rows.add(rows, &self.attributes);
        self.metrics.batches.add(1, &self.attributes);
        let bytes = batch.get_array_memory_size() as u64;
        self.metrics.bytes.add(bytes, &self.attributes);
        self.metrics.workload.bytes(bytes);
        self.bytes += bytes;
        self.rows += rows;
        self.batches += 1;
        if let Some(trace) = &mut self.activity {
            trace.batch(rows);
        }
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
    let list_metadata = state.config().information_schema()
        && state
            .resolve_table_references(&statement)?
            .iter()
            .any(|reference| {
                reference.schema() == Some("information_schema")
                    && matches!(reference.table(), "tables" | "views" | "columns")
            });
    let provider = catalogs
        .provider(
            engine_id,
            &request.catalog,
            &request.database,
            list_metadata,
        )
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
    pub engine_uuid: Uuid,
    pub backend_uuid: Uuid,
    delivery: DeliveryTrace,
    schema: SchemaRef,
    batches: mpsc::Receiver<RecordBatch>,
    task: Option<AbortOnDropHandle<Result<()>>>,
    demand: Arc<Notify>,
    cursor: watch::Sender<bool>,
    pending: bool,
    pub(super) buffered_result_bytes: Arc<AtomicU64>,
}

impl QueryStream {
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize) {
        self.cursor.send_replace(false);
        self.delivery.record(channel, rows as u64, batches as u64);
    }

    pub fn mark_cursor(&self, waiting: bool) {
        self.cursor.send_replace(waiting);
        self.delivery.mark_cursor(waiting);
    }

    pub async fn check_open(&mut self) -> Result<()> {
        if self.task.as_ref().is_some_and(|task| task.is_finished()) {
            self.join().await?;
        }
        Ok(())
    }

    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        self.task.as_ref()?;
        if !self.pending {
            self.pending = true;
            self.demand.notify_one();
        }
        let batch = self.batches.recv().await;
        self.pending = false;
        match batch {
            Some(batch) => Some(Ok(batch)),
            None => self.join().await.err().map(Err),
        }
    }

    async fn join(&mut self) -> Result<()> {
        if let Some(task) = &mut self.task {
            let result = task.await;
            self.task = None;
            result.context("query worker failed")?
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod resource_tests {
    use super::*;

    #[tokio::test]
    async fn shared_backend_pressure_precedes_engine_routing_and_recovers() {
        use crate::contract::{CpuLoad, MemoryLoad, ResourceScope};

        let pool = EnginePool::new(
            Uuid::new_v4(),
            2,
            Policy::RoundRobin,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            AdmissionConfig {
                saturation_policy: SaturationPolicy::Reject,
                ..AdmissionConfig::default()
            },
        )
        .await
        .unwrap();
        let cpu = CpuLoad {
            scope: ResourceScope::Cgroup,
            used_cores: 1.9,
            limit_cores: 2.0,
            utilization: 0.95,
            throttled_period_fraction: Some(0.8),
        };
        pool.capacity.override_measurements(Some(cpu), None);
        assert!(
            pool.engines
                .iter()
                .all(|engine| engine.load().accepting_queries)
        );
        assert!(pool.status().resources.unwrap().saturated);
        assert!(pool.loads().iter().all(|engine| !engine.accepting_queries));
        assert!(matches!(
            pool.admit("test", None)
                .await
                .err()
                .unwrap()
                .downcast_ref::<AdmissionRejected>(),
            Some(AdmissionRejected::BackendSaturated)
        ));

        let memory = MemoryLoad {
            scope: ResourceScope::Cgroup,
            used_bytes: 950,
            pressure_bytes: 900,
            limit_bytes: 1000,
            utilization: 0.9,
        };
        pool.capacity.override_measurements(None, Some(memory));
        assert!(matches!(
            pool.admit("test", None)
                .await
                .err()
                .unwrap()
                .downcast_ref::<AdmissionRejected>(),
            Some(AdmissionRejected::BackendSaturated)
        ));

        pool.capacity.override_measurements(None, None);
        assert!(pool.admit("test", None).await.is_ok());
    }
    use datafusion::execution::memory_pool::MemoryConsumer;

    #[tokio::test]
    async fn memory_pressure_holds_the_queue_below_the_concurrency_ceiling() {
        let pool = EnginePool::new(
            Uuid::new_v4(),
            1,
            Policy::RoundRobin,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            AdmissionConfig {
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
        let first = pool.admit("test", None).await.unwrap();
        let memory_pool = pool.engines[0].context.runtime_env().memory_pool.clone();
        let reservation = MemoryConsumer::new("pressure-test").register(&memory_pool);
        reservation.try_grow(600 * 1024).unwrap();
        let load = pool.engines[0].load();
        assert_eq!(load.active_queries, 1);
        assert_eq!(load.saturation_reasons, [EngineSaturationReason::Memory]);
        let second = pool.admit("test", None);
        tokio::pin!(second);
        assert!(
            tokio::time::timeout(Duration::from_millis(360), &mut second)
                .await
                .is_err()
        );
        assert_eq!(pool.status().admission.queued, 1);
        drop(reservation);
        let second = tokio::time::timeout(Duration::from_secs(1), &mut second)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pool.engines[0].load().active_queries, 2);
        drop((first, second));
    }

    #[cfg(any(target_os = "linux", windows))]
    #[tokio::test]
    async fn fresh_cpu_sample_reopens_admission_when_the_engine_has_headroom() {
        let pool = EnginePool::new(
            Uuid::new_v4(),
            1,
            Policy::RoundRobin,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            AdmissionConfig {
                saturation_policy: SaturationPolicy::Reject,
                ..AdmissionConfig::default()
            },
        )
        .await
        .unwrap();
        let engine = &pool.engines[0];
        engine.runtime.handle().spawn(async {}).await.unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        engine.runtime.cpu();
        let first = pool.admit("test", None).await.unwrap();
        let load = engine.load();
        assert!(load.awaiting_cpu_sample);
        assert!(!load.saturated);
        let error = pool.admit("test", None).await.err().unwrap();
        assert!(matches!(
            error.downcast_ref::<AdmissionRejected>(),
            Some(AdmissionRejected::Sampling)
        ));
        tokio::time::sleep(Duration::from_millis(260)).await;
        let second = pool.admit("test", None).await.unwrap();
        assert_eq!(engine.load().active_queries, 2);
        drop((first, second));
    }

    #[tokio::test]
    async fn memory_pressure_rejects_admission_even_without_active_queries() {
        let pool = EnginePool::new(
            Uuid::new_v4(),
            1,
            Policy::LeastUsed,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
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
            Uuid::new_v4(),
            2,
            Policy::RoundRobin,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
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
