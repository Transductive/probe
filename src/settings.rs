//! Executable configuration mapping for environment variables and boot files.
//!
//! Builds the local backend, ingress, and monitor configuration together before
//! starting any listeners.

use std::{net::SocketAddr, time::Duration};

use anyhow::Result;
use probe::{
    ingress::{AdminConfig, BackendMonitor, IngressLimits, ListenerConfig, ScalingPolicy},
    limits::ResultLimits,
    local::{
        AdmissionConfig, AdmissionQueueConfig, BackendResourceThresholds, CatalogPaths,
        DataFusionConfig, EngineResources, LocalConfig, Policy, QueryCacheConfig, QueryLimits,
        RabbitMqConfig, SaturationPolicy, SpillConfig,
    },
};

pub struct Settings {
    pub local: LocalConfig,
    pub admin: AdminConfig,
    pub ingress_limits: IngressLimits,
    pub websocket_origins: String,
    pub backend_monitor: BackendMonitor,
    pub listeners: ListenerConfig,
    pub drain_timeout: Duration,
}

pub fn env<T: std::str::FromStr>(key: &str, default: T) -> Result<T> {
    match std::env::var(key) {
        Ok(value) => value
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid value for {key}")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

impl Settings {
    pub fn load() -> Result<Self> {
        let admin = AdminConfig::new(
            env("PROBE_GRAFANA_ENABLED", false)?,
            &env("PROBE_GRAFANA_URL", String::new())?,
        )?;
        let routing = match env("PROBE_POOL_POLICY", "round_robin".to_owned())?.as_str() {
            "round_robin" => Policy::RoundRobin,
            "least_used" => Policy::LeastUsed,
            _ => anyhow::bail!("PROBE_POOL_POLICY must be round_robin or least_used"),
        };
        let saturation_policy =
            match env("PROBE_SATURATION_POLICY", "queue_with_deadline".to_owned())?.as_str() {
                "queue" => SaturationPolicy::Queue,
                "reject" => SaturationPolicy::Reject,
                "queue_with_deadline" => SaturationPolicy::QueueWithDeadline,
                _ => anyhow::bail!(
                    "PROBE_SATURATION_POLICY must be queue, reject, or queue_with_deadline"
                ),
            };
        let defaults = AdmissionConfig::default();
        let queue = match env("PROBE_ADMISSION_QUEUE_BACKEND", "memory".to_owned())?.as_str() {
            "memory" => AdmissionQueueConfig::Memory,
            "rabbitmq" => AdmissionQueueConfig::RabbitMq(RabbitMqConfig::new(
                &std::env::var("PROBE_RABBITMQ_URL").map_err(|_| {
                    anyhow::anyhow!("PROBE_RABBITMQ_URL is required for RabbitMQ admission")
                })?,
                Duration::from_millis(env("PROBE_RABBITMQ_TIMEOUT_MS", 5_000_u64)?),
            )?),
            _ => anyhow::bail!("PROBE_ADMISSION_QUEUE_BACKEND must be memory or rabbitmq"),
        };
        let admission = AdmissionConfig {
            enabled: env("PROBE_ADMISSION_ENABLED", defaults.enabled)?,
            concurrency_per_engine: env(
                "PROBE_ENGINE_CONCURRENCY",
                defaults.concurrency_per_engine,
            )?,
            queue_capacity: env("PROBE_QUEUE_CAPACITY", defaults.queue_capacity)?,
            client_queue_capacity: env(
                "PROBE_CLIENT_QUEUE_CAPACITY",
                defaults.client_queue_capacity,
            )?,
            queue,
            saturation_policy,
            queue_deadline: Duration::from_millis(env("PROBE_QUEUE_DEADLINE_MS", 30_000_u64)?),
            resources: EngineResources {
                cpu_threads: env("PROBE_ENGINE_CPU_THREADS", defaults.resources.cpu_threads)?,
                memory_bytes: env("PROBE_ENGINE_MEMORY_BYTES", defaults.resources.memory_bytes)?,
                cpu_threshold: env(
                    "PROBE_ENGINE_CPU_THRESHOLD",
                    defaults.resources.cpu_threshold,
                )?,
                memory_threshold: env(
                    "PROBE_ENGINE_MEMORY_THRESHOLD",
                    defaults.resources.memory_threshold,
                )?,
            },
            backend_thresholds: BackendResourceThresholds {
                cpu: env(
                    "PROBE_BACKEND_CPU_THRESHOLD",
                    defaults.backend_thresholds.cpu,
                )?,
                memory: env(
                    "PROBE_BACKEND_MEMORY_THRESHOLD",
                    defaults.backend_thresholds.memory,
                )?,
            },
            spill: SpillConfig {
                enabled: env("PROBE_SPILL_ENABLED", true)?,
                directory: std::env::var_os("PROBE_SPILL_DIR")
                    .filter(|path| !path.is_empty())
                    .map(Into::into),
                limit_bytes: Some(env("PROBE_ENGINE_SPILL_LIMIT_BYTES", 0_u64)?)
                    .filter(|limit| *limit > 0),
                pool_limit_bytes: env(
                    "PROBE_POOL_SPILL_LIMIT_BYTES",
                    defaults.spill.pool_limit_bytes,
                )?,
                admission_threshold: env(
                    "PROBE_POOL_SPILL_THRESHOLD",
                    defaults.spill.admission_threshold,
                )?,
                minimum_free_bytes: env(
                    "PROBE_SPILL_MIN_FREE_BYTES",
                    defaults.spill.minimum_free_bytes,
                )?,
            },
            query_limits: QueryLimits {
                execution: Duration::from_millis(env("PROBE_EXECUTION_TIMEOUT_MS", 120_000_u64)?),
                stream_idle: Duration::from_millis(env(
                    "PROBE_STREAM_IDLE_TIMEOUT_MS",
                    30_000_u64,
                )?),
            },
        };
        let mut catalogs = CatalogPaths::default();
        match std::env::var("PROBE_CATALOG_CONFIG") {
            Ok(boot) => {
                catalogs.boot = boot.into();
                catalogs.allow_missing_boot = false;
            }
            Err(std::env::VarError::NotPresent) => {}
            Err(error) => return Err(error.into()),
        }
        catalogs.runtime = env("PROBE_CATALOG_REGISTRY", catalogs.runtime)?;
        catalogs.operations.concurrency = env(
            "PROBE_CATALOG_MAX_CONCURRENT_REQUESTS",
            catalogs.operations.concurrency,
        )?;
        catalogs.operations.timeout =
            Duration::from_millis(env("PROBE_CATALOG_TIMEOUT_MS", 30_000_u64)?);
        catalogs.operations.max_catalogs =
            env("PROBE_CATALOG_MAX_COUNT", catalogs.operations.max_catalogs)?;
        catalogs.operations.max_registry_bytes = env(
            "PROBE_CATALOG_MAX_REGISTRY_BYTES",
            catalogs.operations.max_registry_bytes,
        )?;
        catalogs.operations.circuit.enabled = env("PROBE_CATALOG_BREAKER_ENABLED", true)?;
        catalogs.operations.circuit.failure_threshold =
            env("PROBE_CATALOG_BREAKER_FAILURES", 3_usize)?;
        catalogs.operations.circuit.cooldown =
            Duration::from_millis(env("PROBE_CATALOG_BREAKER_COOLDOWN_MS", 30_000_u64)?);
        catalogs.operations.circuit.call_timeout =
            Duration::from_millis(env("PROBE_CATALOG_CALL_TIMEOUT_MS", 10_000_u64)?);
        catalogs.operations.circuit.max_in_flight =
            env("PROBE_CATALOG_MAX_INFLIGHT_PER_CATALOG", 4_usize)?;
        catalogs.operations.fail_fast_boot = env("PROBE_CATALOG_FAIL_FAST_BOOT", false)?;
        catalogs.operations.reconnect_interval =
            Duration::from_millis(env("PROBE_CATALOG_RECONNECT_MS", 5000_u64)?);
        let storage = &mut catalogs.operations.storage;
        storage.pool_limit = env("PROBE_STORAGE_POOL_IO_LIMIT", storage.pool_limit)?;
        storage.engine_limit = env("PROBE_STORAGE_ENGINE_IO_LIMIT", storage.engine_limit)?;
        storage.manifest_concurrency = env(
            "PROBE_ICEBERG_MANIFEST_CONCURRENCY",
            storage.manifest_concurrency,
        )?;
        storage.file_concurrency = env("PROBE_ICEBERG_FILE_CONCURRENCY", storage.file_concurrency)?;
        storage.range_concurrency =
            env("PROBE_ICEBERG_RANGE_CONCURRENCY", storage.range_concurrency)?;
        storage.circuit.enabled = env("PROBE_STORAGE_BREAKER_ENABLED", true)?;
        storage.circuit.failure_threshold = env(
            "PROBE_STORAGE_BREAKER_FAILURES",
            storage.circuit.failure_threshold,
        )?;
        storage.circuit.cooldown =
            Duration::from_millis(env("PROBE_STORAGE_BREAKER_COOLDOWN_MS", 30_000_u64)?);
        storage.circuit.call_timeout =
            Duration::from_millis(env("PROBE_STORAGE_CALL_TIMEOUT_MS", 10_000_u64)?);
        storage.circuit.max_in_flight = env(
            "PROBE_STORAGE_CATALOG_IO_LIMIT",
            storage.circuit.max_in_flight,
        )?;

        Ok(Self {
            local: LocalConfig {
                backend_uuid: uuid::Uuid::new_v4(),
                engine_count: env("PROBE_POOL_SIZE", 3_usize)?,
                routing,
                admission,
                engine_config: DataFusionConfig::load(
                    std::env::var_os("PROBE_ENGINE_CONFIG")
                        .filter(|path| !path.is_empty())
                        .map(Into::into),
                )?,
                catalogs,
                cursor_ttl: Duration::from_secs(env("PROBE_CURSOR_TTL_SECONDS", 60_u64)?),
                cursor_capacity: env("PROBE_CURSOR_CAPACITY", 128_usize)?,
                inline_rows: env("PROBE_INLINE_ROWS", 1000_usize)?,
                inline_bytes: env("PROBE_INLINE_BYTES", 1024 * 1024_usize)?,
                query_cache: QueryCacheConfig {
                    memory_bytes: env(
                        "PROBE_QUERY_CACHE_MEMORY_BYTES",
                        QueryCacheConfig::default().memory_bytes,
                    )?,
                    disk_bytes: env("PROBE_QUERY_CACHE_DISK_BYTES", 0_usize)?,
                    directory: std::env::var_os("PROBE_QUERY_CACHE_DIR")
                        .filter(|path| !path.is_empty())
                        .map(Into::into),
                    max_entry_bytes: env(
                        "PROBE_QUERY_CACHE_MAX_ENTRY_BYTES",
                        QueryCacheConfig::default().max_entry_bytes,
                    )?,
                    max_entries: env(
                        "PROBE_QUERY_CACHE_MAX_ENTRIES",
                        QueryCacheConfig::default().max_entries,
                    )?,
                    max_ttl: Duration::from_secs(env(
                        "PROBE_QUERY_CACHE_MAX_TTL_SECONDS",
                        QueryCacheConfig::default().max_ttl.as_secs(),
                    )?),
                },
                history: probe::local::HistoryConfig {
                    capacity: env("PROBE_QUERY_HISTORY_CAPACITY", 128_usize)?,
                    ttl: Some(Duration::from_secs(env(
                        "PROBE_QUERY_HISTORY_TTL_SECONDS",
                        3600_u64,
                    )?))
                    .filter(|ttl| !ttl.is_zero()),
                },
                result_limits: ResultLimits {
                    total_bytes: env(
                        "PROBE_RESULT_BUDGET_BYTES",
                        ResultLimits::default().total_bytes,
                    )?,
                    batch_bytes: env("PROBE_MAX_BATCH_BYTES", ResultLimits::default().batch_bytes)?,
                    cursor_bytes: env(
                        "PROBE_MAX_CURSOR_BYTES",
                        ResultLimits::default().cursor_bytes,
                    )?,
                    encoded_bytes: env(
                        "PROBE_MAX_ENCODED_BYTES",
                        ResultLimits::default().encoded_bytes,
                    )?,
                },
            },
            admin,
            ingress_limits: IngressLimits {
                requests: env(
                    "PROBE_MAX_INGRESS_REQUESTS",
                    IngressLimits::default().requests,
                )?,
                cursor_requests: env(
                    "PROBE_MAX_CURSOR_REQUESTS",
                    IngressLimits::default().cursor_requests,
                )?,
                admin_requests: env(
                    "PROBE_MAX_ADMIN_REQUESTS",
                    IngressLimits::default().admin_requests,
                )?,
                ui_requests: env(
                    "PROBE_MAX_UI_REQUESTS",
                    IngressLimits::default().ui_requests,
                )?,
                event_streams: env(
                    "PROBE_MAX_EVENT_STREAMS",
                    IngressLimits::default().event_streams,
                )?,
                delivery_idle: Duration::from_millis(env(
                    "PROBE_STREAM_IDLE_TIMEOUT_MS",
                    30_000_u64,
                )?),
                request_body_timeout: Duration::from_millis(env(
                    "PROBE_REQUEST_BODY_TIMEOUT_MS",
                    30_000_u64,
                )?),
                http_connections: env(
                    "PROBE_MAX_HTTP_CONNECTIONS",
                    IngressLimits::default().http_connections,
                )?,
                flight_connections: env(
                    "PROBE_MAX_FLIGHT_CONNECTIONS",
                    IngressLimits::default().flight_connections,
                )?,
                connection_header_timeout: Duration::from_millis(env(
                    "PROBE_CONNECTION_HEADER_TIMEOUT_MS",
                    10_000_u64,
                )?),
                connection_idle_timeout: Duration::from_millis(env(
                    "PROBE_CONNECTION_IDLE_TIMEOUT_MS",
                    60_000_u64,
                )?),
                websocket_connections: env(
                    "PROBE_MAX_WS_CONNECTIONS",
                    IngressLimits::default().websocket_connections,
                )?,
                websocket_operations: env(
                    "PROBE_MAX_WS_OPERATIONS",
                    IngressLimits::default().websocket_operations,
                )?,
            },
            websocket_origins: env("PROBE_WS_ALLOWED_ORIGINS", String::new())?,
            backend_monitor: BackendMonitor::new(
                &env("PROBE_MONITOR_ENDPOINTS", String::new())?,
                Duration::from_millis(env("PROBE_MONITOR_INTERVAL_MS", 5_000_u64)?),
                Duration::from_millis(env("PROBE_MONITOR_WINDOW_MS", 30_000_u64)?),
                env("PROBE_MONITOR_MAX_ENGINES_PER_BACKEND", 6_usize)?,
                ScalingPolicy {
                    pressure_fraction: env("PROBE_MONITOR_PRESSURE_FRACTION", 0.8_f64)?,
                    queue_wait_target_ms: env("PROBE_MONITOR_QUEUE_WAIT_TARGET_MS", 250_u64)?,
                    rejection_fraction: env("PROBE_MONITOR_REJECTION_FRACTION", 0.05_f64)?,
                    throttle_fraction: env("PROBE_MONITOR_CPU_THROTTLE_FRACTION", 0.2_f64)?,
                    consumer_wait_fraction: env("PROBE_MONITOR_CONSUMER_WAIT_FRACTION", 0.7_f64)?,
                    minimum_observations: env("PROBE_MONITOR_MIN_OBSERVATIONS", 10_u64)?,
                    workload_tolerance: env("PROBE_MONITOR_WORKLOAD_TOLERANCE", 0.25_f64)?,
                    marginal_efficiency: env("PROBE_MONITOR_MIN_MARGINAL_EFFICIENCY", 0.5_f64)?,
                    baseline_max_age_seconds: env(
                        "PROBE_MONITOR_BASELINE_MAX_AGE_SECONDS",
                        86_400_u64,
                    )?,
                },
                Some(env(
                    "PROBE_MONITOR_STATE_FILE",
                    std::path::PathBuf::from("config/monitor.runtime.json"),
                )?)
                .filter(|path| !path.as_os_str().is_empty()),
            )?,
            listeners: ListenerConfig {
                http: env("PROBE_HTTP_ADDR", SocketAddr::from(([127, 0, 0, 1], 8080)))?,
                flight: env(
                    "PROBE_FLIGHT_ADDR",
                    SocketAddr::from(([127, 0, 0, 1], 50051)),
                )?,
                ui_dir: env("PROBE_UI_DIR", "web/dist".into())?,
            },
            drain_timeout: Duration::from_millis(env("PROBE_DRAIN_TIMEOUT_MS", 15_000_u64)?),
        })
    }
}
