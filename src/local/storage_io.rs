//! Bounds actual Iceberg storage requests across scans, catalogs and engine runtimes.

use std::{
    error::Error as _,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use anyhow::{Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::{
    Error, ErrorKind as IcebergErrorKind,
    io::{
        FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
        StorageFactory,
    },
};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use opentelemetry::{KeyValue, metrics::ObservableGauge};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio_util::sync::CancellationToken;

use super::catalog_circuit::{CatalogCircuit, CatalogCircuitConfig};
use crate::contract::{ErrorKind, ServiceError};

/// Bounded Iceberg metadata-file and data-file I/O concurrency.
#[derive(Clone, Copy, Debug)]
pub struct StorageIoConfig {
    /// Maximum concurrent storage calls across the engine pool.
    pub pool_limit: usize,
    /// Maximum concurrent storage calls for one engine.
    pub engine_limit: usize,
    /// Native Iceberg manifest planning concurrency per scan.
    pub manifest_concurrency: usize,
    /// Native Iceberg data-file reader concurrency per scan.
    pub file_concurrency: usize,
    /// Native Iceberg range fetch concurrency per reader.
    pub range_concurrency: usize,
    /// Shared per-catalog storage circuit breaker and call limit.
    pub circuit: CatalogCircuitConfig,
}

impl Default for StorageIoConfig {
    fn default() -> Self {
        Self {
            pool_limit: 24,
            engine_limit: 8,
            manifest_concurrency: 2,
            file_concurrency: 2,
            range_concurrency: 4,
            circuit: CatalogCircuitConfig {
                max_in_flight: 8,
                ..Default::default()
            },
        }
    }
}

impl StorageIoConfig {
    /// Check that storage and circuit limits are positive and within semaphore bounds.
    pub fn validate(self) -> Result<()> {
        self.circuit.validate()?;
        ensure!(
            [
                self.pool_limit,
                self.engine_limit,
                self.manifest_concurrency,
                self.file_concurrency,
                self.range_concurrency
            ]
            .into_iter()
            .all(|limit| limit > 0 && limit <= Semaphore::MAX_PERMITS),
            "Iceberg storage concurrency limits must be positive and within bounds"
        );
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct StoragePool {
    pub config: StorageIoConfig,
    pool: Arc<Semaphore>,
    engines: Vec<Arc<Semaphore>>,
    waiting: Arc<Vec<AtomicUsize>>,
    shared_waiting: Arc<Vec<AtomicUsize>>,
    shutdown: CancellationToken,
    _gauge: ObservableGauge<u64>,
    _waiting_gauge: ObservableGauge<u64>,
}

struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn acquire_gate<G>(
    semaphore: &Arc<Semaphore>,
    on_wait: impl FnOnce() -> G,
    closed: &'static str,
) -> Result<OwnedSemaphorePermit, ServiceError> {
    match semaphore.clone().try_acquire_owned() {
        Ok(permit) => Ok(permit),
        Err(TryAcquireError::NoPermits) => {
            let _waiting = on_wait();
            semaphore
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| ServiceError::new(ErrorKind::Unavailable, closed))
        }
        Err(TryAcquireError::Closed) => Err(ServiceError::new(ErrorKind::Unavailable, closed)),
    }
}

impl StoragePool {
    pub fn new(config: StorageIoConfig, count: usize) -> Arc<Self> {
        let pool = Arc::new(Semaphore::new(config.pool_limit));
        let engines = (0..count)
            .map(|_| Arc::new(Semaphore::new(config.engine_limit)))
            .collect::<Vec<_>>();
        let engine_refs = engines.iter().map(Arc::downgrade).collect::<Vec<_>>();
        let waiting = Arc::new((0..count).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>());
        let shared_waiting = Arc::new((0..count).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>());
        let wait_ref = Arc::downgrade(&waiting);
        let shared_ref = Arc::downgrade(&shared_waiting);
        let waiting_gauge = opentelemetry::global::meter("probe")
            .u64_observable_gauge("probe.storage.io.waiting")
            .with_callback(move |observer| {
                for (kind, counters) in [("all", &wait_ref), ("shared", &shared_ref)] {
                    if let Some(counters) = counters.upgrade() {
                        let mut total = 0;
                        for (id, counter) in counters.iter().enumerate() {
                            let value = counter.load(Ordering::Relaxed) as u64;
                            total += value;
                            observer.observe(
                                value,
                                &[
                                    KeyValue::new("scope", "engine"),
                                    KeyValue::new("engine.id", id as i64),
                                    KeyValue::new("kind", kind),
                                ],
                            );
                        }
                        observer.observe(
                            total,
                            &[KeyValue::new("scope", "pool"), KeyValue::new("kind", kind)],
                        );
                    }
                }
            })
            .build();
        let pool_ref = Arc::downgrade(&pool);
        let gauge = opentelemetry::global::meter("probe")
            .u64_observable_gauge("probe.storage.io.in_flight")
            .with_callback(move |observer| {
                if let Some(pool) = pool_ref.upgrade() {
                    observer.observe(
                        (config.pool_limit - pool.available_permits()) as u64,
                        &[KeyValue::new("scope", "pool")],
                    );
                }
                for (id, engine) in engine_refs.iter().enumerate() {
                    if let Some(engine) = engine.upgrade() {
                        observer.observe(
                            (config.engine_limit - engine.available_permits()) as u64,
                            &[
                                KeyValue::new("scope", "engine"),
                                KeyValue::new("engine.id", id as i64),
                            ],
                        );
                    }
                }
            })
            .build();
        Arc::new(Self {
            config,
            pool,
            engines,
            waiting,
            shared_waiting,
            shutdown: CancellationToken::new(),
            _gauge: gauge,
            _waiting_gauge: waiting_gauge,
        })
    }

    pub fn shutdown(&self) {
        self.shutdown.cancel();
    }

    pub fn load(&self, engine: Option<usize>) -> (usize, usize) {
        let (limit, semaphore) = engine.map_or((self.config.pool_limit, &self.pool), |id| {
            (self.config.engine_limit, &self.engines[id])
        });
        (limit - semaphore.available_permits(), limit)
    }

    pub fn waiting(&self, engine: Option<usize>) -> (usize, usize) {
        let count = |counters: &[AtomicUsize]| {
            engine.map_or_else(
                || {
                    counters
                        .iter()
                        .map(|counter| counter.load(Ordering::Relaxed))
                        .sum()
                },
                |id| counters[id].load(Ordering::Relaxed),
            )
        };
        (count(&self.waiting), count(&self.shared_waiting))
    }

    pub fn factory(
        self: &Arc<Self>,
        engine: usize,
        circuit: Arc<CatalogCircuit>,
    ) -> Arc<dyn StorageFactory> {
        self.scoped_factory(engine, circuit, None)
    }

    /// Bind request cancellation to storage instances, including native Iceberg
    /// tasks that run outside the query's OpenTelemetry context.
    pub(super) fn scoped_factory(
        self: &Arc<Self>,
        engine: usize,
        circuit: Arc<CatalogCircuit>,
        cancellation: Option<CancellationToken>,
    ) -> Arc<dyn StorageFactory> {
        Arc::new(GuardedFactory {
            gate: Some(Arc::new(StorageGate {
                pool: self.clone(),
                engine,
                circuit,
            })),
            cancellation,
        })
    }
}

#[derive(Debug)]
struct StorageGate {
    pool: Arc<StoragePool>,
    engine: usize,
    circuit: Arc<CatalogCircuit>,
}

fn storage_error(error: ServiceError) -> Error {
    Error::new(IcebergErrorKind::Unexpected, error.message.clone()).with_source(error)
}

fn upstream_failure(error: &Error) -> bool {
    if let Some(error) = error
        .source()
        .and_then(|source| source.downcast_ref::<opendal::Error>())
    {
        return error.is_temporary()
            || matches!(
                error.kind(),
                opendal::ErrorKind::Unexpected | opendal::ErrorKind::RateLimited
            );
    }
    error.retryable() || error.kind() == IcebergErrorKind::Unexpected
}

impl StorageGate {
    #[cfg(test)]
    async fn call<T>(
        &self,
        operation: &'static str,
        work: impl Future<Output = iceberg::Result<T>>,
    ) -> iceberg::Result<T> {
        let cancellation = opentelemetry::Context::current()
            .get::<CancellationToken>()
            .cloned();
        self.call_scoped(operation, work, cancellation).await
    }

    async fn call_scoped<T>(
        &self,
        operation: &'static str,
        work: impl Future<Output = iceberg::Result<T>>,
        cancellation: Option<CancellationToken>,
    ) -> iceberg::Result<T> {
        let cancellation = cancellation.or_else(|| {
            opentelemetry::Context::current()
                .get::<CancellationToken>()
                .cloned()
        });
        let cancelled = async {
            if let Some(cancellation) = &cancellation {
                cancellation.cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(cancelled);
        let cancelled_error = || {
            storage_error(ServiceError::new(
                ErrorKind::Cancelled,
                "Iceberg storage operation cancelled",
            ))
        };
        let timeout = self.pool.config.circuit.call_timeout;
        let gates = async {
            let waiting = || Waiting::new(&self.pool.waiting[self.engine]);
            let shared = || {
                (
                    waiting(),
                    Waiting::new(&self.pool.shared_waiting[self.engine]),
                )
            };
            let catalog = self.circuit.wait_storage(shared).await?;
            let engine = acquire_gate(
                &self.pool.engines[self.engine],
                waiting,
                "engine storage queue closed",
            )
            .await?;
            let pool = acquire_gate(&self.pool.pool, shared, "pool storage queue closed").await?;
            if !catalog.still_valid() {
                return Err(ServiceError::new(
                    ErrorKind::Unavailable,
                    "catalog storage circuit is open",
                ));
            }
            Ok::<_, ServiceError>((catalog, engine, pool))
        };
        let acquired = tokio::select! {
            biased;
            _ = self.pool.shutdown.cancelled() => return Err(cancelled_error()),
            _ = &mut cancelled => return Err(cancelled_error()),
            acquired = tokio::time::timeout(timeout, gates) => acquired,
        };
        let (mut catalog, _engine, _pool) = acquired
            .map_err(|_| {
                storage_error(ServiceError::new(
                    ErrorKind::ResourceExhausted,
                    "storage concurrency wait deadline exceeded",
                ))
            })?
            .map_err(storage_error)?;
        let result = tokio::select! {
            biased;
            _ = self.pool.shutdown.cancelled() => return Err(cancelled_error()),
            _ = &mut cancelled => return Err(cancelled_error()),
            result = tokio::time::timeout(timeout, work) => result,
        };
        let (healthy, outcome) = match &result {
            Ok(Ok(_)) => (true, "success"),
            Ok(Err(error)) if upstream_failure(error) => (false, "upstream_error"),
            Ok(Err(_)) => (true, "domain_error"),
            Err(_) => (false, "timeout"),
        };
        // Creating an SDK reader may be entirely local. Only a real storage
        // operation can establish that an open circuit has recovered.
        if operation != "reader" || !healthy {
            catalog.finish(healthy);
        }
        self.circuit.record_call(operation, outcome);
        result.map_err(|_| {
            storage_error(ServiceError::new(
                ErrorKind::DeadlineExceeded,
                "Iceberg storage operation timed out",
            ))
        })?
    }
}

// Iceberg's storage traits support serialization. Probe's runtime gates are
// process-local, so a deserialized factory must be reattached by the backend.
#[derive(Debug, Serialize, Deserialize)]
struct GuardedFactory {
    #[serde(skip)]
    gate: Option<Arc<StorageGate>>,
    #[serde(skip)]
    cancellation: Option<CancellationToken>,
}

fn gate_missing() -> Error {
    Error::new(
        IcebergErrorKind::Unexpected,
        "Probe storage gate is not attached",
    )
}

#[typetag::serde]
impl StorageFactory for GuardedFactory {
    fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        let gate = self.gate.clone().ok_or_else(gate_missing)?;
        let inner = OpenDalResolvingStorageFactory::default().build(config)?;
        Ok(Arc::new(GuardedStorage {
            inner,
            gate: Some(gate),
            cancellation: self.cancellation.clone(),
        }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct GuardedStorage {
    inner: Arc<dyn Storage>,
    #[serde(skip)]
    gate: Option<Arc<StorageGate>>,
    #[serde(skip)]
    cancellation: Option<CancellationToken>,
}

impl GuardedStorage {
    fn gate(&self) -> iceberg::Result<&Arc<StorageGate>> {
        self.gate.as_ref().ok_or_else(gate_missing)
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for GuardedStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.gate()?
            .call_scoped("exists", self.inner.exists(path), self.cancellation.clone())
            .await
    }
    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        self.gate()?
            .call_scoped(
                "metadata",
                self.inner.metadata(path),
                self.cancellation.clone(),
            )
            .await
    }
    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        self.gate()?
            .call_scoped("read", self.inner.read(path), self.cancellation.clone())
            .await
    }
    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        let gate = self.gate()?.clone();
        let cancellation = self.cancellation.clone().or_else(|| {
            opentelemetry::Context::current()
                .get::<CancellationToken>()
                .cloned()
        });
        let inner = gate
            .call_scoped("reader", self.inner.reader(path), cancellation.clone())
            .await?;
        Ok(Box::new(GuardedReader {
            inner,
            gate,
            cancellation,
        }))
    }
    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        self.inner.new_input(path)?;
        let mut scoped = self.clone();
        scoped.cancellation = scoped.cancellation.or_else(|| {
            opentelemetry::Context::current()
                .get::<CancellationToken>()
                .cloned()
        });
        Ok(InputFile::new(Arc::new(scoped), path.to_owned()))
    }
    // Catalog management writes retain the SDK's behavior and credentials.
    async fn write(&self, path: &str, bytes: Bytes) -> iceberg::Result<()> {
        self.inner.write(path, bytes).await
    }
    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        self.inner.writer(path).await
    }
    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        self.inner.delete(path).await
    }
    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        self.inner.delete_prefix(path).await
    }
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        self.inner.delete_stream(paths).await
    }
    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        self.inner.new_output(path)
    }
}

struct GuardedReader {
    inner: Box<dyn FileRead>,
    gate: Arc<StorageGate>,
    cancellation: Option<CancellationToken>,
}

#[async_trait]
impl FileRead for GuardedReader {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        self.gate
            .call_scoped(
                "read_range",
                self.inner.read(range),
                self.cancellation.clone(),
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn fixture() -> (Arc<StoragePool>, Arc<StorageGate>) {
        let config = StorageIoConfig {
            pool_limit: 1,
            engine_limit: 1,
            circuit: CatalogCircuitConfig {
                failure_threshold: 1,
                cooldown: Duration::from_millis(30),
                call_timeout: Duration::from_millis(30),
                max_in_flight: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let pool = StoragePool::new(config, 2);
        let circuit = CatalogCircuit::new_storage("test", config.circuit);
        let gate = Arc::new(StorageGate {
            pool: pool.clone(),
            engine: 0,
            circuit,
        });
        (pool, gate)
    }

    #[tokio::test]
    async fn cancellation_releases_actual_io_and_timeout_opens_only_affected_catalog() {
        let (pool, gate) = fixture();
        let cancellation = CancellationToken::new();
        let task = tokio::spawn({
            let gate = gate.clone();
            let cancellation = cancellation.clone();
            async move {
                gate.call_scoped(
                    "read_range",
                    std::future::pending::<iceberg::Result<Bytes>>(),
                    Some(cancellation),
                )
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while pool.load(None).0 == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(pool.load(Some(0)), (1, 1));
        cancellation.cancel();
        let error = task.await.unwrap().unwrap_err();
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<ServiceError>()
                .unwrap()
                .kind,
            ErrorKind::Cancelled
        );
        assert_eq!(pool.load(None), (0, 1));
        assert_eq!(gate.circuit.load().state, "closed");
        assert!(
            gate.call(
                "read_range",
                std::future::pending::<iceberg::Result<Bytes>>()
            )
            .await
            .is_err()
        );
        assert_eq!(gate.circuit.load().state, "open");
        assert_eq!(pool.load(None), (0, 1));
        let healthy = StorageGate {
            pool: pool.clone(),
            engine: 1,
            circuit: CatalogCircuit::new_storage("healthy", pool.config.circuit),
        };
        assert!(healthy.call("read", async { Ok(()) }).await.is_ok());
        tokio::time::sleep(Duration::from_millis(35)).await;
        assert!(gate.call("read", async { Ok(()) }).await.is_ok());
        assert_eq!(gate.circuit.load().state, "closed");
    }

    #[tokio::test]
    async fn missing_object_does_not_isolate_healthy_storage() {
        let (_, gate) = fixture();
        let error = Error::new(IcebergErrorKind::Unexpected, "missing file")
            .with_source(opendal::Error::new(opendal::ErrorKind::NotFound, "missing"));
        assert!(gate.call::<()>("read", async { Err(error) }).await.is_err());
        assert_eq!(gate.circuit.load().state, "closed");
    }

    #[tokio::test]
    async fn queued_storage_cancellation_releases_waiting_counts() {
        let (pool, gate) = fixture();
        let permit = pool.pool.clone().acquire_owned().await.unwrap();
        let cancellation = CancellationToken::new();
        let task = tokio::spawn({
            let gate = gate.clone();
            let cancellation = cancellation.clone();
            async move {
                gate.call_scoped("read", async { Ok(()) }, Some(cancellation))
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while pool.waiting(None) != (1, 1) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(pool.waiting(Some(0)), (1, 1));
        cancellation.cancel();
        assert!(task.await.unwrap().is_err());
        assert_eq!(pool.waiting(None), (0, 0));
        drop(permit);
    }
}
