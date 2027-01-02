//! Boot and runtime catalog registration, per-engine clients, and recovery.
//!
//! Catalog management mutations serialize registry updates. Registration connects
//! clients before persistence and publication, and existing queries retain their
//! own catalog references.

use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use datafusion::{
    catalog::{
        CatalogProvider, SchemaProvider, TableProvider,
        memory::{MemoryCatalogProvider, MemorySchemaProvider},
    },
    error::DataFusionError,
};
use futures::{StreamExt, TryStreamExt};
use iceberg::{
    Catalog, CatalogBuilder, ErrorKind as IcebergErrorKind, NamespaceIdent, Runtime, TableIdent,
    io::{FileIOBuilder, StorageFactory},
};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::RestCatalogBuilder;
use tokio::{
    runtime::Handle,
    sync::{Mutex, OnceCell, OwnedSemaphorePermit, Semaphore, TryAcquireError},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uuid::Uuid;

use super::{
    catalog_circuit::{CatalogCircuit, CatalogCircuitConfig},
    iceberg_metadata::{MetadataProvider, Relation},
    iceberg_source::BoundedIcebergTableProvider,
    storage_io::{StorageIoConfig, StoragePool},
};
use crate::contract::{
    CatalogConfig, CatalogKind, CatalogSummary, ErrorKind, ServiceError, ServiceResult,
};

async fn connect(
    config: &CatalogConfig,
    storage: Arc<dyn iceberg::io::StorageFactory>,
) -> Result<Arc<dyn Catalog>> {
    let catalog: Arc<dyn Catalog> = match config.kind {
        CatalogKind::Rest => Arc::new(
            RestCatalogBuilder::default()
                .with_storage_factory(storage)
                .load(&config.name, config.properties.clone())
                .await?,
        ),
        CatalogKind::Glue => Arc::new(
            GlueCatalogBuilder::default()
                .with_storage_factory(storage)
                .load(&config.name, config.properties.clone())
                .await?,
        ),
    };
    Ok(catalog)
}

pub struct Catalogs {
    boot: Vec<CatalogConfig>,
    runtime: Vec<CatalogConfig>,
    registry_path: PathBuf,
    operations: CatalogOperationsConfig,
}

/// Limits and recovery policy for catalog management, metadata, and storage I/O.
#[derive(Clone, Copy)]
pub struct CatalogOperationsConfig {
    /// Maximum concurrent catalog management operations.
    pub concurrency: usize,
    /// Deadline for catalog management operations.
    pub timeout: Duration,
    /// Maximum number of registered catalogs.
    pub max_catalogs: usize,
    /// Maximum serialized runtime catalog registry size in bytes.
    pub max_registry_bytes: usize,
    /// Per-catalog metadata call concurrency and circuit breaker policy.
    pub circuit: CatalogCircuitConfig,
    /// Per-engine and shared Iceberg storage operation limits.
    pub storage: StorageIoConfig,
    /// Fail boot if any configured catalog cannot connect when enabled.
    pub fail_fast_boot: bool,
    /// Interval between unavailable catalog connection recovery attempts.
    pub reconnect_interval: Duration,
}

impl Default for CatalogOperationsConfig {
    fn default() -> Self {
        Self {
            concurrency: 8,
            timeout: Duration::from_secs(30),
            max_catalogs: 64,
            max_registry_bytes: 4 * 1024 * 1024,
            circuit: CatalogCircuitConfig::default(),
            storage: StorageIoConfig::default(),
            fail_fast_boot: false,
            reconnect_interval: Duration::from_secs(5),
        }
    }
}

/// Catalog boot file and persistent runtime registry paths.
pub struct CatalogPaths {
    /// Boot-time catalog configuration file.
    pub boot: PathBuf,
    /// Runtime catalog registry persisted after management operations.
    pub runtime: PathBuf,
    /// Allow the boot file to be absent when starting with the local catalog.
    pub allow_missing_boot: bool,
    /// Catalog operation limits and dependency recovery policy.
    pub operations: CatalogOperationsConfig,
}

impl Default for CatalogPaths {
    fn default() -> Self {
        Self {
            boot: "config/catalogs.json".into(),
            runtime: "config/catalogs.runtime.json".into(),
            allow_missing_boot: true,
            operations: CatalogOperationsConfig::default(),
        }
    }
}

impl Catalogs {
    pub fn storage_config(&self) -> StorageIoConfig {
        self.operations.storage
    }

    pub fn load(paths: CatalogPaths) -> Result<Self> {
        let same_existing_file = fs::canonicalize(&paths.boot)
            .ok()
            .zip(fs::canonicalize(&paths.runtime).ok())
            .is_some_and(|(boot, runtime)| boot == runtime);
        ensure!(
            paths.boot != paths.runtime && !same_existing_file,
            "boot and runtime catalog files must be distinct"
        );
        let boot = read_configs(
            &paths.boot,
            paths.allow_missing_boot,
            paths.operations.max_registry_bytes,
        )?;
        Self::from_config(boot, paths.runtime, paths.operations)
    }

    fn from_config(
        boot: Vec<CatalogConfig>,
        registry_path: PathBuf,
        operations: CatalogOperationsConfig,
    ) -> Result<Self> {
        operations.circuit.validate()?;
        operations.storage.validate()?;
        ensure!(
            operations.concurrency > 0
                && operations.concurrency <= Semaphore::MAX_PERMITS
                && !operations.timeout.is_zero()
                && operations.max_catalogs > 0
                && operations.max_registry_bytes > 0,
            "catalog operation concurrency and timeout must be positive and within bounds"
        );
        ensure!(
            !operations.reconnect_interval.is_zero()
                && operations.reconnect_interval <= Duration::from_secs(60),
            "catalog reconnect interval must be between 1 ms and 60 s"
        );
        let runtime = read_configs(&registry_path, true, operations.max_registry_bytes)?;
        ensure!(
            boot.len().saturating_add(runtime.len()) <= operations.max_catalogs,
            "catalog count exceeds configured registry limit"
        );
        let mut names = HashSet::new();
        for config in boot.iter().chain(&runtime) {
            validate_name(&config.name)?;
            ensure!(
                config.name != "local" && names.insert(&config.name),
                "duplicate or reserved catalog name: {}",
                config.name
            );
        }
        Ok(Self {
            boot,
            runtime,
            registry_path,
            operations,
        })
    }

    #[cfg(test)]
    pub fn test_config_with_circuit(
        boot: Vec<CatalogConfig>,
        registry_path: PathBuf,
        circuit: CatalogCircuitConfig,
    ) -> Result<Self> {
        Self::from_config(
            boot,
            registry_path,
            CatalogOperationsConfig {
                circuit,
                ..Default::default()
            },
        )
    }
}

fn read_configs(path: &Path, missing_ok: bool, limit: usize) -> Result<Vec<CatalogConfig>> {
    match File::open(path) {
        Ok(file) => {
            let mut data = Vec::new();
            file.take((limit as u64).saturating_add(1))
                .read_to_end(&mut data)?;
            ensure!(
                data.len() <= limit,
                "catalog registry exceeds configured byte limit"
            );
            serde_json::from_slice(&data)
                .with_context(|| format!("invalid catalog configuration file {}", path.display()))
        }
        Err(error) if missing_ok && error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error).with_context(|| format!("read catalog file {}", path.display())),
    }
}

fn persist_configs(path: &Path, data: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let temp = parent.join(format!(".probe-catalogs-{}.tmp", Uuid::new_v4()));
    let result = (|| -> Result<()> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        file.write_all(data)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, path)?;
        #[cfg(unix)]
        if let Err(error) = File::open(parent).and_then(|directory| directory.sync_all()) {
            tracing::warn!(%error, "Could not sync catalog registry directory");
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

#[derive(Debug)]
pub enum CatalogError {
    Invalid(&'static str),
    Conflict,
    Missing,
    Connection,
    Persistence,
    Capacity,
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid(message) => message,
            Self::Conflict => "catalog already exists or uses the reserved local name",
            Self::Missing => "catalog not found",
            Self::Connection => "could not connect to Iceberg catalog",
            Self::Persistence => "could not persist catalog registration",
            Self::Capacity => "catalog registry capacity exceeded",
        })
    }
}

impl std::error::Error for CatalogError {}

pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.trim() != name
        || name == "."
        || name == ".."
        || name.chars().any(|c| c.is_control() || c == '/')
    {
        return Err(CatalogError::Invalid("name must be a nonempty path component").into());
    }
    Ok(())
}

struct RegisteredCatalog {
    config: CatalogConfig,
    source: &'static str,
    clients: Vec<Arc<dyn Catalog>>,
    circuit: Arc<CatalogCircuit>,
    storage_circuit: Arc<CatalogCircuit>,
    retry_at: Instant,
    retry_delay: Duration,
}

impl RegisteredCatalog {
    fn summary(&self, name: &str) -> CatalogSummary {
        CatalogSummary {
            name: name.to_owned(),
            kind: self.config.kind.as_str().into(),
            source: self.source.into(),
            ready: !self.clients.is_empty(),
            circuit: Some(self.circuit.load()),
            storage_circuit: Some(self.storage_circuit.load()),
        }
    }
}

// All engines see the same catalog names while retaining their own catalog clients.
// Publishing a registration replaces no existing clients and happens only after every
// engine has a client and the runtime configuration has been saved.
pub struct CatalogClients {
    catalogs: Arc<RwLock<BTreeMap<String, RegisteredCatalog>>>,
    runtime: Arc<Mutex<Vec<CatalogConfig>>>,
    registry_path: PathBuf,
    handles: Vec<Handle>,
    operations: Semaphore,
    writes: Arc<Semaphore>,
    write_capacity: usize,
    operation_timeout: Duration,
    max_catalogs: usize,
    max_registry_bytes: usize,
    circuit_config: CatalogCircuitConfig,
    pub storage: Arc<StoragePool>,
    reconnect_interval: Duration,
    reconnect_concurrency: usize,
}

#[derive(Clone, Debug)]
pub(super) struct CatalogAccess {
    pub inner: Arc<dyn Catalog>,
    circuit: Arc<CatalogCircuit>,
    storage_circuit: Arc<CatalogCircuit>,
}

impl CatalogAccess {
    pub async fn call<T>(
        &self,
        operation: &'static str,
        work: impl Future<Output = iceberg::Result<T>>,
    ) -> Result<T> {
        self.circuit.call(operation, work).await
    }
}

impl CatalogClients {
    pub fn open_storage_circuits(&self) -> usize {
        self.catalogs
            .read()
            .unwrap()
            .values()
            .filter(|entry| entry.storage_circuit.load().state == "open")
            .count()
    }

    pub async fn connect(configs: Catalogs, handles: Vec<Handle>) -> Result<Self> {
        let entries = configs
            .boot
            .iter()
            .map(|c| (c, "boot"))
            .chain(configs.runtime.iter().map(|c| (c, "runtime")));
        let timeout = configs.operations.timeout;
        let circuit_config = configs.operations.circuit;
        let storage = StoragePool::new(configs.operations.storage, handles.len());
        let interval = configs.operations.reconnect_interval;
        let fail_fast = configs.operations.fail_fast_boot;
        let catalogs = futures::stream::iter(entries).map(|(config, source)| {
            let handles = &handles;
            let storage = storage.clone();
            async move {
            let storage_circuit = CatalogCircuit::new_storage(&config.name, storage.config.circuit);
            let connected = tokio::time::timeout(timeout, Self::connect_clients(config, handles, &storage, &storage_circuit)).await;
            let clients = match connected {
                Ok(Ok(clients)) => clients,
                _ if source == "runtime" || !fail_fast => {
                    tracing::warn!(catalog = %config.name, source, "Catalog unavailable at startup; retrying in background");
                    Vec::new()
                }
                result => result
                    .with_context(|| format!("catalog {} startup deadline elapsed", config.name))?
                    .with_context(|| format!("connect boot catalog {}", config.name))?,
            };
            Ok::<_, anyhow::Error>((
                config.name.clone(),
                RegisteredCatalog {
                    config: config.clone(),
                    source,
                    clients,
                    circuit: CatalogCircuit::new(&config.name, circuit_config),
                    storage_circuit,
                    retry_at: Instant::now() + interval,
                    retry_delay: interval,
                },
            ))
        }}).buffer_unordered(configs.operations.concurrency).try_collect::<BTreeMap<_, _>>().await?;
        Ok(Self {
            catalogs: Arc::new(RwLock::new(catalogs)),
            runtime: Arc::new(Mutex::new(configs.runtime)),
            registry_path: configs.registry_path,
            handles,
            operations: Semaphore::new(configs.operations.concurrency),
            writes: Arc::new(Semaphore::new(configs.operations.concurrency)),
            write_capacity: configs.operations.concurrency,
            operation_timeout: configs.operations.timeout,
            max_catalogs: configs.operations.max_catalogs,
            max_registry_bytes: configs.operations.max_registry_bytes,
            circuit_config,
            storage,
            reconnect_interval: interval,
            reconnect_concurrency: configs.operations.concurrency,
        })
    }

    async fn connect_clients(
        config: &CatalogConfig,
        handles: &[Handle],
        storage: &Arc<StoragePool>,
        storage_circuit: &Arc<CatalogCircuit>,
    ) -> Result<Vec<Arc<dyn Catalog>>> {
        let mut clients = Vec::with_capacity(handles.len());
        for (engine, handle) in handles.iter().enumerate() {
            let config = config.clone();
            let factory = storage.factory(engine, storage_circuit.clone());
            clients.push(
                AbortOnDropHandle::new(
                    handle.spawn(async move { connect(&config, factory).await }),
                )
                .await??,
            );
        }
        clients[0].list_namespaces(None).await?;
        Ok(clients)
    }

    pub async fn recover(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(self.reconnect_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let pending = self
                .catalogs
                .read()
                .unwrap()
                .values()
                .filter(|entry| entry.clients.is_empty() && Instant::now() >= entry.retry_at)
                .map(|entry| {
                    (
                        entry.config.clone(),
                        entry.circuit.clone(),
                        entry.storage_circuit.clone(),
                    )
                })
                .collect::<Vec<_>>();
            futures::stream::iter(pending).for_each_concurrent(self.reconnect_concurrency, |(config, identity, storage_circuit)| {
                let catalogs = &self;
                async move {
                    let Ok(_permit) = catalogs.operations.try_acquire() else { return; };
                    let result = tokio::time::timeout(catalogs.operation_timeout, Self::connect_clients(&config, &catalogs.handles, &catalogs.storage, &storage_circuit)).await;
                    let mut entries = catalogs.catalogs.write().unwrap();
                    if let Some(entry) = entries.get_mut(&config.name)
                        && Arc::ptr_eq(&entry.circuit, &identity) && entry.clients.is_empty() {
                        match result {
                            Ok(Ok(clients)) => {
                                entry.clients = clients;
                                tracing::info!(catalog = %config.name, "Catalog connection recovered");
                            }
                            _ => {
                                entry.retry_delay = (entry.retry_delay * 2).min(Duration::from_secs(60));
                                entry.retry_at = Instant::now() + entry.retry_delay;
                            }
                        }
                    }
                }
            }).await;
        }
    }

    pub async fn admin<T>(&self, work: impl Future<Output = ServiceResult<T>>) -> ServiceResult<T> {
        let _permit = self.operations.try_acquire().map_err(|_| {
            ServiceError::new(
                ErrorKind::ResourceExhausted,
                "catalog operation limit reached",
            )
        })?;
        tokio::time::timeout(self.operation_timeout, work)
            .await
            .map_err(|_| {
                ServiceError::new(
                    ErrorKind::DeadlineExceeded,
                    "catalog operation deadline exceeded",
                )
            })?
    }

    pub fn start_draining(&self) {
        self.writes.close();
    }

    pub fn active_writes(&self) -> usize {
        self.write_capacity - self.writes.available_permits()
    }

    pub async fn write_admin<T, F>(
        &self,
        work: impl FnOnce(OwnedSemaphorePermit) -> F,
    ) -> ServiceResult<T>
    where
        F: Future<Output = ServiceResult<T>>,
    {
        let permit = self
            .writes
            .clone()
            .try_acquire_owned()
            .map_err(|error| match error {
                TryAcquireError::Closed => ServiceError::new(
                    ErrorKind::Unavailable,
                    "Probe is draining and no longer accepting catalog changes",
                ),
                TryAcquireError::NoPermits => ServiceError::new(
                    ErrorKind::ResourceExhausted,
                    "catalog write operation limit reached",
                ),
            })?;
        self.admin(work(permit)).await
    }

    pub fn list(&self) -> Vec<CatalogSummary> {
        let catalogs = self.catalogs.read().unwrap();
        let mut summaries = vec![CatalogSummary {
            name: "local".into(),
            kind: "local".into(),
            source: "builtin".into(),
            ready: true,
            circuit: None,
            storage_circuit: None,
        }];
        summaries.extend(catalogs.iter().map(|(name, entry)| entry.summary(name)));
        summaries
    }

    pub fn client(&self, name: &str, engine: usize) -> Result<CatalogAccess> {
        let catalogs = self.catalogs.read().unwrap();
        let catalog = catalogs.get(name).ok_or(CatalogError::Missing)?;
        let client = catalog
            .clients
            .get(engine)
            .cloned()
            .ok_or(CatalogError::Connection)?;
        Ok(CatalogAccess {
            inner: client,
            circuit: catalog.circuit.clone(),
            storage_circuit: catalog.storage_circuit.clone(),
        })
    }

    pub fn check_query(&self, name: &str) -> Result<()> {
        if name == "local" {
            return Ok(());
        }
        let catalogs = self.catalogs.read().unwrap();
        let entry = catalogs.get(name).ok_or(CatalogError::Missing)?;
        if entry.clients.is_empty() {
            return Err(ServiceError::new(ErrorKind::Unavailable, "catalog is not ready").into());
        }
        entry.circuit.check()?;
        entry.storage_circuit.check_state()?;
        Ok(())
    }

    pub async fn add(
        &self,
        config: CatalogConfig,
        permit: OwnedSemaphorePermit,
    ) -> Result<CatalogSummary> {
        validate_name(&config.name)?;
        let mut runtime = self.runtime.clone().lock_owned().await;
        if config.name == "local" || self.catalogs.read().unwrap().contains_key(&config.name) {
            return Err(CatalogError::Conflict.into());
        }
        if self.catalogs.read().unwrap().len() >= self.max_catalogs {
            return Err(CatalogError::Capacity.into());
        }
        let mut next = runtime.clone();
        next.push(config.clone());
        let data = self.registry_data(&next)?;
        let storage_circuit =
            CatalogCircuit::new_storage(&config.name, self.storage.config.circuit);
        let clients =
            Self::connect_clients(&config, &self.handles, &self.storage, &storage_circuit)
                .await
                .map_err(|_| CatalogError::Connection)?;
        let registered = RegisteredCatalog {
            config: config.clone(),
            source: "runtime",
            clients,
            circuit: CatalogCircuit::new(&config.name, self.circuit_config),
            storage_circuit,
            retry_at: Instant::now() + self.reconnect_interval,
            retry_delay: self.reconnect_interval,
        };
        let summary = registered.summary(&config.name);
        let path = self.registry_path.clone();
        let catalogs = self.catalogs.clone();
        // The owned registration lock survives cancellation of the HTTP caller.
        // Persistence and publication occur together on a blocking worker.
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            persist_configs(&path, &data).map_err(|_| CatalogError::Persistence)?;
            catalogs.write().unwrap().insert(config.name, registered);
            *runtime = next;
            Ok(summary)
        })
        .await?
    }

    fn registry_data(&self, configs: &[CatalogConfig]) -> Result<Vec<u8>> {
        let mut data = serde_json::to_vec_pretty(configs)?;
        data.push(b'\n');
        if data.len() > self.max_registry_bytes {
            return Err(CatalogError::Capacity.into());
        }
        Ok(data)
    }

    pub async fn remove(&self, name: &str, permit: OwnedSemaphorePermit) -> Result<()> {
        let mut runtime = self.runtime.clone().lock_owned().await;
        let entry = self
            .catalogs
            .read()
            .unwrap()
            .get(name)
            .map(|catalog| catalog.source);
        match entry {
            Some("runtime") => {}
            Some(_) => {
                return Err(CatalogError::Invalid(
                    "only runtime catalog registrations can be removed",
                )
                .into());
            }
            None => return Err(CatalogError::Missing.into()),
        }
        let mut next = runtime.clone();
        next.retain(|config| config.name != name);
        let data = self.registry_data(&next)?;
        let path = self.registry_path.clone();
        let catalogs = self.catalogs.clone();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            persist_configs(&path, &data).map_err(|_| CatalogError::Persistence)?;
            catalogs.write().unwrap().remove(&name);
            *runtime = next;
            Ok(())
        })
        .await?
    }

    pub async fn provider(
        &self,
        engine: usize,
        catalog: &str,
        database: &str,
        list_metadata: bool,
        metadata_relations: BTreeMap<String, Relation>,
    ) -> Result<Arc<dyn CatalogProvider>> {
        let provider = MemoryCatalogProvider::new();
        let schema: Arc<dyn SchemaProvider> = if catalog == "local" && database == "public" {
            Arc::new(MemorySchemaProvider::new())
        } else {
            let client = self
                .client(catalog, engine)
                .with_context(|| format!("unknown catalog: {catalog}"))?;
            let namespace = NamespaceIdent::new(database.to_owned());
            let tables = if list_metadata {
                client
                    .call("list_tables", client.inner.list_tables(&namespace))
                    .await
                    .context("cannot list database tables")?
                    .into_iter()
                    .map(|table| table.name().to_owned())
                    .collect()
            } else {
                Vec::new()
            };
            let cancellation = opentelemetry::Context::current()
                .get::<CancellationToken>()
                .cloned();
            let storage_factory =
                self.storage
                    .scoped_factory(engine, client.storage_circuit.clone(), cancellation);
            Arc::new(IcebergSchema {
                catalog: client,
                namespace,
                tables,
                loaded: RwLock::new(BTreeMap::new()),
                metadata_relations,
                source_tables: RwLock::new(BTreeMap::new()),
                storage: self.storage.config,
                storage_factory,
            })
        };
        provider.register_schema(database, schema)?;
        Ok(Arc::new(provider))
    }
}

#[derive(Debug)]
struct IcebergSchema {
    catalog: CatalogAccess,
    namespace: NamespaceIdent,
    tables: Vec<String>,
    loaded: RwLock<BTreeMap<String, Arc<dyn TableProvider>>>,
    metadata_relations: BTreeMap<String, Relation>,
    source_tables: RwLock<BTreeMap<String, Arc<PinnedSourceTable>>>,
    storage: StorageIoConfig,
    storage_factory: Arc<dyn StorageFactory>,
}

type PinnedSourceTable = OnceCell<Option<iceberg::table::Table>>;

impl IcebergSchema {
    /// Pin a base table once per request, including across metadata/data joins.
    /// Independent table loads can proceed through the catalog's existing concurrency gates.
    async fn source_table(
        &self,
        name: &str,
    ) -> Result<Option<iceberg::table::Table>, DataFusionError> {
        let pinned = {
            let mut sources = self.source_tables.write().unwrap();
            sources.entry(name.to_owned()).or_default().clone()
        };
        let table = pinned
            .get_or_try_init(|| async {
                let identifier = TableIdent::new(self.namespace.clone(), name.to_owned());
                match self
                    .catalog
                    .call("load_table", self.catalog.inner.load_table(&identifier))
                    .await
                {
                    Ok(table) => {
                        // Preserve catalog-vended credentials and the native metadata cache.
                        // Give spawned readers a request-owned cancellation token and keep
                        // Iceberg CPU work on this engine's runtime.
                        let io = FileIOBuilder::new(self.storage_factory.clone())
                            .with_config(table.file_io().config().clone())
                            .build();
                        let table = table
                            .into_builder()
                            .file_io(io)
                            .runtime(Runtime::current())
                            .build()
                            .map_err(|error| DataFusionError::External(Box::new(error)))?;
                        Ok(Some(table))
                    }
                    Err(error)
                        if error.downcast_ref::<iceberg::Error>().is_some_and(|error| {
                            error.kind() == IcebergErrorKind::TableNotFound
                        }) =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(DataFusionError::External(
                        match error.downcast::<ServiceError>() {
                            Ok(error) => Box::new(error),
                            Err(error) => error.into_boxed_dyn_error(),
                        },
                    )),
                }
            })
            .await?;
        Ok(table.clone())
    }
}

#[async_trait]
impl SchemaProvider for IcebergSchema {
    fn table_names(&self) -> Vec<String> {
        let loaded = self.loaded.read().unwrap();
        let mut names: Vec<_> = self
            .tables
            .iter()
            .cloned()
            .chain(
                loaded
                    .keys()
                    .filter(|name| !self.metadata_relations.contains_key(*name))
                    .cloned(),
            )
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables.iter().any(|table| table == name)
            || self.loaded.read().unwrap().contains_key(name)
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        if let Some(table) = self.loaded.read().unwrap().get(name).cloned() {
            return Ok(Some(table));
        }
        let relation = self.metadata_relations.get(name);
        let source = relation.map_or(name, Relation::table);
        let Some(table) = self.source_table(source).await? else {
            return Ok(None);
        };
        let provider: Arc<dyn TableProvider> = if let Some(relation) = relation {
            Arc::new(MetadataProvider::new(table, relation)?)
        } else {
            Arc::new(BoundedIcebergTableProvider::new(table, self.storage)?)
        };
        let mut loaded = self.loaded.write().unwrap();
        Ok(Some(
            loaded.entry(name.to_owned()).or_insert(provider).clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router, extract::State, http::StatusCode, response::IntoResponse, routing::get,
    };
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn unavailable_boot_catalog_recovers_without_reregistration() {
        let healthy = Arc::new(AtomicBool::new(false));
        let router = Router::new()
            .route(
                "/v1/config",
                get(|| async { Json(json!({"defaults": {}, "overrides": {}})) }),
            )
            .route(
                "/v1/namespaces",
                get(|State(healthy): State<Arc<AtomicBool>>| async move {
                    if healthy.load(Ordering::Relaxed) {
                        Json(json!({"namespaces": []})).into_response()
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                }),
            )
            .with_state(healthy.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let _server = AbortOnDropHandle::new(tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        }));
        let config: CatalogConfig =
            serde_json::from_value(json!({"name":"lake","kind":"rest","properties":{"uri":uri}}))
                .unwrap();
        let registry = std::env::temp_dir().join(format!("probe-recovery-{}.json", Uuid::new_v4()));
        let operations = CatalogOperationsConfig {
            timeout: Duration::from_millis(200),
            reconnect_interval: Duration::from_millis(25),
            ..Default::default()
        };
        let failed_fast = Catalogs::from_config(
            vec![config.clone()],
            registry.clone(),
            CatalogOperationsConfig {
                fail_fast_boot: true,
                ..operations
            },
        )
        .unwrap();
        assert!(
            CatalogClients::connect(failed_fast, vec![Handle::current()])
                .await
                .is_err()
        );
        let catalogs = Catalogs::from_config(vec![config], registry, operations).unwrap();
        let clients = Arc::new(
            CatalogClients::connect(catalogs, vec![Handle::current()])
                .await
                .unwrap(),
        );
        assert!(clients.check_query("local").is_ok());
        assert!(clients.check_query("lake").is_err());
        let _recovery = AbortOnDropHandle::new(tokio::spawn(clients.clone().recover()));
        healthy.store(true, Ordering::Relaxed);
        tokio::time::timeout(Duration::from_secs(3), async {
            while clients.check_query("lake").is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            clients
                .list()
                .iter()
                .any(|summary| summary.name == "lake" && summary.ready)
        );
    }
}
