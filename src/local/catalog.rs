use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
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
use iceberg::{Catalog, CatalogBuilder, ErrorKind as IcebergErrorKind, NamespaceIdent, TableIdent};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_datafusion::IcebergStaticTableProvider;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use tokio::{
    runtime::Handle,
    sync::{Mutex, Semaphore},
};
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use crate::contract::{
    CatalogConfig, CatalogKind, CatalogSummary, ErrorKind, ServiceError, ServiceResult,
};

async fn connect(config: &CatalogConfig) -> Result<Arc<dyn Catalog>> {
    let storage = Arc::new(OpenDalResolvingStorageFactory::default());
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

#[derive(Clone, Copy)]
pub struct CatalogOperationsConfig {
    pub concurrency: usize,
    pub timeout: Duration,
}

impl Default for CatalogOperationsConfig {
    fn default() -> Self {
        Self {
            concurrency: 8,
            timeout: Duration::from_secs(30),
        }
    }
}

pub struct CatalogPaths {
    pub boot: PathBuf,
    pub runtime: PathBuf,
    pub allow_missing_boot: bool,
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
    pub fn load(paths: CatalogPaths) -> Result<Self> {
        let same_existing_file = fs::canonicalize(&paths.boot)
            .ok()
            .zip(fs::canonicalize(&paths.runtime).ok())
            .is_some_and(|(boot, runtime)| boot == runtime);
        ensure!(
            paths.boot != paths.runtime && !same_existing_file,
            "boot and runtime catalog files must be distinct"
        );
        let boot = read_configs(&paths.boot, paths.allow_missing_boot)?;
        Self::from_config(boot, paths.runtime, paths.operations)
    }

    fn from_config(
        boot: Vec<CatalogConfig>,
        registry_path: PathBuf,
        operations: CatalogOperationsConfig,
    ) -> Result<Self> {
        ensure!(
            operations.concurrency > 0
                && operations.concurrency <= Semaphore::MAX_PERMITS
                && !operations.timeout.is_zero(),
            "catalog operation concurrency and timeout must be positive and within bounds"
        );
        let runtime = read_configs(&registry_path, true)?;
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
    pub fn test_config(boot: Vec<CatalogConfig>, registry_path: PathBuf) -> Result<Self> {
        Self::from_config(boot, registry_path, CatalogOperationsConfig::default())
    }
}

fn read_configs(path: &Path, missing_ok: bool) -> Result<Vec<CatalogConfig>> {
    match fs::read_to_string(path) {
        Ok(data) => serde_json::from_str(&data)
            .with_context(|| format!("invalid catalog configuration file {}", path.display())),
        Err(error) if missing_ok && error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error).with_context(|| format!("read catalog file {}", path.display())),
    }
}

fn persist_configs(path: &Path, configs: &[CatalogConfig]) -> Result<()> {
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
        serde_json::to_writer_pretty(&mut file, configs)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, path)?;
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
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid(message) => message,
            Self::Conflict => "catalog already exists or uses the reserved local name",
            Self::Missing => "catalog not found",
            Self::Connection => "could not connect to Iceberg catalog",
            Self::Persistence => "could not persist catalog registration",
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
    kind: CatalogKind,
    source: &'static str,
    clients: Vec<Arc<dyn Catalog>>,
}

impl RegisteredCatalog {
    fn summary(&self, name: &str) -> CatalogSummary {
        CatalogSummary {
            name: name.to_owned(),
            kind: self.kind.as_str().into(),
            source: self.source.into(),
        }
    }
}

// All engines see the same catalog names while retaining their own catalog clients.
// Publishing a registration replaces no existing clients and happens only after every
// engine has a client and the runtime configuration has been saved.
pub struct CatalogClients {
    catalogs: RwLock<BTreeMap<String, RegisteredCatalog>>,
    runtime: Mutex<Vec<CatalogConfig>>,
    registry_path: PathBuf,
    handles: Vec<Handle>,
    operations: Semaphore,
    operation_timeout: Duration,
}

impl CatalogClients {
    pub async fn connect(configs: Catalogs, handles: Vec<Handle>) -> Result<Self> {
        let mut catalogs = BTreeMap::new();
        for (config, source) in configs
            .boot
            .iter()
            .map(|c| (c, "boot"))
            .chain(configs.runtime.iter().map(|c| (c, "runtime")))
        {
            let clients = tokio::time::timeout(
                configs.operations.timeout,
                Self::connect_clients(config, &handles),
            )
            .await
            .with_context(|| format!("catalog {} startup deadline elapsed", config.name))?
            .with_context(|| format!("connect catalog {}", config.name))?;
            catalogs.insert(
                config.name.clone(),
                RegisteredCatalog {
                    kind: config.kind,
                    source,
                    clients,
                },
            );
        }
        Ok(Self {
            catalogs: RwLock::new(catalogs),
            runtime: Mutex::new(configs.runtime),
            registry_path: configs.registry_path,
            handles,
            operations: Semaphore::new(configs.operations.concurrency),
            operation_timeout: configs.operations.timeout,
        })
    }

    async fn connect_clients(
        config: &CatalogConfig,
        handles: &[Handle],
    ) -> Result<Vec<Arc<dyn Catalog>>> {
        let mut clients = Vec::with_capacity(handles.len());
        for handle in handles {
            let config = config.clone();
            clients.push(
                AbortOnDropHandle::new(handle.spawn(async move { connect(&config).await }))
                    .await??,
            );
        }
        Ok(clients)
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

    pub fn list(&self) -> Vec<CatalogSummary> {
        let catalogs = self.catalogs.read().unwrap();
        let mut summaries = vec![CatalogSummary {
            name: "local".into(),
            kind: "local".into(),
            source: "builtin".into(),
        }];
        summaries.extend(catalogs.iter().map(|(name, entry)| entry.summary(name)));
        summaries
    }

    pub fn client(&self, name: &str, engine: usize) -> Result<Arc<dyn Catalog>> {
        self.catalogs
            .read()
            .unwrap()
            .get(name)
            .and_then(|entry| entry.clients.get(engine))
            .cloned()
            .ok_or_else(|| CatalogError::Missing.into())
    }

    pub async fn add(&self, config: CatalogConfig) -> Result<CatalogSummary> {
        validate_name(&config.name)?;
        let mut runtime = self.runtime.lock().await;
        if config.name == "local" || self.catalogs.read().unwrap().contains_key(&config.name) {
            return Err(CatalogError::Conflict.into());
        }
        let clients = Self::connect_clients(&config, &self.handles)
            .await
            .map_err(|_| CatalogError::Connection)?;
        // REST clients initialize lazily; confirm the catalog is reachable before saving it.
        clients[0]
            .list_namespaces(None)
            .await
            .map_err(|_| CatalogError::Connection)?;
        let registered = RegisteredCatalog {
            kind: config.kind,
            source: "runtime",
            clients,
        };
        let summary = registered.summary(&config.name);
        let mut next = runtime.clone();
        next.push(config.clone());
        // Save and publish synchronously, so cancelling the HTTP request cannot
        // leave the file and the live registry out of sync.
        persist_configs(&self.registry_path, &next).map_err(|_| CatalogError::Persistence)?;
        self.catalogs
            .write()
            .unwrap()
            .insert(config.name, registered);
        *runtime = next;
        Ok(summary)
    }

    pub async fn provider(
        &self,
        engine: usize,
        catalog: &str,
        database: &str,
        list_metadata: bool,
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
                    .list_tables(&namespace)
                    .await
                    .context("cannot list database tables")?
                    .into_iter()
                    .map(|table| table.name().to_owned())
                    .collect()
            } else {
                Vec::new()
            };
            Arc::new(IcebergSchema {
                catalog: client,
                namespace,
                tables,
                loaded: RwLock::new(BTreeMap::new()),
            })
        };
        provider.register_schema(database, schema)?;
        Ok(Arc::new(provider))
    }
}

#[derive(Debug)]
struct IcebergSchema {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
    tables: Vec<String>,
    loaded: RwLock<BTreeMap<String, Arc<dyn TableProvider>>>,
}

#[async_trait]
impl SchemaProvider for IcebergSchema {
    fn table_names(&self) -> Vec<String> {
        let loaded = self.loaded.read().unwrap();
        let mut names: Vec<_> = self
            .tables
            .iter()
            .cloned()
            .chain(loaded.keys().cloned())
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
        let table = match self
            .catalog
            .load_table(&TableIdent::new(self.namespace.clone(), name.to_owned()))
            .await
        {
            Ok(table) => table,
            Err(error) if error.kind() == IcebergErrorKind::TableNotFound => return Ok(None),
            Err(error) => return Err(DataFusionError::External(Box::new(error))),
        };
        let provider = IcebergStaticTableProvider::try_new_from_table(table)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let provider: Arc<dyn TableProvider> = Arc::new(provider);
        let mut loaded = self.loaded.write().unwrap();
        Ok(Some(
            loaded.entry(name.to_owned()).or_insert(provider).clone(),
        ))
    }
}
