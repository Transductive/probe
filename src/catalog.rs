use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use datafusion::{
    catalog::{
        CatalogProvider, SchemaProvider, TableProvider,
        memory::{MemoryCatalogProvider, MemorySchemaProvider},
    },
    error::DataFusionError,
};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_datafusion::IcebergStaticTableProvider;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Rest,
    Glue,
}

#[derive(Deserialize)]
struct CatalogConfig {
    name: String,
    kind: Kind,
    #[serde(default)]
    properties: HashMap<String, String>,
}

pub struct Catalogs {
    configs: Vec<CatalogConfig>,
}

pub struct CatalogClients {
    catalogs: HashMap<String, Arc<dyn Catalog>>,
}

impl Catalogs {
    pub async fn load() -> Result<Self> {
        let configs: Vec<CatalogConfig> = match std::env::var("PROBE_CATALOG_CONFIG") {
            Ok(path) => serde_json::from_str(&std::fs::read_to_string(path)?)?,
            Err(std::env::VarError::NotPresent) => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let mut names = std::collections::HashSet::new();
        for config in &configs {
            anyhow::ensure!(
                config.name != "local" && names.insert(&config.name),
                "duplicate or reserved catalog name: {}",
                config.name
            );
        }
        Ok(Self { configs })
    }

    pub async fn connect(&self) -> Result<CatalogClients> {
        let mut catalogs = HashMap::new();
        for config in &self.configs {
            let storage = Arc::new(OpenDalResolvingStorageFactory::default());
            let catalog: Arc<dyn Catalog> = match config.kind {
                Kind::Rest => Arc::new(
                    RestCatalogBuilder::default()
                        .with_storage_factory(storage)
                        .load(&config.name, config.properties.clone())
                        .await?,
                ),
                Kind::Glue => Arc::new(
                    GlueCatalogBuilder::default()
                        .with_storage_factory(storage)
                        .load(&config.name, config.properties.clone())
                        .await?,
                ),
            };
            catalogs.insert(config.name.clone(), catalog);
        }
        Ok(CatalogClients { catalogs })
    }
}

impl CatalogClients {
    pub async fn provider(
        &self,
        catalog: &str,
        database: &str,
    ) -> Result<Arc<dyn CatalogProvider>> {
        let provider = MemoryCatalogProvider::new();
        let schema: Arc<dyn SchemaProvider> = if catalog == "local" && database == "public" {
            Arc::new(MemorySchemaProvider::new())
        } else {
            let client = self
                .catalogs
                .get(catalog)
                .ok_or_else(|| anyhow!("unknown catalog: {catalog}"))?
                .clone();
            let namespace = NamespaceIdent::new(database.to_owned());
            let tables = client
                .list_tables(&namespace)
                .await
                .context("cannot list database tables")?;
            Arc::new(IcebergSchema {
                catalog: client,
                namespace,
                tables: tables
                    .into_iter()
                    .map(|table| table.name().to_owned())
                    .collect(),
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
}

#[async_trait]
impl SchemaProvider for IcebergSchema {
    fn table_names(&self) -> Vec<String> {
        self.tables.clone()
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables.iter().any(|table| table == name)
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        if !self.table_exist(name) {
            return Ok(None);
        }
        let table = self
            .catalog
            .load_table(&TableIdent::new(self.namespace.clone(), name.to_owned()))
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let provider = IcebergStaticTableProvider::try_new_from_table(table)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(Some(Arc::new(provider)))
    }
}
