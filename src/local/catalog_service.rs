//! Embedded catalog port for namespace and table discovery and management.
//!
//! These operations use native Iceberg catalog calls under independent management
//! and dependency concurrency limits.

use anyhow::Result;
use async_trait::async_trait;
use iceberg::{ErrorKind as IcebergErrorKind, NamespaceIdent, TableCreation, TableIdent};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::contract::{
    CatalogConfig, CatalogService, CatalogSummary, CreateDatabase, ErrorKind, ServiceError,
    ServiceResult, TableRequest,
};

use super::{
    LocalBackend,
    catalog::{CatalogAccess, CatalogError, validate_name},
};

impl LocalBackend {
    fn catalog_client(&self, catalog: &str) -> Result<CatalogAccess> {
        if catalog == "local" {
            return Err(CatalogError::Invalid("the built-in local catalog is read-only").into());
        }
        self.pool.catalogs().client(catalog, 0)
    }
}

#[async_trait]
impl CatalogService for LocalBackend {
    async fn catalogs(&self) -> ServiceResult<Vec<CatalogSummary>> {
        Ok(self.pool.catalogs().list())
    }

    async fn add_catalog(&self, config: CatalogConfig) -> ServiceResult<CatalogSummary> {
        let catalogs = self.pool.catalogs();
        let result = catalogs
            .write_admin(|permit| async move {
                catalogs.add(config, permit).await.map_err(catalog_error)
            })
            .await;
        if result.is_ok() {
            self.invalidate_query_cache();
        }
        result
    }

    async fn remove_catalog(&self, catalog: &str) -> ServiceResult<()> {
        let catalogs = self.pool.catalogs();
        let result = catalogs
            .write_admin(|permit| async move {
                catalogs
                    .remove(catalog, permit)
                    .await
                    .map_err(catalog_error)
            })
            .await;
        if result.is_ok() {
            self.invalidate_query_cache();
        }
        result
    }

    async fn databases(&self, catalog: &str) -> ServiceResult<Vec<String>> {
        if catalog == "local" {
            return Ok(vec!["public".to_owned()]);
        }
        self.pool
            .catalogs()
            .admin(async {
                let client = self.catalog_client(catalog).map_err(catalog_error)?;
                let namespaces = client
                    .call("list_namespaces", client.inner.list_namespaces(None))
                    .await
                    .map_err(catalog_error)?;
                Ok(namespaces
                    .into_iter()
                    .filter(|namespace| namespace.len() == 1)
                    .map(|namespace| namespace.to_string())
                    .collect())
            })
            .await
    }

    async fn add_database(&self, catalog: &str, request: CreateDatabase) -> ServiceResult<()> {
        validate_name(&request.name).map_err(catalog_error)?;
        let namespace = NamespaceIdent::new(request.name);
        let result = self
            .pool
            .catalogs()
            .write_admin(|permit| async move {
                let _permit = permit;
                let client = self.catalog_client(catalog).map_err(catalog_error)?;
                client
                    .call(
                        "create_namespace",
                        client
                            .inner
                            .create_namespace(&namespace, request.properties),
                    )
                    .await
                    .map(|_| ())
                    .map_err(catalog_error)
            })
            .await;
        if result.is_ok() {
            self.invalidate_query_cache();
        }
        result
    }

    async fn tables(&self, catalog: &str, database: &str) -> ServiceResult<Vec<String>> {
        if catalog == "local" {
            return if database == "public" {
                Ok(Vec::new())
            } else {
                Err(ServiceError::new(ErrorKind::NotFound, "database not found"))
            };
        }
        let namespace = NamespaceIdent::new(database.to_owned());
        self.pool
            .catalogs()
            .admin(async {
                let client = self.catalog_client(catalog).map_err(catalog_error)?;
                let tables = client
                    .call("list_tables", client.inner.list_tables(&namespace))
                    .await
                    .map_err(catalog_error)?;
                Ok(tables.iter().map(|table| table.name().to_owned()).collect())
            })
            .await
    }

    async fn add_table(
        &self,
        catalog: &str,
        database: &str,
        request: TableRequest,
    ) -> ServiceResult<String> {
        let result = self
            .pool
            .catalogs()
            .write_admin(|permit| async move {
                let _permit = permit;
                let client = self.catalog_client(catalog).map_err(catalog_error)?;
                validate_name(database).map_err(catalog_error)?;
                let namespace = NamespaceIdent::new(database.to_owned());
                let table = match request {
                    TableRequest::Create(request) => {
                        validate_name(&request.name).map_err(catalog_error)?;
                        let creation = TableCreation::builder()
                            .name(request.name)
                            .schema(decode_field("schema", request.schema)?)
                            .location_opt(request.location)
                            .partition_spec_opt(
                                request
                                    .partition_spec
                                    .map(|spec| decode_field("partition_spec", spec))
                                    .transpose()?,
                            )
                            .sort_order_opt(
                                request
                                    .sort_order
                                    .map(|sort| decode_field("sort_order", sort))
                                    .transpose()?,
                            )
                            .properties(request.properties)
                            .build();
                        client
                            .call(
                                "create_table",
                                client.inner.create_table(&namespace, creation),
                            )
                            .await
                    }
                    TableRequest::Register(request) => {
                        validate_name(&request.name).map_err(catalog_error)?;
                        if request.metadata_location.trim().is_empty() {
                            return Err(ServiceError::new(
                                ErrorKind::InvalidArgument,
                                "metadata_location is required",
                            ));
                        }
                        let ident = TableIdent::new(namespace, request.name);
                        client
                            .call(
                                "register_table",
                                client
                                    .inner
                                    .register_table(&ident, request.metadata_location),
                            )
                            .await
                    }
                }
                .map_err(catalog_error)?;
                Ok(table.identifier().name().to_owned())
            })
            .await;
        if result.is_ok() {
            self.invalidate_query_cache();
        }
        result
    }
}

fn decode_field<T: DeserializeOwned>(field: &str, value: Value) -> ServiceResult<T> {
    serde_json::from_value(value).map_err(|error| {
        ServiceError::new(
            ErrorKind::InvalidPayload,
            format!("invalid {field}: {error}"),
        )
    })
}

fn catalog_error(error: anyhow::Error) -> ServiceError {
    if let Some(error) = error.downcast_ref::<ServiceError>() {
        error.clone()
    } else if let Some(error) = error.downcast_ref::<CatalogError>() {
        let kind = match error {
            CatalogError::Invalid(_) => ErrorKind::InvalidArgument,
            CatalogError::Conflict => ErrorKind::Conflict,
            CatalogError::Missing => ErrorKind::NotFound,
            CatalogError::Connection => ErrorKind::Upstream,
            CatalogError::Persistence => ErrorKind::Internal,
            CatalogError::Capacity => ErrorKind::ResourceExhausted,
        };
        ServiceError::new(kind, error.to_string())
    } else if let Some(error) = error.downcast_ref::<iceberg::Error>() {
        let kind = match error.kind() {
            IcebergErrorKind::NamespaceAlreadyExists
            | IcebergErrorKind::TableAlreadyExists
            | IcebergErrorKind::CatalogCommitConflicts => ErrorKind::Conflict,
            IcebergErrorKind::NamespaceNotFound | IcebergErrorKind::TableNotFound => {
                ErrorKind::NotFound
            }
            IcebergErrorKind::DataInvalid | IcebergErrorKind::PreconditionFailed => {
                ErrorKind::InvalidArgument
            }
            IcebergErrorKind::FeatureUnsupported => ErrorKind::Unsupported,
            _ => ErrorKind::Upstream,
        };
        ServiceError::new(
            kind,
            format!("Iceberg catalog operation failed ({})", error.kind()),
        )
    } else {
        ServiceError::new(ErrorKind::Internal, "catalog operation failed")
    }
}
