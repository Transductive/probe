use std::{collections::HashMap, sync::Arc};

use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use iceberg::{
    Catalog, ErrorKind, NamespaceIdent, TableCreation, TableIdent,
    spec::{Schema, SortOrder, UnboundPartitionSpec},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    App,
    catalog::{CatalogConfig, CatalogError, validate_name},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DatabaseRequest {
    name: String,
    #[serde(default)]
    properties: HashMap<String, String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TableRequest {
    Create(CreateTable),
    Register(RegisterTable),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTable {
    name: String,
    schema: Schema,
    location: Option<String>,
    partition_spec: Option<UnboundPartitionSpec>,
    sort_order: Option<SortOrder>,
    #[serde(default)]
    properties: HashMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterTable {
    name: String,
    metadata_location: String,
}

pub fn router() -> Router<Arc<App>> {
    Router::new()
        .route("/v1/catalogs", get(catalogs).post(add_catalog))
        .route(
            "/v1/catalogs/{catalog}/databases",
            get(databases).post(add_database),
        )
        .route(
            "/v1/catalogs/{catalog}/databases/{database}/tables",
            get(tables).post(add_table),
        )
}

async fn catalogs(State(app): State<Arc<App>>) -> Json<Value> {
    Json(json!({"catalogs": app.pool.catalogs().list()}))
}

async fn add_catalog(State(app): State<Arc<App>>, Json(config): Json<CatalogConfig>) -> Response {
    match app.pool.catalogs().add(config).await {
        Ok(summary) => (StatusCode::CREATED, Json(summary)).into_response(),
        Err(error) => failure(error),
    }
}

fn client(app: &App, catalog: &str) -> Result<Arc<dyn Catalog>> {
    if catalog == "local" {
        return Err(CatalogError::Invalid("the built-in local catalog is read-only").into());
    }
    app.pool.catalogs().client(catalog, 0)
}

async fn databases(State(app): State<Arc<App>>, Path(catalog): Path<String>) -> Response {
    if catalog == "local" {
        return Json(json!({"databases": ["public"]})).into_response();
    }
    let result = async {
        let namespaces = client(&app, &catalog)?.list_namespaces(None).await?;
        let names: Vec<_> = namespaces
            .into_iter()
            .filter(|namespace| namespace.len() == 1)
            .map(|namespace| namespace.to_string())
            .collect();
        Ok(json!({"databases": names}))
    }
    .await;
    respond(StatusCode::OK, result)
}

async fn add_database(
    State(app): State<Arc<App>>,
    Path(catalog): Path<String>,
    Json(request): Json<DatabaseRequest>,
) -> Response {
    let result = async {
        validate_name(&request.name)?;
        let namespace = NamespaceIdent::new(request.name.clone());
        client(&app, &catalog)?
            .create_namespace(&namespace, request.properties)
            .await?;
        Ok(json!({"catalog": catalog, "name": request.name}))
    }
    .await;
    respond(StatusCode::CREATED, result)
}

async fn tables(
    State(app): State<Arc<App>>,
    Path((catalog, database)): Path<(String, String)>,
) -> Response {
    if catalog == "local" {
        return if database == "public" {
            Json(json!({"tables": []})).into_response()
        } else {
            (
                StatusCode::NOT_FOUND,
                Json(json!({"error": "database not found"})),
            )
                .into_response()
        };
    }
    let result = async {
        let namespace = NamespaceIdent::new(database);
        let tables = client(&app, &catalog)?.list_tables(&namespace).await?;
        let names: Vec<_> = tables.iter().map(|table| table.name()).collect();
        Ok(json!({"tables": names}))
    }
    .await;
    respond(StatusCode::OK, result)
}

async fn add_table(
    State(app): State<Arc<App>>,
    Path((catalog, database)): Path<(String, String)>,
    Json(request): Json<TableRequest>,
) -> Response {
    let result = async {
        let client = client(&app, &catalog)?;
        validate_name(&database)?;
        let namespace = NamespaceIdent::new(database.clone());
        let table = match request {
            TableRequest::Create(request) => {
                validate_name(&request.name)?;
                let creation = TableCreation::builder()
                    .name(request.name)
                    .schema(request.schema)
                    .location_opt(request.location)
                    .partition_spec_opt(request.partition_spec)
                    .sort_order_opt(request.sort_order)
                    .properties(request.properties)
                    .build();
                client.create_table(&namespace, creation).await?
            }
            TableRequest::Register(request) => {
                validate_name(&request.name)?;
                if request.metadata_location.trim().is_empty() {
                    return Err(CatalogError::Invalid("metadata_location is required").into());
                }
                let ident = TableIdent::new(namespace, request.name);
                client
                    .register_table(&ident, request.metadata_location)
                    .await?
            }
        };
        Ok(json!({"catalog": catalog, "database": database, "name": table.identifier().name()}))
    }
    .await;
    respond(StatusCode::CREATED, result)
}

fn respond(status: StatusCode, result: Result<Value>) -> Response {
    match result {
        Ok(body) => (status, Json(body)).into_response(),
        Err(error) => failure(error),
    }
}

fn failure(error: anyhow::Error) -> Response {
    let (status, message) = if let Some(error) = error.downcast_ref::<CatalogError>() {
        let status = match error {
            CatalogError::Invalid(_) => StatusCode::BAD_REQUEST,
            CatalogError::Conflict => StatusCode::CONFLICT,
            CatalogError::Missing => StatusCode::NOT_FOUND,
            CatalogError::Connection => StatusCode::BAD_GATEWAY,
            CatalogError::Persistence => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, error.to_string())
    } else if let Some(error) = error.downcast_ref::<iceberg::Error>() {
        let status = match error.kind() {
            ErrorKind::NamespaceAlreadyExists
            | ErrorKind::TableAlreadyExists
            | ErrorKind::CatalogCommitConflicts => StatusCode::CONFLICT,
            ErrorKind::NamespaceNotFound | ErrorKind::TableNotFound => StatusCode::NOT_FOUND,
            ErrorKind::DataInvalid | ErrorKind::PreconditionFailed => StatusCode::BAD_REQUEST,
            ErrorKind::FeatureUnsupported => StatusCode::NOT_IMPLEMENTED,
            _ => StatusCode::BAD_GATEWAY,
        };
        (
            status,
            format!("Iceberg catalog operation failed ({})", error.kind()),
        )
    } else {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "catalog operation failed".into(),
        )
    };
    (status, Json(json!({"error": message}))).into_response()
}
