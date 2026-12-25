//! HTTP catalog discovery and management routes backed by the catalog service port.

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get},
};
use serde_json::json;

use crate::contract::{CatalogConfig, CreateDatabase, TableRequest};

use super::{IngressState, http_error};

pub(super) fn router() -> Router<IngressState> {
    Router::new()
        .route("/v1/catalogs", get(catalogs).post(add_catalog))
        .route("/v1/catalogs/{catalog}", delete(remove_catalog))
        .route(
            "/v1/catalogs/{catalog}/databases",
            get(databases).post(add_database),
        )
        .route(
            "/v1/catalogs/{catalog}/databases/{database}/tables",
            get(tables).post(add_table),
        )
}

async fn remove_catalog(
    State(state): State<IngressState>,
    Path(catalog): Path<String>,
) -> Response {
    match state.catalogs.remove_catalog(&catalog).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => http_error(error),
    }
}

async fn catalogs(State(state): State<IngressState>) -> Response {
    match state.catalogs.catalogs().await {
        Ok(catalogs) => Json(json!({"catalogs": catalogs})).into_response(),
        Err(error) => http_error(error),
    }
}

async fn add_catalog(
    State(state): State<IngressState>,
    Json(config): Json<CatalogConfig>,
) -> Response {
    match state.catalogs.add_catalog(config).await {
        Ok(summary) => (StatusCode::CREATED, Json(summary)).into_response(),
        Err(error) => http_error(error),
    }
}

async fn databases(State(state): State<IngressState>, Path(catalog): Path<String>) -> Response {
    match state.catalogs.databases(&catalog).await {
        Ok(databases) => Json(json!({"databases": databases})).into_response(),
        Err(error) => http_error(error),
    }
}

async fn add_database(
    State(state): State<IngressState>,
    Path(catalog): Path<String>,
    Json(request): Json<CreateDatabase>,
) -> Response {
    let name = request.name.clone();
    match state.catalogs.add_database(&catalog, request).await {
        Ok(()) => (
            StatusCode::CREATED,
            Json(json!({"catalog": catalog, "name": name})),
        )
            .into_response(),
        Err(error) => http_error(error),
    }
}

async fn tables(
    State(state): State<IngressState>,
    Path((catalog, database)): Path<(String, String)>,
) -> Response {
    match state.catalogs.tables(&catalog, &database).await {
        Ok(tables) => Json(json!({"tables": tables})).into_response(),
        Err(error) => http_error(error),
    }
}

async fn add_table(
    State(state): State<IngressState>,
    Path((catalog, database)): Path<(String, String)>,
    Json(request): Json<TableRequest>,
) -> Response {
    match state.catalogs.add_table(&catalog, &database, request).await {
        Ok(name) => (
            StatusCode::CREATED,
            Json(json!({"catalog": catalog, "database": database, "name": name})),
        )
            .into_response(),
        Err(error) => http_error(error),
    }
}
