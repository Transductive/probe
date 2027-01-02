//! HTTP SQL submission, cursor redemption, engine discovery, and admin event routes.
//!
//! Small results are encoded inline. Larger responses publish a single-use cursor
//! or stream directly as NDJSON or Arrow IPC.

use std::{convert::Infallible, net::SocketAddr, sync::Arc};

use arrow::ipc::writer::StreamWriter;
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{ConnectInfo, Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{
        IntoResponse, Redirect, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use bytes::Bytes;
use futures::StreamExt;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    contract::{
        AdminEvent, DeliveryChannel, QueryBatches, QueryCall, QueryIdentity, QueryPreview,
        QueryRequest,
    },
    encoding::{arrow_chunk, fit_chunk, fit_ipc_chunk, ndjson},
    limits::{BudgetedWriter, ResultBudget, batch_memory_size},
};

use super::{
    IngressState, catalog_http, failure, graphql, http_error, query_client,
    response::{Format, ResultDelivery, ResultEnvelope, encoded_json_response},
};

#[derive(Deserialize)]
struct Submission {
    #[serde(flatten)]
    query: QueryRequest,
    #[serde(default)]
    response_type: Format,
    #[serde(default)]
    stream: bool,
}

#[derive(Deserialize)]
struct CursorOptions {
    #[serde(default)]
    format: Format,
}

pub(super) fn router(state: IngressState) -> Router {
    Router::new()
        .merge(catalog_http::router())
        .merge(graphql::router(state.clone()))
        .route("/health", get(health))
        .route("/v1/query", post(submit))
        .route("/v1/queries/{id}", get(query_status))
        .route(
            "/v1/cursors/{id}",
            get(cursor)
                .head(|| async { (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "GET")]) }),
        )
        .route("/engines", get(engines))
        .route("/engines/{uuid}", get(engine))
        .route("/v1/engines", get(engines))
        .route("/v1/engines/{uuid}", get(engine))
        .route("/v1/admin", get(admin))
        .route("/v1/admin/config", get(admin_config))
        .route("/v1/admin/events", get(admin_events))
        .route("/v1/admin/queries/{id}", get(admin_query))
        .route("/v1/admin/queries/{id}/cancel", post(cancel_query))
        .route("/docs", get(|| async { Redirect::temporary("/#/docs") }))
        .with_state(state)
}

async fn query_status(State(state): State<IngressState>, Path(id): Path<String>) -> Response {
    let Ok(id) = Uuid::parse_str(&id) else {
        return failure(StatusCode::BAD_REQUEST, "invalid query UUID");
    };
    match state.queries.query_status(&id.to_string()).await {
        Ok(status) => ([(header::CACHE_CONTROL, "no-store")], Json(status)).into_response(),
        Err(error) => http_error(error),
    }
}

async fn submit(
    State(state): State<IngressState>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Json(request): Json<Submission>,
) -> Response {
    let call = QueryCall {
        request: request.query,
        origin: DeliveryChannel::Http,
        client: query_client(peer, &headers),
    };
    let format = request.response_type;
    if request.stream {
        if matches!(format, Format::Json) {
            return failure(
                StatusCode::BAD_REQUEST,
                "stream=true requires response_type arrow or ndjson",
            );
        }
        return match state.queries.stream(call).await {
            Ok(batches) => stream_response(batches, format, state.budget.clone()),
            Err(error) => http_error(error),
        };
    }

    let preview = state.queries.preview(call, format.preview_encoding()).await;
    let preview = match preview {
        Ok(QueryPreview::Inline(inline)) if matches!(format, Format::Json) => {
            let size = inline
                .json_rows_bytes
                .and_then(|rows| ResultEnvelope::inline_size(&inline.batches, rows).ok());
            if size.is_none_or(|size| {
                size > inline
                    .inline_bytes_limit
                    .min(state.budget.limits.encoded_bytes)
            }) {
                inline
                    .batches
                    .source
                    .into_cursor()
                    .await
                    .map(QueryPreview::Cursor)
            } else {
                Ok(QueryPreview::Inline(inline))
            }
        }
        other => other,
    };
    match preview {
        Ok(QueryPreview::Inline(inline)) => match format {
            Format::Json => {
                let batches = inline.batches;
                let identity = batches.identity();
                match ResultEnvelope::inline(
                    batches,
                    DeliveryChannel::Http,
                    state.budget.clone(),
                    true,
                )
                .await
                {
                    Ok((result, reservations, delivery)) => {
                        let budget = state.budget.clone();
                        let bytes = match tokio::task::spawn_blocking(move || {
                            let _reservations = reservations;
                            let mut writer = BudgetedWriter::new(budget);
                            serde_json::to_writer(&mut writer, &result)?;
                            Ok::<_, serde_json::Error>(writer.take())
                        })
                        .await
                        {
                            Ok(Ok(bytes)) => bytes,
                            Ok(Err(error)) => {
                                return with_query_headers(
                                    failure(StatusCode::PAYLOAD_TOO_LARGE, error.to_string()),
                                    &identity,
                                );
                            }
                            Err(error) => {
                                return with_query_headers(
                                    failure(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
                                    &identity,
                                );
                            }
                        };
                        with_query_headers(
                            encoded_json_response(bytes, Some(ResultDelivery::Inline(delivery))),
                            &identity,
                        )
                    }
                    Err(error) => with_query_headers(
                        match error.downcast_ref::<crate::contract::ServiceError>() {
                            Some(error) => http_error(error.clone()),
                            None => failure(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
                        },
                        &identity,
                    ),
                }
            }
            format => stream_response(inline.batches, format, state.budget.clone()),
        },
        Ok(QueryPreview::Cursor(cursor)) => {
            let identity = cursor.identity.clone();
            let (envelope, publication) = ResultEnvelope::cursor(cursor, format);
            let budget = state.budget.clone();
            let bytes = match tokio::task::spawn_blocking(move || {
                let mut writer = BudgetedWriter::new(budget);
                serde_json::to_writer(&mut writer, &envelope)?;
                Ok::<_, serde_json::Error>(writer.take())
            })
            .await
            {
                Ok(Ok(bytes)) => bytes,
                Ok(Err(error)) => {
                    return with_query_headers(
                        failure(StatusCode::PAYLOAD_TOO_LARGE, error.to_string()),
                        &identity,
                    );
                }
                Err(error) => {
                    return with_query_headers(
                        failure(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
                        &identity,
                    );
                }
            };
            let mut response = encoded_json_response(bytes, Some(publication));
            *response.status_mut() = StatusCode::ACCEPTED;
            with_query_headers(response, &identity)
        }
        Err(error) => http_error(error),
    }
}

async fn health(State(state): State<IngressState>) -> StatusCode {
    if state.admin.ready().await {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn cursor(
    State(state): State<IngressState>,
    Path(id): Path<String>,
    Query(options): Query<CursorOptions>,
) -> Response {
    match state.queries.claim_cursor(&id).await {
        Ok(batches) => stream_response(batches, options.format, state.budget.clone()),
        Err(error) => http_error(error),
    }
}

async fn engines(State(state): State<IngressState>) -> Response {
    match state.admin.engines().await {
        Ok(load) => ([(header::CACHE_CONTROL, "no-store")], Json(load)).into_response(),
        Err(error) => http_error(error),
    }
}

async fn engine(State(state): State<IngressState>, Path(uuid): Path<String>) -> Response {
    let Ok(uuid) = Uuid::parse_str(&uuid) else {
        return failure(StatusCode::BAD_REQUEST, "invalid engine UUID");
    };
    match state.admin.engine(uuid).await {
        Ok(load) => ([(header::CACHE_CONTROL, "no-store")], Json(load)).into_response(),
        Err(error) => http_error(error),
    }
}

async fn admin(State(state): State<IngressState>) -> Response {
    match state.admin.snapshot().await {
        Ok(snapshot) => Json(snapshot).into_response(),
        Err(error) => http_error(error),
    }
}

async fn admin_config(State(state): State<IngressState>) -> impl IntoResponse {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(state.admin_config),
    )
}

async fn admin_query(State(state): State<IngressState>, Path(id): Path<String>) -> Response {
    match state.admin.query_detail(&id).await {
        Ok(detail) => ([(header::CACHE_CONTROL, "no-store")], Json(detail)).into_response(),
        Err(error) => http_error(error),
    }
}

async fn cancel_query(State(state): State<IngressState>, Path(id): Path<String>) -> Response {
    let Ok(id) = Uuid::parse_str(&id) else {
        return failure(StatusCode::BAD_REQUEST, "invalid query UUID");
    };
    match state.admin.cancel_query(&id.to_string()).await {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"query_id": id, "status": "cancellation_requested"})),
        )
            .into_response(),
        Err(error) => http_error(error),
    }
}

async fn admin_events(
    State(state): State<IngressState>,
) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let events = state.admin.events().map(|event| {
        let (name, value) = match event {
            AdminEvent::Snapshot(value) => ("snapshot", value),
            AdminEvent::Activity(value) => ("activity", value),
            AdminEvent::Resync(value) => ("resync", value),
            AdminEvent::SnapshotText(value) => {
                return Ok(Event::default().event("snapshot").data(value.as_ref()));
            }
            AdminEvent::ResyncText(value) => {
                return Ok(Event::default().event("resync").data(value.as_ref()));
            }
        };
        Ok(Event::default().event(name).data(value.to_string()))
    });
    Sse::new(events).keep_alive(KeepAlive::default())
}

fn stream_response(
    mut batches: QueryBatches,
    format: Format,
    budget: Arc<ResultBudget>,
) -> Response {
    let identity = batches.identity();
    batches.source.begin_delivery(DeliveryChannel::Http);
    let response = if matches!(format, Format::Arrow) {
        let schema = batches.schema.clone();
        let stream = async_stream::try_stream! {
            let mut writer = StreamWriter::try_new(BudgetedWriter::new(budget.clone()), &schema).map_err(std::io::Error::other)?;
            if batches.source.is_cancelled() { Err(std::io::Error::other("query delivery cancelled"))?; }
            yield writer.get_mut().take();
            while let Some(batch) = batches.source.next().await {
                let batch = batch.map_err(std::io::Error::other)?;
                let mut offset = 0;
                let mut preferred = batch.num_rows();
                while offset < batch.num_rows() {
                    let source = batch.clone();
                    let encoding_budget = budget.clone();
                    let workspace = budget.reserve_batch(batch_memory_size(&batch)).map_err(std::io::Error::other)?;
                    let (data, rows) = tokio::task::spawn_blocking(move || {
                        let _workspace = workspace;
                        fit_ipc_chunk(&source, offset, preferred, &encoding_budget, |slice| arrow_chunk(slice, encoding_budget.clone()))
                    }).await.map_err(std::io::Error::other)?.map_err(std::io::Error::other)?;
                    if batches.source.is_cancelled() { Err(std::io::Error::other("query delivery cancelled"))?; }
                    preferred = if data.iter().all(|message| message.len() < budget.limits.encoded_bytes / 2) { rows.saturating_mul(2) } else { rows };
                    for message in data {
                        if batches.source.is_cancelled() { Err(std::io::Error::other("query delivery cancelled"))?; }
                        yield message;
                    }
                    batches.source.delivered(DeliveryChannel::Http, rows, 1);
                    offset += rows;
                }
            }
            writer.finish().map_err(std::io::Error::other)?;
            yield writer.get_mut().take();
            batches.source.finish_delivery(DeliveryChannel::Http);
        };
        let stream = futures::StreamExt::map(
            stream,
            |item: std::result::Result<Bytes, std::io::Error>| item,
        );
        (
            [(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")],
            Body::from_stream(stream),
        )
            .into_response()
    } else {
        let stream = async_stream::try_stream! {
            while let Some(batch) = batches.source.next().await {
                let batch = batch.map_err(std::io::Error::other)?;
                let mut offset = 0;
                let mut preferred = batch.num_rows();
                while offset < batch.num_rows() {
                    let source = batch.clone();
                    let workspace = budget.reserve_batch(batch_memory_size(&batch)).map_err(std::io::Error::other)?;
                    let encoding_budget = budget.clone();
                    let (data, rows) = tokio::task::spawn_blocking(move || {
                        let _workspace = workspace;
                        fit_chunk(&source, offset, preferred, |slice| ndjson(slice, encoding_budget.clone()))
                    }).await.map_err(std::io::Error::other)?.map_err(std::io::Error::other)?;
                    if batches.source.is_cancelled() { Err(std::io::Error::other("query delivery cancelled"))?; }
                    preferred = if data.len() < budget.limits.encoded_bytes / 2 { rows.saturating_mul(2) } else { rows };
                    if !data.is_empty() { yield data; }
                    batches.source.delivered(DeliveryChannel::Http, rows, 1);
                    offset += rows;
                }
            }
            batches.source.finish_delivery(DeliveryChannel::Http);
        };
        let stream = futures::StreamExt::map(
            stream,
            |item: std::result::Result<Bytes, std::io::Error>| item,
        );
        (
            [(header::CONTENT_TYPE, "application/x-ndjson")],
            Body::from_stream(stream),
        )
            .into_response()
    };
    with_query_headers(response, &identity)
}

fn with_query_headers(mut response: Response, identity: &QueryIdentity) -> Response {
    for (name, value) in [
        ("x-probe-query-id", Some(identity.query_id.clone())),
        (
            "x-probe-engine-id",
            identity.engine_id.map(|id| id.to_string()),
        ),
        (
            "x-probe-engine-uuid",
            identity.engine_uuid.map(|id| id.to_string()),
        ),
        (
            "x-probe-backend-uuid",
            Some(identity.backend_uuid.to_string()),
        ),
        ("x-probe-cache-hit", Some(identity.cache_hit.to_string())),
        (
            "x-probe-cache-status",
            Some(identity.cache.status.as_str().to_owned()),
        ),
        (
            "x-probe-cache-rejection-reason",
            identity
                .cache
                .reason
                .map(|reason| reason.as_str().to_owned()),
        ),
    ] {
        if let Some(value) = value
            && let Ok(value) = value.parse()
        {
            response.headers_mut().insert(name, value);
        }
    }
    response
}
