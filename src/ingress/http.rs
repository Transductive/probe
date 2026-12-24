use std::{convert::Infallible, net::SocketAddr};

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
    encoding::ndjson,
};

use super::{
    IngressState, catalog_http, failure, graphql, http_error, query_client,
    response::{Format, ResultEnvelope},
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
        .merge(graphql::router(state.queries.clone()))
        .route("/health", get(health))
        .route("/v1/query", post(submit))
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
        .route("/docs", get(|| async { Redirect::temporary("/#/docs") }))
        .with_state(state)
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
            Ok(batches) => stream_response(batches, format),
            Err(error) => http_error(error),
        };
    }

    match state.queries.preview(call, format.preview_encoding()).await {
        Ok(QueryPreview::Inline(batches)) => match format {
            Format::Json => {
                let identity = batches.identity();
                match ResultEnvelope::inline(batches, DeliveryChannel::Http).await {
                    Ok(result) => with_query_headers(Json(result).into_response(), &identity),
                    Err(error) => failure(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
                }
            }
            format => stream_response(batches, format),
        },
        Ok(QueryPreview::Cursor(cursor)) => {
            let identity = cursor.identity.clone();
            with_query_headers(
                (
                    StatusCode::ACCEPTED,
                    Json(ResultEnvelope::cursor(cursor, format)),
                )
                    .into_response(),
                &identity,
            )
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
        Ok(batches) => stream_response(batches, options.format),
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

async fn admin_events(
    State(state): State<IngressState>,
) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let events = state.admin.events().map(|event| {
        let (name, value) = match event {
            AdminEvent::Snapshot(value) => ("snapshot", value),
            AdminEvent::Activity(value) => ("activity", value),
            AdminEvent::Resync(value) => ("resync", value),
        };
        Ok(Event::default().event(name).data(value.to_string()))
    });
    Sse::new(events).keep_alive(KeepAlive::default())
}

fn stream_response(mut batches: QueryBatches, format: Format) -> Response {
    let identity = batches.identity();
    let response = if matches!(format, Format::Arrow) {
        let schema = batches.schema.clone();
        let stream = async_stream::try_stream! {
            let mut writer = StreamWriter::try_new(Vec::new(), &schema).map_err(std::io::Error::other)?;
            yield Bytes::from(std::mem::take(writer.get_mut()));
            while let Some(batch) = batches.source.next().await {
                let batch = batch.map_err(std::io::Error::other)?;
                writer.write(&batch).map_err(std::io::Error::other)?;
                batches.source.delivered(DeliveryChannel::Http, batch.num_rows(), 1);
                yield Bytes::from(std::mem::take(writer.get_mut()));
            }
            writer.finish().map_err(std::io::Error::other)?;
            yield Bytes::from(std::mem::take(writer.get_mut()));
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
                let data = ndjson(&batch).map_err(std::io::Error::other)?;
                batches.source.delivered(DeliveryChannel::Http, batch.num_rows(), 1);
                if !data.is_empty() { yield Bytes::from(data); }
            }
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
        ("x-probe-query-id", identity.query_id.clone()),
        ("x-probe-engine-id", identity.engine_id.to_string()),
        ("x-probe-engine-uuid", identity.engine_uuid.to_string()),
        ("x-probe-backend-uuid", identity.backend_uuid.to_string()),
    ] {
        if let Ok(value) = value.parse() {
            response.headers_mut().insert(name, value);
        }
    }
    response
}
