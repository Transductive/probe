use std::sync::Arc;

use anyhow::Result;
use async_graphql::{EmptyMutation, ErrorExtensions, Object, Schema, SimpleObject, Subscription};
use async_graphql_axum::GraphQLSubscription;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
};
use bytes::Bytes;
use datafusion::arrow::ipc::writer::StreamWriter;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    App,
    engine::{AdmissionRejected, QueryRequest},
    results::{Batches, Column, Preview, columns, json_rows, ndjson},
};

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Format {
    #[default]
    Json,
    #[serde(alias = "jsonnd")]
    Ndjson,
    #[serde(alias = "arrow_ipc")]
    Arrow,
}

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

#[derive(Serialize, SimpleObject)]
struct ResultEnvelope {
    columns: Vec<Column>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<Vec<async_graphql::Json<Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    flight_ticket: Option<String>,
}

impl ResultEnvelope {
    async fn inline(mut batches: Batches) -> Result<Self> {
        let columns = columns(&batches.schema());
        let mut rows = Vec::new();
        while let Some(batch) = batches.next().await {
            rows.extend(json_rows(&batch?)?.into_iter().map(async_graphql::Json));
        }
        Ok(Self {
            columns,
            rows: Some(rows),
            cursor_url: None,
            flight_ticket: None,
        })
    }

    fn cursor(app: &App, batches: Batches, format: Format) -> Result<Self> {
        let columns = columns(&batches.schema());
        let id = app.cursors.insert(batches)?;
        let format = match format {
            Format::Arrow => "arrow",
            _ => "ndjson",
        };
        Ok(Self {
            columns,
            rows: None,
            cursor_url: Some(format!("/v1/cursors/{id}?format={format}")),
            flight_ticket: Some(id),
        })
    }
}

type GraphSchema = Schema<ReadQueries, EmptyMutation, ReadSubscriptions>;

fn graphql_query_error(error: anyhow::Error) -> async_graphql::Error {
    let full = error.is::<AdmissionRejected>();
    let error = async_graphql::Error::new(error.to_string());
    if full {
        error.extend_with(|_, extensions| extensions.set("code", "RESOURCE_EXHAUSTED"))
    } else {
        error
    }
}

struct ReadQueries;

#[Object]
impl ReadQueries {
    async fn sql(
        &self,
        ctx: &async_graphql::Context<'_>,
        catalog: String,
        database: String,
        sql: String,
    ) -> async_graphql::Result<ResultEnvelope> {
        let app = ctx.data::<Arc<App>>()?;
        let preview = app
            .preview(
                QueryRequest {
                    catalog,
                    database,
                    sql,
                },
                "graphql",
                true,
            )
            .await
            .map_err(graphql_query_error)?;
        match preview {
            Preview::Inline(batches) => ResultEnvelope::inline(batches).await,
            Preview::Cursor(batches) => ResultEnvelope::cursor(app, batches, Format::Json),
        }
        .map_err(|err| async_graphql::Error::new(err.to_string()))
    }
}

#[derive(SimpleObject)]
struct ResultBatch {
    columns: Vec<Column>,
    rows: Vec<async_graphql::Json<Value>>,
}

struct ReadSubscriptions;

#[Subscription]
impl ReadSubscriptions {
    async fn sql_batches(
        &self,
        ctx: &async_graphql::Context<'_>,
        catalog: String,
        database: String,
        sql: String,
    ) -> impl futures::Stream<Item = async_graphql::Result<ResultBatch>> {
        let app = ctx.data::<Arc<App>>().cloned();
        async_stream::try_stream! {
            let app = app?;
            let mut stream = app.pool.execute(QueryRequest { catalog, database, sql }, "graphql_subscription")
                .await.map_err(graphql_query_error)?;
            let schema = columns(&stream.schema());
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(|err| async_graphql::Error::new(err.to_string()))?;
                let rows = json_rows(&batch).map_err(|err| async_graphql::Error::new(err.to_string()))?;
                yield ResultBatch { columns: schema.clone(), rows: rows.into_iter().map(async_graphql::Json).collect() };
            }
        }
    }
}

pub fn router(app: Arc<App>) -> Router {
    let schema = Schema::build(ReadQueries, EmptyMutation, ReadSubscriptions)
        .data(app.clone())
        .finish();
    let subscriptions = GraphQLSubscription::new(schema.clone());
    let schema_sdl = schema.sdl();
    Router::new()
        .merge(crate::catalog_http::router())
        .route("/health", get(|| async { StatusCode::OK }))
        .route("/v1/query", post(submit))
        .route("/v1/cursors/{id}", get(cursor))
        .route("/v1/engines", get(load))
        .route("/v1/admin", get(admin))
        .route("/docs", get(|| async { Redirect::temporary("/#/docs") }))
        .route(
            "/docs/schema.graphql",
            get(move || async move {
                (
                    [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                    schema_sdl,
                )
            }),
        )
        .route(
            "/graphql",
            post(move |Json(request): Json<async_graphql::Request>| {
                let schema: GraphSchema = schema.clone();
                async move { Json(schema.execute(request).await) }
            })
            .get_service(subscriptions),
        )
        .with_state(app)
}

async fn submit(State(app): State<Arc<App>>, Json(request): Json<Submission>) -> Response {
    if request.stream {
        if matches!(request.response_type, Format::Json) {
            return failure(
                StatusCode::BAD_REQUEST,
                anyhow::anyhow!("stream=true requires response_type arrow or ndjson"),
            );
        }
        return match app.pool.execute(request.query, "http").await {
            Ok(stream) => stream_response(Batches::new(stream), request.response_type),
            Err(error) => query_failure(error),
        };
    }
    let preview = match app
        .preview(
            request.query,
            "http",
            !matches!(request.response_type, Format::Arrow),
        )
        .await
    {
        Ok(preview) => preview,
        Err(error) => return query_failure(error),
    };
    match preview {
        Preview::Inline(batches) => match request.response_type {
            Format::Json => match ResultEnvelope::inline(batches).await {
                Ok(result) => Json(result).into_response(),
                Err(error) => failure(StatusCode::INTERNAL_SERVER_ERROR, error),
            },
            format => stream_response(batches, format),
        },
        Preview::Cursor(batches) => {
            match ResultEnvelope::cursor(&app, batches, request.response_type) {
                Ok(result) => (StatusCode::ACCEPTED, Json(result)).into_response(),
                Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, error),
            }
        }
    }
}

fn query_failure(error: anyhow::Error) -> Response {
    let status = if error.is::<AdmissionRejected>() {
        StatusCode::TOO_MANY_REQUESTS
    } else {
        StatusCode::BAD_REQUEST
    };
    failure(status, error)
}

async fn cursor(
    State(app): State<Arc<App>>,
    Path(id): Path<String>,
    Query(options): Query<CursorOptions>,
) -> Response {
    match app.cursors.take(&id) {
        Some(batches) => stream_response(batches, options.format),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "cursor missing, expired, or already consumed"})),
        )
            .into_response(),
    }
}

async fn load(State(app): State<Arc<App>>) -> Json<Value> {
    Json(
        json!({"policy": app.pool.policy(), "engines": app.pool.loads(), "admission": app.pool.admission_load()}),
    )
}

async fn admin(State(app): State<Arc<App>>) -> Json<Value> {
    Json(json!({
        "node_count": 1, "cluster_mode": "standalone", "policy": app.pool.policy(),
        "engines": app.pool.loads(), "admission": app.pool.admission_load(),
        "traffic": app.pool.activity(), "pending_cursors": app.cursors.pending(),
    }))
}

fn failure(status: StatusCode, error: anyhow::Error) -> Response {
    (status, Json(json!({"error": error.to_string()}))).into_response()
}

fn stream_response(mut batches: Batches, format: Format) -> Response {
    let query_id = batches.query_id().to_owned();
    let engine_id = batches.engine_id();
    let mut response = if matches!(format, Format::Arrow) {
        let schema = batches.schema();
        let stream = async_stream::try_stream! {
            let mut writer = StreamWriter::try_new(Vec::new(), &schema).map_err(std::io::Error::other)?;
            yield Bytes::from(std::mem::take(writer.get_mut()));
            while let Some(batch) = batches.next().await {
                writer.write(&batch.map_err(std::io::Error::other)?).map_err(std::io::Error::other)?;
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
            while let Some(batch) = batches.next().await {
                let data = ndjson(&batch.map_err(std::io::Error::other)?).map_err(std::io::Error::other)?;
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
    response.headers_mut().insert(
        "x-probe-query-id",
        query_id.parse().expect("UUID is a header value"),
    );
    response.headers_mut().insert(
        "x-probe-engine-id",
        engine_id
            .to_string()
            .parse()
            .expect("engine id is a header value"),
    );
    response
}
