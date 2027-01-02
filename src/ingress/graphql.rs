//! Read-only GraphQL SQL queries and batch subscriptions.
//!
//! Data operation validation limits each document to one SQL field and an optional
//! fragment. WebSocket operations hold independent ingress permits; each subscription
//! pulls and encodes bounded chunks only as its transport makes progress.

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use async_graphql::http::{ClientMessage, WebSocket, WebSocketProtocols, WsMessage};
use async_graphql::{
    EmptyMutation, ErrorExtensions, InputObject, Object, Schema, SimpleObject, Subscription,
};
use async_graphql::{
    Name, Request, ServerError, ServerResult,
    extensions::{
        Extension as GraphqlExtension, ExtensionContext, ExtensionFactory, NextPrepareRequest,
    },
    parser::types::{ExecutableDocument, OperationType, Selection, SelectionSet},
};
use axum::{
    Extension, Json, Router,
    extract::{
        ConnectInfo, WebSocketUpgrade,
        ws::{CloseFrame, Message},
    },
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::{get, post},
};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};

use crate::{
    contract::{
        DeliveryChannel, ErrorKind, IngressRequestKind, QueryCacheOptions, QueryCall, QueryClient,
        QueryIdentity, QueryPreview, QueryRequest, QueryService, ServiceError,
    },
    encoding::{fit_chunk, json_rows_chunk, serialized_size},
    limits::{BudgetedWriter, Reservation, ResultBudget},
};

use super::{
    IngressState, failure, query_client,
    response::{
        CachePopulationView, Column, Format, ResultDelivery, ResultEnvelope, encoded_json_response,
        json_columns,
    },
};

fn query_error(error: ServiceError) -> async_graphql::Error {
    let code = match error.kind {
        ErrorKind::ResourceExhausted => Some("RESOURCE_EXHAUSTED"),
        ErrorKind::Unavailable => Some("UNAVAILABLE"),
        ErrorKind::DeadlineExceeded => Some("DEADLINE_EXCEEDED"),
        ErrorKind::Cancelled => Some("CANCELLED"),
        _ => None,
    };
    let error = async_graphql::Error::new(error.message);
    if let Some(code) = code {
        error.extend_with(|_, extensions| extensions.set("code", code))
    } else {
        error
    }
}

#[derive(Default)]
struct GraphqlResultReservation {
    socket_id: Option<String>,
    reservations: Mutex<Vec<Reservation>>,
    delivery: Mutex<Option<ResultDelivery>>,
    failed: AtomicBool,
}

/// Measure the exact selected GraphQL envelope with an empty rows array.
/// Selection aliases, column selections, root typenames and the WebSocket
/// operation ID all contribute to the encoded message limit.
fn graphql_envelope_size(
    ctx: &async_graphql::Context<'_>,
    identity: &QueryIdentity,
    columns: &[Column],
    subscription: bool,
) -> Result<usize, async_graphql::Error> {
    let result_type = if subscription {
        "ResultBatch"
    } else {
        "ResultEnvelope"
    };
    let root_type = if subscription {
        "ReadSubscriptions"
    } else {
        "ReadQueries"
    };
    let fields = serde_json::json!({
        "queryId": identity.query_id, "engineId": identity.engine_id,
        "engineUuid": identity.engine_uuid, "backendUuid": identity.backend_uuid,
        "cacheHit": identity.cache_hit,
        "rows": [], "cursorUrl": null, "flightTicket": null, "__typename": result_type,
    });
    let column_selections = ctx.look_ahead().field("columns").selection_fields();
    let mut selected = serde_json::Map::new();
    for field in ctx.field().selection_set() {
        let name = field.name();
        let alias = field.alias().unwrap_or(name);
        if name == "columns" {
            let columns = columns.iter().map(|column| {
                let values = serde_json::json!({"name": column.name, "dataType": column.data_type, "nullable": column.nullable, "__typename": "Column"});
                let mut selected = serde_json::Map::new();
                for selection in &column_selections {
                    for field in selection.selection_set() {
                        if let Some(value) = values.get(field.name()) {
                            selected.insert(field.alias().unwrap_or(field.name()).to_owned(), value.clone());
                        }
                    }
                }
                Value::Object(selected)
            }).collect();
            selected.insert(alias.to_owned(), Value::Array(columns));
        } else if name == "cache" {
            let values = serde_json::json!({
                "status": identity.cache.status.as_str(), "reason": identity.cache.reason.map(|reason| reason.as_str()),
                "requestedTtlSeconds": identity.cache.requested_ttl_seconds, "__typename": "CachePopulation",
            });
            let mut cache = serde_json::Map::new();
            for selection in field.selection_set() {
                if let Some(value) = values.get(selection.name()) {
                    cache.insert(
                        selection.alias().unwrap_or(selection.name()).to_owned(),
                        value.clone(),
                    );
                }
            }
            selected.insert(alias.to_owned(), Value::Object(cache));
        } else if let Some(value) = fields.get(name) {
            selected.insert(alias.to_owned(), value.clone());
        }
    }
    let mut data = serde_json::Map::new();
    let root = ctx.field();
    data.insert(
        root.alias().unwrap_or(root.name()).to_owned(),
        Value::Object(selected),
    );
    let mut sets = vec![&ctx.query_env.operation.node.selection_set.node];
    while let Some(set) = sets.pop() {
        for selection in &set.items {
            match &selection.node {
                Selection::Field(field) if field.node.name.node.as_str() == "__typename" => {
                    let name = field
                        .node
                        .alias
                        .as_ref()
                        .unwrap_or(&field.node.name)
                        .node
                        .to_string();
                    data.insert(name, Value::String(root_type.to_owned()));
                }
                Selection::InlineFragment(fragment) => sets.push(&fragment.node.selection_set.node),
                Selection::FragmentSpread(spread) => {
                    if let Some(fragment) =
                        ctx.query_env.fragments.get(&spread.node.fragment_name.node)
                    {
                        sets.push(&fragment.node.selection_set.node);
                    }
                }
                _ => {}
            }
        }
    }
    let payload = serde_json::json!({"data": data});
    let response = if let Some(id) = ctx
        .data_opt::<Arc<GraphqlResultReservation>>()
        .and_then(|state| state.socket_id.as_ref())
    {
        serde_json::json!({"type": "next", "id": id, "payload": payload})
    } else {
        payload
    };
    serialized_size(&response).map_err(|error| async_graphql::Error::new(error.to_string()))
}

struct ReadQueries;

#[derive(Default, InputObject)]
struct QueryCacheInput {
    ttl_seconds: Option<u32>,
    #[graphql(default)]
    bypass: bool,
}

impl From<QueryCacheInput> for QueryCacheOptions {
    fn from(input: QueryCacheInput) -> Self {
        Self {
            ttl_seconds: input.ttl_seconds.map(u64::from),
            bypass: input.bypass,
        }
    }
}

#[Object]
impl ReadQueries {
    async fn sql(
        &self,
        ctx: &async_graphql::Context<'_>,
        catalog: String,
        database: String,
        sql: String,
        cache: Option<QueryCacheInput>,
    ) -> async_graphql::Result<ResultEnvelope> {
        let queries = ctx.data::<Arc<dyn QueryService>>()?;
        let budget = ctx.data::<Arc<ResultBudget>>()?;
        let client = ctx.data_opt::<QueryClient>().cloned().unwrap_or_default();
        let call = QueryCall {
            request: QueryRequest {
                catalog,
                database,
                sql,
                cache: cache.unwrap_or_default().into(),
            },
            origin: DeliveryChannel::Graphql,
            client,
        };
        let fields = ctx.look_ahead();
        let include_rows = fields.field("rows").exists();
        let include_ticket =
            fields.field("cursorUrl").exists() || fields.field("flightTicket").exists();
        if !include_rows && !include_ticket {
            return queries
                .schema(call)
                .await
                .map(ResultEnvelope::schema)
                .map_err(query_error);
        }
        let format = Format::Json;
        let preview = queries
            .preview(call, format.preview_encoding())
            .await
            .map_err(query_error)?;
        let preview = match preview {
            QueryPreview::Inline(inline) => {
                let size = graphql_envelope_size(
                    ctx,
                    &inline.batches.identity(),
                    &json_columns(&inline.batches.schema),
                    false,
                )?;
                let size = if include_rows {
                    size.saturating_sub(2)
                        .saturating_add(inline.json_rows_bytes.unwrap_or(usize::MAX))
                } else {
                    size
                };
                if size > inline.inline_bytes_limit.min(budget.limits.encoded_bytes) {
                    QueryPreview::Cursor(
                        inline
                            .batches
                            .source
                            .into_cursor()
                            .await
                            .map_err(query_error)?,
                    )
                } else {
                    QueryPreview::Inline(inline)
                }
            }
            other => other,
        };
        match preview {
            QueryPreview::Inline(inline) => {
                let (result, reservations, delivery) = ResultEnvelope::inline(
                    inline.batches,
                    DeliveryChannel::Graphql,
                    budget.clone(),
                    include_rows,
                )
                .await
                .map_err(|error| {
                    error.downcast_ref::<ServiceError>().map_or_else(
                        || async_graphql::Error::new(error.to_string()),
                        |error| query_error(error.clone()),
                    )
                })?;
                let state = ctx.data::<Arc<GraphqlResultReservation>>()?;
                state.reservations.lock().unwrap().extend(reservations);
                *state.delivery.lock().unwrap() = Some(ResultDelivery::Inline(delivery));
                Ok(result)
            }
            QueryPreview::Cursor(cursor) => {
                if !include_ticket {
                    return Err(async_graphql::Error::new(
                        "large query results require selecting cursorUrl or flightTicket, or using sqlBatches",
                    ));
                }
                let (result, publication) = ResultEnvelope::cursor(cursor, format);
                let state = ctx.data::<Arc<GraphqlResultReservation>>()?;
                *state.delivery.lock().unwrap() = Some(publication);
                Ok(result)
            }
        }
    }
}

#[derive(SimpleObject)]
struct ResultBatch {
    query_id: String,
    engine_id: Option<usize>,
    engine_uuid: Option<String>,
    backend_uuid: String,
    cache_hit: bool,
    cache: CachePopulationView,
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
        cache: Option<QueryCacheInput>,
    ) -> impl futures::Stream<Item = async_graphql::Result<ResultBatch>> {
        let queries = ctx.data::<Arc<dyn QueryService>>().cloned();
        let budget = ctx.data::<Arc<ResultBudget>>().cloned();
        let client = ctx.data_opt::<QueryClient>().cloned().unwrap_or_default();
        let operation = ctx.data_opt::<Arc<GraphqlResultReservation>>().cloned();
        let include_rows = ctx.look_ahead().field("rows").exists();
        let ctx = ctx.clone();
        async_stream::try_stream! {
            let call = QueryCall {
                request: QueryRequest { catalog, database, sql, cache: cache.unwrap_or_default().into() },
                origin: DeliveryChannel::GraphqlSubscription,
                client,
            };
            let queries = queries?;
            if !include_rows {
                let description = queries.schema(call).await.map_err(query_error)?;
                yield ResultBatch { query_id: description.identity.query_id, engine_id: description.identity.engine_id, engine_uuid: description.identity.engine_uuid.map(|id| id.to_string()), backend_uuid: description.identity.backend_uuid.to_string(), cache_hit: description.identity.cache_hit, cache: description.identity.cache.into(), columns: json_columns(&description.schema), rows: Vec::new() };
                return;
            }
            let mut batches = queries.stream(call).await.map_err(query_error)?;
            let budget = budget?;
            let schema = json_columns(&batches.schema);
            let batch_limit = |identity: &QueryIdentity| {
                let overhead = graphql_envelope_size(&ctx, identity, &schema, true)?;
                budget.limits.encoded_bytes.checked_sub(overhead.saturating_sub(2))
                    .filter(|limit| *limit >= 2)
                    .ok_or_else(|| query_error(ServiceError::new(ErrorKind::ResourceExhausted, "GraphQL batch envelope exceeds the encoded byte limit")))
            };
            let mut identity = batches.identity();
            let mut limit = batch_limit(&identity)?;
            batches.source.begin_delivery(DeliveryChannel::GraphqlSubscription);
            let mut sent_rows = false;
            while let Some(batch) = batches.source.next().await {
                let batch = batch.map_err(query_error)?;
                let cache = batches.cache_population();
                if cache != identity.cache {
                    identity.cache = cache;
                    limit = batch_limit(&identity)?;
                }
                let mut offset = 0;
                let mut preferred = batch.num_rows();
                while offset < batch.num_rows() {
                    let source = batch.clone();
                    let encoding_budget = budget.clone();
                    let (encoded, count) = tokio::task::spawn_blocking(move || fit_chunk(&source, offset, preferred, |slice| json_rows_chunk(slice, limit, encoding_budget.clone()))).await.map_err(|err| async_graphql::Error::new(err.to_string()))?.map_err(|err| err.downcast_ref::<ServiceError>().map_or_else(|| async_graphql::Error::new(err.to_string()), |err| query_error(err.clone())))?;
                    if batches.source.is_cancelled() { Err(query_error(ServiceError::new(ErrorKind::Cancelled, "query delivery cancelled")))?; }
                    sent_rows = true;
                    preferred = if encoded.bytes < limit / 2 { count.saturating_mul(2) } else { count };
                    yield ResultBatch { query_id: batches.query_id.clone(), engine_id: batches.engine_id, engine_uuid: batches.engine_uuid.map(|id| id.to_string()), backend_uuid: batches.backend_uuid.to_string(), cache_hit: batches.cache_hit, cache: identity.cache.into(), columns: schema.clone(), rows: encoded.rows.into_iter().map(async_graphql::Json).collect() };
                    if operation.as_ref().is_some_and(|state| state.failed.load(Ordering::Acquire)) { return; }
                    batches.source.delivered(DeliveryChannel::GraphqlSubscription, count, 1);
                    drop(encoded.reservations);
                    offset += count;
                }
            }
            if !sent_rows {
                if batches.source.is_cancelled() { Err(query_error(ServiceError::new(ErrorKind::Cancelled, "query delivery cancelled")))?; }
                let cache = batches.cache_population();
                if cache != identity.cache {
                    identity.cache = cache;
                    batch_limit(&identity)?;
                }
                yield ResultBatch { query_id: batches.query_id.clone(), engine_id: batches.engine_id, engine_uuid: batches.engine_uuid.map(|id| id.to_string()), backend_uuid: batches.backend_uuid.to_string(), cache_hit: batches.cache_hit, cache: identity.cache.into(), columns: schema, rows: Vec::new() };
                if operation.as_ref().is_some_and(|state| state.failed.load(Ordering::Acquire)) { return; }
            }
            batches.source.finish_delivery(DeliveryChannel::GraphqlSubscription);
        }
    }
}

const MAX_REQUEST_BYTES: usize = 2 * 1024 * 1024;
const MAX_INTROSPECTION_DEPTH: usize = 20;
const MAX_INTROSPECTION_SELECTIONS: usize = 1024;

struct SingleSqlOperation;

impl ExtensionFactory for SingleSqlOperation {
    fn create(&self) -> Arc<dyn GraphqlExtension> {
        Arc::new(Self)
    }
}

#[async_trait::async_trait]
impl GraphqlExtension for SingleSqlOperation {
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        let mut request = next.run(ctx, request).await?;
        if request.query.len() > MAX_REQUEST_BYTES {
            return Err(ServerError::new("GraphQL document is too large", None));
        }
        // Validate the cached AST before async-graphql recursively expands fragments.
        if validate_document(request.parsed_query()?)? {
            return Ok(request.only_introspection());
        }
        Ok(request)
    }
}

fn validate_document(doc: &ExecutableDocument) -> ServerResult<bool> {
    let mut operations = doc.operations.iter();
    let (_, operation) = operations.next().ok_or_else(|| {
        ServerError::new(
            "exactly one GraphQL operation is required per document",
            None,
        )
    })?;
    if operations.next().is_some() {
        return Err(ServerError::new(
            "exactly one GraphQL operation is required per document",
            None,
        ));
    }
    let set = &operation.node.selection_set.node;
    let introspection = operation.node.ty == OperationType::Query
        && set.items.iter().all(|selection| {
            matches!(&selection.node, Selection::Field(field) if matches!(field.node.name.node.as_str(), "__schema" | "__type" | "__typename"))
        });
    let expected_field = match operation.node.ty {
        OperationType::Query if introspection => None,
        OperationType::Query => Some("sql"),
        OperationType::Subscription => Some("sqlBatches"),
        OperationType::Mutation => {
            return Err(ServerError::new(
                "GraphQL is read-only",
                Some(operation.pos),
            ));
        }
    };
    let max_fragments = if introspection { 16 } else { 1 };
    if doc.fragments.len() > max_fragments {
        return Err(ServerError::new(
            "too many GraphQL fragment definitions",
            None,
        ));
    }
    let mut shape = SelectionBudget {
        expected_field,
        selections: 0,
        fragment_uses: 0,
        sql_fields: 0,
        used_fragments: HashSet::new(),
    };
    shape.visit(doc, set, 0, true)?;
    if shape.used_fragments.len() != doc.fragments.len() {
        return Err(ServerError::new("unused GraphQL fragment definition", None));
    }
    if !introspection && shape.sql_fields != 1 {
        return Err(ServerError::new(
            "exactly one SQL field is required per GraphQL operation",
            None,
        ));
    }
    Ok(introspection)
}

struct SelectionBudget {
    expected_field: Option<&'static str>,
    selections: usize,
    fragment_uses: usize,
    sql_fields: usize,
    used_fragments: HashSet<Name>,
}

impl SelectionBudget {
    fn visit(
        &mut self,
        doc: &ExecutableDocument,
        set: &SelectionSet,
        depth: usize,
        root: bool,
    ) -> ServerResult<()> {
        let (max_depth, max_selections) = if self.expected_field.is_some() {
            (8, 128)
        } else {
            (MAX_INTROSPECTION_DEPTH, MAX_INTROSPECTION_SELECTIONS)
        };
        if depth > max_depth {
            return Err(ServerError::new("GraphQL selection depth exceeded", None));
        }
        for selection in &set.items {
            self.selections += 1;
            if self.selections > max_selections {
                return Err(ServerError::new("GraphQL selection budget exceeded", None));
            }
            match &selection.node {
                Selection::Field(field) => {
                    if !root && self.expected_field.is_some() && field.node.alias.is_some() {
                        return Err(ServerError::new(
                            "GraphQL result field aliases are disabled to bound result size",
                            Some(field.pos),
                        ));
                    }
                    if root && let Some(expected) = self.expected_field {
                        if field.node.name.node.as_str() == expected {
                            self.sql_fields += 1;
                            if self.sql_fields > 1 {
                                return Err(ServerError::new(
                                    "only one SQL field is allowed per GraphQL operation",
                                    Some(field.pos),
                                ));
                            }
                        } else if field.node.name.node.as_str() != "__typename" {
                            return Err(ServerError::new(
                                "GraphQL data operations may select only one SQL field",
                                Some(field.pos),
                            ));
                        }
                    }
                    if !field.node.selection_set.node.items.is_empty() {
                        self.visit(doc, &field.node.selection_set.node, depth + 1, false)?;
                    }
                }
                Selection::InlineFragment(fragment) => {
                    self.use_fragment()?;
                    self.visit(doc, &fragment.node.selection_set.node, depth + 1, root)?;
                }
                Selection::FragmentSpread(spread) => {
                    self.use_fragment()?;
                    let name = &spread.node.fragment_name.node;
                    let fragment = doc.fragments.get(name).ok_or_else(|| {
                        ServerError::new("unknown GraphQL fragment", Some(spread.pos))
                    })?;
                    self.used_fragments.insert(name.clone());
                    self.visit(doc, &fragment.node.selection_set.node, depth + 1, root)?;
                }
            }
        }
        Ok(())
    }

    fn use_fragment(&mut self) -> ServerResult<()> {
        self.fragment_uses += 1;
        if self.expected_field.is_some() && self.fragment_uses > 1 {
            return Err(ServerError::new(
                "only one fragment use is allowed per GraphQL data operation",
                None,
            ));
        }
        Ok(())
    }
}

type QuerySchema = Schema<ReadQueries, EmptyMutation, ReadSubscriptions>;

fn allowed_origin(headers: &HeaderMap, additional: &[String]) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let Some(origin) = origin
        .to_str()
        .ok()
        .and_then(|value| url::Url::parse(value).ok())
    else {
        return false;
    };
    if !matches!(origin.scheme(), "http" | "https")
        || origin.host_str().is_none()
        || origin.path() != "/"
        || origin.query().is_some()
        || origin.fragment().is_some()
        || !origin.username().is_empty()
        || origin.password().is_some()
    {
        return false;
    }
    if additional.contains(&origin.origin().ascii_serialization()) {
        return true;
    }
    headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(|host| url::Url::parse(&format!("{}://{host}", origin.scheme())).ok())
        .is_some_and(|host| host.origin() == origin.origin())
}

struct SocketOperation {
    _permit: OwnedSemaphorePermit,
    result: Arc<GraphqlResultReservation>,
}

struct OperationRejection {
    id: String,
    reason: &'static str,
    sent: oneshot::Sender<()>,
}

enum SocketOutput {
    Protocol(WsMessage),
    Rejected(OperationRejection),
}

#[derive(Deserialize)]
struct SocketEnvelope<'a> {
    #[serde(rename = "type")]
    kind: String,
    id: Option<String>,
    #[serde(borrow)]
    payload: Option<&'a serde_json::value::RawValue>,
}

#[derive(Deserialize)]
struct SocketPayload {
    #[serde(default)]
    errors: Vec<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
struct PublishedCursor<'a> {
    #[serde(borrow)]
    data: Option<HashMap<String, &'a serde_json::value::RawValue>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CursorFields {
    cursor_url: Option<String>,
    flight_ticket: Option<String>,
}

fn contains_cursor(payload: &str) -> bool {
    serde_json::from_str::<PublishedCursor<'_>>(payload)
        .ok()
        .and_then(|response| response.data)
        .is_some_and(|fields| {
            fields.values().any(|value| {
                serde_json::from_str::<CursorFields>(value.get())
                    .ok()
                    .is_some_and(|fields| {
                        fields.cursor_url.is_some() || fields.flight_ticket.is_some()
                    })
            })
        })
}

async fn serve_socket(
    socket: axum::extract::ws::WebSocket,
    schema: QuerySchema,
    protocol: WebSocketProtocols,
    data: async_graphql::Data,
    state: IngressState,
) {
    let (mut sink, mut input) = socket.split();
    let operations = Arc::new(Mutex::new(HashMap::<String, SocketOperation>::new()));
    let inputs = operations.clone();
    let requests = state.requests.clone();
    let queries = state.queries.clone();
    let max_operations = state.websocket_operations;
    let (reject, mut rejected) = mpsc::channel(1);
    let initialized = Arc::new(AtomicBool::new(false));
    let input_initialized = initialized.clone();
    let input = async_stream::stream! {
        while let Some(message) = input.next().await {
            let message = match message {
                Ok(Message::Text(text)) => ClientMessage::from_bytes(text.as_bytes()),
                Ok(Message::Binary(bytes)) => ClientMessage::from_bytes(bytes),
                Ok(Message::Close(_)) | Err(_) => break,
                _ => continue,
            };
            match message {
                Ok(ClientMessage::Start { id, payload }) if input_initialized.load(Ordering::Acquire) => {
                    let admission = {
                        let mut operations = inputs.lock().unwrap();
                        if operations.contains_key(&id) {
                            None
                        } else {
                            Some(if operations.len() >= max_operations {
                                Err("WebSocket operation capacity exceeded")
                            } else {
                                requests.clone().try_acquire_owned().map_err(|_| "ingress capacity exhausted").map(|permit| {
                                    let result = Arc::new(GraphqlResultReservation { socket_id: Some(id.clone()), ..Default::default() });
                                    operations.insert(id.clone(), SocketOperation { _permit: permit, result: result.clone() });
                                    result
                                })
                            })
                        }
                    };
                    match admission {
                        Some(Ok(result)) => yield Ok(ClientMessage::Start { id, payload: payload.data(result) }),
                        Some(Err(reason)) => {
                            queries.ingress_rejected(IngressRequestKind::Submission, "graphql_ws");
                            let (sent, wait_sent) = oneshot::channel();
                            // Pause reading further operations until this bounded control
                            // response is sent. Already-admitted streams remain pollable.
                            if reject.send(OperationRejection { id, reason, sent }).await.is_err() || wait_sent.await.is_err() { break; }
                        }
                        None => yield Err(serde_json::Error::io(std::io::Error::other("duplicate WebSocket operation ID"))),
                    }
                }
                Ok(ClientMessage::Stop { id }) => {
                    inputs.lock().unwrap().remove(&id);
                    yield Ok(ClientMessage::Stop { id });
                }
                other => yield other,
            }
        }
    };
    let output =
        WebSocket::from_message_stream(schema, Box::pin(input), protocol).connection_data(data);
    futures::pin_mut!(output);
    let initialization_deadline = tokio::time::Instant::now() + state.request_body_timeout;
    loop {
        let message = if initialized.load(Ordering::Acquire) {
            tokio::select! {
                message = output.next() => message.map(SocketOutput::Protocol),
                rejection = rejected.recv() => rejection.map(SocketOutput::Rejected),
            }
        } else {
            match tokio::time::timeout_at(initialization_deadline, output.next()).await {
                Ok(message) => message.map(SocketOutput::Protocol),
                Err(_) => {
                    let _ = tokio::time::timeout(
                        state.delivery_idle,
                        sink.send(Message::Close(Some(CloseFrame {
                            code: 4408,
                            reason: "connection initialization deadline exceeded".into(),
                        }))),
                    )
                    .await;
                    break;
                }
            }
        };
        let Some(message) = message else {
            break;
        };
        let message = match message {
            SocketOutput::Protocol(message) => message,
            SocketOutput::Rejected(rejection) => {
                let error = serde_json::json!({"message": rejection.reason, "extensions": {"code": "RESOURCE_EXHAUSTED"}});
                let payload = if protocol == WebSocketProtocols::GraphQLWS {
                    Value::Array(vec![error])
                } else {
                    error
                };
                let text =
                    serde_json::json!({"type": "error", "id": rejection.id, "payload": payload})
                        .to_string();
                if text.len() > state.budget.limits.encoded_bytes {
                    let _ = tokio::time::timeout(
                        state.delivery_idle,
                        sink.send(Message::Close(Some(CloseFrame {
                            code: 1009,
                            reason: "operation ID exceeds response limit".into(),
                        }))),
                    )
                    .await;
                    break;
                }
                if !matches!(
                    tokio::time::timeout(
                        state.delivery_idle,
                        sink.send(Message::Text(text.into()))
                    )
                    .await,
                    Ok(Ok(()))
                ) {
                    break;
                }
                let _ = rejection.sent.send(());
                continue;
            }
        };
        let (message, _reservation, _completed_operation, delivery) = match message {
            WsMessage::Text(mut text) => {
                let envelope = serde_json::from_str::<SocketEnvelope<'_>>(&text).ok();
                let control = envelope.as_ref().is_some_and(|envelope| {
                    matches!(envelope.kind.as_str(), "connection_ack" | "complete")
                });
                let reservation = if text.len() > state.budget.limits.encoded_bytes {
                    Err((1009, "encoded result exceeds byte limit"))
                } else if control {
                    Ok(None)
                } else {
                    state
                        .budget
                        .reserve(text.capacity())
                        .map(Some)
                        .map_err(|_| (1013, "result memory budget exhausted"))
                };
                let reservation = match reservation {
                    Ok(reservation) => reservation,
                    Err((code, reason)) => {
                        // A result delivery failure belongs to its operation. Send a
                        // small error result, then let the protocol finish the stream.
                        if let Some(envelope) = envelope
                            && matches!(envelope.kind.as_str(), "data" | "next")
                            && let Some(id) = envelope.id
                        {
                            let operation = operations
                                .lock()
                                .unwrap()
                                .get(&id)
                                .map(|operation| operation.result.clone());
                            if let Some(operation) = operation {
                                operation.failed.store(true, Ordering::Release);
                                operation.delivery.lock().unwrap().take();
                                operation.reservations.lock().unwrap().clear();
                                let error = serde_json::json!({"type": envelope.kind, "id": id, "payload": {"data": null, "errors": [{"message": reason, "extensions": {"code": "RESOURCE_EXHAUSTED"}}]}}).to_string();
                                if error.len() <= state.budget.limits.encoded_bytes {
                                    drop(text);
                                    if !matches!(
                                        tokio::time::timeout(
                                            state.delivery_idle,
                                            sink.send(Message::Text(error.into()))
                                        )
                                        .await,
                                        Ok(Ok(()))
                                    ) {
                                        break;
                                    }
                                    continue;
                                }
                            }
                        }
                        let _ = tokio::time::timeout(
                            state.delivery_idle,
                            sink.send(Message::Close(Some(CloseFrame {
                                code,
                                reason: reason.into(),
                            }))),
                        )
                        .await;
                        break;
                    }
                };
                let mut completed = None;
                let mut delivery = None;
                if let Ok(envelope) = serde_json::from_str::<SocketEnvelope<'_>>(&text) {
                    if envelope.kind == "connection_ack" {
                        initialized.store(true, Ordering::Release);
                    }
                    if let Some(id) = envelope.id {
                        if matches!(envelope.kind.as_str(), "complete" | "error") {
                            completed = operations.lock().unwrap().remove(&id);
                        } else if matches!(envelope.kind.as_str(), "data" | "next") {
                            let operation = operations
                                .lock()
                                .unwrap()
                                .get(&id)
                                .map(|operation| operation.result.clone());
                            if let Some(operation) = operation {
                                delivery = operation.delivery.lock().unwrap().take();
                                let failed = envelope
                                    .payload
                                    .and_then(|payload| {
                                        serde_json::from_str::<SocketPayload>(payload.get()).ok()
                                    })
                                    .is_some_and(|payload| !payload.errors.is_empty());
                                let cancelled =
                                    delivery.as_ref().is_some_and(ResultDelivery::is_cancelled);
                                let missing_cursor = !failed
                                    && delivery.as_ref().is_some_and(ResultDelivery::is_cursor)
                                    && !envelope
                                        .payload
                                        .is_some_and(|payload| contains_cursor(payload.get()));
                                if cancelled {
                                    text = serde_json::json!({"type": envelope.kind, "id": id, "payload": {"data": null, "errors": [{"message":"query delivery cancelled", "extensions":{"code":"CANCELLED"}}]}}).to_string();
                                } else if missing_cursor {
                                    text = serde_json::json!({"type": envelope.kind, "id": id, "payload": {"data": null, "errors": [{"message":"large query results require selecting cursorUrl or flightTicket"}]}}).to_string();
                                }
                                if failed || cancelled || missing_cursor {
                                    operation.failed.store(true, Ordering::Release);
                                    delivery.take();
                                }
                            }
                        }
                    }
                }
                (Message::Text(text.into()), reservation, completed, delivery)
            }
            WsMessage::Close(code, reason) => (
                Message::Close(Some(CloseFrame {
                    code,
                    reason: reason.into(),
                })),
                None,
                None,
                None,
            ),
        };
        if !matches!(
            tokio::time::timeout(state.delivery_idle, sink.send(message)).await,
            Ok(Ok(()))
        ) {
            break;
        }
        if let Some(delivery) = delivery {
            delivery.complete();
        }
    }
}

pub(super) fn router(state: IngressState) -> Router<IngressState> {
    let schema = Schema::build(ReadQueries, EmptyMutation, ReadSubscriptions)
        .data(state.queries.clone())
        .data(state.budget.clone())
        .extension(SingleSqlOperation)
        .limit_recursive_depth(MAX_INTROSPECTION_DEPTH)
        .limit_depth(MAX_INTROSPECTION_DEPTH)
        .limit_complexity(MAX_INTROSPECTION_SELECTIONS)
        .finish();
    let subscriptions = schema.clone();
    let http_budget = state.budget.clone();
    let schema_sdl = schema.sdl();
    Router::new()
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
            post(
                move |peer: Option<Extension<ConnectInfo<SocketAddr>>>,
                      headers: HeaderMap,
                      Json(request): Json<async_graphql::Request>| {
                    let schema = schema.clone();
                    let budget = http_budget.clone();
                    async move {
                        let result_reservation = Arc::new(GraphqlResultReservation::default());
                        let response = schema
                            .execute(
                                request
                                    .data(query_client(peer, &headers))
                                    .data(result_reservation.clone()),
                            )
                            .await;
                        let reservations =
                            std::mem::take(&mut *result_reservation.reservations.lock().unwrap());
                        let mut delivery = result_reservation.delivery.lock().unwrap().take();
                        if !response.errors.is_empty() {
                            delivery.take();
                        }
                        let bytes = match tokio::task::spawn_blocking(move || {
                            let _reservations = reservations;
                            let mut writer = BudgetedWriter::new(budget);
                            serde_json::to_writer(&mut writer, &response)?;
                            Ok::<_, serde_json::Error>(writer.take())
                        })
                        .await
                        {
                            Ok(Ok(bytes)) => bytes,
                            Ok(Err(error)) => {
                                return failure(StatusCode::PAYLOAD_TOO_LARGE, error.to_string());
                            }
                            Err(error) => {
                                return failure(
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    error.to_string(),
                                );
                            }
                        };
                        if delivery.as_ref().is_some_and(ResultDelivery::is_cursor) && !std::str::from_utf8(&bytes).is_ok_and(contains_cursor) {
                            return Json(serde_json::json!({"data":null,"errors":[{"message":"large query results require selecting cursorUrl or flightTicket"}]})).into_response();
                        }
                        encoded_json_response(bytes, delivery)
                    }
                },
            )
            .get(
                move |upgrade: WebSocketUpgrade,
                      peer: Option<Extension<ConnectInfo<SocketAddr>>>,
                      headers: HeaderMap| {
                    let schema = subscriptions.clone();
                    let state = state.clone();
                    let mut data = async_graphql::Data::default();
                    data.insert(query_client(peer, &headers));
                    async move {
                        if !allowed_origin(&headers, &state.websocket_origins) {
                            return failure(
                                StatusCode::FORBIDDEN,
                                "WebSocket Origin is not allowed",
                            );
                        }
                        let Some(protocol) = headers
                            .get(header::SEC_WEBSOCKET_PROTOCOL)
                            .and_then(|value| value.to_str().ok())
                            .and_then(|value| {
                                value.split(',').find_map(|trial| {
                                    trial.trim().parse::<WebSocketProtocols>().ok()
                                })
                            })
                        else {
                            return failure(
                                StatusCode::BAD_REQUEST,
                                "unsupported GraphQL WebSocket protocol",
                            );
                        };
                        let Ok(connection) =
                            state.websocket_connections.clone().try_acquire_owned()
                        else {
                            state
                                .queries
                                .ingress_rejected(IngressRequestKind::Other, "graphql_ws");
                            return failure(
                                StatusCode::TOO_MANY_REQUESTS,
                                "WebSocket connection capacity exhausted",
                            );
                        };
                        upgrade
                            .protocols([protocol.sec_websocket_protocol()])
                            .max_message_size(MAX_REQUEST_BYTES)
                            .max_frame_size(MAX_REQUEST_BYTES)
                            .on_upgrade(move |socket| async move {
                                let _connection = connection;
                                serve_socket(socket, schema, protocol, data, state).await;
                            })
                            .into_response()
                    }
                },
            ),
        )
}
