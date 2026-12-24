use std::{collections::HashSet, net::SocketAddr, sync::Arc};

use async_graphql::{EmptyMutation, ErrorExtensions, Object, Schema, SimpleObject, Subscription};
use async_graphql::{
    Name, Request, ServerError, ServerResult, Variables,
    extensions::{
        Extension as GraphqlExtension, ExtensionContext, ExtensionFactory, NextParseQuery,
        NextPrepareRequest,
    },
    parser::types::{ExecutableDocument, OperationType, Selection, SelectionSet},
};
use async_graphql_axum::{GraphQLProtocol, GraphQLWebSocket};
use axum::{
    Extension, Json, Router,
    extract::{ConnectInfo, WebSocketUpgrade},
    http::{HeaderMap, header},
    routing::{get, post},
};
use serde_json::Value;

use crate::{
    contract::{
        DeliveryChannel, ErrorKind, QueryCall, QueryClient, QueryPreview, QueryRequest,
        QueryService, ServiceError,
    },
    encoding::json_rows,
};

use super::{
    IngressState, query_client,
    response::{Column, Format, ResultEnvelope, json_columns},
};

fn query_error(error: ServiceError) -> async_graphql::Error {
    let code = match error.kind {
        ErrorKind::ResourceExhausted => Some("RESOURCE_EXHAUSTED"),
        ErrorKind::Unavailable => Some("UNAVAILABLE"),
        ErrorKind::DeadlineExceeded => Some("DEADLINE_EXCEEDED"),
        _ => None,
    };
    let error = async_graphql::Error::new(error.message);
    if let Some(code) = code {
        error.extend_with(|_, extensions| extensions.set("code", code))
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
        let queries = ctx.data::<Arc<dyn QueryService>>()?;
        let client = ctx.data_opt::<QueryClient>().cloned().unwrap_or_default();
        let call = QueryCall {
            request: QueryRequest {
                catalog,
                database,
                sql,
            },
            origin: DeliveryChannel::Graphql,
            client,
        };
        let format = Format::Json;
        match queries
            .preview(call, format.preview_encoding())
            .await
            .map_err(query_error)?
        {
            QueryPreview::Inline(batches) => {
                ResultEnvelope::inline(batches, DeliveryChannel::Graphql)
                    .await
                    .map_err(|error| async_graphql::Error::new(error.to_string()))
            }
            QueryPreview::Cursor(cursor) => Ok(ResultEnvelope::cursor(cursor, format)),
        }
    }
}

#[derive(SimpleObject)]
struct ResultBatch {
    query_id: String,
    engine_id: usize,
    engine_uuid: String,
    backend_uuid: String,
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
        let queries = ctx.data::<Arc<dyn QueryService>>().cloned();
        let client = ctx.data_opt::<QueryClient>().cloned().unwrap_or_default();
        async_stream::try_stream! {
            let call = QueryCall {
                request: QueryRequest { catalog, database, sql },
                origin: DeliveryChannel::GraphqlSubscription,
                client,
            };
            let mut batches = queries?.stream(call).await.map_err(query_error)?;
            let schema = json_columns(&batches.schema);
            while let Some(batch) = batches.source.next().await {
                let batch = batch.map_err(query_error)?;
                let rows = json_rows(&batch).map_err(|err| async_graphql::Error::new(err.to_string()))?;
                batches.source.delivered(DeliveryChannel::GraphqlSubscription, rows.len(), 1);
                yield ResultBatch { query_id: batches.query_id.clone(), engine_id: batches.engine_id, engine_uuid: batches.engine_uuid.to_string(), backend_uuid: batches.backend_uuid.to_string(), columns: schema.clone(), rows: rows.into_iter().map(async_graphql::Json).collect() };
            }
        }
    }
}

struct SingleSqlOperation;
struct RequestedOperation(Option<String>);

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
        let request = next.run(ctx, request).await?;
        let name = request.operation_name.clone();
        Ok(request.data(RequestedOperation(name)))
    }

    async fn parse_query(
        &self,
        ctx: &ExtensionContext<'_>,
        query: &str,
        variables: &Variables,
        next: NextParseQuery<'_>,
    ) -> ServerResult<ExecutableDocument> {
        let doc = next.run(ctx, query, variables).await?;
        let name = ctx
            .data_opt::<RequestedOperation>()
            .and_then(|op| op.0.as_deref());
        let operation = match name {
            Some(name) => doc.operations.iter().find(|(candidate, _)| {
                candidate.is_some_and(|candidate| candidate.as_str() == name)
            }),
            None if doc.operations.iter().len() == 1 => doc.operations.iter().next(),
            None => None,
        };
        if let Some((_, operation)) = operation
            && operation.node.ty == OperationType::Query
        {
            let mut count = 0;
            count_sql_fields(
                &doc,
                &operation.node.selection_set.node,
                &mut HashSet::new(),
                &mut count,
            )?;
        }
        Ok(doc)
    }
}

fn count_sql_fields(
    doc: &ExecutableDocument,
    set: &SelectionSet,
    active_fragments: &mut HashSet<Name>,
    count: &mut usize,
) -> ServerResult<()> {
    for selection in &set.items {
        match &selection.node {
            Selection::Field(field) if field.node.name.node.as_str() == "sql" => {
                *count += 1;
                if *count > 1 {
                    return Err(ServerError::new(
                        "only one SQL field is allowed per GraphQL operation",
                        Some(field.pos),
                    ));
                }
            }
            Selection::InlineFragment(fragment) => count_sql_fields(
                doc,
                &fragment.node.selection_set.node,
                active_fragments,
                count,
            )?,
            Selection::FragmentSpread(spread) => {
                let name = &spread.node.fragment_name.node;
                if let Some(fragment) = doc.fragments.get(name) {
                    if !active_fragments.insert(name.clone()) {
                        return Err(ServerError::new(
                            "cyclic GraphQL fragment",
                            Some(spread.pos),
                        ));
                    }
                    count_sql_fields(
                        doc,
                        &fragment.node.selection_set.node,
                        active_fragments,
                        count,
                    )?;
                    active_fragments.remove(name);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub(super) fn router(queries: Arc<dyn QueryService>) -> Router<IngressState> {
    let schema = Schema::build(ReadQueries, EmptyMutation, ReadSubscriptions)
        .data(queries)
        .extension(SingleSqlOperation)
        .finish();
    let subscriptions = schema.clone();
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
                    async move {
                        Json(
                            schema
                                .execute(request.data(query_client(peer, &headers)))
                                .await,
                        )
                    }
                },
            )
            .get(
                move |protocol: GraphQLProtocol,
                      upgrade: WebSocketUpgrade,
                      peer: Option<Extension<ConnectInfo<SocketAddr>>>,
                      headers: HeaderMap| {
                    let schema = subscriptions.clone();
                    let mut data = async_graphql::Data::default();
                    data.insert(query_client(peer, &headers));
                    async move {
                        upgrade
                            .protocols(async_graphql::http::ALL_WEBSOCKET_PROTOCOLS)
                            .on_upgrade(move |socket| {
                                GraphQLWebSocket::new(socket, schema, protocol)
                                    .with_data(data)
                                    .serve()
                            })
                    }
                },
            ),
        )
}
