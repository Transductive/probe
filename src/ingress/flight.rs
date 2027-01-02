//! Arrow Flight adapter for SQL CMD descriptors and single-use result tickets.
//!
//! Native IPC messages retain the Arrow schema, including dictionaries. Ticket
//! redemption transfers the same cursor ownership used by HTTP delivery.

use std::{pin::Pin, sync::Arc, time::Duration};

use arrow::{datatypes::SchemaRef, ipc::writer::IpcWriteOptions, record_batch::RecordBatch};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, SchemaResult, Ticket,
    encode::{DictionaryHandling, FlightDataEncoderBuilder},
    flight_descriptor::DescriptorType,
    flight_service_server::FlightService,
};
use futures::{Stream, TryStreamExt};
use prost::Message;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status, Streaming};

use super::response::ResponsePublication;
use crate::contract::{
    DeliveryChannel, ErrorKind, IngressRequestKind, QueryCall, QueryClient, QueryIdentity,
    QueryRequest, QueryService, ServiceError,
};
use crate::{
    encoding::fit_ipc_chunk,
    limits::{
        EncodedLimitExceeded, Reservation, ResultBudget, ResultLimits, batch_memory_size,
        hold_bytes, is_encoded_limit,
    },
};

type FlightStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Read-only Arrow Flight service backed by a [`QueryService`] implementation.
pub struct Flight {
    queries: Arc<dyn QueryService>,
    requests: Arc<Semaphore>,
    cursor_requests: Arc<Semaphore>,
    encoding_workers: Arc<Semaphore>,
    budget: Arc<ResultBudget>,
    delivery_idle: Duration,
}

impl Flight {
    /// Construct a standalone Flight adapter with default request and result limits.
    pub fn new(queries: Arc<dyn QueryService>) -> Self {
        Self::with_limits(
            queries,
            Arc::new(Semaphore::new(128)),
            Arc::new(Semaphore::new(128)),
            ResultBudget::new(ResultLimits::default()).unwrap(),
            Duration::from_secs(30),
        )
    }

    pub(super) fn with_limits(
        queries: Arc<dyn QueryService>,
        requests: Arc<Semaphore>,
        cursor_requests: Arc<Semaphore>,
        budget: Arc<ResultBudget>,
        delivery_idle: Duration,
    ) -> Self {
        Self {
            queries,
            requests,
            cursor_requests,
            encoding_workers: Arc::new(Semaphore::new(
                std::thread::available_parallelism().map_or(1, |cores| cores.get()),
            )),
            budget,
            delivery_idle,
        }
    }
}

async fn encode_on_worker<T: Send + 'static>(
    workers: &Arc<Semaphore>,
    work: impl FnOnce() -> Result<T, Status> + Send + 'static,
) -> Result<T, Status> {
    let permit = workers
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| Status::unavailable("Flight encoder unavailable"))?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(|error| Status::internal(error.to_string()))?
}

// The input contains at most one chunk. Arrow's encoder internally creates
// its IPC/dictionary messages synchronously; collect just that bounded queue
// on a blocking worker and retain its reservation until delivery ends.
async fn encode_chunk(
    workers: &Arc<Semaphore>,
    budget: &Arc<ResultBudget>,
    schema: SchemaRef,
    batch: Option<(RecordBatch, usize, usize)>,
    workspace_bytes: usize,
) -> Result<(Vec<FlightData>, usize, Reservation), Status> {
    let workspace = budget.reserve(workspace_bytes).map_err(query_error)?;
    let limit = budget.limits.encoded_bytes;
    let budget = budget.clone();
    encode_on_worker(workers, move || {
        let encode = |batch: Option<RecordBatch>| -> Result<Vec<FlightData>, Status> {
            let encoder = FlightDataEncoderBuilder::new()
                .with_schema(schema.clone())
                .with_dictionary_handling(DictionaryHandling::Resend)
                .with_max_flight_data_size(usize::MAX)
                .build(futures::stream::iter(batch.into_iter().map(Ok)));
            futures::executor::block_on(encoder.try_collect()).map_err(Status::from)
        };
        let (messages, rows) = match batch {
            Some((batch, offset, preferred)) => {
                fit_ipc_chunk(&batch, offset, preferred, &budget, |slice| {
                    let messages = encode(Some(slice.clone()))?;
                    if messages
                        .iter()
                        .skip(1)
                        .any(|message| message.encoded_len() > limit)
                    {
                        return Err(EncodedLimitExceeded.into());
                    }
                    Ok(messages)
                })
                .map_err(|error| {
                    if is_encoded_limit(&error) {
                        Status::resource_exhausted("encoded Flight message exceeds result limit")
                    } else if let Some(error) = error.downcast_ref::<ServiceError>() {
                        query_error(error.clone())
                    } else {
                        error
                            .downcast::<Status>()
                            .unwrap_or_else(|error| Status::internal(error.to_string()))
                    }
                })?
            }
            None => (encode(None)?, 0),
        };
        Ok((messages, rows, workspace))
    })
    .await
}

fn query(descriptor: &FlightDescriptor) -> Result<QueryRequest, Status> {
    if descriptor.r#type != DescriptorType::Cmd as i32 {
        return Err(Status::invalid_argument(
            "use a CMD descriptor containing query JSON",
        ));
    }
    serde_json::from_slice(&descriptor.cmd)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

fn query_error(error: ServiceError) -> Status {
    let message = error.message;
    match error.kind {
        ErrorKind::ResourceExhausted | ErrorKind::CursorCapacity => {
            Status::resource_exhausted(message)
        }
        ErrorKind::Unavailable | ErrorKind::Upstream => Status::unavailable(message),
        ErrorKind::DeadlineExceeded => Status::deadline_exceeded(message),
        ErrorKind::Cancelled => Status::cancelled(message),
        ErrorKind::NotFound => Status::not_found(message),
        ErrorKind::Conflict => Status::already_exists(message),
        ErrorKind::Unsupported => Status::unimplemented(message),
        ErrorKind::Internal => Status::internal(message),
        ErrorKind::InvalidArgument | ErrorKind::InvalidPayload => Status::invalid_argument(message),
    }
}

fn query_client<T>(request: &Request<T>) -> QueryClient {
    QueryClient::new(
        request
            .extensions()
            .get::<super::connection::ConnectionInfo>()
            .map(|info| info.peer)
            .or_else(|| request.remote_addr()),
        request
            .metadata()
            .get("x-probe-client-id")
            .and_then(|value| value.to_str().ok()),
        request
            .metadata()
            .get("user-agent")
            .and_then(|value| value.to_str().ok()),
    )
    .with_trace_headers(
        request
            .metadata()
            .get("traceparent")
            .and_then(|value| value.to_str().ok()),
        request
            .metadata()
            .get("tracestate")
            .and_then(|value| value.to_str().ok()),
    )
}

fn with_query_metadata<T>(
    mut response: Response<T>,
    identity: &QueryIdentity,
) -> Result<Response<T>, Status> {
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
        let Some(value) = value else {
            continue;
        };
        response.metadata_mut().insert(
            name,
            value
                .parse()
                .map_err(|_| Status::internal("invalid query identity"))?,
        );
    }
    Ok(response)
}

fn charged_message(mut data: FlightData, budget: &Arc<ResultBudget>) -> Result<FlightData, Status> {
    let bytes = data.encoded_len();
    if bytes > budget.limits.encoded_bytes {
        return Err(Status::resource_exhausted(
            "encoded Flight message exceeds result limit",
        ));
    }
    let reservation = Arc::new(budget.reserve(bytes).map_err(query_error)?);
    data.data_header = hold_bytes(data.data_header, reservation.clone());
    data.data_body = hold_bytes(data.data_body, reservation.clone());
    data.app_metadata = hold_bytes(data.app_metadata, reservation);
    Ok(data)
}

#[tonic::async_trait]
impl FlightService for Flight {
    type HandshakeStream = FlightStream<HandshakeResponse>;
    type ListFlightsStream = FlightStream<FlightInfo>;
    type DoGetStream = FlightStream<FlightData>;
    type DoPutStream = FlightStream<PutResult>;
    type DoExchangeStream = FlightStream<FlightData>;
    type DoActionStream = FlightStream<arrow_flight::Result>;
    type ListActionsStream = FlightStream<ActionType>;

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _permit = self.requests.clone().try_acquire_owned().map_err(|_| {
            self.queries
                .ingress_rejected(IngressRequestKind::Submission, "flight");
            Status::resource_exhausted("ingress request capacity exhausted")
        })?;
        let client = query_client(&request);
        let response_publication = request
            .extensions()
            .get::<Arc<ResponsePublication>>()
            .cloned();
        let descriptor = request.into_inner();
        let cursor = self
            .queries
            .open_cursor(QueryCall {
                request: query(&descriptor)?,
                origin: DeliveryChannel::Flight,
                client,
            })
            .await
            .map_err(query_error)?;
        let schema = cursor.schema;
        let token = cursor.token;
        let mut info = encode_on_worker(&self.encoding_workers, move || {
            Ok(FlightInfo::new()
                .try_with_schema(&schema)
                .map_err(|error| Status::internal(error.to_string()))?
                .with_descriptor(descriptor)
                .with_total_records(-1)
                .with_total_bytes(-1)
                .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(token))))
        })
        .await?;
        let size = info.encoded_len();
        if size > self.budget.limits.encoded_bytes {
            return Err(Status::resource_exhausted(
                "encoded FlightInfo exceeds the configured byte limit",
            ));
        }
        info.schema = hold_bytes(
            info.schema,
            Arc::new(self.budget.reserve(size).map_err(query_error)?),
        );
        let response = with_query_metadata(Response::new(info), &cursor.identity)?;
        if let Some(publication) = response_publication {
            publication.set(cursor.publication);
        } else {
            cursor.publication.publish();
        }
        Ok(response)
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let permit = self
            .cursor_requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                self.queries
                    .ingress_rejected(IngressRequestKind::Cursor, "flight");
                Status::resource_exhausted("ingress request capacity exhausted")
            })?;
        let budget = self.budget.clone();
        let workers = self.encoding_workers.clone();
        let idle = self.delivery_idle;
        let connection_abort = request
            .extensions()
            .get::<super::connection::ConnectionInfo>()
            .map(|info| info.abort.clone());
        let ticket = request.into_inner();
        let id = std::str::from_utf8(&ticket.ticket)
            .map_err(|_| Status::invalid_argument("invalid ticket"))?;
        let mut batches = self.queries.claim_cursor(id).await.map_err(query_error)?;
        let identity = batches.identity();
        let schema = batches.schema.clone();
        batches.source.begin_delivery(DeliveryChannel::Flight);
        let stream = async_stream::try_stream! {
            let _permit = permit;
            let schema_workspace = schema.fields().len().saturating_mul(256).saturating_add(4096);
            let (schema_messages, _, schema_guard) = encode_chunk(&workers, &budget, schema.clone(), None, schema_workspace).await?;
            for message in schema_messages {
                if batches.source.is_cancelled() { Err(Status::cancelled("query delivery cancelled"))?; }
                yield charged_message(message, &budget)?;
            }
            drop(schema_guard);
            while let Some(batch) = batches.source.next().await {
                let batch = batch.map_err(query_error)?;
                let size = batch_memory_size(&batch);
                let _batch = budget.reserve_batch(size).map_err(query_error)?;
                let target = budget.limits.encoded_bytes.min(2 * 1024 * 1024);
                let chunks = size.div_ceil(target).max(1);
                let mut preferred = (batch.num_rows() / chunks).max(1);
                let mut offset = 0;
                while offset < batch.num_rows() {
                    // Reserve the encoder's complete, single-chunk dictionary and
                    // IPC queue before encoding. Resending dictionaries avoids
                    // unbounded dictionary hydration and cross-batch retention.
                    let workspace_bytes = size.saturating_mul(2).saturating_add(schema_workspace);
                    let (messages, rows, workspace) = encode_chunk(&workers, &budget, schema.clone(), Some((batch.clone(), offset, preferred)), workspace_bytes).await?;
                    // Each chunk has an independent dictionary tracker and emits
                    // its own schema. The stream already emitted that schema.
                    for message in messages.into_iter().skip(1) {
                        if batches.source.is_cancelled() { Err(Status::cancelled("query delivery cancelled"))?; }
                        yield charged_message(message, &budget)?;
                    }
                    drop(workspace);
                    preferred = rows;
                    offset += rows;
                    batches.source.delivered(DeliveryChannel::Flight, rows, 1);
                }
                if batches.source.is_cancelled() { Err(Status::cancelled("query delivery cancelled"))?; }
            }
            batches.source.finish_delivery(DeliveryChannel::Flight);
        };
        let stream: FlightStream<FlightData> = Box::pin(super::idle_stream::IdleStream::new(
            stream,
            idle,
            connection_abort,
            || {
                Err(Status::deadline_exceeded(
                    "Flight delivery idle deadline exceeded",
                ))
            },
        ));
        with_query_metadata(Response::new(stream), &identity)
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let _permit = self.requests.clone().try_acquire_owned().map_err(|_| {
            self.queries
                .ingress_rejected(IngressRequestKind::Metadata, "flight");
            Status::resource_exhausted("ingress request capacity exhausted")
        })?;
        let client = query_client(&request);
        let description = self
            .queries
            .schema(QueryCall {
                request: query(request.get_ref())?,
                origin: DeliveryChannel::Flight,
                client,
            })
            .await
            .map_err(query_error)?;
        let schema = description.schema;
        let mut result = encode_on_worker(&self.encoding_workers, move || {
            SchemaResult::try_from(SchemaAsIpc::new(&schema, &IpcWriteOptions::default()))
                .map_err(|error| Status::internal(error.to_string()))
        })
        .await?;
        let size = result.encoded_len();
        if size > self.budget.limits.encoded_bytes {
            return Err(Status::resource_exhausted(
                "encoded schema exceeds the configured byte limit",
            ));
        }
        result.schema = hold_bytes(
            result.schema,
            Arc::new(self.budget.reserve(size).map_err(query_error)?),
        );
        with_query_metadata(Response::new(result), &description.identity)
    }

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Ok(Response::new(Box::pin(futures::stream::empty())))
    }

    async fn list_flights(
        &self,
        _: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Ok(Response::new(Box::pin(futures::stream::empty())))
    }

    async fn list_actions(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Ok(Response::new(Box::pin(futures::stream::empty())))
    }

    async fn poll_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("use GetFlightInfo"))
    }
    async fn do_put(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::permission_denied("read-only service"))
    }
    async fn do_exchange(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("use DoGet"))
    }
    async fn do_action(
        &self,
        _: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("actions are unsupported"))
    }
}
