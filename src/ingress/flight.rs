use std::{pin::Pin, sync::Arc};

use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, SchemaResult, Ticket,
    encode::FlightDataEncoderBuilder, error::FlightError, flight_descriptor::DescriptorType,
    flight_service_server::FlightService,
};
use futures::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::contract::{
    DeliveryChannel, ErrorKind, QueryCall, QueryClient, QueryIdentity, QueryRequest, QueryService,
    ServiceError,
};

type FlightStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

pub struct Flight {
    queries: Arc<dyn QueryService>,
}

impl Flight {
    pub fn new(queries: Arc<dyn QueryService>) -> Self {
        Self { queries }
    }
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
        request.remote_addr(),
        request
            .metadata()
            .get("x-probe-client-id")
            .and_then(|value| value.to_str().ok()),
        request
            .metadata()
            .get("user-agent")
            .and_then(|value| value.to_str().ok()),
    )
}

fn with_query_metadata<T>(
    mut response: Response<T>,
    identity: &QueryIdentity,
) -> Result<Response<T>, Status> {
    for (name, value) in [
        ("x-probe-query-id", identity.query_id.clone()),
        ("x-probe-engine-id", identity.engine_id.to_string()),
        ("x-probe-engine-uuid", identity.engine_uuid.to_string()),
        ("x-probe-backend-uuid", identity.backend_uuid.to_string()),
    ] {
        response.metadata_mut().insert(
            name,
            value
                .parse()
                .map_err(|_| Status::internal("invalid query identity"))?,
        );
    }
    Ok(response)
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
        let client = query_client(&request);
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
        let info = match FlightInfo::new().try_with_schema(&cursor.schema) {
            Ok(info) => info,
            Err(error) => {
                // Release the unadvertised cursor when a response cannot be encoded.
                let _ = self.queries.claim_cursor(&cursor.token).await;
                return Err(Status::internal(error.to_string()));
            }
        }
        .with_descriptor(descriptor)
        .with_total_records(-1)
        .with_total_bytes(-1);
        with_query_metadata(
            Response::new(
                info.with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(cursor.token))),
            ),
            &cursor.identity,
        )
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let ticket = request.into_inner();
        let id = std::str::from_utf8(&ticket.ticket)
            .map_err(|_| Status::invalid_argument("invalid ticket"))?;
        let mut batches = self.queries.claim_cursor(id).await.map_err(query_error)?;
        let identity = batches.identity();
        let schema = batches.schema.clone();
        let stream = async_stream::stream! {
            while let Some(batch) = batches.source.next().await {
                if let Ok(batch) = &batch {
                    batches.source.delivered(DeliveryChannel::Flight, batch.num_rows(), 1);
                }
                yield batch.map_err(|error| FlightError::from(query_error(error)));
            }
        };
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(stream)
            .map(|result| result.map_err(Status::from));
        let stream: FlightStream<FlightData> = Box::pin(stream);
        with_query_metadata(Response::new(stream), &identity)
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let client = query_client(&request);
        let schema = self
            .queries
            .schema(QueryCall {
                request: query(request.get_ref())?,
                origin: DeliveryChannel::Flight,
                client,
            })
            .await
            .map_err(query_error)?;
        let result = SchemaResult::try_from(SchemaAsIpc::new(&schema, &IpcWriteOptions::default()))
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok(Response::new(result))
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
