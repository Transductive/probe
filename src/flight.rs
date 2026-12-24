use std::{pin::Pin, sync::Arc};

use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, SchemaResult, Ticket,
    encode::FlightDataEncoderBuilder, error::FlightError, flight_descriptor::DescriptorType,
    flight_service_server::FlightService,
};
use datafusion::arrow::ipc::writer::IpcWriteOptions;
use futures::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::{
    App,
    activity::{DeliveryChannel, QueryClient},
    engine::{AdmissionRejected, QueryRequest},
    results::Batches,
};

type FlightStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

pub struct Flight(pub Arc<App>);

fn query(descriptor: &FlightDescriptor) -> Result<QueryRequest, Status> {
    if descriptor.r#type != DescriptorType::Cmd as i32 {
        return Err(Status::invalid_argument(
            "use a CMD descriptor containing query JSON",
        ));
    }
    serde_json::from_slice(&descriptor.cmd)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

fn query_error(error: anyhow::Error) -> Status {
    if error.is::<AdmissionRejected>() {
        Status::resource_exhausted(error.to_string())
    } else {
        Status::invalid_argument(error.to_string())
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
        let stream = self
            .0
            .pool
            .execute(query(&descriptor)?, "flight", client)
            .await
            .map_err(query_error)?;
        let batches = Batches::new(stream);
        let info = FlightInfo::new()
            .try_with_schema(&batches.schema())
            .map_err(|error| Status::internal(error.to_string()))?
            .with_descriptor(descriptor)
            .with_total_records(-1)
            .with_total_bytes(-1);
        let id = self
            .0
            .cursors
            .insert(batches)
            .map_err(|error| Status::resource_exhausted(error.to_string()))?;
        Ok(Response::new(info.with_endpoint(
            FlightEndpoint::new().with_ticket(Ticket::new(id)),
        )))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let ticket = request.into_inner();
        let id = std::str::from_utf8(&ticket.ticket)
            .map_err(|_| Status::invalid_argument("invalid ticket"))?;
        let mut batches = self
            .0
            .cursors
            .take(id)
            .ok_or_else(|| Status::not_found("cursor missing, expired, or already consumed"))?;
        let schema = batches.schema();
        let stream = async_stream::stream! {
            while let Some(batch) = batches.next().await {
                if let Ok(batch) = &batch {
                    batches.delivered(DeliveryChannel::Flight, batch.num_rows(), 1);
                }
                yield batch.map_err(|error| FlightError::from(Status::internal(error.to_string())));
            }
        };
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(stream)
            .map(|result| result.map_err(Status::from));
        Ok(Response::new(Box::pin(stream)))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let client = query_client(&request);
        let stream = self
            .0
            .pool
            .execute(query(request.get_ref())?, "flight", client)
            .await
            .map_err(query_error)?;
        let schema = stream.schema();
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
