use std::sync::{Arc, Mutex};

use arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use arrow_flight::{Ticket, flight_service_server::FlightService};
use async_trait::async_trait;
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use futures::TryStreamExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

use super::{AdminConfig, Ingress, flight::Flight};
use crate::contract::*;

const TOKEN: &str = "replica-b/ticket?42";
const ENGINE_UUID: Uuid = Uuid::from_u128(1);
const BACKEND_UUID: Uuid = Uuid::from_u128(2);

#[derive(Default)]
struct TestBackend {
    pending: Mutex<bool>,
    attribution: Arc<Mutex<Vec<DeliveryChannel>>>,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]))
}

fn unused<T>() -> ServiceResult<T> {
    Err(ServiceError::new(
        ErrorKind::Unsupported,
        "unused test operation",
    ))
}

struct TestBatches {
    batch: Option<RecordBatch>,
    attribution: Arc<Mutex<Vec<DeliveryChannel>>>,
}

#[async_trait]
impl BatchSource for TestBatches {
    async fn next(&mut self) -> Option<ServiceResult<RecordBatch>> {
        self.batch.take().map(Ok)
    }

    fn delivered(&mut self, channel: DeliveryChannel, _rows: usize, _batches: usize) {
        self.attribution.lock().unwrap().push(channel);
    }
}

#[async_trait]
impl QueryService for TestBackend {
    async fn preview(
        &self,
        call: QueryCall,
        _encoding: PreviewEncoding,
    ) -> ServiceResult<QueryPreview> {
        assert_eq!(call.request.sql, "SELECT 42");
        assert!(call.origin == DeliveryChannel::Http);
        Ok(QueryPreview::Cursor(self.open_cursor(call).await?))
    }

    async fn stream(&self, _: QueryCall) -> ServiceResult<QueryBatches> {
        unused()
    }

    async fn open_cursor(&self, _: QueryCall) -> ServiceResult<QueryCursor> {
        *self.pending.lock().unwrap() = true;
        Ok(QueryCursor {
            token: TOKEN.to_owned(),
            schema: schema(),
            identity: QueryIdentity {
                query_id: "remote-query-42".to_owned(),
                engine_id: 0,
                engine_uuid: ENGINE_UUID,
                backend_uuid: BACKEND_UUID,
            },
        })
    }

    async fn claim_cursor(&self, token: &str) -> ServiceResult<QueryBatches> {
        if token != TOKEN || !std::mem::take(&mut *self.pending.lock().unwrap()) {
            return Err(ServiceError::new(
                ErrorKind::NotFound,
                "test cursor not found",
            ));
        }
        let schema = schema();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![42]))])
                .unwrap();
        Ok(QueryBatches {
            query_id: "remote-query-42".to_owned(),
            engine_id: 0,
            engine_uuid: ENGINE_UUID,
            backend_uuid: BACKEND_UUID,
            schema,
            source: Box::new(TestBatches {
                batch: Some(batch),
                attribution: self.attribution.clone(),
            }),
        })
    }

    async fn schema(&self, _: QueryCall) -> ServiceResult<SchemaRef> {
        Ok(schema())
    }
}

#[async_trait]
impl CatalogService for TestBackend {
    async fn catalogs(&self) -> ServiceResult<Vec<CatalogSummary>> {
        unused()
    }
    async fn add_catalog(&self, _: CatalogConfig) -> ServiceResult<CatalogSummary> {
        unused()
    }
    async fn databases(&self, _: &str) -> ServiceResult<Vec<String>> {
        unused()
    }
    async fn add_database(&self, _: &str, _: CreateDatabase) -> ServiceResult<()> {
        unused()
    }
    async fn tables(&self, _: &str, _: &str) -> ServiceResult<Vec<String>> {
        unused()
    }
    async fn add_table(&self, _: &str, _: &str, _: TableRequest) -> ServiceResult<String> {
        unused()
    }
}

#[async_trait]
impl AdminService for TestBackend {
    async fn ready(&self) -> bool {
        true
    }
    async fn engines(&self) -> ServiceResult<EnginePoolLoad> {
        unused()
    }
    async fn engine(&self, _: Uuid) -> ServiceResult<EngineLoad> {
        unused()
    }
    async fn snapshot(&self) -> ServiceResult<Value> {
        unused()
    }
    async fn query_detail(&self, _: &str) -> ServiceResult<Value> {
        unused()
    }
    fn events(self: Arc<Self>) -> AdminEvents {
        Box::pin(futures::stream::empty())
    }
}

#[tokio::test]
async fn injected_backend_owns_cursor_claims_across_http_and_flight() {
    let backend = Arc::new(TestBackend::default());
    let router = Ingress::new(
        backend.clone(),
        backend.clone(),
        backend.clone(),
        AdminConfig::default(),
    )
    .http_router();
    let flight = Flight::new(backend.clone());

    for claim_over_flight in [true, false] {
        let request = Request::post("/v1/query")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"catalog":"iceberg", "database":"sales", "sql":"SELECT 42"}).to_string(),
            ))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(
            response.headers()["x-probe-engine-uuid"].to_str().unwrap(),
            ENGINE_UUID.to_string()
        );
        assert_eq!(
            response.headers()["x-probe-backend-uuid"].to_str().unwrap(),
            BACKEND_UUID.to_string()
        );
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let envelope: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(envelope["flight_ticket"], TOKEN);
        assert_eq!(envelope["engine_uuid"], ENGINE_UUID.to_string());
        let cursor_url = envelope["cursor_url"].as_str().unwrap();
        assert_eq!(
            cursor_url,
            "/v1/cursors/replica-b%2Fticket%3F42?format=ndjson"
        );

        if claim_over_flight {
            let response = flight
                .do_get(tonic::Request::new(Ticket::new(TOKEN)))
                .await
                .unwrap();
            assert_eq!(
                response
                    .metadata()
                    .get("x-probe-engine-uuid")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                ENGINE_UUID.to_string()
            );
            let stream = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
                response
                    .into_inner()
                    .map_err(arrow_flight::error::FlightError::from),
            );
            let batches: Vec<_> = stream.try_collect().await.unwrap();
            assert_eq!(batches[0].num_rows(), 1);
        } else {
            let request = Request::get(cursor_url).body(Body::empty()).unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
            assert_eq!(bytes.as_ref(), b"{\"n\":42}\n");
        }
        let repeated = Request::get(cursor_url).body(Body::empty()).unwrap();
        assert_eq!(
            router.clone().oneshot(repeated).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
    }

    assert!(
        *backend.attribution.lock().unwrap() == [DeliveryChannel::Flight, DeliveryChannel::Http]
    );
}
