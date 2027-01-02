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

use super::{AdminConfig, Ingress, IngressLimits, flight::Flight};
use crate::contract::*;

const TOKEN: &str = "replica-b/ticket?42";
const ENGINE_UUID: Uuid = Uuid::from_u128(1);
const BACKEND_UUID: Uuid = Uuid::from_u128(2);

#[derive(Default)]
struct TestBackend {
    pending: Arc<Mutex<bool>>,
    attribution: Arc<Mutex<Vec<DeliveryChannel>>>,
    batch: Mutex<Option<RecordBatch>>,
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
        assert!(matches!(
            call.origin,
            DeliveryChannel::Http | DeliveryChannel::Graphql
        ));
        Ok(QueryPreview::Cursor(self.open_cursor(call).await?))
    }

    async fn stream(&self, _: QueryCall) -> ServiceResult<QueryBatches> {
        unused()
    }

    async fn open_cursor(&self, _: QueryCall) -> ServiceResult<QueryCursor> {
        *self.pending.lock().unwrap() = true;
        Ok(QueryCursor {
            token: TOKEN.to_owned(),
            publication: CursorPublication::new({
                let pending = self.pending.clone();
                move || *pending.lock().unwrap() = false
            }),
            schema: self
                .batch
                .lock()
                .unwrap()
                .as_ref()
                .map_or_else(schema, RecordBatch::schema),
            identity: QueryIdentity {
                query_id: "remote-query-42".to_owned(),
                engine_id: Some(0),
                engine_uuid: Some(ENGINE_UUID),
                backend_uuid: BACKEND_UUID,
                cache_hit: false,
                cache: Default::default(),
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
        let batch = self.batch.lock().unwrap().take().unwrap_or_else(|| {
            RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(vec![42]))]).unwrap()
        });
        let schema = batch.schema();
        Ok(QueryBatches {
            query_id: "remote-query-42".to_owned(),
            engine_id: Some(0),
            engine_uuid: Some(ENGINE_UUID),
            backend_uuid: BACKEND_UUID,
            cache_hit: false,
            cache: Default::default(),
            schema,
            source: Box::new(TestBatches {
                batch: Some(batch),
                attribution: self.attribution.clone(),
            }),
        })
    }

    async fn schema(&self, _: QueryCall) -> ServiceResult<QuerySchema> {
        Ok(QuerySchema {
            schema: schema(),
            identity: QueryIdentity {
                query_id: "remote-schema-42".to_owned(),
                engine_id: Some(0),
                engine_uuid: Some(ENGINE_UUID),
                backend_uuid: BACKEND_UUID,
                cache_hit: false,
                cache: Default::default(),
            },
        })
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

#[tokio::test]
async fn ingress_limit_releases_when_response_body_is_dropped() {
    let backend = Arc::new(TestBackend::default());
    let router = Ingress::new(
        backend.clone(),
        backend.clone(),
        backend,
        AdminConfig::default(),
    )
    .with_limits(IngressLimits {
        requests: 1,
        ..IngressLimits::default()
    })
    .unwrap()
    .http_router();
    let request = || {
        Request::post("/v1/query")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"catalog":"iceberg", "database":"sales", "sql":"SELECT 42"}).to_string(),
            ))
            .unwrap()
    };
    let first = router.clone().oneshot(request()).await.unwrap();
    assert_eq!(first.status(), StatusCode::ACCEPTED);
    assert_eq!(
        router.clone().oneshot(request()).await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        router
            .clone()
            .oneshot(
                Request::post(format!("/v1/admin/queries/{ENGINE_UUID}/cancel"))
                    .body(Body::empty())
                    .unwrap()
            )
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_IMPLEMENTED,
        "the reserved cancellation control capacity must reach the backend at ingress saturation"
    );
    assert_eq!(
        router
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    drop(first);
    assert_eq!(
        router.oneshot(request()).await.unwrap().status(),
        StatusCode::ACCEPTED
    );
}

#[tokio::test]
async fn cursor_delivery_has_independent_capacity_and_is_counted_during_drain() {
    let backend = Arc::new(TestBackend::default());
    let ingress = Ingress::new(
        backend.clone(),
        backend.clone(),
        backend,
        AdminConfig::default(),
    )
    .with_limits(IngressLimits {
        requests: 1,
        cursor_requests: 1,
        ..Default::default()
    })
    .unwrap();
    let router = ingress.http_router();
    let submit = Request::post("/v1/query")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({"catalog":"iceberg", "database":"sales", "sql":"SELECT 42"}).to_string(),
        ))
        .unwrap();
    let response = router.clone().oneshot(submit).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert!(ingress.work_in_flight());
    let claim = router
        .clone()
        .oneshot(
            Request::get("/v1/cursors/replica-b%2Fticket%3F42")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim.status(), StatusCode::OK);
    drop(response);
    assert!(
        ingress.work_in_flight(),
        "cursor delivery must extend drain lifetime"
    );
    let _ = to_bytes(claim.into_body(), usize::MAX).await.unwrap();
    assert!(!ingress.work_in_flight());
}

#[tokio::test]
async fn flight_ticket_redemption_does_not_wait_for_query_ingress_capacity() {
    let backend = Arc::new(TestBackend::default());
    *backend.pending.lock().unwrap() = true;
    let submissions = Arc::new(tokio::sync::Semaphore::new(1));
    let _blocked_submission = submissions.clone().try_acquire_owned().unwrap();
    let delivery = Arc::new(tokio::sync::Semaphore::new(1));
    let flight = Flight::with_limits(
        backend,
        submissions,
        delivery.clone(),
        crate::limits::ResultBudget::new(Default::default()).unwrap(),
        std::time::Duration::from_secs(1),
    );
    let response = flight
        .do_get(tonic::Request::new(Ticket::new(TOKEN)))
        .await
        .unwrap();
    assert_eq!(delivery.available_permits(), 0);
    let data = response.into_inner().try_collect::<Vec<_>>().await.unwrap();
    assert!(data.len() >= 2);
    assert_eq!(delivery.available_permits(), 1);
}

#[tokio::test]
async fn flight_preserves_dictionary_arrays_with_bounded_encoding() {
    use arrow::{
        array::{Array, StringDictionaryBuilder},
        datatypes::Int32Type,
    };
    let backend = Arc::new(TestBackend::default());
    let mut builder = StringDictionaryBuilder::<Int32Type>::new();
    builder.append("one").unwrap();
    builder.append("two").unwrap();
    builder.append("one").unwrap();
    let array = builder.finish();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        array.data_type().clone(),
        false,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();
    *backend.batch.lock().unwrap() = Some(batch.clone());
    *backend.pending.lock().unwrap() = true;
    let flight = Flight::new(backend);
    let response = flight
        .do_get(tonic::Request::new(Ticket::new(TOKEN)))
        .await
        .unwrap();
    let decoded: Vec<_> = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
        response
            .into_inner()
            .map_err(arrow_flight::error::FlightError::from),
    )
    .try_collect()
    .await
    .unwrap();
    assert_eq!(decoded, [batch]);
}

#[tokio::test]
async fn flight_compacts_dictionary_values_across_bounded_messages() {
    use arrow::{
        array::{Array, DictionaryArray, StringArray, StringDictionaryBuilder},
        datatypes::Int32Type,
    };
    let backend = Arc::new(TestBackend::default());
    let mut builder = StringDictionaryBuilder::<Int32Type>::new();
    for index in 0..500 {
        builder.append(format!("key{index}")).unwrap();
    }
    let array = builder.finish();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        array.data_type().clone(),
        false,
    )]));
    *backend.batch.lock().unwrap() =
        Some(RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap());
    *backend.pending.lock().unwrap() = true;
    let flight = Flight::with_limits(
        backend,
        Arc::new(tokio::sync::Semaphore::new(1)),
        Arc::new(tokio::sync::Semaphore::new(1)),
        crate::limits::ResultBudget::new(crate::limits::ResultLimits {
            encoded_bytes: 1000,
            ..Default::default()
        })
        .unwrap(),
        std::time::Duration::from_secs(5),
    );
    let response = flight
        .do_get(tonic::Request::new(Ticket::new(TOKEN)))
        .await
        .unwrap();
    let decoded: Vec<_> = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
        response
            .into_inner()
            .map_err(arrow_flight::error::FlightError::from),
    )
    .try_collect()
    .await
    .unwrap();
    assert!(decoded.len() > 1);
    let mut position = 0;
    for batch in decoded {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap();
        let values = array
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for key in array.keys().values() {
            assert_eq!(values.value(*key as usize), format!("key{position}"));
            position += 1;
        }
    }
    assert_eq!(position, 500);
}

#[tokio::test]
async fn graphql_preflights_data_and_introspection_at_ingress() {
    let backend = Arc::new(TestBackend::default());
    let router = Ingress::new(
        backend.clone(),
        backend.clone(),
        backend.clone(),
        AdminConfig::default(),
    )
    .http_router();
    let execute = |query: String| {
        let router = router.clone();
        async move {
            let request = Request::post("/graphql")
                .header("content-type", "application/json")
                .body(Body::from(json!({"query": query}).to_string()))
                .unwrap();
            let response = router.oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 65536).await.unwrap())
                .unwrap()
        }
    };

    let field = r#"sql(catalog: "iceberg", database: "sales", sql: "SELECT 42")"#;
    for query in [
        format!(
            "{{ {field} {{ ...Result ...Result }} }} fragment Result on ResultEnvelope {{ rows }}"
        ),
        format!("{{ {field} {{ rows }} __schema {{ queryType {{ name }} }} }}"),
        format!("query One {{ {field} {{ rows }} }} query Two {{ {field} {{ rows }} }}"),
    ] {
        let response = execute(query).await;
        assert!(response["errors"].is_array(), "{response}");
        assert!(!*backend.pending.lock().unwrap());
    }

    // Schema discovery needs reusable fragments for type and field metadata.
    let response = execute("query Introspection { __schema { queryType { ...TypeName } subscriptionType { ...TypeName } } } fragment TypeName on __Type { ...Name } fragment Name on __Type { name }".to_owned()).await;
    assert_eq!(
        response["data"]["__schema"]["queryType"]["name"], "ReadQueries",
        "{response}"
    );
    assert_eq!(
        response["data"]["__schema"]["subscriptionType"]["name"], "ReadSubscriptions",
        "{response}"
    );
    assert!(!*backend.pending.lock().unwrap());

    // Expanded selection count, rather than source size, bounds introspection work.
    let mut oversized = "{ __schema { queryType { ...F0 } } }".to_owned();
    for index in 0..11 {
        oversized.push_str(&format!(
            " fragment F{index} on __Type {{ ...F{} ...F{} }}",
            index + 1,
            index + 1
        ));
    }
    oversized.push_str(" fragment F11 on __Type { name }");
    let response = execute(oversized).await;
    assert_eq!(
        response["errors"][0]["message"],
        "GraphQL selection budget exceeded"
    );
    assert!(!*backend.pending.lock().unwrap());

    let response = execute(format!("{{ {field} {{ rows }} }}")).await;
    assert!(response["errors"].is_array());
    assert!(!*backend.pending.lock().unwrap());
    let response = execute(format!(
        "{{ {field} {{ ... on ResultEnvelope {{ queryId flightTicket }} }} }}"
    ))
    .await;
    assert_eq!(
        response["data"]["sql"]["queryId"], "remote-query-42",
        "{response}"
    );
    assert!(*backend.pending.lock().unwrap());
}

#[tokio::test]
async fn stalled_upload_and_unpolled_response_release_ingress_capacity() {
    let backend = Arc::new(TestBackend::default());
    let router = Ingress::new(
        backend.clone(),
        backend.clone(),
        backend.clone(),
        AdminConfig::default(),
    )
    .with_limits(IngressLimits {
        requests: 1,
        request_body_timeout: std::time::Duration::from_millis(20),
        delivery_idle: std::time::Duration::from_millis(20),
        ..Default::default()
    })
    .unwrap()
    .http_router();
    let stalled = Request::post("/v1/query")
        .header("content-type", "application/json")
        .body(Body::from_stream(futures::stream::pending::<
            Result<bytes::Bytes, std::io::Error>,
        >()))
        .unwrap();
    let response = router.clone().oneshot(stalled).await.unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    let request = || {
        Request::post("/v1/query")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"catalog":"iceberg","database":"sales","sql":"SELECT 42"}).to_string(),
            ))
            .unwrap()
    };
    let held = router.clone().oneshot(request()).await.unwrap();
    assert_eq!(held.status(), StatusCode::ACCEPTED);
    assert!(*backend.pending.lock().unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while *backend.pending.lock().unwrap() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        router.oneshot(request()).await.unwrap().status(),
        StatusCode::ACCEPTED
    );
    assert!(to_bytes(held.into_body(), 4096).await.is_err());
}

#[tokio::test]
async fn stalled_admin_and_event_responses_release_their_own_capacity() {
    let backend = Arc::new(TestBackend::default());
    let router = Ingress::new(
        backend.clone(),
        backend.clone(),
        backend,
        AdminConfig::default(),
    )
    .with_limits(IngressLimits {
        admin_requests: 1,
        event_streams: 1,
        delivery_idle: std::time::Duration::from_millis(20),
        ..Default::default()
    })
    .unwrap()
    .http_router();
    for path in ["/v1/admin/config", "/v1/admin/events"] {
        let request = || Request::get(path).body(Body::empty()).unwrap();
        let held = router.clone().oneshot(request()).await.unwrap();
        assert_eq!(held.status(), StatusCode::OK);
        assert_eq!(
            router.clone().oneshot(request()).await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let response = router.clone().oneshot(request()).await.unwrap();
                if response.status() == StatusCode::OK {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(to_bytes(held.into_body(), 4096).await.is_err());
    }
}

#[tokio::test]
async fn stalled_static_response_does_not_block_admin_requests() {
    let backend = Arc::new(TestBackend::default());
    let ingress = Ingress::new(
        backend.clone(),
        backend.clone(),
        backend,
        AdminConfig::default(),
    )
    .with_limits(IngressLimits {
        admin_requests: 1,
        ui_requests: 1,
        ..Default::default()
    })
    .unwrap();
    let router = ingress
        .routes()
        .fallback(|| async { "static asset" })
        .layer(axum::middleware::from_fn_with_state(
            ingress.state.clone(),
            super::limit_http,
        ));
    let request = |path: &str| Request::get(path).body(Body::empty()).unwrap();
    let held = router.clone().oneshot(request("/")).await.unwrap();
    assert_eq!(held.status(), StatusCode::OK);
    assert_eq!(
        router
            .clone()
            .oneshot(request("/assets/app.js"))
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        router
            .clone()
            .oneshot(request("/v1/admin/config"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    drop(held);
    assert_eq!(
        router.oneshot(request("/")).await.unwrap().status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn unpolled_flight_delivery_releases_permit() {
    let backend = Arc::new(TestBackend::default());
    *backend.pending.lock().unwrap() = true;
    let delivery = Arc::new(tokio::sync::Semaphore::new(1));
    let flight = Flight::with_limits(
        backend,
        Arc::new(tokio::sync::Semaphore::new(1)),
        delivery.clone(),
        crate::limits::ResultBudget::new(Default::default()).unwrap(),
        std::time::Duration::from_millis(20),
    );
    let mut held = flight
        .do_get(tonic::Request::new(Ticket::new(TOKEN)))
        .await
        .unwrap()
        .into_inner();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while delivery.available_permits() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        held.try_next().await.unwrap_err().code(),
        tonic::Code::DeadlineExceeded
    );
}
