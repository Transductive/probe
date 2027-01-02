use std::{io::Cursor, sync::Arc, time::Duration};

use arrow_flight::{
    FlightDescriptor, Ticket, decode::FlightRecordBatchStream, error::FlightError,
    flight_service_server::FlightService,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use datafusion::arrow::ipc::reader::StreamReader;
use futures::{SinkExt, StreamExt, TryStreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use tower::ServiceExt;

use crate::{
    contract::{QueryClient, QueryRequest},
    ingress::{AdminConfig, Ingress, flight::Flight},
};

use super::{
    DataFusionConfig, LocalBackend,
    catalog::Catalogs,
    engine::{
        AdmissionConfig, AdmissionRejected, EnginePool, Policy, QueryLimits, QueryStopped,
        SaturationPolicy,
    },
    results::Cursors,
};

fn test_router(app: Arc<LocalBackend>) -> Router {
    Ingress::new(
        app.clone(),
        app.clone(),
        app.clone(),
        AdminConfig::default(),
    )
    .with_result_budget(app.result_budget())
    .http_router()
}

#[tokio::test]
async fn graphql_schema_only_operations_plan_without_delivering_records() {
    let app = app(Policy::RoundRobin).await;
    let router = test_router(app.clone());
    let before = app.pool.status().workload.unwrap();
    for selection in [
        "queryId columns { name dataType nullable }",
        "queryId columns { name } rows @skip(if: true)",
    ] {
        let document = format!(
            "{{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT n FROM generate_series(1, 1000000) AS t(n)\") {{ {selection} }} }}"
        );
        let response = post(&router, "/graphql", json!({"query":document})).await;
        assert_eq!(response.status(), StatusCode::OK);
        let response: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert!(response.get("errors").is_none(), "{response}");
        let result = &response["data"]["sql"];
        assert_eq!(result["columns"][0]["name"], "n");
        assert!(result.get("rows").is_none());
        let id = result["queryId"].as_str().unwrap();
        let detail: Value = serde_json::from_slice(
            &body(get(&router, &format!("/v1/admin/queries/{id}")).await).await,
        )
        .unwrap();
        assert_eq!(detail["query"]["metadata_only"], true);
        assert_eq!(detail["query"]["status"], "completed");
        assert_eq!(detail["query"]["rows"], 0);
        assert_eq!(detail["query"]["delivered_rows"], 0);
        assert_eq!(detail["query"]["delivered_batches"], 0);
        assert_eq!(app.cursors.pending(), 0);
    }
    let after = app.pool.status().workload.unwrap();
    assert_eq!(after.counters.submitted, before.counters.submitted);
    assert_eq!(after.counters.rows, before.counters.rows);
    assert_eq!(after.metadata.completed - before.metadata.completed, 2);

    // A cursor-capable selection still performs the preview, but the inline
    // response must not record delivery of an omitted rows field.
    let response = post(&router, "/graphql", json!({"query":"{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 42 AS n\") { queryId cursorUrl columns { name } } }"})).await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let id = result["data"]["sql"]["queryId"].as_str().unwrap();
    assert!(result["data"]["sql"]["cursorUrl"].is_null());
    let detail: Value =
        serde_json::from_slice(&body(get(&router, &format!("/v1/admin/queries/{id}")).await).await)
            .unwrap();
    assert_eq!(detail["query"]["metadata_only"], false);
    assert_eq!(detail["query"]["rows"], 1);
    assert_eq!(detail["query"]["delivered_rows"], 0);
    assert_eq!(detail["query"]["delivered_batches"], 0);
    assert_eq!(detail["query"]["delivery_status"], "completed");
}

#[tokio::test]
async fn graphql_metadata_subscription_emits_one_schema_event() {
    let app = app(Policy::RoundRobin).await;
    let router = test_router(app.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut request = format!("ws://{address}/graphql").into_client_request().unwrap();
        request.headers_mut().insert("sec-websocket-protocol", "graphql-transport-ws".parse().unwrap());
        let (mut socket, _) = connect_async(request).await.unwrap();
        socket.send(Message::Text(json!({"type":"connection_init"}).to_string().into())).await.unwrap();
        let ack: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(ack["type"], "connection_ack");
        socket.send(Message::Text(json!({"id":"schema", "type":"subscribe", "payload":{"query":"subscription { sqlBatches(catalog: \"local\", database: \"public\", sql: \"SELECT n FROM generate_series(1, 1000000) AS t(n)\") { queryId columns { name } } }"}}).to_string().into())).await.unwrap();
        let event: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(event["type"], "next");
        assert_eq!(event["payload"]["data"]["sqlBatches"]["columns"][0]["name"], "n");
        assert!(event["payload"]["data"]["sqlBatches"].get("rows").is_none());
        let finished: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(finished["type"], "complete");
        let workload = app.pool.status().workload.unwrap();
        assert_eq!(workload.metadata.completed, 1);
        assert_eq!(workload.counters.rows, 0);
        assert_eq!(workload.counters.submitted, 0);
        socket.close(None).await.unwrap();
    }).await.unwrap();
    server.abort();
}

#[tokio::test]
async fn small_streams_can_share_the_encoder_budget_without_reserving_maximum() {
    let app = configured_app(
        3,
        Policy::RoundRobin,
        AdmissionConfig {
            enabled: false,
            ..Default::default()
        },
    )
    .await;
    let router = test_router(app.clone());
    let mut pending = Vec::new();
    for _ in 0..8 {
        let response = post(&router, "/v1/query", json!({"catalog":"local", "database":"public", "sql":"SELECT 42 AS n", "response_type":"ndjson", "stream":true})).await;
        assert_eq!(response.status(), StatusCode::OK);
        pending.push(response);
    }
    assert_eq!(app.result_budget().used(), 0);
    for response in pending {
        assert_eq!(body(response).await.as_ref(), b"{\"n\":42}\n");
    }
    assert_eq!(app.result_budget().used(), 0);
}

#[tokio::test]
async fn json_preview_can_share_a_budget_equal_to_its_inline_limit() {
    let limits = crate::limits::ResultLimits {
        total_bytes: 1024 * 1024,
        batch_bytes: 32 * 1024,
        cursor_bytes: 64 * 1024,
        encoded_bytes: 1024 * 1024,
    };
    let budget = crate::limits::ResultBudget::new(limits).unwrap();
    let app = Arc::new(LocalBackend::with_pool_budget(
        EnginePool::new(
            uuid::Uuid::new_v4(),
            3,
            Policy::RoundRobin,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            AdmissionConfig {
                enabled: false,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        Cursors::new(Duration::from_secs(60), 16),
        2,
        limits.encoded_bytes,
        budget.clone(),
    ));
    let router = test_router(app.clone());
    let mut pending = Vec::new();
    for _ in 0..8 {
        let response = post(&router, "/v1/query", query("SELECT 1 AS n")).await;
        assert_eq!(response.status(), StatusCode::OK);
        pending.push(response);
    }
    assert!(budget.used() < 64 * 1024);
    for response in pending {
        let result: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(result["rows"], json!([{"n": 1}]));
    }
    assert_eq!(budget.used(), 0);
    assert_eq!(app.cursors.pending(), 0);
}

async fn small_encoded_limit_app(ttl: Duration, inline_rows: usize) -> Arc<LocalBackend> {
    Arc::new(LocalBackend::with_pool_budget(
        EnginePool::new(
            uuid::Uuid::new_v4(),
            1,
            Policy::RoundRobin,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            AdmissionConfig::default(),
        )
        .await
        .unwrap(),
        Cursors::new(ttl, 16),
        inline_rows,
        4096,
        crate::limits::ResultBudget::new(crate::limits::ResultLimits {
            encoded_bytes: 1000,
            ..Default::default()
        })
        .unwrap(),
    ))
}

#[tokio::test]
async fn preview_workspace_pressure_preserves_the_cursor() {
    let app = small_encoded_limit_app(Duration::from_secs(60), 1000).await;
    let budget = app.result_budget();
    let router = test_router(app.clone());
    let held = budget.reserve(budget.limits.total_bytes - 4000).unwrap();
    let response = post(&router, "/v1/query", query("SELECT repeat('x', 500) AS n")).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    drop(held);
    let response = get(&router, result["cursor_url"].as_str().unwrap()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let row: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(row, json!({"n":"x".repeat(500)}));
    assert_eq!(app.pool.status().workload.unwrap().counters.submitted, 1);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn oversized_graphql_schema_event_does_not_close_socket() {
    let app = small_encoded_limit_app(Duration::from_secs(60), 1000).await;
    let router = test_router(app);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut request = format!("ws://{address}/graphql").into_client_request().unwrap();
        request.headers_mut().insert("sec-websocket-protocol", "graphql-transport-ws".parse().unwrap());
        let (mut socket, _) = connect_async(request).await.unwrap();
        socket.send(Message::Text(json!({"type":"connection_init"}).to_string().into())).await.unwrap();
        let ack: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(ack["type"], "connection_ack");
        let subscribe = |id: &str, sql: &str| Message::Text(json!({"id":id,"type":"subscribe","payload":{"query":"subscription Q($sql:String!) { sqlBatches(catalog:\"local\",database:\"public\",sql:$sql) { columns { name } } }","variables":{"sql":sql}}}).to_string().into());
        socket.send(subscribe("large", &format!("SELECT 42 AS \"{}\"", "x".repeat(1500)))).await.unwrap();
        let failure: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(failure["id"], "large");
        assert_eq!(failure["type"], "next");
        assert_eq!(failure["payload"]["errors"][0]["extensions"]["code"], "RESOURCE_EXHAUSTED");
        let complete: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(complete, json!({"id":"large","type":"complete"}));
        socket.send(subscribe("small", "SELECT 43 AS n")).await.unwrap();
        let data: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(data["payload"]["data"]["sqlBatches"]["columns"], json!([{"name":"n"}]));
        socket.close(None).await.unwrap();
    }).await.unwrap();
    server.abort();
}

#[tokio::test]
async fn envelope_overhead_promotes_the_original_preview_to_a_cursor() {
    let app = small_encoded_limit_app(Duration::from_secs(60), 1000).await;
    let router = test_router(app.clone());
    let response = post(&router, "/v1/query", query("SELECT repeat('x', 750) AS n")).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let id = result["query_id"].as_str().unwrap();
    let response = get(&router, result["cursor_url"].as_str().unwrap()).await;
    assert_eq!(response.headers()["x-probe-query-id"], id);
    let row: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(row, json!({"n":"x".repeat(750)}));
    assert_eq!(app.pool.status().workload.unwrap().counters.submitted, 1);

    let response = post(&router, "/graphql", json!({"query":"query { alias: sql(catalog: \"local\", database: \"public\", sql: \"SELECT repeat('x', 880) AS n\") { queryId engineUuid backendUuid columns { name dataType nullable } rows cursorUrl flightTicket } }"})).await;
    assert_eq!(response.status(), StatusCode::OK);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let result = &result["data"]["alias"];
    assert!(result["rows"].is_null());
    let cursor = result["cursorUrl"]
        .as_str()
        .expect("GraphQL promotes the same inline preview");
    let response = get(&router, cursor).await;
    assert_eq!(
        response.headers()["x-probe-query-id"],
        result["queryId"].as_str().unwrap()
    );
    let row: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(row, json!({"n":"x".repeat(880)}));
    assert_eq!(app.pool.status().workload.unwrap().counters.submitted, 2);
}

#[tokio::test]
async fn oversized_batches_stream_as_fitting_chunks_without_losing_rows() {
    let app = small_encoded_limit_app(Duration::from_secs(60), 1000).await;
    let router = test_router(app.clone());
    let sql = "SELECT n FROM generate_series(1, 500) AS t(n)";
    let response = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let response = get(&router, result["cursor_url"].as_str().unwrap()).await;
    let cursor_body = body(response).await;
    let response = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":sql,"response_type":"ndjson","stream":true})).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body(response).await, cursor_body);
    let values: Vec<i64> = String::from_utf8_lossy(&cursor_body)
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["n"]
                .as_i64()
                .unwrap()
        })
        .collect();
    assert_eq!(values, (1..=500).collect::<Vec<_>>());

    let response = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":sql,"response_type":"arrow","stream":true})).await;
    let reader = StreamReader::try_new(Cursor::new(body(response).await), None).unwrap();
    let batches: Vec<_> = reader.collect::<Result<_, _>>().unwrap();
    assert!(batches.len() > 1);
    let values: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(values, (1..=500).collect::<Vec<_>>());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut request = format!("ws://{address}/graphql").into_client_request().unwrap();
        request.headers_mut().insert("sec-websocket-protocol", "graphql-transport-ws".parse().unwrap());
        let (mut socket, _) = connect_async(request).await.unwrap();
        socket.send(Message::Text(json!({"type":"connection_init"}).to_string().into())).await.unwrap();
        socket.next().await.unwrap().unwrap();
        let id = "chunk\"".repeat(20);
        socket.send(Message::Text(json!({"id": id,"type":"subscribe","payload":{"query":"subscription Q($sql:String!) { output: sqlBatches(catalog:\"local\",database:\"public\",sql:$sql) { queryId columns { name dataType nullable } rows } }","variables":{"sql":sql}}}).to_string().into())).await.unwrap();
        let mut rows = Vec::new();
        let mut messages = 0;
        loop {
            let message = socket.next().await.unwrap().unwrap();
            let text = message.to_text().unwrap();
            assert!(text.len() <= 1000);
            let value: Value = serde_json::from_str(text).unwrap();
            if value["type"] == "complete" { break; }
            assert_eq!(value["type"], "next", "{value}");
            let batch = &value["payload"]["data"]["output"];
            let records = batch["rows"].as_array().unwrap();
            rows.extend(records.iter().map(|row| row["n"].as_i64().unwrap()));
            messages += 1;
        }
        assert!(messages > 1);
        assert_eq!(rows, (1..=500).collect::<Vec<_>>());
        socket.close(None).await.unwrap();
    }).await.unwrap();
    server.abort();
    assert_eq!(app.result_budget().used(), 0);
}

#[tokio::test]
async fn cursor_ttl_begins_when_the_response_has_been_published() {
    let ttl = Duration::from_millis(60);
    let app = small_encoded_limit_app(ttl, 1).await;
    let router = test_router(app.clone());
    let sql = "SELECT n FROM generate_series(1,3) AS t(n)";
    let response = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    tokio::time::sleep(ttl * 2).await;
    app.cursors.expire();
    assert_eq!(app.cursors.pending(), 1);
    let envelope: Value = serde_json::from_slice(&body(response).await).unwrap();
    let response = get(&router, envelope["cursor_url"].as_str().unwrap()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body(response).await.as_ref(),
        b"{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n"
    );

    let response = post(&router, "/v1/query", query(sql)).await;
    let envelope: Value = serde_json::from_slice(&body(response).await).unwrap();
    tokio::time::sleep(ttl * 2).await;
    app.cursors.expire();
    assert_eq!(app.cursors.pending(), 0);
    assert_eq!(
        get(&router, envelope["cursor_url"].as_str().unwrap())
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn failed_cursor_publication_revokes_the_provisional_cursor() {
    let app = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            concurrency_per_engine: 1,
            ..Default::default()
        },
    )
    .await;
    let budget = crate::limits::ResultBudget::new(crate::limits::ResultLimits {
        encoded_bytes: 1024,
        ..Default::default()
    })
    .unwrap();
    let router = Ingress::new(
        app.clone(),
        app.clone(),
        app.clone(),
        AdminConfig::default(),
    )
    .with_result_budget(budget)
    .http_router();
    let sql = format!(
        "SELECT n AS \"{}\" FROM generate_series(1, 10000) AS t(n)",
        "a".repeat(1800)
    );
    let gql = |sql: &str, fields: &str| json!({"query":format!("query Q($sql: String!) {{ sql(catalog: \"local\", database: \"public\", sql:$sql) {{ {fields} }} }}"),"variables":{"sql":sql}});
    for (path, payload, expected) in [
        ("/v1/query", query(&sql), StatusCode::PAYLOAD_TOO_LARGE),
        (
            "/graphql",
            gql(&sql, "cursorUrl columns { name }"),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
        (
            "/graphql",
            gql("SELECT n FROM generate_series(1, 10000) AS t(n)", "rows"),
            StatusCode::OK,
        ),
    ] {
        let response = post(&router, path, payload).await;
        assert_eq!(response.status(), expected);
        let result = body(response).await;
        if path == "/graphql" && expected == StatusCode::OK {
            assert!(serde_json::from_slice::<Value>(&result).unwrap()["errors"].is_array());
        }
        assert_eq!(app.cursors.pending(), 0);
        tokio::time::timeout(Duration::from_secs(2), app.wait_for_idle())
            .await
            .unwrap();
    }
    let response = post(
        &router,
        "/v1/query",
        query("SELECT n FROM generate_series(1, 10000) AS t(n)"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    drop(response);
    assert_eq!(app.cursors.pending(), 0);
}

#[tokio::test]
async fn flight_schema_rejections_are_metadata_workload_only() {
    let app = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            concurrency_per_engine: 1,
            saturation_policy: SaturationPolicy::Reject,
            ..Default::default()
        },
    )
    .await;
    let router = test_router(app.clone());
    let response = post(
        &router,
        "/v1/query",
        query("SELECT n FROM generate_series(1, 10000) AS t(n)"),
    )
    .await;
    let envelope: Value = serde_json::from_slice(&body(response).await).unwrap();
    let before = app.pool.status().workload.unwrap();
    let flight = Flight::new(app.clone());
    for _ in 0..3 {
        let result = flight
            .get_schema(tonic::Request::new(FlightDescriptor::new_cmd(
                query("SELECT 42").to_string(),
            )))
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::ResourceExhausted);
    }
    let after = app.pool.status().workload.unwrap();
    assert_eq!(after.counters.submitted, before.counters.submitted);
    assert_eq!(
        after.counters.capacity_rejected,
        before.counters.capacity_rejected
    );
    assert_eq!(after.metadata.submitted - before.metadata.submitted, 3);
    assert_eq!(
        after.metadata.capacity_rejected - before.metadata.capacity_rejected,
        3
    );
    body(get(&router, envelope["cursor_url"].as_str().unwrap()).await).await;
    flight
        .get_schema(tonic::Request::new(FlightDescriptor::new_cmd(
            query("SELECT 42").to_string(),
        )))
        .await
        .unwrap();
    let metadata = app.pool.status().workload.unwrap().metadata;
    assert_eq!(metadata.admitted, 1);
    assert_eq!(metadata.completed, 1);
    assert_eq!(metadata.active, 0);
}

#[tokio::test]
async fn websocket_initialization_deadline_releases_connection() {
    let app = app(Policy::RoundRobin).await;
    let router = Ingress::new(app.clone(), app.clone(), app, AdminConfig::default())
        .with_limits(crate::ingress::IngressLimits {
            websocket_connections: 1,
            request_body_timeout: Duration::from_millis(50),
            ..Default::default()
        })
        .unwrap()
        .http_router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let request = || {
        let mut request = format!("ws://{address}/graphql")
            .into_client_request()
            .unwrap();
        request.headers_mut().insert(
            "sec-websocket-protocol",
            "graphql-transport-ws".parse().unwrap(),
        );
        request
    };
    let (mut socket, _) = connect_async(request()).await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(message, Message::Close(Some(frame)) if u16::from(frame.code) == 4408));
    let (mut next, _) = connect_async(request()).await.unwrap();
    next.close(None).await.unwrap();
    server.abort();
}

#[tokio::test]
async fn catalog_writes_are_rejected_during_drain_and_existing_writes_are_counted() {
    let app = app(Policy::RoundRobin).await;
    let router = test_router(app.clone());
    let (started, beginning) = tokio::sync::oneshot::channel();
    let (finish, ending) = tokio::sync::oneshot::channel();
    let task = tokio::spawn({
        let app = app.clone();
        async move {
            app.pool
                .catalogs()
                .write_admin(|permit| async move {
                    let _permit = permit;
                    started.send(()).unwrap();
                    ending.await.unwrap();
                    Ok(())
                })
                .await
                .unwrap();
        }
    });
    beginning.await.unwrap();
    app.start_draining();
    assert!(app.has_pending_catalog_writes());
    let rejected = post(
        &router,
        "/v1/catalogs/local/databases",
        json!({"name":"new_database"}),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(get(&router, "/v1/catalogs").await.status(), StatusCode::OK);
    finish.send(()).unwrap();
    task.await.unwrap();
    assert!(!app.has_pending_catalog_writes());
}

#[tokio::test]
async fn cancel_query_by_uuid_releases_queued_cursor_and_streaming_work() {
    let app = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            concurrency_per_engine: 1,
            ..Default::default()
        },
    )
    .await;
    let router = test_router(app.clone());
    let holder = post(
        &router,
        "/v1/query",
        query("SELECT n FROM generate_series(1, 100) AS t(n)"),
    )
    .await;
    let holder_id = holder.headers()["x-probe-query-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let cursor: Value = serde_json::from_slice(&body(holder).await).unwrap();
    let url = cursor["cursor_url"].as_str().unwrap();
    let queued = tokio::spawn({
        let router = router.clone();
        async move { post(&router, "/v1/query", query("SELECT 99 AS queued")).await }
    });
    let queued_id = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let activity = serde_json::to_value(app.pool.activity()).unwrap();
            if let Some(entry) = activity["active"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["status"] == "queued")
            {
                break entry["id"].as_str().unwrap().to_owned();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        post(
            &router,
            &format!("/v1/admin/queries/{queued_id}/cancel"),
            json!({})
        )
        .await
        .status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(queued.await.unwrap().status(), StatusCode::BAD_REQUEST);
    let detail: Value = serde_json::from_slice(
        &body(get(&router, &format!("/v1/admin/queries/{queued_id}")).await).await,
    )
    .unwrap();
    assert_eq!(detail["query"]["stop_reason"], "user_cancelled");
    assert_eq!(app.pool.status().admission.queued, 0);
    assert_eq!(
        post(
            &router,
            &format!("/v1/admin/queries/{holder_id}/cancel"),
            json!({})
        )
        .await
        .status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(get(&router, url).await.status(), StatusCode::NOT_FOUND);

    let stream = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":"SELECT n FROM generate_series(1, 10000000) AS t(n)", "response_type":"ndjson", "stream":true})).await;
    assert_eq!(stream.status(), StatusCode::OK);
    let stream_id = stream.headers()["x-probe-query-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let mut batches = stream.into_body().into_data_stream();
    assert!(batches.next().await.unwrap().is_ok());
    assert_eq!(
        post(
            &router,
            &format!("/v1/admin/queries/{stream_id}/cancel"),
            json!({})
        )
        .await
        .status(),
        StatusCode::ACCEPTED
    );
    assert!(batches.next().await.unwrap().is_err());
    drop(batches);
    tokio::time::timeout(Duration::from_secs(3), app.wait_for_idle())
        .await
        .unwrap();
    let detail: Value = serde_json::from_slice(
        &body(get(&router, &format!("/v1/admin/queries/{stream_id}")).await).await,
    )
    .unwrap();
    assert_eq!(detail["query"]["stop_reason"], "user_cancelled");
    assert_eq!(detail["profile"]["finalized"], true);
}

#[tokio::test]
async fn client_queue_limit_preserves_capacity_for_other_clients() {
    let app = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            concurrency_per_engine: 1,
            queue_capacity: 3,
            client_queue_capacity: 1,
            ..Default::default()
        },
    )
    .await;
    let router = test_router(app.clone());
    let response = post(
        &router,
        "/v1/query",
        query("SELECT n FROM generate_series(1, 100) AS t(n)"),
    )
    .await;
    let cursor: Value = serde_json::from_slice(&body(response).await).unwrap();
    let client_request = |name: &'static str| {
        let router = router.clone();
        async move {
            router
                .oneshot(
                    Request::post("/v1/query")
                        .header("content-type", "application/json")
                        .header("x-probe-client-id", name)
                        .body(Body::from(query("SELECT 42 AS n").to_string()))
                        .unwrap(),
                )
                .await
                .unwrap()
        }
    };
    let first = tokio::spawn(client_request("client-a"));
    tokio::time::timeout(Duration::from_secs(3), async {
        while app.pool.status().admission.queued != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let rejection = client_request("client-a").await;
    assert_eq!(rejection.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(
        String::from_utf8_lossy(&body(rejection).await).contains("client admission queue limit")
    );
    let second = tokio::spawn(client_request("client-b"));
    tokio::time::timeout(Duration::from_secs(3), async {
        while app.pool.status().admission.queued != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    body(get(&router, cursor["cursor_url"].as_str().unwrap()).await).await;
    assert_eq!(first.await.unwrap().status(), StatusCode::OK);
    assert_eq!(second.await.unwrap().status(), StatusCode::OK);
    assert_eq!(app.pool.status().admission.queued, 0);
}

#[tokio::test]
async fn query_inspector_retains_actual_operator_metrics() {
    let router = test_router(app(Policy::RoundRobin).await);
    let response = post(
        &router,
        "/v1/query",
        query("SELECT sum(n) AS total FROM generate_series(1, 10000) AS t(n)"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let id = response.headers()["x-probe-query-id"]
        .to_str()
        .unwrap()
        .to_owned();
    body(response).await;
    let detail: Value =
        serde_json::from_slice(&body(get(&router, &format!("/v1/admin/queries/{id}")).await).await)
            .unwrap();
    let profile = &detail["profile"];
    assert_eq!(profile["finalized"], true);
    assert!(
        profile["physical_plan"]
            .as_str()
            .unwrap()
            .contains("Aggregate")
    );
    assert!(
        profile["operators"]
            .as_array()
            .unwrap()
            .iter()
            .any(|operator| operator["metrics"]
                .as_array()
                .unwrap()
                .iter()
                .any(|metric| metric["name"] == "output_rows"))
    );
    assert_eq!(profile["iceberg_scans"], json!([]));
}

#[tokio::test]
async fn queued_graphql_requests_leave_result_capacity_for_cursor_consumers() {
    let app = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            concurrency_per_engine: 1,
            ..Default::default()
        },
    )
    .await;
    let router = Ingress::new(
        app.clone(),
        app.clone(),
        app.clone(),
        AdminConfig::default(),
    )
    .with_result_budget(app.result_budget())
    .with_limits(crate::ingress::IngressLimits {
        requests: 4,
        ..Default::default()
    })
    .unwrap()
    .http_router();
    let response = post(
        &router,
        "/v1/query",
        query("SELECT n FROM generate_series(1, 100) AS t(n)"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let cursor: Value = serde_json::from_slice(&body(response).await).unwrap();
    let url = cursor["cursor_url"].as_str().unwrap();
    let mut requests = Vec::new();
    for _ in 0..4 {
        let router = router.clone();
        requests.push(tokio::spawn(async move {
            let response = post(&router, "/graphql", json!({"query":"{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 1 AS n\") { rows } }"})).await;
            let result: Value = serde_json::from_slice(&body(response).await).unwrap();
            assert_eq!(result["data"]["sql"]["rows"], json!([{"n":1}]), "{result}");
        }));
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while app.pool.status().admission.queued != 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(app.result_budget().used() < app.result_budget().limits.encoded_bytes);
    let before = app.pool.status().workload.unwrap().counters;
    let rejected = post(&router, "/graphql", json!({"query":"{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 2 AS n\") { rows } }"})).await;
    assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS);
    let after = app.pool.status().workload.unwrap().counters;
    assert_eq!(after.submitted - before.submitted, 1);
    assert_eq!(after.capacity_rejected - before.capacity_rejected, 1);
    assert_eq!(
        after.ingress_query_rejected - before.ingress_query_rejected,
        1
    );
    assert_eq!(get(&router, "/v1/admin").await.status(), StatusCode::OK);
    let response = get(&router, url).await;
    assert_eq!(response.status(), StatusCode::OK);
    body(response).await;
    for request in requests {
        request.await.unwrap();
    }
}

#[tokio::test]
async fn json_preserves_exact_numbers_across_protocols() {
    let router = test_router(app(Policy::RoundRobin).await);
    let sql = "SELECT CAST('12345678901234567890.123456789' AS DECIMAL(38,9)) AS d, CAST(9007199254740993 AS BIGINT) AS n, CAST('NaN' AS DOUBLE) AS nan, CAST('Infinity' AS DOUBLE) AS pos, CAST('-Infinity' AS DOUBLE) AS neg";
    let expected = json!({"d":"12345678901234567890.123456789", "n":"9007199254740993", "nan":"NaN", "pos":"Infinity", "neg":"-Infinity"});
    let response = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["rows"], json!([expected]));
    let response = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":sql,"response_type":"ndjson","stream":true})).await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result, expected);
    let response = post(&router, "/graphql", json!({"query":"query Q($sql: String!) { sql(catalog: \"local\", database: \"public\", sql: $sql) { rows } }", "variables":{"sql":sql}})).await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["data"]["sql"]["rows"], json!([expected]), "{result}");
}

#[tokio::test]
async fn json_normalizes_nested_integer_map_keys_across_protocols() {
    let router = test_router(app(Policy::RoundRobin).await);
    let sql = "SELECT MAP {1: {'foo': 1}, -2: {'foo': 2}} AS m, MAP {'outer': MAP {9007199254740993: [1, 2]}} AS nested, [MAP {1: CAST(NULL AS INT)}] AS items";
    let expected = json!({"m":{"1":{"foo":1},"-2":{"foo":2}},"nested":{"outer":{"9007199254740993":[1,2]}},"items":[{"1":null}]});
    let response = post(&router, "/v1/query", query(sql)).await;
    let status = response.status();
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["rows"], json!([expected]));
    assert!(
        result["columns"][0]["data_type"]
            .as_str()
            .unwrap()
            .contains("Int64")
    );

    let response = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":sql,"response_type":"ndjson","stream":true})).await;
    let row: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(row, expected);

    let response = post(&router, "/graphql", json!({"query":"query Q($sql: String!) { sql(catalog: \"local\", database: \"public\", sql: $sql) { rows } }", "variables":{"sql":sql}})).await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["data"]["sql"]["rows"], json!([expected]), "{result}");

    let cursor_sql = format!("{sql} FROM generate_series(1, 3)");
    let response = post(&router, "/v1/query", query(&cursor_sql)).await;
    let status = response.status();
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(status, StatusCode::ACCEPTED, "{result}");
    let response = get(&router, result["cursor_url"].as_str().unwrap()).await;
    let data = body(response).await;
    let rows: Vec<Value> = String::from_utf8_lossy(&data)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows, vec![expected; 3]);

    let response = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":sql,"response_type":"arrow","stream":true})).await;
    let mut reader = StreamReader::try_new(Cursor::new(body(response).await), None).unwrap();
    let batch = reader.next().unwrap().unwrap();
    let map = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::MapArray>()
        .unwrap();
    assert_eq!(map.key_type(), &arrow::datatypes::DataType::Int64);
}

#[tokio::test]
async fn json_stringifies_other_scalar_map_keys() {
    let router = test_router(app(Policy::RoundRobin).await);
    let sql = "SELECT MAP {true: 'yes', false: 'no'} AS b, MAP {1.5: 'half'} AS f, MAP {CAST('123.45' AS DECIMAL(10,2)): 'decimal'} AS d, MAP {DATE '2025-01-01': 'date'} AS day";
    let response = post(&router, "/v1/query", query(sql)).await;
    let status = response.status();
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(
        result["rows"],
        json!([{"b":{"true":"yes","false":"no"},"f":{"1.5":"half"},"d":{"123.45":"decimal"},"day":{"2025-01-01":"date"}}])
    );
}

#[tokio::test]
async fn json_disambiguates_duplicate_columns_without_overwriting_existing_names() {
    let router = test_router(app(Policy::RoundRobin).await);
    let sql = "SELECT a.n, b.n, a.n AS n_2 FROM (SELECT 1 AS n) a CROSS JOIN (SELECT 2 AS n) b";
    let response = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["rows"], json!([{"n":1,"n_3":2,"n_2":1}]));
    assert_eq!(result["columns"][0]["name"], "n");
    assert_eq!(result["columns"][1]["name"], "n_3");
    assert_eq!(result["columns"][2]["name"], "n_2");
    let response = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":sql,"response_type":"ndjson","stream":true})).await;
    assert_eq!(
        body(response).await.as_ref(),
        b"{\"n\":1,\"n_3\":2,\"n_2\":1}\n"
    );
}

#[tokio::test]
async fn json_preserves_duplicate_nested_struct_fields_and_arrow_names() {
    let router = test_router(app(Policy::RoundRobin).await);
    let sql = "SELECT named_struct('n', 1, 'n', 2, 'n_2', 3) AS s, [named_struct('n', 4, 'n', 5)] AS items";
    let result = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(result.status(), StatusCode::OK);
    let result: Value = serde_json::from_slice(&body(result).await).unwrap();
    let expected = json!({"s":{"n":1,"n_3":2,"n_2":3},"items":[{"n":4,"n_2":5}]});
    assert_eq!(result["rows"], json!([expected]));

    let response = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":sql,"response_type":"ndjson","stream":true})).await;
    let row: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(row, expected);

    let response = post(&router, "/v1/query", json!({"catalog":"local","database":"public","sql":sql,"response_type":"arrow","stream":true})).await;
    let reader = StreamReader::try_new(Cursor::new(body(response).await), None).unwrap();
    let schema = reader.schema();
    let datafusion::arrow::datatypes::DataType::Struct(fields) = schema.field(0).data_type() else {
        panic!("expected struct")
    };
    assert_eq!(
        fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["n", "n", "n_2"]
    );

    let cte = "WITH t AS (SELECT named_struct('n', 1, 'n', 2) AS s) SELECT s, get_field(s, 'n') AS n FROM t";
    let response = post(&router, "/v1/query", query(cte)).await;
    let status = response.status();
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(
        result["rows"],
        json!([{"s":{"n":1,"n_2":2},"n":1}]),
        "{result}"
    );
}

#[tokio::test]
async fn graphql_rejects_multiple_operations_and_fragments_before_any_admission() {
    let local = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            concurrency_per_engine: 1,
            ..Default::default()
        },
    )
    .await;
    let router = test_router(local);
    let field = "sql(catalog: \"local\", database: \"public\", sql: \"SELECT n FROM generate_series(1, 100) AS t(n)\") { cursorUrl }";
    for query in [
        format!("{{ a: {field} b: {field} }}"),
        format!("query {{ a: {field} ...Other }} fragment Other on ReadQueries {{ b: {field} }}"),
    ] {
        let response = post(&router, "/graphql", json!({"query":query})).await;
        let result: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(
            result["errors"][0]["message"],
            "only one SQL field is allowed per GraphQL operation"
        );
    }
    let query = format!("query One {{ {field} }} query Two {{ a: {field} b: {field} }}");
    let response = post(
        &router,
        "/graphql",
        json!({"query":query,"operationName":"One"}),
    )
    .await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(
        result["errors"][0]["message"],
        "exactly one GraphQL operation is required per document"
    );

    for query in [
        "{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 42\") { ...Result ...Result } } fragment Result on ResultEnvelope { rows }",
        "{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 42\") { ...Result } } fragment Result on ResultEnvelope { ...Result }",
        "{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 42\") { ... on ResultEnvelope { ... on ResultEnvelope { rows } } } }",
        "{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 42\") { ...Result } } fragment Result on ResultEnvelope { ...More } fragment More on ResultEnvelope { rows }",
    ] {
        let response = post(&router, "/graphql", json!({"query":query})).await;
        let result: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert!(
            result["errors"][0]["message"]
                .as_str()
                .unwrap()
                .contains("fragment"),
            "{result}"
        );
    }
    let pool: Value = serde_json::from_slice(&body(get(&router, "/engines").await).await).unwrap();
    assert_eq!(pool["engines"][0]["total_queries"], 0);

    let response = post(&router, "/graphql", json!({"query":"query One { sql(catalog: \"local\", database: \"public\", sql: \"SELECT n FROM generate_series(1, 100) AS t(n)\") { ...Result } } fragment Result on ResultEnvelope { cursorUrl }", "operationName":"One"})).await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert!(result.get("errors").is_none(), "{result}");
    let cursor = result["data"]["sql"]["cursorUrl"].as_str().unwrap();
    assert_eq!(get(&router, cursor).await.status(), StatusCode::OK);
}

#[tokio::test]
async fn graphql_socket_capacity_rejects_only_the_new_operation() {
    for (requests, websocket_operations) in [(8, 1), (1, 8)] {
        let app = configured_app(
            1,
            Policy::RoundRobin,
            AdmissionConfig {
                concurrency_per_engine: 1,
                saturation_policy: SaturationPolicy::Queue,
                ..Default::default()
            },
        )
        .await;
        let router = Ingress::new(
            app.clone(),
            app.clone(),
            app.clone(),
            AdminConfig::default(),
        )
        .with_result_budget(app.result_budget())
        .with_limits(crate::ingress::IngressLimits {
            requests,
            websocket_operations,
            ..Default::default()
        })
        .unwrap()
        .http_router();
        let response = post(
            &router,
            "/v1/query",
            query("SELECT n FROM generate_series(1,100) AS t(n)"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let envelope: Value = serde_json::from_slice(&body(response).await).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_router = router.clone();
        let server =
            tokio::spawn(async move { axum::serve(listener, server_router).await.unwrap() });
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut request = format!("ws://{address}/graphql").into_client_request().unwrap();
            request.headers_mut().insert("sec-websocket-protocol", "graphql-transport-ws".parse().unwrap());
            let (mut socket, _) = connect_async(request).await.unwrap();
            socket.send(Message::Text(json!({"type":"connection_init"}).to_string().into())).await.unwrap();
            let ack: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(ack["type"], "connection_ack");
            let subscribe = |id: &str, sql: &str| Message::Text(json!({"id":id,"type":"subscribe","payload":{"query":"subscription Q($sql:String!) { sqlBatches(catalog:\"local\",database:\"public\",sql:$sql) { rows } }","variables":{"sql":sql}}}).to_string().into());
            socket.send(subscribe("first", "SELECT 42 AS n")).await.unwrap();
            while app.pool.status().admission.queued != 1 { tokio::time::sleep(Duration::from_millis(5)).await; }
            socket.send(subscribe("second", "SELECT 43 AS n")).await.unwrap();
            let rejected: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(rejected["type"], "error", "{rejected}");
            assert_eq!(rejected["id"], "second");
            assert_eq!(rejected["payload"][0]["extensions"]["code"], "RESOURCE_EXHAUSTED");
            assert_eq!(app.pool.status().admission.queued, 1);
            let response = get(&router, envelope["cursor_url"].as_str().unwrap()).await;
            body(response).await;
            let data: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(data["id"], "first");
            assert_eq!(data["payload"]["data"]["sqlBatches"]["rows"], json!([{"n":42}]));
            let complete: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(complete, json!({"type":"complete","id":"first"}));
            socket.send(subscribe("second", "SELECT 43 AS n")).await.unwrap();
            let data: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(data["id"], "second");
            assert_eq!(data["payload"]["data"]["sqlBatches"]["rows"], json!([{"n":43}]));
            let complete: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(complete, json!({"type":"complete","id":"second"}));
            socket.close(None).await.unwrap();
        }).await.unwrap();
        server.abort();
    }
}

#[tokio::test]
async fn engine_discovery_reports_live_capacity_and_process_lifetime_identity() {
    let local = configured_app(
        3,
        Policy::RoundRobin,
        AdmissionConfig {
            concurrency_per_engine: 1,
            ..AdmissionConfig::default()
        },
    )
    .await;
    let router = test_router(local.clone());
    let response = get(&router, "/engines").await;
    assert_eq!(response.headers()["cache-control"], "no-store");
    let pool: crate::contract::EnginePoolLoad =
        serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(pool.engines.len(), 3);
    let uuids: std::collections::HashSet<_> =
        pool.engines.iter().map(|engine| engine.uuid).collect();
    assert_eq!(uuids.len(), 3);
    assert!(uuids.iter().all(|uuid| uuid.get_version_num() == 4));
    let id = pool.engines[0].uuid;
    assert_eq!(
        pool.engines[0].kind,
        crate::contract::EngineKind::DataFusion
    );
    assert!(pool.engines[0].accepting_queries);
    let cursor = post(
        &router,
        "/v1/query",
        query("SELECT * FROM generate_series(1, 100)"),
    )
    .await;
    assert_eq!(cursor.status(), StatusCode::ACCEPTED);
    let cursor: Value = serde_json::from_slice(&body(cursor).await).unwrap();
    let detail = get(&router, &format!("/engines/{id}")).await;
    let detail: crate::contract::EngineLoad = serde_json::from_slice(&body(detail).await).unwrap();
    assert_eq!(detail.uuid, id);
    assert_eq!(detail.active_queries, 1);
    assert_eq!(detail.concurrency_limit, 1);
    assert!(detail.buffered_result_bytes > 0);
    assert!(!detail.accepting_queries);
    body(get(&router, cursor["cursor_url"].as_str().unwrap()).await).await;
    local.pool.wait_for_idle().await;
    let detail = get(&router, &format!("/v1/engines/{id}")).await;
    let detail: crate::contract::EngineLoad = serde_json::from_slice(&body(detail).await).unwrap();
    assert_eq!(detail.active_queries, 0);
    assert_eq!(detail.buffered_result_bytes, 0);
    assert!(detail.accepting_queries);
    local.start_draining();
    let response = get(&router, "/v1/engines").await;
    let pool: crate::contract::EnginePoolLoad =
        serde_json::from_slice(&body(response).await).unwrap();
    assert!(pool.draining);
    assert!(pool.engines.iter().all(|engine| !engine.accepting_queries));
    assert_eq!(
        get(&router, "/engines/bad-id").await.status(),
        StatusCode::BAD_REQUEST
    );
    let replacement = test_router(app(Policy::RoundRobin).await);
    assert_eq!(
        get(&replacement, &format!("/engines/{id}")).await.status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn shared_sampler_publishes_completed_and_cancelled_execution_metrics() {
    let app = configured_app(1, Policy::RoundRobin, AdmissionConfig::default()).await;
    let mut first = app.snapshots.clone();
    let second = app.snapshots.clone();
    let mut stream = app
        .pool
        .execute(
            serde_json::from_value(query("SELECT 42")).unwrap(),
            "http",
            QueryClient::default(),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
    assert!(stream.next().await.is_none());
    let completed = tokio::time::timeout(
        Duration::from_secs(1),
        first.wait_for(|snapshot| {
            let snapshot: Value = serde_json::from_str(snapshot).unwrap();
            snapshot["workload"]["counters"]["completed"] == 1
                && snapshot["engines"][0]["active_queries"] == 0
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .clone();
    assert_eq!(
        serde_json::from_str::<Value>(&completed).unwrap()["workload"]["counters"]["completed_rows"],
        1
    );
    assert!(Arc::ptr_eq(&completed, &second.borrow()));

    let stream = app
        .pool
        .execute(
            serde_json::from_value(query("SELECT 43")).unwrap(),
            "http",
            QueryClient::default(),
            Default::default(),
        )
        .await
        .unwrap();
    drop(stream);
    let cancelled = tokio::time::timeout(
        Duration::from_secs(1),
        first.wait_for(|snapshot| {
            let snapshot: Value = serde_json::from_str(snapshot).unwrap();
            snapshot["workload"]["counters"]["cancelled"] == 1
                && snapshot["engines"][0]["active_queries"] == 0
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .clone();
    assert_eq!(
        serde_json::from_str::<Value>(&cancelled).unwrap()["workload"]["counters"]["completed"],
        1
    );
}

async fn app(policy: Policy) -> Arc<LocalBackend> {
    configured_app(3, policy, AdmissionConfig::default()).await
}

async fn cached_app(config: super::QueryCacheConfig) -> Arc<LocalBackend> {
    let budget = crate::limits::ResultBudget::new(Default::default()).unwrap();
    let cache = super::query_cache::QueryCache::new(config, &budget)
        .await
        .unwrap();
    Arc::new(LocalBackend::with_pool_cache(
        EnginePool::new(
            uuid::Uuid::new_v4(),
            1,
            Policy::RoundRobin,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            AdmissionConfig {
                enabled: false,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        Cursors::new(Duration::from_secs(60), 16),
        2,
        1024 * 1024,
        budget,
        cache,
    ))
}

#[tokio::test]
async fn exact_query_cache_is_shared_across_transports_and_bypass_preserves_entry() {
    let app = cached_app(Default::default()).await;
    let router = test_router(app.clone());
    let sql = "SELECT 42 AS n";
    // No TTL means a miss executes but never fills the cache.
    for _ in 0..2 {
        let response = post(&router, "/v1/query", query(sql)).await;
        assert_eq!(response.headers()["x-probe-cache-hit"], "false");
        assert_eq!(response.headers()["x-probe-cache-status"], "not_requested");
        body(response).await;
    }
    let mut submitted = query(sql);
    submitted["cache"] = json!({"ttl_seconds": 5});
    let response = post(&router, "/v1/query", submitted).await;
    let source_id = response.headers()["x-probe-query-id"].clone();
    assert_eq!(response.headers()["x-probe-cache-hit"], "false");
    assert_eq!(response.headers()["x-probe-cache-status"], "stored");
    let populated: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(
        populated["cache"],
        json!({"status":"stored","reason":null,"requested_ttl_seconds":5})
    );
    let before = app.pool.status().workload.unwrap().counters.submitted;
    let response = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(response.headers()["x-probe-cache-hit"], "true");
    assert_ne!(response.headers()["x-probe-query-id"], source_id);
    assert!(response.headers().get("x-probe-engine-id").is_none());
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["engine_id"], Value::Null);
    assert_eq!(result["cache_hit"], true);
    assert_eq!(result["cache"]["status"], "hit");
    assert_eq!(result["rows"], json!([{"n":42}]));
    assert_eq!(
        app.pool.status().workload.unwrap().counters.submitted,
        before
    );
    let gql = post(&router, "/graphql", json!({"query": "{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 42 AS n\") { cacheHit cache { status reason requestedTtlSeconds } engineId rows } }"})).await;
    let result: Value = serde_json::from_slice(&body(gql).await).unwrap();
    assert_eq!(result["data"]["sql"]["cacheHit"], true, "{result}");
    assert_eq!(result["data"]["sql"]["engineId"], Value::Null);
    assert_eq!(result["data"]["sql"]["cache"]["status"], "hit");
    let flight = Flight::new(app.clone());
    let info = flight
        .get_flight_info(tonic::Request::new(FlightDescriptor::new_cmd(
            query(sql).to_string(),
        )))
        .await
        .unwrap();
    assert_eq!(info.metadata().get("x-probe-cache-hit").unwrap(), "true");
    assert_eq!(info.metadata().get("x-probe-cache-status").unwrap(), "hit");
    let ticket = info.into_inner().endpoint[0].ticket.clone().unwrap();
    let stream = flight.do_get(tonic::Request::new(ticket)).await.unwrap();
    assert_eq!(stream.metadata().get("x-probe-cache-hit").unwrap(), "true");
    let batches: Vec<_> = FlightRecordBatchStream::new_from_flight_data(
        stream.into_inner().map_err(FlightError::from),
    )
    .try_collect()
    .await
    .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let mut bypass = query(sql);
    bypass["cache"] = json!({"bypass":true, "ttl_seconds":5});
    let response = post(&router, "/v1/query", bypass).await;
    assert_eq!(response.headers()["x-probe-cache-hit"], "false");
    assert_eq!(response.headers()["x-probe-cache-status"], "bypassed");
    body(response).await;
    let response = post(&router, "/v1/query", query("SELECT 42  AS n")).await;
    assert_eq!(response.headers()["x-probe-cache-hit"], "false");
    body(response).await;
    let response = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(response.headers()["x-probe-cache-hit"], "true");
    body(response).await;
}

#[tokio::test]
async fn cache_waits_for_cursor_completion_and_reaps_expired_results() {
    let app = cached_app(Default::default()).await;
    let router = test_router(app.clone());
    let sql = "SELECT n FROM generate_series(1, 10) AS t(n)";
    let mut submitted = query(sql);
    submitted["cache"] = json!({"ttl_seconds":1});
    let response = post(&router, "/v1/query", submitted).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let ticket: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(app.query_cache.as_ref().unwrap().snapshot()["inserted"], 0);
    let response = get(&router, ticket["cursor_url"].as_str().unwrap()).await;
    let original = body(response).await;
    assert_eq!(app.query_cache.as_ref().unwrap().snapshot()["inserted"], 1);
    let cached = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(cached.status(), StatusCode::ACCEPTED);
    assert_eq!(cached.headers()["x-probe-cache-hit"], "true");
    let ticket: Value = serde_json::from_slice(&body(cached).await).unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    app.maintain();
    assert_eq!(app.query_cache.as_ref().unwrap().snapshot()["expired"], 1);
    let replay = get(&router, ticket["cursor_url"].as_str().unwrap()).await;
    assert_eq!(replay.headers()["x-probe-cache-hit"], "true");
    assert_eq!(body(replay).await, original);
    let response = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(response.headers()["x-probe-cache-hit"], "false");
    let ticket: Value = serde_json::from_slice(&body(response).await).unwrap();
    body(get(&router, ticket["cursor_url"].as_str().unwrap()).await).await;
}

#[tokio::test]
async fn oversized_cache_capture_does_not_fail_the_query() {
    let app = cached_app(super::QueryCacheConfig {
        max_entry_bytes: 512,
        ..Default::default()
    })
    .await;
    let router = test_router(app.clone());
    let sql = "SELECT repeat('x', 2048) AS payload";
    let mut submitted = query(sql);
    submitted["cache"] = json!({"ttl_seconds":5});
    let response = post(&router, "/v1/query", submitted).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-probe-cache-status"], "rejected");
    assert_eq!(
        response.headers()["x-probe-cache-rejection-reason"],
        "entry_too_large"
    );
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["cache"]["reason"], "entry_too_large");
    assert_eq!(app.query_cache.as_ref().unwrap().snapshot()["inserted"], 0);
    let response = post(&router, "/v1/query", query(sql)).await;
    assert_eq!(response.headers()["x-probe-cache-hit"], "false");
    body(response).await;
}

#[tokio::test]
async fn cache_capacity_rejection_is_reported_without_interrupting_cursor() {
    let app = cached_app(super::QueryCacheConfig {
        memory_bytes: 256 * 1024,
        max_entry_bytes: 128 * 1024,
        ..Default::default()
    })
    .await;
    let router = test_router(app.clone());
    let mut submitted = query("SELECT n FROM generate_series(1, 50000) AS t(n)");
    submitted["cache"] = json!({"ttl_seconds":300});
    submitted["response_type"] = json!("arrow");
    let response = post(&router, "/v1/query", submitted).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(response.headers()["x-probe-cache-status"], "pending");
    let ticket: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(ticket["cache"]["status"], "pending");
    let id = ticket["query_id"].as_str().unwrap();
    let path = format!("/v1/queries/{id}");
    let pending: Value = serde_json::from_slice(&body(get(&router, &path).await).await).unwrap();
    assert_eq!(pending["cache"]["status"], "pending");
    let response = get(&router, ticket["cursor_url"].as_str().unwrap()).await;
    let bytes = body(response).await;
    let rows: usize = StreamReader::try_new(Cursor::new(bytes), None)
        .unwrap()
        .map(|batch| batch.unwrap().num_rows())
        .sum();
    assert_eq!(rows, 50000);
    let result: Value = serde_json::from_slice(&body(get(&router, &path).await).await).unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["delivery_status"], "completed");
    assert_eq!(
        result["cache"],
        json!({"status":"rejected","reason":"capacity_exhausted","requested_ttl_seconds":300})
    );
    assert!(result.get("sql").is_none());
    let detail: Value =
        serde_json::from_slice(&body(get(&router, &format!("/v1/admin/queries/{id}")).await).await)
            .unwrap();
    assert_eq!(detail["query"]["cache"], result["cache"]);
    assert_eq!(app.query_cache.as_ref().unwrap().snapshot()["inserted"], 0);
}

#[tokio::test]
async fn cache_outcome_reports_disabled_schema_only_and_cancelled_capture() {
    let disabled = cached_app(super::QueryCacheConfig {
        memory_bytes: 0,
        ..Default::default()
    })
    .await;
    let router = test_router(disabled);
    let mut submitted = query("SELECT 42 AS n");
    submitted["cache"] = json!({"ttl_seconds":300});
    let response = post(&router, "/v1/query", submitted).await;
    assert_eq!(response.status(), StatusCode::OK);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["rows"], json!([{"n":42}]));
    assert_eq!(result["cache"]["reason"], "disabled");

    let router = test_router(cached_app(Default::default()).await);
    let response = post(&router, "/graphql", json!({"query":"{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 42\", cache: {ttlSeconds: 300}) { queryId cache { status reason requestedTtlSeconds } } }"})).await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(
        result["data"]["sql"]["cache"],
        json!({"status":"rejected","reason":"schema_only","requestedTtlSeconds":300}),
        "{result}"
    );

    let mut submitted = query("SELECT n FROM generate_series(1, 50000) AS t(n)");
    submitted["cache"] = json!({"ttl_seconds":300});
    let response = post(&router, "/v1/query", submitted).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let id = result["query_id"].as_str().unwrap();
    assert_eq!(
        post(
            &router,
            &format!("/v1/admin/queries/{id}/cancel"),
            json!(null)
        )
        .await
        .status(),
        StatusCode::ACCEPTED
    );
    let status: Value =
        serde_json::from_slice(&body(get(&router, &format!("/v1/queries/{id}")).await).await)
            .unwrap();
    assert_eq!(status["cache"]["status"], "rejected");
    assert_eq!(status["cache"]["reason"], "cancelled");
}

async fn configured_app(
    size: usize,
    policy: Policy,
    admission: AdmissionConfig,
) -> Arc<LocalBackend> {
    Arc::new(LocalBackend::with_pool(
        EnginePool::new(
            uuid::Uuid::new_v4(),
            size,
            policy,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            admission,
        )
        .await
        .unwrap(),
        Cursors::new(Duration::from_secs(60), 16),
        2,
        1024 * 1024,
    ))
}

#[tokio::test]
async fn execution_deadline_releases_engine_and_maps_protocol_errors() {
    let app = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            query_limits: QueryLimits {
                execution: Duration::from_nanos(1),
                ..QueryLimits::default()
            },
            ..AdmissionConfig::default()
        },
    )
    .await;
    let router = test_router(app.clone());
    let response = post(&router, "/v1/query", query("SELECT 42")).await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    let response = post(&router, "/graphql", json!({
        "query": "{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 42\") { rows } }"
    })).await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(
        result["errors"][0]["extensions"]["code"],
        "DEADLINE_EXCEEDED"
    );
    let status = Flight::new(app.clone())
        .get_flight_info(tonic::Request::new(FlightDescriptor::new_cmd(
            query("SELECT 42").to_string(),
        )))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    tokio::time::timeout(Duration::from_secs(1), app.pool.wait_for_idle())
        .await
        .unwrap();
}

#[tokio::test]
async fn idle_stream_releases_slot_without_consumer_polling_and_cursor_uses_its_own_ttl() {
    let app = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            query_limits: QueryLimits {
                stream_idle: Duration::from_millis(75),
                ..QueryLimits::default()
            },
            ..AdmissionConfig::default()
        },
    )
    .await;
    let mut stream = app
        .pool
        .execute(
            serde_json::from_value::<QueryRequest>(query("SELECT 42")).unwrap(),
            "http",
            QueryClient::default(),
            Default::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), app.pool.wait_for_idle())
        .await
        .unwrap();
    assert_eq!(
        stream
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .downcast_ref::<QueryStopped>(),
        Some(&QueryStopped::StreamIdle)
    );
    let cursor = post(
        &test_router(app.clone()),
        "/v1/query",
        query("SELECT n FROM generate_series(1, 3) AS t(n)"),
    )
    .await;
    assert_eq!(cursor.status(), StatusCode::ACCEPTED);
    let result: Value = serde_json::from_slice(&body(cursor).await).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(150), app.pool.wait_for_idle())
            .await
            .is_err()
    );
    let router = test_router(app.clone());
    let snapshot: Value =
        serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
    let query = &snapshot["traffic"]["recent"][0];
    assert_eq!(query["slot"]["phase"], "cursor_wait");
    assert!(query["slot"]["cursor_wait_ms"].as_u64().unwrap() >= 120);
    assert_eq!(
        snapshot["traffic"]["recent"][1]["stop_reason"],
        "stream_idle"
    );
    let query_id = query["id"].as_str().unwrap();
    let response = get(
        &test_router(app.clone()),
        result["cursor_url"].as_str().unwrap(),
    )
    .await;
    assert_eq!(
        body(response)
            .await
            .split(|byte| *byte == b'\n')
            .filter(|row| !row.is_empty())
            .count(),
        3
    );
    tokio::time::timeout(Duration::from_secs(1), app.pool.wait_for_idle())
        .await
        .unwrap();
    let detail: Value = serde_json::from_slice(
        &body(get(&router, &format!("/v1/admin/queries/{query_id}")).await).await,
    )
    .unwrap();
    assert_eq!(detail["query"]["status"], "completed");
    assert!(detail["query"]["slot"]["phase"].is_null());
    assert!(detail["query"]["slot"]["cursor_wait_ms"].as_u64().unwrap() >= 120);
}

#[tokio::test]
async fn drain_rejects_queued_and_new_queries_and_allows_admitted_streams_to_finish() {
    let app = configured_app(
        1,
        Policy::RoundRobin,
        AdmissionConfig {
            concurrency_per_engine: 1,
            ..AdmissionConfig::default()
        },
    )
    .await;
    let router = test_router(app.clone());
    let cursor = post(
        &router,
        "/v1/query",
        query("SELECT n FROM generate_series(1, 3) AS t(n)"),
    )
    .await;
    let result: Value = serde_json::from_slice(&body(cursor).await).unwrap();
    let waiting_router = router.clone();
    let queued =
        tokio::spawn(async move { post(&waiting_router, "/v1/query", query("SELECT 42")).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let state: Value =
                serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
            if state["admission"]["queued"] == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    app.pool.start_draining();
    assert_eq!(
        get(&router, "/health").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        queued.await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        post(&router, "/v1/query", query("SELECT 42"))
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let response = get(&router, result["cursor_url"].as_str().unwrap()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!body(response).await.is_empty());
    tokio::time::timeout(Duration::from_secs(1), app.pool.wait_for_idle())
        .await
        .unwrap();

    let app = configured_app(1, Policy::RoundRobin, AdmissionConfig::default()).await;
    let mut stream = app
        .pool
        .execute(
            serde_json::from_value::<QueryRequest>(query("SELECT 42")).unwrap(),
            "http",
            QueryClient::default(),
            Default::default(),
        )
        .await
        .unwrap();
    app.pool.start_draining();
    app.pool.cancel_running();
    tokio::time::timeout(Duration::from_secs(1), app.pool.wait_for_idle())
        .await
        .unwrap();
    assert_eq!(
        stream
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .downcast_ref::<QueryStopped>(),
        Some(&QueryStopped::Shutdown)
    );
}

fn query(sql: &str) -> Value {
    json!({"catalog":"local", "database":"public", "sql":sql})
}

async fn post(router: &Router, path: &str, value: Value) -> axum::response::Response {
    router
        .clone()
        .oneshot(
            Request::post(path)
                .header("content-type", "application/json")
                .body(Body::from(value.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn get(router: &Router, url: &str) -> axum::response::Response {
    router
        .clone()
        .oneshot(Request::get(url).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn body(response: axum::response::Response) -> bytes::Bytes {
    to_bytes(response.into_body(), 1024 * 1024).await.unwrap()
}

#[tokio::test]
async fn console_only_advertises_enabled_grafana() {
    for invalid in [
        "",
        "/grafana",
        "javascript:alert(1)",
        "https://user:secret@grafana.example",
    ] {
        assert!(AdminConfig::new(true, invalid).is_err());
    }
    let url = "https://grafana.example/grafana/d/probe?orgId=1";
    for enabled in [false, true] {
        let app = app(Policy::RoundRobin).await;
        let router = Ingress::new(
            app.clone(),
            app.clone(),
            app,
            AdminConfig::new(enabled, url).unwrap(),
        )
        .http_router();
        let response = get(&router, "/v1/admin/config").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let config: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(config, json!({ "grafana_url": enabled.then_some(url) }));
    }
}

#[tokio::test]
async fn catalog_management_persists_and_updates_all_engines() {
    use axum::{Json, extract::State, response::IntoResponse, routing::get as route_get};
    use iceberg::{
        TableCreation,
        spec::{Schema, TableMetadataBuilder},
    };
    use std::sync::Mutex;

    let schema = json!({
        "type": "struct", "schema-id": 0,
        "fields": [{"id": 1, "name": "event_id", "required": true, "type": "long"}]
    });
    let metadata = TableMetadataBuilder::from_table_creation(
        TableCreation::builder()
            .name("events".into())
            .location("file:///tmp/probe-catalog-test/events".into())
            .schema(serde_json::from_value::<Schema>(schema.clone()).unwrap())
            .build(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let load_table = json!({
        "metadata-location": "file:///tmp/probe-catalog-test/events/metadata/00000.metadata.json",
        "metadata": metadata
    });
    #[derive(Default)]
    struct Fixture {
        database: bool,
        tables: Vec<String>,
        table_response: Value,
        list_table_calls: usize,
        fail_load: bool,
    }
    let fixture = Arc::new(Mutex::new(Fixture {
        table_response: load_table,
        ..Default::default()
    }));
    let iceberg = Router::new()
        .route(
            "/v1/config",
            route_get(|| async { Json(json!({"defaults": {}, "overrides": {}})) }),
        )
        .route(
            "/v1/namespaces",
            route_get(|State(state): State<Arc<Mutex<Fixture>>>| async move {
                let namespaces = if state.lock().unwrap().database {
                    vec![vec!["analytics"]]
                } else {
                    Vec::new()
                };
                Json(json!({"namespaces": namespaces}))
            })
            .post(
                |State(state): State<Arc<Mutex<Fixture>>>, Json(request): Json<Value>| async move {
                    assert_eq!(request["namespace"], json!(["analytics"]));
                    let mut state = state.lock().unwrap();
                    if state.database {
                        return StatusCode::CONFLICT.into_response();
                    }
                    state.database = true;
                    Json(json!({"namespace": ["analytics"], "properties": request.get("properties").cloned().unwrap_or_else(|| json!({}))}))
                        .into_response()
                },
            ),
        )
        .route(
            "/v1/namespaces/analytics/tables",
            route_get(|State(state): State<Arc<Mutex<Fixture>>>| async move {
                let mut state = state.lock().unwrap();
                state.list_table_calls += 1;
                if !state.database {
                    return StatusCode::NOT_FOUND.into_response();
                }
                let identifiers: Vec<_> = state
                    .tables
                    .iter()
                    .map(|name| json!({"namespace": ["analytics"], "name": name}))
                    .collect();
                Json(json!({"identifiers": identifiers})).into_response()
            })
            .post(
                |State(state): State<Arc<Mutex<Fixture>>>, Json(request): Json<Value>| async move {
                    assert_eq!(request["name"], "events");
                    assert_eq!(request["schema"]["fields"][0]["name"], "event_id");
                    let mut state = state.lock().unwrap();
                    if state.tables.iter().any(|name| name == "events") {
                        return StatusCode::CONFLICT.into_response();
                    }
                    state.tables.push("events".into());
                    Json(state.table_response.clone()).into_response()
                },
            ),
        )
        .route(
            "/v1/namespaces/analytics/register",
            axum::routing::post(
                |State(state): State<Arc<Mutex<Fixture>>>, Json(request): Json<Value>| async move {
                    assert_eq!(request["name"], "imported");
                    assert_eq!(
                        request["metadata-location"],
                        "file:///tmp/probe-catalog-test/events/metadata/00000.metadata.json"
                    );
                    let mut state = state.lock().unwrap();
                    state.tables.push("imported".into());
                    Json(state.table_response.clone())
                },
            ),
        )
        .route(
            "/v1/namespaces/analytics/tables/events",
            route_get(|State(state): State<Arc<Mutex<Fixture>>>| async move {
                let fail = state.lock().unwrap().fail_load;
                if fail {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Json(state.lock().unwrap().table_response.clone())
            }),
        )
        .with_state(fixture.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, iceberg).await.unwrap() });

    let registry =
        std::env::temp_dir().join(format!("probe-catalog-test-{}.json", uuid::Uuid::new_v4()));
    let config = |name: &str| json!({"name": name, "kind": "rest", "properties": {"uri": uri}});
    let boot = || vec![serde_json::from_value(config("boot")).unwrap()];
    let make_app = || async {
        Arc::new(LocalBackend::with_pool(
            EnginePool::new(
                uuid::Uuid::new_v4(),
                3,
                Policy::RoundRobin,
                Catalogs::test_config_with_circuit(
                    boot(),
                    registry.clone(),
                    super::CatalogCircuitConfig {
                        failure_threshold: 1,
                        cooldown: Duration::from_millis(500),
                        call_timeout: Duration::from_millis(250),
                        ..Default::default()
                    },
                )
                .unwrap(),
                DataFusionConfig::default(),
                AdmissionConfig::default(),
            )
            .await
            .unwrap(),
            Cursors::new(Duration::from_secs(60), 16),
            100,
            1024 * 1024,
        ))
    };
    let app = make_app().await;
    let router = test_router(app.clone());
    let initial: Value =
        serde_json::from_slice(&body(get(&router, "/v1/catalogs").await).await).unwrap();
    assert_eq!(initial["catalogs"][0]["source"], "builtin");
    assert_eq!(initial["catalogs"][1]["name"], "boot");
    assert_eq!(initial["catalogs"][1]["kind"], "rest");
    assert_eq!(initial["catalogs"][1]["source"], "boot");
    assert_eq!(initial["catalogs"][1]["circuit"]["state"], "closed");

    let (first, duplicate) = tokio::join!(
        post(&router, "/v1/catalogs", config("lake")),
        post(&router, "/v1/catalogs", config("lake"))
    );
    let mut statuses = [first.status(), duplicate.status()];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::CREATED, StatusCode::CONFLICT]);
    assert_eq!(
        post(&router, "/v1/catalogs", config("second"))
            .await
            .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        post(&router, "/v1/catalogs", config("local"))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        post(&router, "/v1/catalogs", config("boot")).await.status(),
        StatusCode::CONFLICT
    );
    let databases = "/v1/catalogs/lake/databases";
    let tables_path = "/v1/catalogs/lake/databases/analytics/tables";
    assert_eq!(
        post(&router, databases, json!({"name": "analytics"}))
            .await
            .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        post(&router, databases, json!({"name": "analytics"}))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        post(
            &router,
            "/v1/catalogs/local/databases",
            json!({"name": "analytics"})
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        post(
            &router,
            "/v1/catalogs/missing/databases",
            json!({"name": "analytics"})
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        post(
            &router,
            tables_path,
            json!({"name":"events", "schema":schema})
        )
        .await
        .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        post(
            &router,
            tables_path,
            json!({"name":"events", "schema":schema})
        )
        .await
        .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(post(&router, tables_path, json!({"name":"imported", "metadata_location":"file:///tmp/probe-catalog-test/events/metadata/00000.metadata.json"})).await.status(), StatusCode::CREATED);
    let databases: Value =
        serde_json::from_slice(&body(get(&router, databases).await).await).unwrap();
    assert_eq!(databases["databases"], json!(["analytics"]));
    let tables: Value =
        serde_json::from_slice(&body(get(&router, tables_path).await).await).unwrap();
    assert_eq!(tables["tables"], json!(["events", "imported"]));

    let list_calls = fixture.lock().unwrap().list_table_calls;
    for _ in 0..3 {
        let response = post(&router, "/v1/query", json!({"catalog": "lake", "database": "analytics", "sql": "SELECT count(*) AS n FROM events"})).await;
        let status = response.status();
        let bytes = body(response).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        let result: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(result["rows"], json!([{"n": 0}]));
    }
    assert_eq!(fixture.lock().unwrap().list_table_calls, list_calls);
    let loads = serde_json::to_value(app.pool.loads()).unwrap();
    assert!(
        loads
            .as_array()
            .unwrap()
            .iter()
            .all(|engine| engine["total_queries"] == 1)
    );
    fixture.lock().unwrap().fail_load = true;
    let query = json!({"catalog": "lake", "database": "analytics", "sql": "SELECT count(*) AS n FROM events"});
    let first_failure = post(&router, "/v1/query", query.clone()).await;
    let failure_status = first_failure.status();
    let failure_body = body(first_failure).await;
    assert_eq!(
        failure_status,
        StatusCode::GATEWAY_TIMEOUT,
        "{}",
        String::from_utf8_lossy(&failure_body)
    );
    let total_queries = || {
        app.pool
            .loads()
            .iter()
            .map(|engine| engine.total_queries)
            .sum::<u64>()
    };
    let before_rejection = total_queries();
    let before_workload = app.pool.status().workload.unwrap().counters;
    assert_eq!(
        post(&router, "/v1/query", query.clone()).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(total_queries(), before_rejection);
    let after_workload = app.pool.status().workload.unwrap().counters;
    assert_eq!(
        after_workload.catalog_unavailable_rejected - before_workload.catalog_unavailable_rejected,
        1
    );
    assert_eq!(
        after_workload.unavailable_rejected - before_workload.unavailable_rejected,
        1
    );
    assert_eq!(
        after_workload.capacity_rejected,
        before_workload.capacity_rejected
    );
    let listed: Value =
        serde_json::from_slice(&body(get(&router, "/v1/catalogs").await).await).unwrap();
    let lake = listed["catalogs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|catalog| catalog["name"] == "lake")
        .unwrap();
    assert_eq!(lake["circuit"]["state"], "open");
    assert_eq!(
        post(
            &router,
            "/v1/query",
            json!({"catalog": "local", "database": "public", "sql": "SELECT 1"})
        )
        .await
        .status(),
        StatusCode::OK
    );
    fixture.lock().unwrap().fail_load = false;
    assert_eq!(post(&router, "/v1/query", json!({"catalog": "second", "database": "analytics", "sql": "SELECT count(*) FROM events"})).await.status(), StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(525)).await;
    assert_eq!(
        post(&router, "/v1/query", query).await.status(),
        StatusCode::OK
    );
    drop(router);
    drop(app);
    let restarted = test_router(make_app().await);
    let catalogs: Value =
        serde_json::from_slice(&body(get(&restarted, "/v1/catalogs").await).await).unwrap();
    assert_eq!(catalogs["catalogs"][2]["name"], "lake");
    assert_eq!(catalogs["catalogs"][3]["name"], "second");
    for index in [2, 3] {
        assert_eq!(catalogs["catalogs"][index]["kind"], "rest");
        assert_eq!(catalogs["catalogs"][index]["source"], "runtime");
        assert_eq!(catalogs["catalogs"][index]["circuit"]["state"], "closed");
    }
    let restored: Value =
        serde_json::from_slice(&body(get(&restarted, tables_path).await).await).unwrap();
    assert_eq!(restored["tables"], json!(["events", "imported"]));
    for (catalog, status) in [
        ("boot", StatusCode::BAD_REQUEST),
        ("missing", StatusCode::NOT_FOUND),
        ("lake", StatusCode::NO_CONTENT),
    ] {
        let request = Request::builder()
            .method("DELETE")
            .uri(format!("/v1/catalogs/{catalog}"))
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            restarted.clone().oneshot(request).await.unwrap().status(),
            status
        );
    }
    let restored = test_router(make_app().await);
    let catalogs: Value =
        serde_json::from_slice(&body(get(&restored, "/v1/catalogs").await).await).unwrap();
    assert_eq!(catalogs["catalogs"].as_array().unwrap().len(), 3);
    assert_eq!(
        get(&restored, tables_path).await.status(),
        StatusCode::NOT_FOUND
    );
    std::fs::remove_file(registry).unwrap();
    server.abort();
}

#[tokio::test]
async fn bounded_admission_rejects_overflow_and_releases_on_cancel() {
    let app = Arc::new(LocalBackend::with_pool(
        EnginePool::new(
            uuid::Uuid::new_v4(),
            1,
            Policy::RoundRobin,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            AdmissionConfig {
                concurrency_per_engine: 1,
                queue_capacity: 1,
                ..AdmissionConfig::default()
            },
        )
        .await
        .unwrap(),
        Cursors::new(Duration::from_secs(60), 16),
        2,
        1024 * 1024,
    ));
    let router = test_router(app);
    let response = post(
        &router,
        "/v1/query",
        query("SELECT * FROM generate_series(1, 3)"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let url = result["cursor_url"].as_str().unwrap();

    let queued_router = router.clone();
    let queued =
        tokio::spawn(
            async move { post(&queued_router, "/v1/query", query("SELECT 2 AS n")).await },
        );
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let load: Value =
                serde_json::from_slice(&body(get(&router, "/v1/engines").await).await).unwrap();
            if load["admission"]["queued"] == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        post(&router, "/v1/query", query("SELECT 3 AS n"))
            .await
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    queued.abort();
    assert!(queued.await.unwrap_err().is_cancelled());

    let queued_router = router.clone();
    let queued =
        tokio::spawn(
            async move { post(&queued_router, "/v1/query", query("SELECT 4 AS n")).await },
        );
    body(get(&router, url).await).await;
    let response = tokio::time::timeout(Duration::from_secs(3), queued)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let load: Value =
        serde_json::from_slice(&body(get(&router, "/v1/engines").await).await).unwrap();
    assert_eq!(load["admission"]["queued"], 0);
    assert_eq!(load["admission"]["rejected"], 1);
    assert_eq!(load["engines"][0]["active_queries"], 0);
}

#[tokio::test]
async fn admission_toggle_and_saturation_policies() {
    for (enabled, saturation_policy) in [
        (false, SaturationPolicy::Reject),
        (true, SaturationPolicy::Reject),
        (true, SaturationPolicy::QueueWithDeadline),
    ] {
        let pool = EnginePool::new(
            uuid::Uuid::new_v4(),
            1,
            Policy::LeastUsed,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            AdmissionConfig {
                enabled,
                concurrency_per_engine: 1,
                saturation_policy,
                queue_deadline: Duration::from_millis(20),
                ..AdmissionConfig::default()
            },
        )
        .await
        .unwrap();
        let first = pool
            .execute(
                serde_json::from_value(query("SELECT 1")).unwrap(),
                "http",
                QueryClient::default(),
                Default::default(),
            )
            .await
            .unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            pool.execute(
                serde_json::from_value(query("SELECT 2")).unwrap(),
                "http",
                QueryClient::default(),
                Default::default(),
            ),
        )
        .await
        .unwrap();
        if !enabled {
            assert!(result.is_ok());
        } else {
            let error = result.err().expect("saturated engine must reject");
            let reason = error.downcast_ref::<AdmissionRejected>().unwrap();
            match saturation_policy {
                SaturationPolicy::Reject => assert!(matches!(reason, AdmissionRejected::Saturated)),
                SaturationPolicy::QueueWithDeadline => {
                    assert!(matches!(reason, AdmissionRejected::Deadline))
                }
                SaturationPolicy::Queue => unreachable!(),
            }
        }
        drop(first);
    }
}

#[tokio::test]
async fn graphql_subscription_streams_batches_and_rejects_writes() {
    let router = test_router(app(Policy::RoundRobin).await);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_router = router.clone();
    let server = tokio::spawn(async move { axum::serve(listener, server_router).await.unwrap() });

    tokio::time::timeout(Duration::from_secs(15), async {
        let mut request = format!("ws://{address}/graphql").into_client_request().unwrap();
        request.headers_mut().insert("sec-websocket-protocol", "graphql-transport-ws".parse().unwrap());
        request.headers_mut().insert("x-probe-client-id", "subscription-test".parse().unwrap());
        let (mut socket, upgrade) = connect_async(request).await.unwrap();
        assert_eq!(upgrade.headers()["sec-websocket-protocol"], "graphql-transport-ws");
        socket.send(Message::Text(json!({"type":"connection_init"}).to_string().into())).await.unwrap();
        let ack: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(ack["type"], "connection_ack");

        let query = "subscription($sql: String!) { sqlBatches(catalog: \"local\", database: \"public\", sql: $sql) { ...Batch } } fragment Batch on ResultBatch { columns { name } rows }";
        let repeated = query.replace("{ ...Batch }", "{ ...Batch ...Batch }");
        socket.send(Message::Text(json!({"id":"invalid", "type":"subscribe", "payload":{"query":repeated,"variables":{"sql":"SELECT 42"}}}).to_string().into())).await.unwrap();
        let rejected: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert!(rejected["payload"]["errors"][0]["message"].as_str().unwrap().contains("fragment"), "{rejected}");
        let complete: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(complete["type"], "complete");
        assert_eq!(complete["id"], "invalid");
        socket.send(Message::Text(json!({"id":"read", "type":"subscribe", "payload":{"query":query,"variables":{"sql":"SELECT n FROM generate_series(1, 20000) AS t(n)"}}}).to_string().into())).await.unwrap();
        let mut batch_count = 0;
        let mut row_count = 0;
        loop {
            let message: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            if message["type"] == "complete" { break; }
            assert_eq!(message["type"], "next", "{message}");
            let batch = &message["payload"]["data"]["sqlBatches"];
            assert_eq!(batch["columns"][0]["name"], "n", "{message}");
            let rows = batch["rows"].as_array().unwrap();
            for row in rows {
                row_count += 1;
                assert_eq!(row["n"], row_count);
            }
            batch_count += 1;
        }
        assert!(batch_count > 1);
        assert_eq!(row_count, 20000);
        let admin: Value = serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
        let id = admin["traffic"]["recent"][0]["id"].as_str().unwrap();
        let detail: Value = serde_json::from_slice(&body(get(&router, &format!("/v1/admin/queries/{id}")).await).await).unwrap();
        assert_eq!(detail["client"]["client_id"], "subscription-test");
        assert_eq!(detail["query"]["delivery_channel"], "graphql_subscription");

        socket.send(Message::Text(json!({"id":"map", "type":"subscribe", "payload":{"query":query,"variables":{"sql":"SELECT MAP {1: {'foo': 1}} AS m"}}}).to_string().into())).await.unwrap();
        let message: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(message["type"], "next", "{message}");
        assert_eq!(message["payload"]["data"]["sqlBatches"]["rows"], json!([{"m":{"1":{"foo":1}}}]));
        let complete: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(complete["type"], "complete");
        assert_eq!(complete["id"], "map");

        socket.send(Message::Text(json!({"id":"empty", "type":"subscribe", "payload":{"query":query,"variables":{"sql":"SELECT 1 AS n WHERE false"}}}).to_string().into())).await.unwrap();
        let message: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(message["type"], "next", "{message}");
        assert_eq!(message["payload"]["data"]["sqlBatches"]["columns"][0]["name"], "n");
        assert_eq!(message["payload"]["data"]["sqlBatches"]["rows"], json!([]));
        let complete: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(complete["type"], "complete");
        assert_eq!(complete["id"], "empty");

        socket.send(Message::Text(json!({"id":"write", "type":"subscribe", "payload":{"query":query,"variables":{"sql":"CREATE TABLE forbidden AS SELECT 1"}}}).to_string().into())).await.unwrap();
        let rejected: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert!(rejected["payload"]["errors"][0]["message"].as_str().unwrap().contains("read-only"), "{rejected}");

        socket.send(Message::Text(json!({"id":"cancel", "type":"subscribe", "payload":{"query":query,"variables":{"sql":"SELECT n FROM generate_series(1, 10000000) AS t(n)"}}}).to_string().into())).await.unwrap();
        loop {
            let message: Value = serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            if message["id"] == "cancel" {
                assert_eq!(message["type"], "next", "{message}");
                break;
            }
        }
        let load: Value = serde_json::from_slice(&body(get(&router, "/v1/engines").await).await).unwrap();
        assert!(load["engines"].as_array().unwrap().iter().any(|engine| engine["active_queries"] == 1));
        socket.send(Message::Text(json!({"id":"cancel", "type":"complete"}).to_string().into())).await.unwrap();
        socket.close(None).await.unwrap();
        drop(socket);
        loop {
            let load: Value = serde_json::from_slice(&body(get(&router, "/v1/engines").await).await).unwrap();
            if load["engines"].as_array().unwrap().iter().all(|engine| engine["active_queries"] == 0) { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    server.abort();
}

#[tokio::test]
async fn query_inline_and_read_only() {
    let router = test_router(app(Policy::RoundRobin).await);
    let response = post(
        &router,
        "/v1/query",
        query("WITH x AS (SELECT 42 AS n) SELECT n FROM x"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["rows"], json!([{"n":42}]));
    for sql in [
        "CREATE TABLE bad AS SELECT 1",
        "SELECT 1; SELECT 2",
        "SET datafusion.execution.batch_size = 1",
        "INSERT INTO bad VALUES (1)",
        "COPY (SELECT 1) TO '/tmp/probe-test.csv'",
    ] {
        let response = post(&router, "/v1/query", query(sql)).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{sql}");
    }
}

#[tokio::test]
async fn live_flow_stream_reports_lifecycle_and_actual_delivery_path() {
    let app = app(Policy::RoundRobin).await;
    let router = test_router(app.clone());
    let response = get(&router, "/v1/admin/events").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut stream = response.into_body().into_data_stream();
    let initial = stream.next().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&initial).contains("event: snapshot"));

    // A fast inline query still emits every lifecycle transition.
    let response = router
        .clone()
        .oneshot(
            Request::post("/v1/query")
                .header("content-type", "application/json")
                .header("x-probe-client-id", "test-client")
                .header("user-agent", "probe-test-agent")
                .extension(axum::extract::ConnectInfo(
                    "127.0.0.1:12345".parse::<std::net::SocketAddr>().unwrap(),
                ))
                .body(Body::from(query("SELECT 42 AS n").to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    body(response).await;
    // An HTTP-issued cursor can deliver through Flight. Track the consuming
    // endpoint, not the transport that originally submitted the query.
    let response = post(
        &router,
        "/v1/query",
        query("SELECT n FROM generate_series(1, 20000) AS t(n)"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let flight = Flight::new(app);
    let ticket = Ticket::new(result["flight_ticket"].as_str().unwrap().to_owned());
    let response = flight
        .do_get(tonic::Request::new(ticket))
        .await
        .unwrap()
        .into_inner();
    let batches: Vec<_> =
        FlightRecordBatchStream::new_from_flight_data(response.map_err(FlightError::from))
            .try_collect()
            .await
            .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 20000);

    let events = tokio::time::timeout(Duration::from_secs(3), async {
        let mut events = Vec::new();
        let mut flight_rows = 0;
        loop {
            let chunk = stream.next().await.unwrap().unwrap();
            let text = String::from_utf8_lossy(&chunk);
            if !text.contains("event: activity") {
                continue;
            }
            let data = text
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap();
            let event: Value = serde_json::from_str(data).unwrap();
            if event["kind"] == "delivery" && event["channel"] == "flight" {
                flight_rows += event["rows"].as_u64().unwrap();
            }
            events.push(event);
            if flight_rows == 20000 {
                break events;
            }
        }
    })
    .await
    .unwrap();
    let first_id = events[0]["query"]["id"].clone();
    assert!(
        events
            .iter()
            .all(|event| event["query"].get("sql").is_none()
                && event["query"].get("input").is_none())
    );
    let detail: Value = serde_json::from_slice(
        &body(
            get(
                &router,
                &format!("/v1/admin/queries/{}", first_id.as_str().unwrap()),
            )
            .await,
        )
        .await,
    )
    .unwrap();
    assert_eq!(detail["sql"], "SELECT 42 AS n");
    assert_eq!(detail["client"]["client_id"], "test-client");
    assert_eq!(detail["client"]["user_agent"], "probe-test-agent");
    assert_eq!(detail["client"]["remote_addr"], "127.0.0.1:12345");
    assert_eq!(detail["query"]["delivered_rows"], 1);
    let mut statuses: Vec<_> = events
        .iter()
        .filter(|e| e["kind"] == "state" && e["query"]["id"] == first_id)
        .map(|e| e["query"]["status"].as_str().unwrap())
        .collect();
    statuses.dedup();
    assert_eq!(statuses, ["received", "planning", "streaming", "completed"]);
    let mut delivery_statuses: Vec<_> = events
        .iter()
        .filter(|e| e["kind"] == "state" && e["query"]["id"] == first_id)
        .map(|e| e["query"]["delivery_status"].as_str().unwrap())
        .collect();
    delivery_statuses.dedup();
    assert_eq!(
        delivery_statuses,
        ["not_started", "pending", "streaming", "completed"]
    );
    assert!(
        events
            .iter()
            .any(|e| e["kind"] == "delivery" && e["channel"] == "http" && e["rows"] == 1)
    );
    assert!(
        events
            .iter()
            .any(|e| e["kind"] == "state" && e["query"]["status"] == "awaiting_cursor")
    );
    assert!(events.iter().any(|e| e["kind"] == "delivery"
        && e["channel"] == "flight"
        && e["query"]["transport"] == "http"));
    let admin: Value =
        serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
    let delivery = admin["traffic"]["delivery"].as_array().unwrap();
    assert_eq!(
        delivery.iter().find(|d| d["channel"] == "http").unwrap()["rows"],
        1
    );
    assert_eq!(
        delivery.iter().find(|d| d["channel"] == "flight").unwrap()["rows"],
        20000
    );
}

#[tokio::test]
async fn direct_http_stream_reports_query_identity_and_cancels() {
    let router = test_router(app(Policy::RoundRobin).await);
    let submission = |sql: &str, format: &str| json!({"catalog":"local", "database":"public", "sql":sql, "response_type":format, "stream":true});
    let response = post(
        &router,
        "/v1/query",
        submission("SELECT n FROM generate_series(1, 20000) AS t(n)", "arrow"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "application/vnd.apache.arrow.stream"
    );
    let query_id = response.headers()["x-probe-query-id"]
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(response.headers()["x-probe-engine-id"], "0");
    let batches = StreamReader::try_new(Cursor::new(body(response).await), None).unwrap();
    let rows: usize = batches.map(|batch| batch.unwrap().num_rows()).sum();
    assert_eq!(rows, 20000);
    let admin: Value =
        serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
    assert_eq!(admin["pending_cursors"], 0);
    assert_eq!(admin["traffic"]["recent"][0]["id"], query_id);
    assert_eq!(admin["traffic"]["recent"][0]["status"], "completed");
    let response = post(
        &router,
        "/v1/query",
        submission("SELECT 42 AS answer", "ndjson"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-probe-engine-id"], "1");
    assert_eq!(body(response).await.as_ref(), b"{\"answer\":42}\n");
    assert_eq!(
        post(&router, "/v1/query", submission("SELECT 1", "json"))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );

    let response = post(
        &router,
        "/v1/query",
        submission(
            "SELECT n FROM generate_series(1, 10000000) AS t(n)",
            "arrow",
        ),
    )
    .await;
    let cancelled_id = response.headers()["x-probe-query-id"]
        .to_str()
        .unwrap()
        .to_owned();
    drop(response);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let admin: Value =
                serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
            if admin["engines"]
                .as_array()
                .unwrap()
                .iter()
                .all(|engine| engine["active_queries"] == 0)
            {
                assert_eq!(admin["traffic"]["recent"][0]["id"], cancelled_id);
                assert_eq!(admin["traffic"]["recent"][0]["status"], "cancelled");
                assert_eq!(
                    admin["traffic"]["recent"][0]["delivery_status"],
                    "interrupted"
                );
                let http = admin["traffic"]["delivery"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|item| item["channel"] == "http")
                    .unwrap();
                assert_eq!(http["interrupted"], 1);
                assert_eq!(admin["pending_cursors"], 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cursor_preserves_preview_batches_and_is_single_use() {
    let router = test_router(app(Policy::RoundRobin).await);
    let response = post(
        &router,
        "/v1/query",
        query("SELECT * FROM (VALUES (1), (2), (3)) AS t(n) ORDER BY n"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let url = result["cursor_url"].as_str().unwrap();
    let admin: Value =
        serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
    assert_eq!(admin["node_count"], 1);
    assert_eq!(admin["pending_cursors"], 1);
    assert_eq!(admin["traffic"]["submitted"], 1);
    assert_eq!(admin["traffic"]["recent"][0]["status"], "awaiting_cursor");
    assert_eq!(admin["traffic"]["recent"][0]["engine_id"], 0);
    let head = router
        .clone()
        .oneshot(
            Request::builder()
                .method("HEAD")
                .uri(url)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(head.headers()["allow"], "GET");
    assert!(body(head).await.is_empty());
    let admin: Value =
        serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
    assert_eq!(admin["pending_cursors"], 1);
    let response = get(&router, url).await;
    assert_eq!(response.headers()["content-type"], "application/x-ndjson");
    let rows: Vec<Value> = serde_json::Deserializer::from_slice(&body(response).await)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows, vec![json!({"n":1}), json!({"n":2}), json!({"n":3})]);
    assert_eq!(get(&router, url).await.status(), StatusCode::NOT_FOUND);
    let admin: Value =
        serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
    assert_eq!(admin["pending_cursors"], 0);
    assert_eq!(admin["traffic"]["completed"], 1);
    assert_eq!(admin["traffic"]["rows"], 3);
    assert_eq!(admin["traffic"]["recent"][0]["status"], "completed");
    let schema = body(get(&router, "/docs/schema.graphql").await).await;
    assert!(String::from_utf8_lossy(&schema).contains("sqlBatches"));
}

#[tokio::test]
async fn cursor_arrow_override_and_graphql_reads() {
    let router = test_router(app(Policy::RoundRobin).await);
    let response = post(
        &router,
        "/v1/query",
        query("SELECT * FROM (VALUES (1), (2), (3)) AS t(n)"),
    )
    .await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let url = result["cursor_url"]
        .as_str()
        .unwrap()
        .replace("ndjson", "arrow");
    let response = get(&router, &url).await;
    assert_eq!(
        response.headers()["content-type"],
        "application/vnd.apache.arrow.stream"
    );
    let reader = StreamReader::try_new(Cursor::new(body(response).await), None).unwrap();
    assert_eq!(
        reader.map(|batch| batch.unwrap().num_rows()).sum::<usize>(),
        3
    );
    let response = post(&router, "/graphql", json!({"query":"{ sql(catalog: \"local\", database: \"public\", sql: \"SELECT 7 AS n\") { rows cursorUrl } }"})).await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(result["data"]["sql"]["rows"], json!([{"n":7}]));
}

#[tokio::test]
async fn flight_returns_native_batches() {
    let app = app(Policy::RoundRobin).await;
    let service = Flight::new(app.clone());
    let descriptor = FlightDescriptor::new_cmd(query("SELECT 42 AS n").to_string());
    let before = app.pool.status().workload.unwrap().counters;
    service
        .get_schema(tonic::Request::new(descriptor.clone()))
        .await
        .unwrap();
    let after = app.pool.status().workload.unwrap().counters;
    assert_eq!(before.completed, after.completed);
    assert_eq!(before.cancelled, after.cancelled);
    let mut request = tonic::Request::new(descriptor);
    request
        .metadata_mut()
        .insert("x-probe-client-id", "flight-test".parse().unwrap());
    let info = service.get_flight_info(request).await.unwrap().into_inner();
    let ticket: Ticket = info.endpoint[0].ticket.clone().unwrap();
    let response = service
        .do_get(tonic::Request::new(ticket))
        .await
        .unwrap()
        .into_inner();
    let stream = FlightRecordBatchStream::new_from_flight_data(response.map_err(FlightError::from));
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    assert_eq!(batches[0].schema().field(0).name(), "n");
    let router = test_router(app);
    let admin: Value =
        serde_json::from_slice(&body(get(&router, "/v1/admin").await).await).unwrap();
    let id = admin["traffic"]["recent"][0]["id"].as_str().unwrap();
    let detail: Value =
        serde_json::from_slice(&body(get(&router, &format!("/v1/admin/queries/{id}")).await).await)
            .unwrap();
    assert_eq!(detail["client"]["client_id"], "flight-test");
    assert_eq!(detail["query"]["delivery_channel"], "flight");
}

#[tokio::test]
async fn least_used_counts_live_cursors() {
    let router = test_router(
        configured_app(
            3,
            Policy::LeastUsed,
            AdmissionConfig {
                concurrency_per_engine: 1,
                ..AdmissionConfig::default()
            },
        )
        .await,
    );
    // Leave two large queries unconsumed, causing the third request to use engine 2.
    let mut urls = Vec::new();
    for _ in 0..3 {
        let response = post(
            &router,
            "/v1/query",
            query("SELECT * FROM (VALUES (1), (2), (3)) AS t(n)"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let result: Value = serde_json::from_slice(&body(response).await).unwrap();
        urls.push(result["cursor_url"].as_str().unwrap().to_owned());
    }
    let load: Value =
        serde_json::from_slice(&body(get(&router, "/v1/engines").await).await).unwrap();
    assert_eq!(
        load["engines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|engine| engine["active_queries"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 1, 1]
    );
    // Finish engine 1's cursor. Least-used must skip engine 0, even though it is next in rotation.
    body(get(&router, &urls[1]).await).await;
    let response = post(&router, "/v1/query", query("SELECT 1 AS n")).await;
    assert_eq!(response.status(), StatusCode::OK);
    let load: Value =
        serde_json::from_slice(&body(get(&router, "/v1/engines").await).await).unwrap();
    assert_eq!(load["engines"][0]["total_queries"], 1);
    assert_eq!(load["engines"][1]["total_queries"], 2);
    assert_eq!(load["engines"][2]["total_queries"], 1);
}

#[tokio::test]
async fn round_robin_rotates_engines() {
    let router = test_router(app(Policy::RoundRobin).await);
    for _ in 0..4 {
        assert_eq!(
            post(&router, "/v1/query", query("SELECT 1 AS n"))
                .await
                .status(),
            StatusCode::OK
        );
    }
    let load: Value =
        serde_json::from_slice(&body(get(&router, "/v1/engines").await).await).unwrap();
    assert_eq!(load["engines"][0]["total_queries"], 2);
    assert_eq!(load["engines"][1]["total_queries"], 1);
    assert_eq!(load["engines"][2]["total_queries"], 1);
}
