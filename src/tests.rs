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
    App,
    activity::QueryClient,
    catalog::Catalogs,
    engine::{AdmissionConfig, AdmissionRejected, EnginePool, Policy, SaturationPolicy},
    flight::Flight,
    http,
    results::Cursors,
};

async fn app(policy: Policy) -> Arc<App> {
    Arc::new(App {
        pool: EnginePool::new(
            3,
            policy,
            Catalogs::load().await.unwrap(),
            AdmissionConfig::default(),
        )
        .await
        .unwrap(),
        cursors: Cursors::new(Duration::from_secs(60), 16),
        inline_rows: 2,
        inline_bytes: 1024 * 1024,
    })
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
                let state = state.lock().unwrap();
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
                Json(state.lock().unwrap().table_response.clone())
            }),
        )
        .with_state(fixture);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, iceberg).await.unwrap() });

    let registry =
        std::env::temp_dir().join(format!("probe-catalog-test-{}.json", uuid::Uuid::new_v4()));
    let config = |name: &str| json!({"name": name, "kind": "rest", "properties": {"uri": uri}});
    let boot = || vec![serde_json::from_value(config("boot")).unwrap()];
    let make_app = || async {
        Arc::new(App {
            pool: EnginePool::new(
                3,
                Policy::RoundRobin,
                Catalogs::test_config(boot(), registry.clone()).unwrap(),
                AdmissionConfig::default(),
            )
            .await
            .unwrap(),
            cursors: Cursors::new(Duration::from_secs(60), 16),
            inline_rows: 100,
            inline_bytes: 1024 * 1024,
        })
    };
    let app = make_app().await;
    let router = http::router(app.clone());
    let initial: Value =
        serde_json::from_slice(&body(get(&router, "/v1/catalogs").await).await).unwrap();
    assert_eq!(initial["catalogs"][0]["source"], "builtin");
    assert_eq!(
        initial["catalogs"][1],
        json!({"name": "boot", "kind": "rest", "source": "boot"})
    );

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
    let loads = serde_json::to_value(app.pool.loads()).unwrap();
    assert!(
        loads
            .as_array()
            .unwrap()
            .iter()
            .all(|engine| engine["total_queries"] == 1)
    );
    drop(router);
    drop(app);
    let restarted = http::router(make_app().await);
    let catalogs: Value =
        serde_json::from_slice(&body(get(&restarted, "/v1/catalogs").await).await).unwrap();
    assert_eq!(
        catalogs["catalogs"][2],
        json!({"name": "lake", "kind": "rest", "source": "runtime"})
    );
    assert_eq!(
        catalogs["catalogs"][3],
        json!({"name": "second", "kind": "rest", "source": "runtime"})
    );
    let restored: Value =
        serde_json::from_slice(&body(get(&restarted, tables_path).await).await).unwrap();
    assert_eq!(restored["tables"], json!(["events", "imported"]));
    std::fs::remove_file(registry).unwrap();
    server.abort();
}

#[tokio::test]
async fn bounded_admission_rejects_overflow_and_releases_on_cancel() {
    let app = Arc::new(App {
        pool: EnginePool::new(
            1,
            Policy::RoundRobin,
            Catalogs::load().await.unwrap(),
            AdmissionConfig {
                queue_capacity: 1,
                ..AdmissionConfig::default()
            },
        )
        .await
        .unwrap(),
        cursors: Cursors::new(Duration::from_secs(60), 16),
        inline_rows: 2,
        inline_bytes: 1024 * 1024,
    });
    let router = http::router(app);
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
            1,
            Policy::LeastUsed,
            Catalogs::load().await.unwrap(),
            AdmissionConfig {
                enabled,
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
            )
            .await
            .unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            pool.execute(
                serde_json::from_value(query("SELECT 2")).unwrap(),
                "http",
                QueryClient::default(),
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
    let router = http::router(app(Policy::RoundRobin).await);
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

        let query = "subscription($sql: String!) { sqlBatches(catalog: \"local\", database: \"public\", sql: $sql) { columns { name } rows } }";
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
    let router = http::router(app(Policy::RoundRobin).await);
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
    let router = http::router(app.clone());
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
    let flight = Flight(app);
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
    let statuses: Vec<_> = events
        .iter()
        .filter(|e| e["kind"] == "state" && e["query"]["id"] == first_id)
        .map(|e| e["query"]["status"].as_str().unwrap())
        .collect();
    assert_eq!(statuses, ["received", "planning", "streaming", "completed"]);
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
    let router = http::router(app(Policy::RoundRobin).await);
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
    let router = http::router(app(Policy::RoundRobin).await);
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
    let router = http::router(app(Policy::RoundRobin).await);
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
    let service = Flight(app.clone());
    let descriptor = FlightDescriptor::new_cmd(query("SELECT 42 AS n").to_string());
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
    let router = http::router(app);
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
    let router = http::router(app(Policy::LeastUsed).await);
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
    let router = http::router(app(Policy::RoundRobin).await);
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
