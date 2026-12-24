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
    Ingress::new(app.clone(), app.clone(), app, AdminConfig::default()).http_router()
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
async fn graphql_rejects_multiple_sql_fields_before_any_admission() {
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
    let pool: Value = serde_json::from_slice(&body(get(&router, "/engines").await).await).unwrap();
    assert_eq!(pool["engines"][0]["total_queries"], 0);
    let query = format!("query One {{ {field} }} query Two {{ a: {field} b: {field} }}");
    let response = post(
        &router,
        "/graphql",
        json!({"query":query,"operationName":"One"}),
    )
    .await;
    let result: Value = serde_json::from_slice(&body(response).await).unwrap();
    let cursor = result["data"]["sql"]["cursorUrl"].as_str().unwrap();
    assert_eq!(get(&router, cursor).await.status(), StatusCode::OK);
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

async fn app(policy: Policy) -> Arc<LocalBackend> {
    configured_app(3, policy, AdmissionConfig::default()).await
}

async fn configured_app(
    size: usize,
    policy: Policy,
    admission: AdmissionConfig,
) -> Arc<LocalBackend> {
    Arc::new(LocalBackend {
        pool: EnginePool::new(
            uuid::Uuid::new_v4(),
            size,
            policy,
            Catalogs::load(Default::default()).unwrap(),
            DataFusionConfig::default(),
            admission,
        )
        .await
        .unwrap(),
        cursors: Cursors::new(Duration::from_secs(60), 16),
        inline_rows: 2,
        inline_bytes: 1024 * 1024,
    })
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
        Arc::new(LocalBackend {
            pool: EnginePool::new(
                uuid::Uuid::new_v4(),
                3,
                Policy::RoundRobin,
                Catalogs::test_config(boot(), registry.clone()).unwrap(),
                DataFusionConfig::default(),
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
    let router = test_router(app.clone());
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
    drop(router);
    drop(app);
    let restarted = test_router(make_app().await);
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
    let app = Arc::new(LocalBackend {
        pool: EnginePool::new(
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
        cursors: Cursors::new(Duration::from_secs(60), 16),
        inline_rows: 2,
        inline_bytes: 1024 * 1024,
    });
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
