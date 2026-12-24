# Probe

Read-only Iceberg query engine with Apache DataFusion embedded directly in the service. Probe plans and executes SQL against Iceberg tables and object storage. HTTP, GraphQL, and Arrow Flight share an engine pool and stream Arrow record batches through the same execution path.

## Run locally

The MVP is tested with Rust 1.100.1.

```sh
cargo run --locked
```

Probe listens on `127.0.0.1:8080` for HTTP (including cleartext HTTP/2) and `127.0.0.1:50051` for Flight. The API has no authentication. The built-in `local` catalog and `public` database support SQL expressions and generated data for development.

Boot-time Iceberg catalogs are loaded from [config/catalogs.json](config/catalogs.json), or the file specified by `PROBE_CATALOG_CONFIG`. The file ships with an empty catalog list; the built-in `local.public` development catalog is always available. See [catalogs.example.json](catalogs.example.json) for REST and Glue configurations. The properties are passed to the respective Iceberg catalog builders. Use the service's AWS credential chain or configure catalog/storage credentials through your deployment environment. Query requests select a registered catalog by name.

## Service Boundaries

Probe runs as a modular monolith by default. [The binary](src/main.rs) wires the HTTP, GraphQL, and Flight [ingress](src/ingress/mod.rs) to the [embedded backend](src/local/mod.rs). The ingress accepts separate [query, catalog, and admin service ports](src/contract.rs). It handles public routes, protocol errors, Arrow encoding, and client metadata. The embedded backend owns admission, engine routing, query deadlines, cursor storage, and Iceberg catalog clients.

The ingress library builds without the `embedded` feature, which removes DataFusion and the Iceberg catalog SDKs from its dependency tree. The query port exchanges Arrow schemas and pull-based batch sources. Dropping a batch source is the cancellation boundary. Cursor claims are asynchronous and use a shared opaque token across HTTP and Flight.

A standalone ingress can use a remote implementation of these ports. Its query adapter would select an execution replica for each new submission and keep the stream attached to it. Cursor tokens and query IDs need issuer affinity so a cursor that starts over HTTP can be claimed over Flight and the inspector can find the owning replica. A claimed cursor stays single-use. Each replica runs its own engine admission policy and catalog clients. The bundled binary supplies the in-process implementation.

## HTTP API

Submit one read-only SQL query using `POST /v1/query`. The catalog and database define its scope and default table resolution. SQL is parsed and checked with DataFusion's read-only SQL options before execution.

```sh
curl --http2-prior-knowledge -X POST http://localhost:8080/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"catalog":"local","database":"public","sql":"SELECT 42 AS answer"}'
```

HTTP 200 for small results includes columns and JSON rows by default.

```json
{"columns":[{"name":"answer","data_type":"Int64","nullable":false}],"rows":[{"answer":42}]}
```

When a result exceeds the inline threshold, HTTP 202 returns columns, a `cursor_url`, and a `flight_ticket`. The cursor holds the original batch iterator, including batches already inspected for the threshold. Consume it once over HTTP or Flight before its expiry.

```sh
curl --http2-prior-knowledge 'http://localhost:8080/v1/cursors/<id>?format=ndjson'
curl --http2-prior-knowledge 'http://localhost:8080/v1/cursors/<id>?format=arrow' -o result.arrow
```

NDJSON emits a JSON object per row with newlines between records. JSON and NDJSON disambiguate repeated column names with numeric suffixes while preserving existing names. For example, columns `n`, `n`, and `n_2` become `n`, `n_3`, and `n_2`. Arrow streams preserve their native schema and use `application/vnd.apache.arrow.stream`. Set `response_type` in the query request to `json`, `ndjson`, or `arrow` to select inline representation and the suggested cursor format. A cursor's `format` parameter can override that preference. Each cursor is single-use across protocols, expires automatically, and cancellation drops the active query iterator. HTTP HEAD returns 405 and preserves the cursor for a later GET or Flight DoGet.

For a direct streaming POST response, set `"stream": true` with `response_type` set to `arrow` or `ndjson`. This streams the original batch iterator immediately after planning. Successful query and cursor responses include `X-Probe-Query-Id`, `X-Probe-Engine-Id` (zero-based pool index), `X-Probe-Engine-UUID`, and `X-Probe-Backend-UUID`. JSON envelopes carry the same identities. Flight includes these values in response metadata and GraphQL exposes them as selectable fields on its result and batch types. Disconnecting cancels the stream and releases its engine reservation.

### Engine Discovery and Backend Monitoring

`GET /engines` lists the DataFusion wrappers in the local pool and reports admission and backend capacity. `GET /engines/{uuid}` returns a single wrapper with active queries, configured concurrency, CPU and memory usage and limits, saturation reasons, and whether it is eligible for new work. Both routes also work under `/v1`. Each wrapper gets a random UUID when the pool starts. The numeric engine ID still identifies its position in the pool. A `true` value for `accepting_queries` means the engine can accept work from the pool at the time of the snapshot, subject to queue order.

Set `PROBE_MONITOR_ENDPOINTS` to a comma-separated list of backend origins or `/engines` URLs. Give each replica an individually addressable endpoint. The monitor also accepts the local service's origin. `GET /v1/backends` returns the latest observations, rolling queue, saturation, CPU and memory figures for the ensemble, and an advisory scaling recommendation. The monitor excludes draining replicas from ensemble totals and counts each backend UUID once. An unreachable target or a restarted backend interrupts its window.

| Setting | Default | Purpose |
| --- | --- | --- |
| `PROBE_MONITOR_ENDPOINTS` | empty | Backend origins or engine list URLs to poll |
| `PROBE_MONITOR_INTERVAL_MS` | `5000` | Time between polls |
| `PROBE_MONITOR_WINDOW_MS` | `30000` | Rolling observation window |
| `PROBE_MONITOR_MAX_ENGINES_PER_BACKEND` | `6` | Maximum pool size considered for in-place expansion |
| `PROBE_MONITOR_PRESSURE_FRACTION` | `0.8` | Fraction of samples under admission pressure |
| `PROBE_MONITOR_QUEUE_WAIT_TARGET_MS` | `250` | P95 queue wait target |
| `PROBE_MONITOR_REJECTION_FRACTION` | `0.05` | Capacity rejection threshold |
| `PROBE_MONITOR_CPU_THROTTLE_FRACTION` | `0.2` | Mean fraction of cgroup CPU periods throttled |
| `PROBE_MONITOR_CONSUMER_WAIT_FRACTION` | `0.7` | Fraction of occupied slots waiting on cursors or delivery |
| `PROBE_MONITOR_MIN_OBSERVATIONS` | `10` | Minimum events for outcome and marginal throughput comparisons |
| `PROBE_MONITOR_WORKLOAD_TOLERANCE` | `0.25` | Maximum relative shift in arrivals, result sizes and hashed query mix |
| `PROBE_MONITOR_MIN_MARGINAL_EFFICIENCY` | `0.5` | Minimum fractional throughput gain per fractional engine-count increase |
| `PROBE_MONITOR_BASELINE_MAX_AGE_SECONDS` | `86400` | Maximum age of a throughput comparison baseline |
| `PROBE_MONITOR_STATE_FILE` | `config/monitor.runtime.json` | Persistent baseline file; empty disables persistence |

The monitor looks for sustained demand across every ready backend using saturation and queue samples, cumulative capacity rejections, and P95 queue wait. Each pool advertises cumulative query outcomes, Arrow output, latency histograms, slot phases and a fixed-size hashed query mix. Window rates and fleet-wide latency estimates are derived from counter and histogram deltas, including activity between polls. `add_engine` identifies backends below the configured pool limit with sufficient shared CPU and memory headroom throughout the window. `add_backend` indicates engine limits, inadequate shared headroom, CPU throttling or measured diminishing throughput returns. `consumer_bottleneck` identifies demand dominated by cursor and result delivery waits when compute resources have headroom.

After an engine-count increase, the monitor compares completed queries per second against the previous pool-size baseline. The comparison requires a full window, comparable arrival rate, query mix and mean result size, and sufficient demand on both sides. Marginal efficiency is the relative throughput increase divided by the relative increase in engine count. Baselines persist across process restarts under `/var/lib/probe` in Compose and expire at the configured age. Individual endpoint addresses should remain stable across changes in pool size.

Linux capacity telemetry samples the backend's cgroup v2, visible parent cgroups, effective CPU set and host. Windows capacity telemetry uses host CPU and physical memory. Set container or pod limits to constrain the backend's resource budget. Unmeasured capacity yields `insufficient_data` when it prevents a decision. The recommendation is advisory. Probe does not resize pools or route SQL using these observations.

The engine list's `resources` object exposes the aggregate gate, all measured CPU and memory constraints, remaining headroom and the memory breakdown. `process.rss_bytes` measures total resident process memory. `process.rust_heap_live_bytes` counts live Rust allocator requests, including Arrow allocations made through the allocator. Anonymous, mapped-file and shared resident pages, cgroup file cache, DataFusion reservations, retained result buffers and DataFusion metadata caches are overlapping views of the same allocations. They must not be added together. The disk manager reports spill bytes and active spill files separately from RAM. Linux admission uses the cgroup's working set, subtracting reclaimable inactive file pages while retaining dirty and writeback pages in its pressure estimate. The raw cgroup memory charge is also reported.

Use `PROBE_SPILL_ENABLED`, `PROBE_SPILL_DIR`, and `PROBE_ENGINE_SPILL_LIMIT_BYTES` to configure DataFusion's temporary storage. The directory, if set, must be writable by Probe. Each engine receives its own spill directory within the configured location. The default is DataFusion's OS temporary directory and default disk limit.

### DataFusion Session Configuration

Probe loads `config/engines.json` at boot. Set `PROBE_ENGINE_CONFIG` to a different file when running the binary, or `PROBE_ENGINE_CONFIG_FILE` to the host file for Compose. Use `defaults` for every engine and `engines` for overrides keyed by zero-based pool index. Indexes stay useful across restarts even though engine UUIDs change.

```json
{
  "defaults": {
    "datafusion.execution.batch_size": 4096,
    "datafusion.optimizer.repartition_joins": true
  },
  "engines": {
    "1": {
      "datafusion.execution.batch_size": 2048,
      "datafusion.execution.target_partitions": 4
    }
  }
}
```

Probe passes these keys to DataFusion's session configuration and fails startup on invalid keys, values, or engine indexes. Use JSON strings, numbers, or booleans. Target partitions default to the wrapper's configured CPU thread count. Probe sets each query's default catalog and schema from the request and enforces the wrapper's CPU threads, memory pool limit, and admission settings separately. See the [DataFusion configuration reference](https://datafusion.apache.org/user-guide/configs.html).

### Catalog management (HTTP only)

| Method | Route | Operation |
| --- | --- | --- |
| GET, POST | `/v1/catalogs` | List or register an Iceberg REST or Glue catalog |
| GET, POST | `/v1/catalogs/{catalog}/databases` | List or create top-level Iceberg namespaces |
| GET, POST | `/v1/catalogs/{catalog}/databases/{database}/tables` | List, create, or register Iceberg tables |

Register a catalog using the same configuration object as in the boot file. Probe checks namespace access, creates clients on every engine, and saves the registration to `PROBE_CATALOG_REGISTRY` (locally `config/catalogs.runtime.json`) before publishing it. The runtime registry is reloaded at startup. The Compose service mounts the boot file read-only and keeps the runtime registry in a named volume. Set `PROBE_CATALOG_CONFIG_FILE` to use a different host boot file with Compose. Catalog listings include names, kinds, and sources without returning connection properties. SQL planning uses the supplied catalog and database and loads only referenced Iceberg tables directly. Explicit metadata exploration can enumerate tables. Catalog management has a separate concurrency ceiling (`PROBE_CATALOG_MAX_CONCURRENT_REQUESTS`, default 8) and timeout (`PROBE_CATALOG_TIMEOUT_MS`, default 30000).

```sh
curl -X POST http://localhost:8080/v1/catalogs \
  -H 'Content-Type: application/json' \
  -d '{"name":"lakehouse","kind":"rest","properties":{"uri":"http://iceberg:8181","warehouse":"s3://example-warehouse"}}'

curl -X POST http://localhost:8080/v1/catalogs/lakehouse/databases \
  -H 'Content-Type: application/json' \
  -d '{"name":"analytics","properties":{}}'

curl -X POST http://localhost:8080/v1/catalogs/lakehouse/databases/analytics/tables \
  -H 'Content-Type: application/json' \
  -d '{"name":"events","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"event_id","required":true,"type":"long"}]}}'
```

Creating a table accepts native Iceberg schema JSON, optional `location`, `partition_spec`, `sort_order`, and string-valued `properties`. To register an existing Iceberg table, send its name and `metadata_location` instead of a schema. These operations use the catalog's native Iceberg APIs; the subsequent query sees the latest namespace and table metadata on any engine. Successful writes return HTTP 201, conflicts return 409, and missing catalogs or namespaces return 404. The built-in local catalog is read-only. SQL and GraphQL and Flight query interfaces remain read-only.

## Arrow Flight

Probe implements native Arrow Flight over gRPC. Submit the same query JSON as a command descriptor with `GetFlightInfo`, then pass its ticket to `DoGet`. An HTTP or GraphQL cursor's `flight_ticket` can also be passed directly to `DoGet` as UTF-8 bytes.

```python
import json
import pyarrow.flight as flight

client = flight.connect("grpc://localhost:50051")
descriptor = flight.FlightDescriptor.for_command(json.dumps({
    "catalog": "local", "database": "public", "sql": "SELECT 42 AS answer"
}).encode())
info = client.get_flight_info(descriptor)
reader = client.do_get(info.endpoints[0].ticket)
for chunk in reader:
    print(chunk.data)
```

## GraphQL

Send GraphQL requests to `POST /graphql`. The `sql` read field returns JSON rows or a cursor for large results, under the same limits as HTTP. Each GraphQL query operation can contain one SQL field, including any aliases or fragments, so its cursor can be returned before another SQL field waits for engine capacity. Independent operations can run concurrently.

```graphql
query {
  sql(catalog: "local", database: "public", sql: "SELECT 42 AS answer") {
    columns { name dataType nullable }
    rows
    cursorUrl
    flightTicket
  }
}
```

For streaming reads, open `ws://localhost:8080/graphql` using the GraphQL WebSocket subprotocol `graphql-transport-ws` and subscribe to `sqlBatches`.

```graphql
subscription {
  sqlBatches(catalog: "local", database: "public", sql: "SELECT n FROM generate_series(1, 20000) AS t(n)") {
    columns { name dataType nullable }
    rows
  }
}
```

Each subscription event contains one DataFusion record batch encoded as JSON rows, with its column schema. The subscription reads the original batch iterator directly, without the inline response threshold or a cursor. It completes when the query finishes, and unsubscribing or disconnecting releases the active query. Mutations and SQL writes are rejected.

## Configuration

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_HTTP_ADDR` | `127.0.0.1:8080` | HTTP listener |
| `PROBE_FLIGHT_ADDR` | `127.0.0.1:50051` | Flight gRPC listener |
| `PROBE_POOL_SIZE` | `3` | DataFusion execution engines |
| `PROBE_POOL_POLICY` | `round_robin` | `round_robin` among eligible engines or `least_used` by measured CPU and memory pressure |
| `PROBE_ADMISSION_ENABLED` | `true` | Enable admission control and engine concurrency limits |
| `PROBE_ENGINE_CONCURRENCY` | `4` | Safety ceiling on the number of active queries per engine |
| `PROBE_ENGINE_CPU_THREADS` | `2` | Dedicated Tokio query worker threads and DataFusion target partitions per engine |
| `PROBE_ENGINE_MEMORY_BYTES` | `536870912` | DataFusion reservation pool limit per engine (512 MiB) |
| `PROBE_ENGINE_CPU_THRESHOLD` | `0.85` | CPU saturation threshold relative to the engine's worker count |
| `PROBE_ENGINE_MEMORY_THRESHOLD` | `0.85` | DataFusion memory-pool saturation threshold |
| `PROBE_BACKEND_CPU_THRESHOLD` | `0.85` | Shared CPU admission threshold across measured backend constraints |
| `PROBE_BACKEND_MEMORY_THRESHOLD` | `0.85` | Shared memory working-set admission threshold |
| `PROBE_SPILL_ENABLED` | `true` | Enable DataFusion temporary disk storage |
| `PROBE_SPILL_DIR` | OS temp | Optional parent directory for engine spill files |
| `PROBE_ENGINE_SPILL_LIMIT_BYTES` | DataFusion default | Per-engine spill budget in bytes, zero uses the default |
| `PROBE_QUEUE_CAPACITY` | `64` | Maximum queries waiting for admission across the pool |
| `PROBE_ADMISSION_QUEUE_BACKEND` | `memory` | FIFO provider, `memory` or `rabbitmq` |
| `PROBE_RABBITMQ_URL` | unset | AMQP or AMQPS endpoint required by the RabbitMQ provider |
| `PROBE_RABBITMQ_TIMEOUT_MS` | `5000` | Broker connection, publish confirmation, and acknowledgment timeout |
| `PROBE_SATURATION_POLICY` | `queue` | `queue`, `reject`, or `queue_with_deadline` when all engines are saturated |
| `PROBE_QUEUE_DEADLINE_MS` | `30000` | Maximum wait for `queue_with_deadline` |
| `PROBE_CATALOG_CONFIG` | `config/catalogs.json` | Boot-time catalog configuration |
| `PROBE_CATALOG_REGISTRY` | `config/catalogs.runtime.json` | Writable, persistent runtime catalog configuration |
| `PROBE_INLINE_ROWS` | `1000` | Inline row limit |
| `PROBE_INLINE_BYTES` | `1048576` | Inline Arrow memory and JSON size limit |
| `PROBE_CURSOR_TTL_SECONDS` | `60` | Time allowed to claim a cursor |
| `PROBE_CURSOR_CAPACITY` | `128` | Maximum outstanding cursors |
| `PROBE_EXECUTION_TIMEOUT_MS` | `120000` | Total wall-clock budget for planning and polling DataFusion batches |
| `PROBE_STREAM_IDLE_TIMEOUT_MS` | `30000` | Maximum time waiting on a consumer to request more results |
| `PROBE_DRAIN_TIMEOUT_MS` | `15000` | Time for admitted queries to finish on SIGINT or SIGTERM before cancellation |
| `PROBE_UI_DIR` | `web/dist` | Directory containing the built React console |
| `PROBE_GRAFANA_ENABLED` | `false` | Show the Observability section when Grafana has a valid URL |
| `PROBE_GRAFANA_URL` | unset | Browser-accessible HTTP or HTTPS link to Grafana or a dashboard. Required when enabled |
| `RUST_LOG` | `info` | Log filters. Set `PROBE_LOG_FILTER` in Compose (defaults to `warn,probe=info`) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | Shared OTLP gRPC metrics and logs endpoint |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | unset | Metrics-specific OTLP gRPC endpoint, overriding the shared one |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | unset | Logs-specific OTLP gRPC endpoint, overriding the shared one |
| `OTEL_EXPORTER_OTLP_HEADERS` | unset | Comma-separated OTLP export headers |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | SDK default | OTLP request timeout in milliseconds |
| `OTEL_METRIC_EXPORT_INTERVAL` | SDK default | Metric export interval in milliseconds. The observability overlay uses 5000 |
| `OTEL_SERVICE_NAME` | `probe` | Service name used for OTLP logs and metrics |
| `OTEL_RESOURCE_ATTRIBUTES` | unset | Deployment and instance labels, such as `service.instance.id=probe-01` |

The OpenTelemetry instruments track active and completed queries, execution duration, planning duration, time to first batch, rows, batches, and Arrow byte counts. Metrics have engine and transport attributes, and completed queries distinguish success, error, and cancellation. Each engine owns its runtime resources and receives isolated query session configuration.

With admission enabled, HTTP, GraphQL, and Flight share a bounded FIFO queue. The backend first compares aggregate CPU and memory pressure to the backend thresholds. If there is shared headroom, it selects an engine whose measured CPU and DataFusion reservations are below the engine thresholds and whose query-count ceiling has room. When CPU sampling is available, an engine with active work waits for a fresh CPU reading after each admission before increasing concurrency again. With the default three engines, up to 12 queries can hold reservations when there is resource headroom, and 64 can wait. Least-used routing chooses the lowest normalized CPU or memory pressure, using active query count to break ties. A query holds its reservation until the batch stream finishes, is dropped, or its unclaimed cursor expires.

Every engine owns a separate DataFusion memory pool, Tokio worker runtime, and Iceberg catalog clients initialized on that runtime, so Iceberg scans use the same engine's CPU accounting. Query planning and batch iteration execute on that runtime, and a single-batch channel propagates backpressure from the consumer. Linux and Windows OS thread clocks measure engine runtime CPU time; utilization is CPU seconds divided by elapsed wall time and configured worker count, sampled every 250 ms. CPU readings include engine runtime worker and blocking-thread activity. Shared service tasks outside that runtime are excluded. DataFusion memory reservations account for operators that register allocations with its pool, so process RSS and other Arrow allocations may differ from the reported pool usage.

When no engine can admit more work, `queue` waits for capacity, `reject` fails immediately, and `queue_with_deadline` waits up to `PROBE_QUEUE_DEADLINE_MS`. Disabling admission allows the routing policy to dispatch directly to engines. An admission rejection returns HTTP `429`, Flight `RESOURCE_EXHAUSTED`, or the GraphQL `RESOURCE_EXHAUSTED` error code. The engine status endpoint includes per-engine utilization, saturation reasons, CPU sampling waits, queue occupancy, and rejection counts. Metrics track saturation as the highest of concurrency, memory, and CPU pressures relative to their thresholds, and admission depth, wait time, and rejected requests by reason separately from execution time.

Execution time accrues while Probe plans a query or polls its DataFusion iterator. Waiting in admission, waiting for a cursor claim, and waiting between consumer polls have independent limits. Client-side buffering and transport flow control determine when an idle consumer becomes visible to Probe. If a deadline expires, Probe cancels the worker and releases its slot even when the client has stopped polling. HTTP returns `504` if headers are still pending and terminates an already-started stream. GraphQL and Flight report `DEADLINE_EXCEEDED` where the transport can deliver an error.

On SIGINT or SIGTERM, Probe starts returning `503` from `/health` and rejects new and queued work. Clients can finish admitted queries and claim existing cursors during the drain window. Probe cancels remaining queries and drops pending cursors when the window expires. Set the deployment stop grace period above the drain duration so the process has time to close transports and flush telemetry. Compose exposes this through `PROBE_STOP_GRACE_PERIOD`, defaulting to `45s`.

### Admission Queue Providers

The [admission queue interface](src/local/admission/mod.rs) grants a FIFO turn. The engine pool enforces the waiting limit and checks CPU, memory, and its concurrency ceiling before admitting the request. Embedding applications can inject an `AdmissionQueueConfig::Custom` provider. The default provider runs in memory.

For a local RabbitMQ broker, add the queue overlay to the base Compose file:

```sh
docker compose -f infrastructure/compose.yaml -f infrastructure/compose.rabbitmq.yaml up -d --build
```

For an existing broker, use the base service and set `PROBE_ADMISSION_QUEUE_BACKEND=rabbitmq` and `PROBE_RABBITMQ_URL`. Give the connection permission to declare, publish to, and consume from its temporary queue. The local overlay uses a private Compose network and local test credentials.

RabbitMQ queues opaque admission tickets on an exclusive queue per Probe instance. The SQL, client connection, and result iterator belong to the instance that received the request. The dispatcher receives confirmed tickets in FIFO order and retains them unacknowledged until admission or cancellation. It acknowledges cancelled tickets immediately even while an earlier ticket waits for capacity. The pool bounds live waiters and the dispatcher bounds pending submissions. A broker disconnect fails affected waiters with HTTP `503` or Flight and GraphQL `UNAVAILABLE`. A subsequent waiting request can reconnect. Requests that can run immediately use local engine capacity, and admission bypass or immediate rejection does not require a broker round trip. These tickets have the lifetime of a live request and are discarded if their owning instance exits.

## Deployment

Copy [infrastructure/.env.example](infrastructure/.env.example) to `infrastructure/.env` and set the values for the target host. From the repository root, start the standalone service with:

```sh
docker compose --env-file infrastructure/.env -f infrastructure/compose.yaml up -d --build
```

Compose publishes HTTP and Flight on `PROBE_HOST_BIND` (loopback by default) using `PROBE_HTTP_PORT` and `PROBE_FLIGHT_PORT`. It sets the in-container listeners to `0.0.0.0:8080` and `0.0.0.0:50051`. For a prebuilt image, set `PROBE_IMAGE` to its registry tag or digest and use `up -d --no-build`. Direct binary deployments use `PROBE_HTTP_ADDR`, `PROBE_FLIGHT_ADDR`, and `PROBE_UI_DIR` instead.

The multi-stage Docker build compiles an optimized, symbol-stripped Rust executable and the React console. The Distroless runtime contains the executable, console assets, and required system libraries. Its entrypoint runs Probe directly as UID 65532. Ensure existing persistent volumes from older root-running images are writable by that UID before upgrading.

- Put public access behind an authenticated TLS gateway, or keep Probe on a trusted private network. The API, console, SQL inspector, and HTTP catalog management routes have no built-in authentication. The gateway needs to preserve streaming for HTTP cursors and SSE, WebSocket upgrades for GraphQL subscriptions, and HTTP/2 for Flight. Use `GET /health` for the HTTP health check.
- Mount the boot catalog file read-only with `PROBE_CATALOG_CONFIG_FILE`, using [catalogs.example.json](catalogs.example.json) as the REST and Glue reference. Use endpoints reachable from the container. Give the service credentials for its Iceberg catalog and object store through the platform's workload identity or secret injection. For a direct container deployment, mount a writable directory for `PROBE_CATALOG_REGISTRY`, owned by UID 65532. Compose provides the `probe-catalogs` volume. Back it up if you use the catalog management routes.
- Set `PROBE_CONTAINER_CPUS` and `PROBE_CONTAINER_MEMORY` to the container budget. Size the engine worker count against CPU capacity and leave memory headroom above `PROBE_POOL_SIZE × PROBE_ENGINE_MEMORY_BYTES` for Arrow buffers, catalog clients, and the rest of the process. For bounded request wait, use `queue_with_deadline` and set `PROBE_QUEUE_DEADLINE_MS` below the gateway request timeout.
- Point OTLP at a private gRPC collector or sidecar that forwards to your metrics and logs backends. The current Probe exporter uses plaintext gRPC to that collector. For multiple instances, set a distinct `service.instance.id` via `OTEL_RESOURCE_ATTRIBUTES` before collecting their engine metrics together. Engine IDs are local to a process.
- Route cursor claims and Flight ticket redemption to the instance that issued them. Cursor iterators, admission, and query history live in each process. Keep replica boot catalogs consistent and coordinate runtime catalog changes outside of Probe before operating multiple instances.

### Optional Grafana

To link to an existing Grafana deployment, set `PROBE_GRAFANA_ENABLED=true` and `PROBE_GRAFANA_URL` to the dashboard URL your users can open. Probe validates the URL at startup and exposes it through `GET /v1/admin/config`. When the feature is disabled, the console hides the Observability section. Query Flow still uses Probe's own live events. Grafana and OTLP export can be configured independently.

For local Prometheus, Loki, Grafana, and the OpenTelemetry Collector, add the observability overlay:

```sh
docker compose -f infrastructure/compose.yaml -f infrastructure/compose.observability.yaml up -d --build
```

The overlay enables the console link and configures OTLP export to the bundled collector. Open the [Probe dashboard](http://localhost:3000/d/probe-query-engine/probe-query-engine) for throughput, latency, admission wait, engine activity, and logs. The bundled services bind to loopback. Use the same Compose files with `down` to stop them and retain the named volumes.

## Admin console and API reference

The Compose build includes the React console at [http://localhost:8080](http://localhost:8080). The query flow tree receives server-sent events from `GET /v1/admin/events`: an initial snapshot, resource snapshots every 250 ms, and query lifecycle, batch progress, and result delivery events. The event buffer is bounded, progress is coalesced per query, and lagging or reconnecting listeners resynchronize with a fresh snapshot. `GET /v1/admin` returns the current state. Output branches count batches and rows emitted by the actual consuming endpoint, including cursors claimed over a different protocol.

Click or right-click a query tile or query history row to open its inspector. `GET /v1/admin/queries/{id}` returns the original SQL (up to 64 KiB), query lifecycle, output channel, peer address, reported client ID and user agent when available. Clients can pass `X-Probe-Client-Id` in HTTP headers or Flight metadata. Client identifiers are caller-reported, with no authenticated identity in the MVP. SQL is served on demand by the inspector and is omitted from the event stream, snapshots, logs and metrics. Activity totals reset with the service, and the recent history retains 128 queries plus active queries. The topology reports the current standalone node and its engine pool.

The inspector breaks engine slot time into Planning, Execution, Cursor Wait, and Delivery Wait. Execution includes asynchronous work inside DataFusion, including storage reads. Delivery Wait measures time between iterator polls while Probe waits for the consumer, including serialization and backpressure. Prometheus receives the active slots per phase (`probe_engine_slots`) and the completed-query phase duration histogram (`probe_query_slot_phase_duration_seconds`), each labeled by engine and phase.

The [catalog explorer](http://localhost:8080/#/catalogs) browses registered catalogs, databases and tables, and provides forms for adding REST and Glue catalogs, creating namespaces, creating Iceberg tables from schema JSON, or registering existing table metadata.

The [SQL workspace](http://localhost:8080/#/sql) includes Monaco SQL highlighting, catalog and database selectors, a table browser, query cancellation, result metrics and a paginated preview. Open a table from the catalog explorer to generate a limited SELECT. The workspace decodes native Arrow IPC batches as they arrive. The preview retains up to 1,000 rows (fewer for wide results), while row and batch counts cover the full stream. Arrow IPC downloads preserve the original result bytes; NDJSON downloads encode the captured Arrow rows. The browser bounds the download buffer at 64 MiB. For larger results the explicit rerun-and-save controls stream a fresh native Arrow or NDJSON response directly to a file in a browser that supports the File System Access API.

Visit [http://localhost:8080/docs](http://localhost:8080/docs) for the integrated references:

- Swagger UI reads the OpenAPI document at `/docs/openapi.json` and sends HTTP requests to Probe.
- GraphiQL uses the live `/graphql` endpoint for queries and WebSocket subscriptions. Download the runtime-generated SDL at `/docs/schema.graphql`.
- Arrow Flight documentation includes the upstream Flight.proto, generated protoc-gen-doc reference, supported operations, and PyArrow and Rust examples.

For frontend development, run `pnpm install` and `pnpm dev` in `web/` while Probe is running. To serve the UI with a locally compiled Probe, run `pnpm build` in `web/`; the service serves `web/dist` by default (override with `PROBE_UI_DIR`).

The Flight reference is generated from the Apache Arrow Rust version pinned in Cargo.lock. When upgrading the Arrow Flight crate, update `web/public/docs/flight/Flight.proto` and regenerate `reference.html` with the pinned generator image:

```sh
docker run --rm -v "$PWD/web/public/docs/flight:/protos:ro" -v "$PWD/web/public/docs/flight:/out" pseudomuto/protoc-gen-doc:1.5.1 --doc_opt=html,reference.html Flight.proto
```

To run Probe on the host with the local observability services, use both Compose files and specify `collector prometheus loki grafana` after `up -d`. Set `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317`, `PROBE_GRAFANA_ENABLED=true`, and `PROBE_GRAFANA_URL` when launching Probe. Grafana provisions the datasources automatically.

## Tests

```sh
cargo test --locked
cargo test --locked --no-default-features --lib
cargo test --locked --no-default-features --features monitor --lib
```

The [CI workflow](.github/workflows/ci.yaml) runs these configurations, checks formatting and release version consistency, builds the optimized service and React console, and exercises RabbitMQ and the Iceberg fixture. The same Rust checks can run locally in the pinned Docker toolchain.

```sh
docker build --target test -f infrastructure/Dockerfile .
```

### RabbitMQ Admission Regression

Build the release image and run the isolated RabbitMQ regression with Node.js 24. It verifies cancelled tickets behind a blocked head, bounded queue overflow, FIFO admission, preservation of cursor ownership on HEAD, and broker disconnect/reconnect behavior. The fixture removes its own containers and network when it finishes.

```sh
docker build -f infrastructure/Dockerfile -t probe-ci:local .
node infrastructure/smoke/rabbitmq.mjs probe-ci:local
```

### Polaris and RustFS Smoke Test

From the repository root, use the [isolated smoke stack](infrastructure/smoke/compose.yaml):

```sh
docker compose -f infrastructure/smoke/compose.yaml up -d --build probe
docker compose -f infrastructure/smoke/compose.yaml run --rm --no-deps smoke
docker compose -f infrastructure/smoke/compose.yaml down --volumes
```

The stack creates an Iceberg REST catalog in Apache Polaris backed by a RustFS bucket. The seed service writes a partitioned Iceberg V2 table with two Parquet data files and a position delete. The client checks the exact rows over an HTTP Arrow cursor, Arrow Flight, and a GraphQL subscription. It also removes the cold partition's object from the disposable bucket, confirms that a cold scan fails and that Probe can still query the hot partition, then restores the object. The fixture uses its own Docker network and test credentials.
