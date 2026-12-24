# Probe

Read-only Iceberg query engine with Apache DataFusion embedded directly in the service. Probe plans and executes SQL against Iceberg tables and object storage. HTTP, GraphQL, and Arrow Flight share an engine pool and stream Arrow record batches through the same execution path.

## Run locally

The MVP is tested with Rust 1.100.1.

```sh
cargo run --locked
```

Probe listens on `127.0.0.1:8080` for HTTP (including cleartext HTTP/2) and `127.0.0.1:50051` for Flight. The API has no authentication. The built-in `local` catalog and `public` database support SQL expressions and generated data for development.

Boot-time Iceberg catalogs are loaded from [config/catalogs.json](config/catalogs.json), or the file specified by `PROBE_CATALOG_CONFIG`. The file ships with an empty catalog list; the built-in `local.public` development catalog is always available. See [catalogs.example.json](catalogs.example.json) for REST and Glue configurations. The properties are passed to the respective Iceberg catalog builders. Use the service's AWS credential chain or configure catalog/storage credentials through your deployment environment. Query requests select a registered catalog by name.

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

NDJSON emits a JSON object per row with newlines between records. Arrow streams use `application/vnd.apache.arrow.stream`. Set `response_type` in the query request to `json`, `ndjson`, or `arrow` to select inline representation and the suggested cursor format. A cursor's `format` parameter can override that preference. Each cursor is single-use across protocols, expires automatically, and cancellation drops the active query iterator.

For a direct streaming POST response, set `"stream": true` with `response_type` set to `arrow` or `ndjson`. This streams the original batch iterator immediately after planning. Streaming responses include `X-Probe-Query-Id` (the activity UUID) and `X-Probe-Engine-Id` (zero-based engine ID). Disconnecting cancels the stream and releases its engine reservation.

`GET /v1/engines` reports active and total queries per engine and the selected pool policy.

### Catalog management (HTTP only)

| Method | Route | Operation |
| --- | --- | --- |
| GET, POST | `/v1/catalogs` | List or register an Iceberg REST or Glue catalog |
| GET, POST | `/v1/catalogs/{catalog}/databases` | List or create top-level Iceberg namespaces |
| GET, POST | `/v1/catalogs/{catalog}/databases/{database}/tables` | List, create, or register Iceberg tables |

Register a catalog using the same configuration object as in the boot file. Probe checks namespace access, creates clients on every engine, and saves the registration to `PROBE_CATALOG_REGISTRY` (locally `config/catalogs.runtime.json`) before publishing it. The runtime registry is reloaded at startup. The Compose service mounts the boot file read-only and keeps the runtime registry in a named volume. Set `PROBE_CATALOG_CONFIG_FILE` to use a different host boot file with Compose. Catalog listings include names, kinds, and sources without returning connection properties.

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

Send GraphQL requests to `POST /graphql`. The `sql` read field returns JSON rows or a cursor for large results, under the same limits as HTTP.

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
| `PROBE_POOL_POLICY` | `round_robin` | `round_robin` or `least_used` (fewest active queries) |
| `PROBE_ADMISSION_ENABLED` | `true` | Enable admission control and engine concurrency limits |
| `PROBE_ENGINE_CONCURRENCY` | `1` | Maximum active queries on each engine |
| `PROBE_ENGINE_CPU_THREADS` | `2` | Dedicated Tokio query worker threads and DataFusion target partitions per engine |
| `PROBE_ENGINE_MEMORY_BYTES` | `536870912` | DataFusion reservation pool limit per engine (512 MiB) |
| `PROBE_ENGINE_CPU_THRESHOLD` | `0.85` | CPU saturation threshold relative to the engine's worker count |
| `PROBE_ENGINE_MEMORY_THRESHOLD` | `0.85` | DataFusion memory-pool saturation threshold |
| `PROBE_QUEUE_CAPACITY` | `64` | Maximum queries waiting for admission across the pool |
| `PROBE_SATURATION_POLICY` | `queue` | `queue`, `reject`, or `queue_with_deadline` when all engines are saturated |
| `PROBE_QUEUE_DEADLINE_MS` | `30000` | Maximum wait for `queue_with_deadline` |
| `PROBE_CATALOG_CONFIG` | `config/catalogs.json` | Boot-time catalog configuration |
| `PROBE_CATALOG_REGISTRY` | `config/catalogs.runtime.json` | Writable, persistent runtime catalog configuration |
| `PROBE_INLINE_ROWS` | `1000` | Inline row limit |
| `PROBE_INLINE_BYTES` | `1048576` | Inline Arrow memory and JSON size limit |
| `PROBE_CURSOR_TTL_SECONDS` | `60` | Time allowed to claim a cursor |
| `PROBE_CURSOR_CAPACITY` | `128` | Maximum outstanding cursors |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | OTLP gRPC metrics and logs collector endpoint |

The OpenTelemetry instruments track active and completed queries, execution duration, planning duration, time to first batch, rows, batches, and Arrow byte counts. Metrics have engine and transport attributes, and completed queries distinguish success, error, and cancellation. Each engine owns its runtime resources and receives isolated query session configuration.

With admission enabled, HTTP, GraphQL, and Flight share a bounded FIFO queue. An engine is saturated when its active query count, DataFusion memory reservation utilization, or measured CPU utilization reaches its configured threshold. With the default three engines and concurrency of one, up to three queries execute at once and 64 can wait. Least-used routing compares the highest relative pressure across the three signals. An execution slot is held until the batch stream finishes, is dropped, or its unclaimed cursor expires.

Every engine owns a separate DataFusion memory pool, Tokio worker runtime, and Iceberg catalog clients initialized on that runtime, so Iceberg scans use the same engine's CPU accounting. Query planning and batch iteration execute on that runtime, and a single-batch channel propagates backpressure from the consumer. Linux and Windows OS thread clocks measure engine runtime CPU time; utilization is CPU seconds divided by elapsed wall time and configured worker count, sampled every 250 ms. CPU readings include engine runtime worker and blocking-thread activity. Shared service tasks outside that runtime are excluded. DataFusion memory reservations account for operators that register allocations with its pool, so process RSS and other Arrow allocations may differ from the reported pool usage.

When all engines are saturated, `queue` waits for capacity, `reject` fails immediately, and `queue_with_deadline` waits up to `PROBE_QUEUE_DEADLINE_MS`. Disabling admission allows the routing policy to dispatch directly to engines. An admission rejection returns HTTP `429`, Flight `RESOURCE_EXHAUSTED`, or the GraphQL `RESOURCE_EXHAUSTED` error code. The engine status endpoint includes per-engine utilization, saturation reasons, queue occupancy, and rejection counts. Metrics track saturation as the highest of concurrency, memory, and CPU pressures relative to their thresholds, and admission depth, wait time, and rejected requests by reason separately from execution time.

## Local observability

From the repository root:

```sh
docker compose -f infrastructure/compose.yaml up -d --build
```

The stack starts Probe, an OpenTelemetry Collector, Prometheus, Loki, and Grafana. Open the [Probe dashboard](http://localhost:3000/d/probe-query-engine/probe-query-engine) for query throughput, latency, queue depth, admission wait, engine activity, and logs. Prometheus is available at `http://localhost:9090`, and Loki at `http://localhost:3100`. All host ports bind to loopback.

## Admin console and API reference

The Compose build includes the React console at [http://localhost:8080](http://localhost:8080). The query flow tree receives server-sent events from `GET /v1/admin/events`: an initial snapshot, resource snapshots every 250 ms, and query lifecycle, batch progress, and result delivery events. The event buffer is bounded, progress is coalesced per query, and lagging or reconnecting listeners resynchronize with a fresh snapshot. `GET /v1/admin` returns the current state. Output branches count batches and rows emitted by the actual consuming endpoint, including cursors claimed over a different protocol.

Click or right-click a query tile or query history row to open its inspector. `GET /v1/admin/queries/{id}` returns the original SQL (up to 64 KiB), query lifecycle, output channel, peer address, reported client ID and user agent when available. Clients can pass `X-Probe-Client-Id` in HTTP headers or Flight metadata. Client identifiers are caller-reported, with no authenticated identity in the MVP. SQL is served on demand by the inspector and is omitted from the event stream, snapshots, logs and metrics. Activity totals reset with the service, and the recent history retains 128 queries plus active queries. The topology reports the current standalone node and its engine pool.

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

To run Probe on the host with a custom Iceberg catalog configuration, start only the infrastructure services using `docker compose -f infrastructure/compose.yaml up -d collector prometheus loki grafana` and set `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317` when launching Probe. Structured Probe events are sent to Loki via OTLP and console output remains available. Grafana provisions both datasources automatically.

Stop the stack with `docker compose -f infrastructure/compose.yaml down`. Prometheus, Loki, Grafana, and runtime catalog registrations persist in named volumes.

## Tests

```sh
cargo test --locked
```
