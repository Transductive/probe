# Probe

Read-only Iceberg query engine with Apache DataFusion embedded directly in the service. Probe plans and executes SQL against Iceberg tables and object storage. HTTP, GraphQL, and Arrow Flight share an engine pool and stream Arrow record batches through the same execution path.

## Run locally

The MVP is tested with Rust 1.100.1.

```sh
cargo run --locked
```

Probe listens on `127.0.0.1:8080` for HTTP (including cleartext HTTP/2) and `127.0.0.1:50051` for Flight. The API has no authentication. The built-in `local` catalog and `public` database support SQL expressions and generated data for development.

To query Iceberg, set `PROBE_CATALOG_CONFIG` to the path of a JSON file containing named catalogs. See [catalogs.example.json](catalogs.example.json). The REST and Glue properties are passed to the respective Iceberg catalog builders. Use the service's AWS credential chain or configure catalog/storage credentials through your deployment environment. The catalog configuration is server-side and queries cannot supply connection properties.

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

`GET /v1/engines` reports active and total queries per engine and the selected pool policy.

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
| `PROBE_CATALOG_CONFIG` | unset | Path to server-side catalog JSON |
| `PROBE_INLINE_ROWS` | `1000` | Inline row limit |
| `PROBE_INLINE_BYTES` | `1048576` | Inline Arrow memory and JSON size limit |
| `PROBE_CURSOR_TTL_SECONDS` | `60` | Time allowed to claim a cursor |
| `PROBE_CURSOR_CAPACITY` | `128` | Maximum outstanding cursors |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | OTLP gRPC metrics collector endpoint |

The OpenTelemetry instruments track active and completed queries, execution duration, planning duration, time to first batch, rows, batches, and Arrow byte counts. Metrics have engine and transport attributes, and completed queries distinguish success, error, and cancellation. Each engine owns its runtime resources and receives isolated query session configuration.

## Tests

```sh
cargo test --locked
```
