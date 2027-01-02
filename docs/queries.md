# Submitting a Query

All three clients below run `SELECT 42 AS answer` against the built-in
`local.public` catalog and database. Start a [local instance](../CONTRIBUTING.md#run-locally)
first. The HTTP examples use curl with HTTP/2 support. The Flight example
uses the Python `pyarrow` package.

## HTTP API

Submit one read-only SQL query using `POST /v1/query`. The catalog and database define its scope and default table resolution. SQL is parsed and checked with DataFusion's read-only SQL options before execution.

```sh
curl --http2-prior-knowledge -X POST http://localhost:8080/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"catalog":"local","database":"public","sql":"SELECT 42 AS answer"}'
```

For a small result, the default HTTP 200 response includes these fields.

```json
{"columns":[{"name":"answer","data_type":"Int64","nullable":false}],"rows":[{"answer":42}]}
```

When a result exceeds the inline threshold, HTTP 202 returns columns, a `cursor_url`, and a `flight_ticket`. The cursor holds the original batch iterator, including batches already inspected for the threshold. Consume it once over HTTP or Flight before it expires. Use one of the following commands per cursor.

```sh
curl --http2-prior-knowledge 'http://localhost:8080/v1/cursors/<id>?format=ndjson'
curl --http2-prior-knowledge 'http://localhost:8080/v1/cursors/<id>?format=arrow' -o result.arrow
```

### Exact Query Caching

Request caching when a query has no completed cached result:

```json
{"catalog":"local","database":"public","sql":"SELECT 42 AS answer","cache":{"ttl_seconds":300}}
```

The backend keys the cache by the exact submitted SQL, catalog, and database. After the result iterator completes successfully, its Arrow IPC bytes can be reused by any client of that backend for the requested TTL. A request with no `cache` options reads an existing entry and executes normally on a miss without populating the cache. A hit retains its original expiration even if the new caller requests another TTL. Set `"cache":{"bypass":true}` to execute without consulting or populating the cache. Case, spacing, and namespace differences produce distinct keys.

Probe inserts individual uncompressed Arrow IPC batches into Foyer as they are produced. A completed query manifest identifies their original order and supplies the expiration. Results can span the memory and disk tiers, with the entry limit applying to each individual batch. A batch that cannot be cached skips population for the whole query and live delivery proceeds. Abandoned or failed executions never publish incomplete manifests. On lookup, a missing batch invalidates the manifest and the query executes live. Cache hits skip DataFusion admission and fetch batches on demand through the same preview and single-use cursor APIs. An issued cursor retains its manifest after TTL expiry, subject to Foyer capacity eviction. If a batch disappears during a replay, the stream fails explicitly and the client can retry the query. Catalog management changes invalidate existing manifests on the backend. External Iceberg table changes remain subject to the chosen TTL.

Each result still has a fresh query ID. A hit is indicated by `cache_hit: true` in the JSON envelope, `X-Probe-Cache-Hit: true` in HTTP/Flight metadata, or the GraphQL `cacheHit` field. There is no engine assignment on a hit, so engine identity fields are null and engine identity headers are omitted.

#### Cache Population Status

Inline JSON and cursor envelopes expose a `cache` object containing `status`, `reason`, and `requested_ttl_seconds`. HTTP and Flight response metadata include `X-Probe-Cache-Status` and, when applicable, `X-Probe-Cache-Rejection-Reason`. GraphQL exposes `cache { status reason requestedTtlSeconds }` on the result and subscription batch types. Streaming responses can start with a pending outcome. Poll `GET /v1/queries/{query_id}` on the owning backend for the current execution, delivery, and cache population state regardless of which protocol submitted the query.

```json
{
  "query_id": "7a82ea4d-1997-4b29-a503-d4b66808be88",
  "status": "completed",
  "delivery_status": "completed",
  "cache": {
    "status": "rejected",
    "reason": "capacity_exhausted",
    "requested_ttl_seconds": 300
  }
}
```

Cache states are `not_requested`, `bypassed`, `hit`, `pending`, `stored`, and `rejected`. `stored` records successful publication at completion, even if the cache later evicts or expires the result. Rejected population preserves successful live query delivery. The reason identifies a disabled cache, capacity exhaustion, an oversized entry, memory pressure, encoding failure, eviction before completion, catalog change, a superseding capture, query failure, cancellation, incomplete delivery, or a schema-only request. Query status remains available while work is active and according to the configured query history retention after completion. A missing or expired history entry returns HTTP 404.

### Encodings

NDJSON emits a JSON object per row with newlines between records. JSON, NDJSON, and GraphQL rows disambiguate repeated column and nested struct field names with numeric suffixes while preserving existing names. For example, fields `n`, `n`, and `n_2` become `n`, `n_3`, and `n_2`.

Decimal values are strings containing exact digits. Integers outside JavaScript's safe integer range are strings, while safe integers and finite floating-point values are numbers.

Non-string map keys are serialized as JSON string keys using Arrow's display format, including in nested maps. Integer keys retain exact decimal digits. Colliding display strings receive numeric suffixes to preserve every entry. Column type metadata retains the original key type. Nonfinite floats use the strings `NaN`, `Infinity`, and `-Infinity`. Nulls remain JSON nulls.

Native Arrow preserves the original schema and numeric types. HTTP Arrow uses `application/vnd.apache.arrow.stream`. Set `response_type` in the query request to `json`, `ndjson`, or `arrow` to select inline representation and the suggested cursor format. A cursor's `format` parameter can override that preference.

### Cursor Lifetime

Each cursor is single-use across protocols, expires automatically, and cancellation drops the active query iterator. HTTP HEAD returns 405 and preserves the cursor for a later GET or Flight DoGet.

For a direct streaming POST response, set `"stream": true` with `response_type` set to `arrow` or `ndjson`. This streams the original batch iterator immediately after planning. Each batch is pulled on demand through a one-batch channel and may be sliced along row boundaries into fitting encoded chunks. An individual row or required schema that exceeds the encoded limit returns an error.

### Result Limits

Automatic inline/cursor selection retains inspected Arrow batches in Probe while checking result size, including the complete inline JSON response envelope. Batch reservations count shared Arrow backing allocations once within each batch, including buffers shared by IPC-decoded columns. An oversized inline preview is promoted to a cursor using the same query and buffered batches. Cursor expiry begins when the response has completed and the ticket buffer has been released by the transport. That preview memory is attributed to its engine as `buffered_result_bytes`. JSON encoding can allocate additional transient buffers outside DataFusion's reservation accounting, and DataFusion operators may hold their own execution state.

### Query and Engine Identifiers

Successful query and cursor responses include `X-Probe-Query-Id`, `X-Probe-Backend-UUID`, and `X-Probe-Cache-Hit`. Engine-executed queries also include `X-Probe-Engine-Id` (zero-based pool index) and `X-Probe-Engine-UUID`. JSON envelopes carry the same identities. Flight includes these values in response metadata and GraphQL exposes them as selectable fields on its result and batch types. Disconnecting cancels the stream and releases its resources.

## Arrow Flight

Probe implements native Arrow Flight over gRPC. Submit the same query JSON as a command descriptor with `GetFlightInfo`, then pass its ticket to `DoGet`. An HTTP or GraphQL cursor's `flight_ticket` can also be passed directly to `DoGet` as UTF-8 bytes. IPC encoding runs on bounded blocking workers, with concurrency capped at the process's available CPU parallelism. Each stream encodes one chunk at a time under the shared result memory budget.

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

The optional `cache` argument is available on both `sql` and `sqlBatches`. For example, `cache: {ttlSeconds: 300}` populates on a miss, and `cache: {bypass: true}` bypasses the cache. Metadata-only planning does not populate the result cache.

Each document contains exactly one operation with one `sql` or `sqlBatches` field and at most one optional named or inline fragment. Repeated fragments, nested fragments, and multiple operations are rejected before GraphQL validation or engine admission. Separate requests and subscriptions can run concurrently. Schema introspection has its own bounded selection budget for GraphiQL and client tooling.

When a connection reaches its operation limit, Probe sends a resource-exhausted error for the newly submitted operation. Existing subscriptions continue. Oversized result events likewise report a resource-exhausted execution error within their operation.

Select `cursorUrl` or `flightTicket` when using `sql` with potentially large results. Probe revokes unpublished cursors if response encoding fails, the response is dropped before publication, or the GraphQL selection omits both tickets.

When `sql` or `sqlBatches` selects only schema and identity fields, Probe plans the query and returns the metadata without running the batch iterator. A metadata-only subscription emits one schema event and completes. These operations have zero produced and delivered records, appear in the inspector as Schema Only, and contribute to metadata workload metrics and aggregate capacity recommendations.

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

### Batch Subscriptions

For streaming reads, open `ws://localhost:8080/graphql` using the GraphQL WebSocket subprotocol `graphql-transport-ws` and subscribe to `sqlBatches`.

```graphql
subscription {
  sqlBatches(catalog: "local", database: "public", sql: "SELECT n FROM generate_series(1, 20000) AS t(n)") {
    columns { name dataType nullable }
    rows
  }
}
```

Each subscription event contains JSON rows from one DataFusion record batch, with its column schema. When the selected response would exceed the encoded byte limit, the same record batch is sliced into multiple events. A successful query with zero rows emits one event with the column schema and an empty rows array before completing.

The subscription reads the original batch iterator directly, without the inline response threshold or a cursor. It completes when the query finishes, and unsubscribing or disconnecting releases the active query. Mutations and SQL writes are rejected.

---

[Contents](../README.md)   |   Next · [Iceberg catalogs](catalogs.md)
