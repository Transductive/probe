# Query Inspection

Open the [Query Console](http://localhost:8080/) after [starting Probe](../CONTRIBUTING.md#run-locally).
An active query can be computing, waiting for a cursor claim or delivering
a result. Start with the query's engine assignment before interpreting load.

The SQL Workspace offers existing-cache, populate-on-miss, and bypass modes with a client-selected TTL. A cached response has a fresh query ID and the inspector displays Result Cache instead of an engine assignment. The Query Inspector reports cache population status, the requested TTL, and any cache rejection reason independently of execution and delivery. Query Flow reports shared cache capacity and counts, and cache replay consumes no DataFusion engine slot. Clients can also retrieve the lightweight query status through `GET /v1/queries/{id}`.

![Probe Query Console showing a live admission queue and three DataFusion engines](images/query-console.png)

*The live Query Console during a synthetic workload. Each query is inspectable, including its SQL, client attribution, and engine assignment.*

## Trace a Query to Its Engine

1. Select a query tile in Query Flow or a row in query history. The Query Inspector shows the assigned **Engine** and **Engine UUID**. A queued query can still be unassigned.
2. Match the UUID to the DataFusion engine in the same backend. The console displays engine ID `1` as **Engine 02**. The UUID identifies that engine instance until restart.
3. Compare active queries with the concurrency limit, CPU and reserved memory with their thresholds, and spill bytes with the engine's spill limit. The [engine](../src/local/engine.rs) takes the highest of these ratios as its saturation score. For example, 92% CPU against an 85% threshold gives 1.08× CPU pressure. Any ratio at or above 1 makes the engine saturated.

For an API lookup, read `query.engine_uuid` from `GET /v1/admin/queries/{id}` or use the `X-Probe-Engine-UUID` header from a successful SQL response. Send `GET /v1/engines/{uuid}` to the same backend. Check `saturation`, `saturated`, and `saturation_reasons` for engine pressure. Check `accepting_queries` separately for admission eligibility. Shared backend limits, CPU sampling, and draining can also prevent admission.

This snapshot covers the entire engine at the time of the lookup. Use the query's timing and telemetry from the same interval to investigate pressure during an earlier execution. [Explore a sample query trace](https://transductive.github.io/probe/#example).

## When a Query Holds the Last Slot

Use a disposable local instance to see how an engine can reach its
concurrency limit with CPU to spare. From the repository root, start
one engine with one slot and a one-row limit for inline results.

```sh
PROBE_POOL_SIZE=1 PROBE_ENGINE_CONCURRENCY=1 PROBE_INLINE_ROWS=1 \
  docker compose -p probe-slots -f infrastructure/compose.yaml up -d --build
```

Open the [Query Console](http://localhost:8080/) and submit this request
from a terminal using curl with HTTP/2 support. The query generates its
own rows, so it needs no external catalog.

```sh
curl --http2-prior-knowledge -i http://localhost:8080/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"catalog":"local","database":"public","sql":"SELECT * FROM generate_series(1, 100000)"}'
```

1. **Leave the cursor unclaimed.** The HTTP 202 response includes a
   `cursor_url`. Select the query in the console and match its **Engine
   UUID** to the engine. Watch **Cursor Wait** increase. The
   engine has one active query against a limit of one, so concurrency
   alone puts it at saturation.
2. **Submit another query.** Run [the small HTTP example](queries.md#http-api)
   in a second terminal. With the default admission policy, it waits in
   the queue and has no engine assignment yet.
3. **Consume the first result.** In the first terminal, run
   `curl --http2-prior-knowledge -sS 'http://localhost:8080<cursor_url>' -o /dev/null`.
   Replace `<cursor_url>` with the entire returned path, including its
   format parameter. Once the first query releases its slot, the second
   can run.

The default cursor lifetime is 60 seconds and the admission deadline is
30 seconds. If either expires, repeat with a fresh cursor. Stop the local
instance with `docker compose -p probe-slots -f infrastructure/compose.yaml down`.

This example uses a query that still has batches to produce. A cursor
can also outlive execution. In that case a client may still be waiting
to collect the result after the engine has released its slot.

## Query Flow and History

The Compose build includes the React console at [http://localhost:8080](http://localhost:8080). The query flow tree receives server-sent events from `GET /v1/admin/events`: an initial snapshot, resource snapshots every 250 ms, and query lifecycle, batch progress, and result delivery events. The event buffer is bounded, progress is coalesced per query, and lagging or reconnecting listeners resynchronize with a fresh snapshot. `GET /v1/admin` returns the current state. Output branches count batches and rows emitted by the actual consuming endpoint, including cursors claimed over a different protocol.

Click or right-click a query tile or query history row to open its inspector. `GET /v1/admin/queries/{id}` returns the original SQL (up to 64 KiB), query lifecycle, output channel, peer address, reported client ID and user agent when available.

Clients can pass `X-Probe-Client-Id` in HTTP headers or Flight metadata. Client identifiers are caller-reported, with no authenticated identity in the MVP. SQL is served on demand by the inspector and omitted from event streams, snapshots, logs, metrics and spans.

Activity totals reset with the service. By default, completed query history retains the latest 128 terminal records for up to one hour. Active queries remain inspectable independently of the history limits.

The status snapshot reports configured retention and retained record count. The topology reports the current standalone node and its engine pool.

![Probe Query Inspector showing the original SQL, client attribution, timing, and physical plan of a live query](images/query-inspector.png)

*Query Inspector for a synthetic query awaiting cursor redemption, with native execution profile and operator metrics.*

## Execution and Delivery

Execution and delivery have independent statuses. Unclaimed cursors and ongoing deliveries remain inspectable and cancellable after their engine releases its slot, even with completed history disabled. The history retention clock starts after both lifecycles terminate. The traffic snapshot separately counts abandoned cursor deliveries.

Query trace IDs are available in the inspector when tracing is configured. A trace includes admission, planning, catalog SDK operations, execution, Iceberg file planning and storage reads, and delivery. The execution span covers the lifetime of the lazy iterator, including waits for demand. Read spans contain observed storage bytes, including partial reads on cancellation. HTTP, GraphQL WebSocket handshakes, and Flight metadata accept W3C `traceparent` and `tracestate` for correlation with clients. Find a sampled trace by its ID in Grafana Explore using the Tempo datasource.

`POST /v1/admin/queries/{id}/cancel` requests cancellation by query UUID (HTTP 202). Queued requests release their admission ticket, running requests receive cooperative cancellation, and unclaimed cursors are invalidated. The admin inspector offers the same action for active queries. Cancellation requests use a separate bounded HTTP control capacity so saturated query ingress cannot prevent them from reaching the backend.

Query details include a bounded physical execution profile with observed DataFusion operator metrics and Iceberg scan provenance. Snapshot identifiers are transmitted as exact strings. The profile captures storage range bytes requested by the native Iceberg Arrow reader (data and delete files), selected file size, files selected and files eliminated by combined Iceberg partition/file pruning when snapshot totals and complete file planning are available. Cancelled scans may contain partial metrics. Profiles are refreshed on demand and retained in memory with query history.

The inspector breaks engine slot time into Planning, Execution, Cursor Wait, and Delivery Wait. Execution includes asynchronous work inside DataFusion, including storage reads. Delivery Wait measures time between iterator polls while Probe waits for the consumer, including serialization and backpressure. Prometheus receives the active slots per phase (`probe_engine_slots`) and the completed-query phase duration histogram (`probe_query_slot_phase_duration_seconds`), each labeled by engine and phase.

## Catalog Explorer

The [catalog explorer](http://localhost:8080/#/catalogs) browses registered catalogs, databases and tables, and provides forms for adding REST and Glue catalogs, creating namespaces, creating Iceberg tables from schema JSON, or registering existing table metadata. Catalog listings report independent metadata and storage circuits, consecutive failures, cooldown, and concurrency.

A circuit opens on repeated upstream errors or timeouts, rejects new queries before engine admission, and allows one recovery operation after the cooldown. Missing files and ordinary catalog domain errors do not open the circuits. The concurrency limits remain active with circuit breaking disabled. Storage reads acquire catalog, engine and pool permits before issuing requests and release them on success, error or cancellation. Iceberg scan planning and range concurrency use explicit settings and Arrow batches use the engine's configured batch size. Engine and pool storage telemetry includes outstanding I/O and configured limits. Catalogs that cannot connect at startup retry in the background with bounded exponential backoff. `PROBE_CATALOG_FAIL_FAST_BOOT=true` preserves required boot catalog behavior.

## SQL Workspace

The [SQL workspace](http://localhost:8080/#/sql) includes Monaco SQL highlighting, catalog and database selectors, a table browser, query cancellation, result metrics and a paginated preview. Open a table from the catalog explorer to generate a limited SELECT. The workspace decodes native Arrow IPC batches as they arrive. The preview retains up to 1,000 rows (fewer for wide results), while row and batch counts cover the full stream. Arrow IPC downloads preserve the original result bytes. NDJSON downloads encode the captured Arrow rows. The browser bounds the download buffer at 64 MiB. For larger results the explicit rerun-and-save controls stream a fresh native Arrow or NDJSON response directly to a file in a browser that supports the File System Access API.

## API References

Visit [http://localhost:8080/docs](http://localhost:8080/docs) for the integrated references.

- Swagger UI reads the OpenAPI document at `/docs/openapi.json` and sends HTTP requests to Probe.
- GraphiQL uses the live `/graphql` endpoint for queries and WebSocket subscriptions. Download the runtime-generated SDL at `/docs/schema.graphql`.
- Arrow Flight documentation includes the upstream Flight.proto, generated protoc-gen-doc reference, supported operations, and PyArrow and Rust examples.

---

Previous · [Iceberg catalogs](catalogs.md)   |   [Contents](../README.md)   |   Next · [Admission and capacity](capacity.md)
