# Configuration Reference

Look up the service defaults below. The [Compose deployment](deployment.md)
also has host-side settings for ports, mounts and resource limits.
See [backend monitoring](capacity.md#engine-discovery-and-backend-monitoring)
for the `PROBE_MONITOR_*` settings.

## Listeners

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_HTTP_ADDR` | `127.0.0.1:8080` | HTTP listener |
| `PROBE_FLIGHT_ADDR` | `127.0.0.1:50051` | Flight gRPC listener |

## Engines and Memory

| Environment variable | Default | Purpose |
| --- | --- | --- |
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

## Spill and Resource Domains

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_SPILL_ENABLED` | `true` | Enable DataFusion temporary disk storage |
| `PROBE_SPILL_DIR` | OS temp | Optional parent directory for engine spill files |
| `PROBE_ENGINE_SPILL_LIMIT_BYTES` | `0` | Optional per-engine ceiling in bytes, zero uses its share of the pool budget |
| `PROBE_POOL_SPILL_LIMIT_BYTES` | `107374182400` | Combined spill ceiling across engines |
| `PROBE_POOL_SPILL_THRESHOLD` | `0.85` | Fraction of the effective combined spill ceiling at which admission stops |
| `PROBE_SPILL_MIN_FREE_BYTES` | `1073741824` | Minimum available filesystem space reserved for other use |
| `PROBE_RESOURCE_DOMAIN` | auto | Stable shared node identity for expansion recommendations |

## Admission Queues

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_QUEUE_CAPACITY` | `64` | Maximum queries waiting for admission across the pool |
| `PROBE_CLIENT_QUEUE_CAPACITY` | `16` | Maximum queued requests for a client or peer, clamped to the pool queue size. Zero uses the full pool queue. |
| `PROBE_ADMISSION_QUEUE_BACKEND` | `memory` | FIFO provider, `memory` or `rabbitmq` |
| `PROBE_RABBITMQ_URL` | unset | AMQP or AMQPS endpoint required by the RabbitMQ provider |
| `PROBE_RABBITMQ_TIMEOUT_MS` | `5000` | Broker connection, publish confirmation, and acknowledgment timeout |
| `PROBE_SATURATION_POLICY` | `queue_with_deadline` | `queue`, `reject`, or `queue_with_deadline` when all engines are saturated |
| `PROBE_QUEUE_DEADLINE_MS` | `30000` | Maximum wait for `queue_with_deadline` |

## Catalogs

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_CATALOG_CONFIG` | `config/catalogs.json` | Boot-time catalog configuration |
| `PROBE_CATALOG_REGISTRY` | `config/catalogs.runtime.json` | Writable, persistent runtime catalog configuration |
| `PROBE_CATALOG_MAX_COUNT` | `64` | Maximum configured catalogs across boot and runtime registry |
| `PROBE_CATALOG_MAX_REGISTRY_BYTES` | `4194304` | Maximum serialized catalog configuration file size |
| `PROBE_CATALOG_BREAKER_ENABLED` | `true` | Enable per-catalog circuit breaking across the engine pool |
| `PROBE_CATALOG_BREAKER_FAILURES` | `3` | Consecutive metadata failures before opening the breaker |
| `PROBE_CATALOG_BREAKER_COOLDOWN_MS` | `30000` | Cooldown before a single recovery probe is allowed |
| `PROBE_CATALOG_CALL_TIMEOUT_MS` | `10000` | Deadline for each catalog SDK metadata operation |
| `PROBE_CATALOG_MAX_INFLIGHT_PER_CATALOG` | `4` | Maximum concurrent metadata calls across all engines per catalog |
| `PROBE_CATALOG_FAIL_FAST_BOOT` | `false` | Require every boot catalog to connect before starting the service |
| `PROBE_CATALOG_RECONNECT_MS` | `5000` | Initial retry delay for unconnected boot/runtime catalogs. Exponential backoff up to 60 seconds |

## Storage and Iceberg Reads

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_STORAGE_POOL_IO_LIMIT` | `24` | Shared concurrent Iceberg storage read operations |
| `PROBE_STORAGE_ENGINE_IO_LIMIT` | `8` | Concurrent storage operations per engine |
| `PROBE_STORAGE_CATALOG_IO_LIMIT` | `8` | Concurrent storage operations per catalog across engines |
| `PROBE_ICEBERG_MANIFEST_CONCURRENCY` | `2` | Manifest file and entry planning concurrency per scan |
| `PROBE_ICEBERG_FILE_CONCURRENCY` | `2` | Concurrent data files per scan |
| `PROBE_ICEBERG_RANGE_CONCURRENCY` | `4` | Concurrent range reads per data file |
| `PROBE_STORAGE_BREAKER_ENABLED` | `true` | Enable per-catalog storage circuit breaking |
| `PROBE_STORAGE_BREAKER_FAILURES` | `3` | Storage failures before opening the circuit |
| `PROBE_STORAGE_BREAKER_COOLDOWN_MS` | `30000` | Recovery probe delay for storage circuit |
| `PROBE_STORAGE_CALL_TIMEOUT_MS` | `10000` | Deadline for storage permit acquisition and separately for each actual read operation |

## Results and Encoding

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_INLINE_ROWS` | `1000` | Inline row limit |
| `PROBE_INLINE_BYTES` | `1048576` | Inline Arrow memory and complete JSON response size limit |
| `PROBE_RESULT_BUDGET_BYTES` | `268435456` | Shared result buffer and encoder reservation ceiling |
| `PROBE_MAX_BATCH_BYTES` | `33554432` | Maximum Arrow batch memory admitted to result handling |
| `PROBE_MAX_CURSOR_BYTES` | `67108864` | Maximum retained Arrow memory per cursor preview |
| `PROBE_MAX_ENCODED_BYTES` | `67108864` | Maximum encoded result chunk or response per encoder |

## Query Result Cache

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_QUERY_CACHE_MEMORY_BYTES` | `67108864` | Foyer memory tier capacity. Zero disables query-result caching |
| `PROBE_QUERY_CACHE_DISK_BYTES` | `0` | Foyer disk tier capacity. Zero uses memory only |
| `PROBE_QUERY_CACHE_DIR` | unset (Compose uses `/var/lib/probe/query-cache`) | Exclusive writable directory per backend, required when disk caching is enabled |
| `PROBE_QUERY_CACHE_MAX_ENTRY_BYTES` | `8388608` | Maximum encoded size of an individual Arrow IPC batch or schema entry |
| `PROBE_QUERY_CACHE_MAX_ENTRIES` | `4096` | Maximum completed query manifests in the TTL index |
| `PROBE_QUERY_CACHE_MAX_TTL_SECONDS` | `3600` | Maximum TTL a client may request |

Foyer's disk tier uses a dedicated cache file and reuses bounded storage blocks. Each batch is stored as uncompressed native Arrow IPC bytes. A query may span any number of batches that fit the configured combined tiers and Foyer's eviction policy. The effective per-batch entry ceiling is also constrained by the memory tier and encoded-result limit. Entries are considered expired on backend restart. Cache capacity is separate from DataFusion spill capacity and the shared result budget, which also bounds each batch's encoding and replay workspace. The disk capacity must fit at least three blocks sized for the maximum cacheable entry.

## Requests and Subscriptions

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_MAX_INGRESS_REQUESTS` | `128` | Shared query-submission and direct-streaming ceiling across transports |
| `PROBE_MAX_CURSOR_REQUESTS` | `128` | Independent HTTP cursor and Flight ticket redemption ceiling |
| `PROBE_MAX_ADMIN_REQUESTS` | `16` | Independent catalog and administrative request ceiling |
| `PROBE_MAX_UI_REQUESTS` | `32` | Independent static file, documentation, and unmatched-route request ceiling |
| `PROBE_MAX_EVENT_STREAMS` | `16` | Independent live query-flow subscriber ceiling |
| `PROBE_MAX_WS_CONNECTIONS` | `32` | Maximum concurrent GraphQL WebSocket connections |
| `PROBE_MAX_WS_OPERATIONS` | `8` | Maximum ongoing operations per GraphQL WebSocket |
| `PROBE_WS_ALLOWED_ORIGINS` | unset | Additional comma-separated allowed browser origins |

## Cursors and Query History

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_CURSOR_TTL_SECONDS` | `60` | Time allowed to claim a cursor after its ticket response is published |
| `PROBE_CURSOR_CAPACITY` | `128` | Maximum outstanding cursors |
| `PROBE_QUERY_HISTORY_CAPACITY` | `128` | Maximum retained terminal query records per backend. Zero disables completed history |
| `PROBE_QUERY_HISTORY_TTL_SECONDS` | `3600` | Retention from terminal execution and delivery. Zero uses capacity alone |

## Timeouts and Connections

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_EXECUTION_TIMEOUT_MS` | `120000` | Total wall-clock budget for planning and polling DataFusion batches |
| `PROBE_STREAM_IDLE_TIMEOUT_MS` | `30000` | Maximum time waiting on a consumer to request more response data, including admin and event streams, or on a WebSocket send |
| `PROBE_REQUEST_BODY_TIMEOUT_MS` | `30000` | Maximum time to receive an HTTP or Flight request body or initialize a GraphQL WebSocket connection |
| `PROBE_MAX_HTTP_CONNECTIONS` | `512` | Concurrent accepted HTTP TCP connections, including connections without a complete request |
| `PROBE_MAX_FLIGHT_CONNECTIONS` | `512` | Concurrent accepted Flight TCP connections |
| `PROBE_CONNECTION_HEADER_TIMEOUT_MS` | `10000` | Deadline for the first request headers on a newly accepted connection |
| `PROBE_CONNECTION_IDLE_TIMEOUT_MS` | `60000` | Close an established HTTP or Flight connection after this time without an active request |
| `PROBE_DRAIN_TIMEOUT_MS` | `15000` | Shared deadline for admitted execution, unclaimed cursors and active result delivery on shutdown |

## Console and Telemetry

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PROBE_UI_DIR` | `web/dist` | Directory containing the built React console |
| `PROBE_GRAFANA_ENABLED` | `false` | Show the Observability section when Grafana has a valid URL |
| `PROBE_GRAFANA_URL` | unset | Browser-accessible HTTP or HTTPS link to Grafana or a dashboard. Required when enabled |
| `RUST_LOG` | `info` | Log filters. Set `PROBE_LOG_FILTER` in Compose (defaults to `warn,probe=info`) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | Shared OTLP gRPC metrics, logs, and traces endpoint |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | unset | Metrics-specific OTLP gRPC endpoint, overriding the shared one |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | unset | Logs-specific OTLP gRPC endpoint, overriding the shared one |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | unset | Trace-specific OTLP gRPC endpoint, overriding the shared one |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on` | OpenTelemetry SDK trace sampling policy |
| `OTEL_TRACES_SAMPLER_ARG` | `1.0` | Probability for ratio-based trace samplers |
| `OTEL_EXPORTER_OTLP_HEADERS` | unset | Comma-separated OTLP export headers |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | SDK default | OTLP request timeout in milliseconds |
| `OTEL_METRIC_EXPORT_INTERVAL` | SDK default | Metric export interval in milliseconds. The observability overlay uses 5000 |
| `OTEL_SERVICE_NAME` | `probe` | Service name used for OTLP logs, metrics, and traces |
| `OTEL_RESOURCE_ATTRIBUTES` | unset | Deployment and instance labels, such as `service.instance.id=probe-01` |

## DataFusion Session Configuration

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

---

Previous · [Deployment](deployment.md)   |   [Contents](../README.md)   |   Next · [Service boundaries](architecture.md)
