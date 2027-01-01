# Admission and capacity

Start with the scope of the delay. Did the request reach an engine?
Check admission and queueing first, then compare the engine with the pool
and the other backends. [The console](console.md) shows the assignment for
an individual query.

## Admission and timeouts

With admission enabled, HTTP, GraphQL, and Flight share a bounded FIFO queue. The backend first compares aggregate CPU and memory pressure to the backend thresholds. If there is shared headroom, it selects an engine whose measured CPU and DataFusion reservations are below the engine thresholds and whose query-count ceiling has room. When CPU sampling is available, an engine with active work waits for a fresh CPU reading after each admission before increasing concurrency again. With the default three engines, up to 12 queries can hold reservations when there is resource headroom, and 64 can wait. Least-used routing chooses the lowest normalized CPU or memory pressure, using active query count to break ties. A query holds its reservation until the batch stream finishes, is dropped, or its unclaimed cursor expires.

Every engine owns a separate DataFusion memory pool, Tokio worker runtime, and Iceberg catalog clients initialized on that runtime, so Iceberg scans use the same engine's CPU accounting. Query planning and batch iteration execute on that runtime, and a single-batch channel propagates backpressure from the consumer. Linux and Windows OS thread clocks measure engine runtime CPU time. Utilization is CPU seconds divided by elapsed wall time and configured worker count, sampled every 250 ms. CPU readings include engine runtime worker and blocking-thread activity. Shared service tasks outside that runtime are excluded. DataFusion memory reservations account for operators that register allocations with its pool, so process RSS and other Arrow allocations may differ from the reported pool usage.

When no engine can admit more work, `queue` waits for capacity, `reject` fails immediately, and `queue_with_deadline` waits up to `PROBE_QUEUE_DEADLINE_MS`. Disabling admission allows the routing policy to dispatch directly to engines. An admission rejection returns HTTP `429`, Flight `RESOURCE_EXHAUSTED`, or the GraphQL `RESOURCE_EXHAUSTED` error code. The engine status endpoint includes per-engine utilization, saturation reasons, CPU sampling waits, queue occupancy, and rejection counts. Metrics track saturation as the highest of concurrency, memory, CPU, and spill pressures relative to their thresholds, and admission depth, wait time, and rejected requests by reason separately from execution time. Execution completion and cancellation update counters and release engine capacity as the worker finishes. Console SSE observers receive a shared pool snapshot sampled every 250 ms and refreshed on execution completion, with activity events flowing independently. OTLP export follows its configured interval.

Execution time accrues while Probe plans a query or polls its DataFusion iterator. Waiting in admission, waiting for a cursor claim, and waiting between consumer polls have independent limits. Client-side buffering and transport flow control determine when an idle consumer becomes visible to Probe. If a deadline expires, Probe cancels the worker and releases its slot even when the client has stopped polling. HTTP returns `504` if headers are still pending and terminates an already-started stream. GraphQL and Flight report `DEADLINE_EXCEEDED` where the transport can deliver an error.

On SIGINT or SIGTERM, Probe starts returning `503` from `/health` and rejects new and queued work. Clients can finish admitted queries and claim existing cursors during the drain window. Probe cancels remaining queries and drops pending cursors when the window expires. Set the deployment stop grace period above the drain duration so the process has time to close transports and flush telemetry. Compose exposes this through `PROBE_STOP_GRACE_PERIOD`, defaulting to `45s`.

## Admission Queue Providers

The [admission queue interface](../src/local/admission/mod.rs) grants a FIFO turn. The engine pool enforces the waiting limit and checks CPU, memory, and its concurrency ceiling before admitting the request. Embedding applications can inject an `AdmissionQueueConfig::Custom` provider. The default provider runs in memory.

For a local RabbitMQ broker, add the queue overlay to the base Compose file.

```sh
docker compose -f infrastructure/compose.yaml -f infrastructure/compose.rabbitmq.yaml up -d --build
```

For an existing broker, use the base service and set `PROBE_ADMISSION_QUEUE_BACKEND=rabbitmq` and `PROBE_RABBITMQ_URL`. Give the connection permission to declare, publish to, and consume from its temporary queue. The local overlay uses a private Compose network and local test credentials.

RabbitMQ queues opaque admission tickets on an exclusive queue per Probe instance. The SQL, client connection, and result iterator belong to the instance that received the request. The dispatcher receives confirmed tickets in FIFO order and retains them unacknowledged until admission or cancellation. It acknowledges cancelled tickets immediately even while an earlier ticket waits for capacity. The pool bounds live waiters and the dispatcher bounds pending submissions. A broker disconnect fails affected waiters with HTTP `503` or Flight and GraphQL `UNAVAILABLE`. A subsequent waiting request can reconnect. Requests that can run immediately use local engine capacity, and admission bypass or immediate rejection does not require a broker round trip. These tickets have the lifetime of a live request and are discarded if their owning instance exits.

The per-client waiting limit is applied before either FIFO provider is contacted. It uses `X-Probe-Client-Id` (including Flight metadata) when supplied and the peer IP otherwise. All unidentified embedded callers share an anonymous group. Excess tickets receive a resource-exhausted response and release their queue reservation on cancellation, admission or timeout. Reported IDs are suitable for fairness on the trusted network.

## Engine Discovery and Backend Monitoring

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
| `PROBE_MONITOR_STATE_FILE` | `config/monitor.runtime.json` | Persistent baseline file. Empty disables persistence |

## Reading the monitor

The monitor looks for sustained demand across every ready backend using saturation and queue samples, cumulative capacity rejections, and P95 queue wait. Each pool advertises cumulative query outcomes, Arrow output, latency histograms, slot phases and a fixed-size hashed query mix. Window rates and fleet-wide latency estimates combine SQL execution and schema planning from counter and histogram deltas, including activity between polls. Record and Arrow byte counts measure actual data output, and schema planning retains its own metrics for drill-down.

`add_engine` identifies backends below the configured pool limit with sufficient shared CPU, memory, and spill headroom throughout the window. Required memory includes the largest engine reservation limit and the observed overhead of caches, result buffers and process memory without counting overlapping measurements twice. `add_backend` indicates engine limits, inadequate shared headroom, CPU throttling or measured diminishing throughput returns. `consumer_bottleneck` identifies demand dominated by cursor and result delivery waits when compute resources have headroom.

Expansion recommendations select at most one backend per resource domain for each observation window. Set `PROBE_RESOURCE_DOMAIN` to the shared node identifier when deploying replicas. Linux defaults to the kernel boot ID and Windows to the computer name. For unknown domains the monitor suggests one expansion at a time.

After an engine-count increase, the monitor compares completed operations per second against the previous pool-size baseline. The comparison requires a full window, comparable arrival rate, query mix, share of schema planning, mean SQL result size, and sufficient demand on both sides. Marginal efficiency is the relative throughput increase divided by the relative increase in engine count. Baselines persist across process restarts under `/var/lib/probe` in Compose and expire at the configured age. Individual endpoint addresses should remain stable across changes in pool size.

Linux capacity telemetry samples the backend's cgroup v2, visible parent cgroups, effective CPU set and host. Windows capacity telemetry uses host CPU and physical memory. Set container or pod limits to constrain the backend's resource budget. Unmeasured capacity yields `insufficient_data` when it prevents a decision. The recommendation is advisory. Probe does not resize pools or route SQL using these observations.

### Memory accounting

The engine list's `resources` object exposes the aggregate gate, all measured CPU and memory constraints, remaining headroom and the memory breakdown. `process.rss_bytes` measures total resident process memory. `process.rust_heap_live_bytes` counts live Rust allocator requests, including Arrow allocations made through the allocator. Anonymous, mapped-file and shared resident pages, cgroup file cache, DataFusion reservations, retained result buffers and DataFusion metadata caches are overlapping views of the same allocations. They must not be added together.

The disk manager reports spill bytes and active spill files separately from RAM. Linux admission uses the cgroup's working set, subtracting reclaimable inactive file pages while retaining dirty and writeback pages in its pressure estimate. The raw cgroup memory charge is also reported.

### Spill limits

Use `PROBE_SPILL_ENABLED`, `PROBE_SPILL_DIR`, `PROBE_POOL_SPILL_LIMIT_BYTES`, `PROBE_POOL_SPILL_THRESHOLD`, `PROBE_ENGINE_SPILL_LIMIT_BYTES`, and `PROBE_SPILL_MIN_FREE_BYTES` to configure DataFusion's temporary storage. The default pool budget is 100 GiB, capped at startup by filesystem availability minus 1 GiB of reserved free space. Probe divides the effective budget among the engines and applies any smaller explicit per-engine limit. Each engine receives its own spill directory inside the configured location (or the OS temporary directory).

Before admitting a query, Probe sums the engines' current spill usage and applies the pool threshold (85% by default), as well as the filesystem free-space reserve. Saturation invokes the configured admission policy. Set the threshold to `1.0` to admit up to the full effective budget. The `resources.disk` object and `probe.backend.spill` metrics expose the native quota, admission limit, remaining headroom and available filesystem space. Existing queries continue under stock DataFusion's per-engine spill quotas, which are checked after writes.

## Ingress and storage pressure

- Query submission rejections at ingress contribute to the pool's submitted and capacity-rejected workload counters. Cursor and other ingress rejections have separate counters. `probe.ingress.rejected` reports the transport and request kind even when the request never reaches an engine.
- `probe.ingress.connections.active`, `probe.ingress.connections.rejected`, and `probe.ingress.connections.timeout` expose socket capacity usage, connection-limit rejections and header/idle deadlines by transport. These connections are measured independently of engine admission.
- Ingress-only saturation with spare compute capacity yields `ingress_bottleneck`. Catalog preflight rejections have their own counters and can yield `catalog_bottleneck`. Flight schema calls expose separate metadata submission, active, queued, rejection, completion and latency metrics. Metadata-only pressure is excluded from SQL demand estimates.
- HTTP request bodies and WebSocket initialization have a configurable deadline. HTTP and Flight result delivery watchdogs release unpolled sources and permits when flow control stops progress. If the transport cannot reset a stalled stream, Probe closes that connection to release retained transport buffers, which also interrupts its multiplexed streams. Cursor envelopes and Flight metadata responses enforce the encoded byte ceiling. Catalog mutations stop accepting new work during drain, and in-progress local registry writes are tracked until they complete or the process reaches its drain deadline.
- Pool and engine storage telemetry reports in-flight requests and waiting requests. Shared waiting counts cover the catalog and pool storage gates. Sustained shared waiting across the monitor window yields `storage_bottleneck` when all otherwise eligible backends are storage limited. Storage-limited backends are excluded from engine expansion and marginal-throughput baselines. The heuristic measures observed local gate contention and exposes open storage circuits separately.

---

Previous · [Query inspection](console.md)   |   [Contents](../README.md)   |   Next · [Deployment](deployment.md)
