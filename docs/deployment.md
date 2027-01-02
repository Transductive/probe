# Deployment

Probe has no built-in authentication. Keep the listeners private while you
configure access. The catalog API can write metadata and the console can
show query text. Review [catalog credentials](catalogs.md) before exposing
either endpoint.

## Start the Service

Copy [infrastructure/.env.example](../infrastructure/.env.example) to `infrastructure/.env` and set the values for the target host. From the repository root, start the standalone service.

```sh
docker compose --env-file infrastructure/.env -f infrastructure/compose.yaml up -d --build
```

Compose publishes HTTP and Flight on `PROBE_HOST_BIND` (loopback by default) using `PROBE_HTTP_PORT` and `PROBE_FLIGHT_PORT`. It sets the in-container listeners to `0.0.0.0:8080` and `0.0.0.0:50051`. For a prebuilt image, set `PROBE_IMAGE` to its registry tag or digest and use `up -d --no-build`. Direct binary deployments use `PROBE_HTTP_ADDR`, `PROBE_FLIGHT_ADDR`, and `PROBE_UI_DIR` instead.

The multi-stage Docker build compiles an optimized, symbol-stripped Rust executable and the React console. The pinned Chainguard `glibc-dynamic` runtime contains the executable, console assets, and required system libraries. Its entrypoint runs Probe directly as UID 65532. Ensure existing persistent volumes from older root-running images are writable by that UID before upgrading.

## Access and Persistence

- Put public access behind an authenticated TLS gateway, or keep Probe on a trusted private network. The API, console, SQL inspector, and HTTP catalog management routes have no built-in authentication. The gateway needs to preserve streaming for HTTP cursors and SSE, WebSocket upgrades for GraphQL subscriptions, and HTTP/2 for Flight. Use `GET /health` for the HTTP health check. Enforce separate permissions at the gateway for catalog writes, credential and storage access, query inspection, and admin telemetry.
- Mount the boot catalog file read-only with `PROBE_CATALOG_CONFIG_FILE`, using [catalogs.example.json](../catalogs.example.json) as the REST and Glue reference. Use endpoints reachable from the container. Give the service credentials for its Iceberg catalog and object store through the platform's workload identity or secret injection. For a direct container deployment, mount a writable directory for `PROBE_CATALOG_REGISTRY`, owned by UID 65532. Compose provides the `probe-catalogs` volume. Back it up if you use the catalog management routes.

- Browser WebSocket upgrades accept the listener's host and configured extra origins. Non-browser clients may omit `Origin`. Set `PROBE_WS_ALLOWED_ORIGINS` for an independently hosted console or a reverse proxy that rewrites the Host header.

- Route cursor claims and Flight ticket redemption to the instance that issued them. Cursor iterators, admission, and query history live in each process. Keep replica boot catalogs consistent and coordinate runtime catalog changes outside of Probe before operating multiple instances.

## Compute, Memory and Spill

- Set `PROBE_CONTAINER_CPUS` and `PROBE_CONTAINER_MEMORY` to the container budget. Size the engine worker count against CPU capacity and leave memory headroom above `PROBE_POOL_SIZE × PROBE_ENGINE_MEMORY_BYTES` for Arrow buffers, catalog clients, and the rest of the process. For bounded request wait, use `queue_with_deadline` and set `PROBE_QUEUE_DEADLINE_MS` below the gateway request timeout.
- Compose defaults to six CPUs and 4 GiB of process memory. The result budget accounts for retained Arrow data, active batch encoding work, and output buffers as their allocated capacity grows. Transport-owned buffers retain their reservations until released. Oversized batches or exhausted shared reservations fail with resource exhaustion. A failure after stream headers have been sent can terminate the response with a partial result. Clients should treat a failed or interrupted stream as incomplete. Query delivery metrics track server-side stream completion and interruption independently from execution outcomes.

- The application-wide spill budget and admission threshold work with the default temporary directory. For deployments requiring a physical filesystem quota, the optional `compose.spill.yaml` overlay accepts `PROBE_SPILL_HOST_DIR`, a provisioned directory writable by UID 65532. DataFusion 56 reserves bytes before spill writes. Probe repairs leaked accounting after filesystem write failures when an affected engine is idle with no active spill files.

## Telemetry

- Point OTLP at a private gRPC collector or sidecar that forwards to your metrics and logs backends. The current Probe exporter uses plaintext gRPC to that collector. For multiple instances, set a distinct `service.instance.id` via `OTEL_RESOURCE_ATTRIBUTES` before collecting their engine metrics together. Engine IDs are local to a process.

The OpenTelemetry instruments track active and completed queries, execution duration, planning duration, time to first batch, rows, batches, and Arrow byte counts. Metrics have engine and transport attributes, and completed queries distinguish success, error, and cancellation. Each engine owns its runtime resources and receives isolated query session configuration.

## Optional Grafana

To link to an existing Grafana deployment, set `PROBE_GRAFANA_ENABLED=true` and `PROBE_GRAFANA_URL` to the dashboard URL your users can open. Probe validates the URL at startup and exposes it through `GET /v1/admin/config`. When the feature is disabled, the console hides the Observability section. Query Flow still uses Probe's own live events. Grafana and OTLP export can be configured independently.

For local Prometheus, Loki, Tempo, Grafana, and the OpenTelemetry Collector, add the observability overlay.

```sh
docker compose -f infrastructure/compose.yaml -f infrastructure/compose.observability.yaml up -d --build
```

The overlay enables the console link and configures OTLP export to the bundled collector. Open the [Probe dashboard](http://localhost:3000/d/probe-query-engine/probe-query-engine) for throughput, latency, admission wait, engine activity, and logs. Grafana Explore includes a Tempo datasource with local trace retention of 24 hours. The bundled services bind to loopback. Use the same Compose files with `down` to stop them and retain the named volumes.

---

Previous · [Admission and capacity](capacity.md)   |   [Contents](../README.md)   |   Next · [Configuration reference](configuration.md)
