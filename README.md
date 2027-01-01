# Probe

With Probe, we study how much work a pool of query engines can handle
within a fixed resource budget. We trace each query to the engine that
runs it to understand how saturation affects queueing and response time.

Probe runs read-only SQL against Apache Iceberg tables using Apache
DataFusion. Clients submit queries over HTTP, Arrow Flight or GraphQL.
The [engine pool benchmark](docs/testing.md#engine-pool-benchmark) varies
the number of engines while holding the CPU and memory budget fixed.

## Following a Query

A small HTTP result comes back as JSON. For a larger result, Probe can
return a cursor. The client can claim it once, over HTTP or Flight.
The Query Inspector shows which engine owns the query and how much time
it spent planning, executing and waiting for delivery.

An engine's saturation score describes its **current** load. To investigate
a past slowdown, match the query's engine UUID to telemetry from the same
interval. [Trace a query to its engine](docs/console.md#trace-a-query-to-its-engine).

> **Alpha.** Probe has no built-in authentication. The HTTP catalog API can
> create namespaces and tables, and the console exposes SQL. Keep the service
> on a trusted private network or behind an authenticated gateway.

## Guide

[Start Probe locally](CONTRIBUTING.md#run-locally) to follow the examples with
the built-in catalog. The first query needs no external storage.

1. [Submitting a query](docs/queries.md). Send SQL over HTTP, Arrow Flight or GraphQL and consume the result.
2. [Iceberg catalogs](docs/catalogs.md). Connect a REST or Glue catalog and distinguish startup configuration from runtime registration.
3. [Query inspection](docs/console.md). Match a query to its engine and separate execution time from time spent waiting for a client.
4. [Admission and capacity](docs/capacity.md). Interpret a full queue, a saturated engine or a storage bottleneck.
5. [Deployment](docs/deployment.md). Set up Compose, restrict access, size the service and connect telemetry.
6. [Configuration reference](docs/configuration.md). Look up environment variables, defaults and DataFusion session overrides.
7. [Service boundaries](docs/architecture.md). Follow a request from ingress to the engine pool and back.
8. [Tests and benchmarks](docs/testing.md). Exercise admission and Iceberg with disposable fixtures.

[Transductive OSS](https://transductive.github.io/) · [Project site](https://transductive.github.io/probe/) · [Releases](https://github.com/Transductive/probe/releases) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Apache 2.0](LICENSE)
