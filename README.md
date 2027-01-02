# Probe

Probe explores inverting distributed data engineering through the lens of
high-performance query executors operating on modern data lakes backed
by object storage.

We use [Apache DataFusion](https://datafusion.apache.org/) and
[Apache Iceberg](https://iceberg.apache.org/) to study how much analytical
work a single node can handle, how query engines reach saturation, and
when a query benefits from running across multiple machines.

## Single-Node Execution

Written in Rust, DataFusion runs vectorized operations on
[Apache Arrow](https://arrow.apache.org/) record batches across multiple
CPU cores. Probe uses DataFusion to run read-only SQL against Iceberg
tables. Clients submit queries over HTTP, Arrow Flight or GraphQL.

Our [engine pool benchmark](docs/testing.md#engine-pool-benchmark) establishes
a single-node baseline. We vary the number of engines sharing a fixed CPU
and memory budget and compare throughput and latency. We
[trace each admitted query to its engine](docs/console.md#trace-a-query-to-its-engine)
to measure how long it occupies a slot, including time spent
[waiting for a client to consume results](docs/console.md#when-a-query-holds-the-last-slot).

> **Alpha.** Probe has no built-in authentication. The HTTP catalog API can
> create namespaces and tables, and the console exposes SQL. Keep the service
> on a trusted private network or behind an authenticated gateway.

## Guide

[Start Probe locally](CONTRIBUTING.md#run-locally) to follow the examples with
the built-in catalog. The first query needs no external storage.

1. [Submitting a query](docs/queries.md). Send SQL over HTTP, Arrow Flight or GraphQL and consume the result.
2. [Iceberg catalogs](docs/catalogs.md). Connect a REST or Glue catalog and distinguish startup configuration from runtime registration.
   [Iceberg metadata tables](docs/iceberg-metadata.md) expose snapshots, manifests, file statistics and partitions through SQL.
3. [Query inspection](docs/console.md). Match a query to its engine and separate execution time from time spent waiting for a client.
4. [Admission and capacity](docs/capacity.md). Interpret a full queue, a saturated engine or a storage bottleneck.
5. [Deployment](docs/deployment.md). Set up Compose, restrict access, size the service and connect telemetry.
6. [Configuration reference](docs/configuration.md). Look up environment variables, defaults and DataFusion session overrides.
7. [Service boundaries](docs/architecture.md). Follow a request from ingress to the engine pool and back.
8. [Tests and benchmarks](docs/testing.md). Exercise admission and Iceberg with disposable fixtures.

[Transductive OSS](https://transductive.github.io/) · [Project site](https://transductive.github.io/probe/) · [Releases](https://github.com/Transductive/probe/releases) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Apache 2.0](LICENSE)
