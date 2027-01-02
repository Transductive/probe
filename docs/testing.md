# Tests and Benchmarks

Run these commands from the repository root. Start with the Rust tests,
then choose a fixture for the behavior you changed. The integration examples
use Docker. See [Contributing](../CONTRIBUTING.md) for toolchain setup.

## Rust Tests

```sh
cargo test --locked
cargo test --locked --no-default-features --lib
cargo test --locked --no-default-features --features monitor --lib
```

On code changes, the [CI workflow](../.github/workflows/ci.yaml) runs these configurations, checks formatting and release version consistency, builds the optimized service and React console, and exercises RabbitMQ and the Iceberg fixture. The same Rust checks can run locally in the pinned Docker toolchain.

```sh
docker build --target test -f infrastructure/Dockerfile .
```

Only pushes to `main` populate the shared release build cache and the pinned
`cargo-audit` binary cache. CI builds Rust dependencies in a separate layer
so edits to `src/` can reuse them. Changing the Rust image, `Cargo.toml` or
`Cargo.lock` rebuilds that layer. Local builds keep their Docker cache mounts.
Documentation-only runs skip compilation, the image scan and integration tests.

## RabbitMQ Admission Regression

Build the release image and run the isolated RabbitMQ regression with Node.js 24. It verifies cancelled tickets behind a blocked head, bounded queue overflow, FIFO admission, preservation of cursor ownership on HEAD, and broker disconnect/reconnect behavior. The fixture removes its own containers and network when it finishes.

```sh
docker build -f infrastructure/Dockerfile -t probe-ci:local .
node infrastructure/smoke/rabbitmq.mjs probe-ci:local
```

## Polaris and RustFS Smoke Test

From the repository root, use the [isolated smoke stack](../infrastructure/smoke/compose.yaml).

```sh
docker compose -f infrastructure/smoke/compose.yaml up -d --build probe
docker compose -f infrastructure/smoke/compose.yaml run --rm --no-deps smoke
docker compose -f infrastructure/smoke/compose.yaml down --volumes
```

The stack creates an Iceberg REST catalog in Apache Polaris backed by a RustFS bucket. The seed service writes a partitioned Iceberg V2 table with two Parquet data files and a position delete. The client checks the exact rows over an HTTP Arrow cursor, Arrow Flight, and a GraphQL subscription. It also removes the cold partition's object from the disposable bucket, confirms that a cold scan fails and that Probe can still query the hot partition, then restores the object. The fixture uses its own Docker network and test credentials.

## Spark Metadata Table Parity

Run Spark 4.1 with the same Iceberg Java version as the seed against the disposable Polaris catalog. The fixture compares all eight metadata tables, including historical snapshots, branches and tags, data and delete file counts, typed partition values, file metrics and binary bounds. Additional fixture tables cover equality deletes, partition evolution, unpartitioned and empty tables. Several data file paths deliberately have no underlying Parquet object.

```sh
docker compose -f infrastructure/smoke/compose.yaml --profile spark build spark-metadata
docker compose -f infrastructure/smoke/compose.yaml up -d --build probe
docker compose -f infrastructure/smoke/compose.yaml --profile spark run --rm --no-deps spark-metadata
docker compose -f infrastructure/smoke/compose.yaml --profile spark down --volumes
```

The regular smoke client also verifies the metadata scan profile and reads via HTTP JSON, native Arrow Flight and GraphQL subscriptions. A 300-file metadata-only fixture checks a multi-batch cursor and confirms that a pushed-down limit stops after the first manifest. Spark remains an independent integration-test oracle.

## AWS Glue Catalog Regression

The optional `glue` profile adds a disposable Moto Glue service. Probe uses the actual AWS Glue SDK for catalog operations and the same real Iceberg table and RustFS data files as the REST fixture. The test registers the existing metadata through Glue, scans the hot partition, checks the position delete, and verifies the scan's pruning metrics.

```sh
docker compose -f infrastructure/smoke/compose.yaml --profile glue up -d --build glue probe
docker compose -f infrastructure/smoke/compose.yaml --profile glue run --rm --no-deps smoke verify-glue
docker compose -f infrastructure/smoke/compose.yaml --profile glue down --volumes
```

This integration fixture uses isolated local endpoints and synthetic credentials. No AWS account is required.

## Engine Pool Benchmark

Run `mise run bench:pool` to build the optimized image, seed a disposable Polaris/RustFS Iceberg fixture, and compare one, two, three and four engines with the same container budget (six CPUs, 4 GiB) and eight concurrent HTTP NDJSON clients. The benchmark discards streamed output after measuring it and reports successful queries per second, output MiB/s, latency percentiles, first-byte latency, failures, CPU utilization, peak memory, spill, queue depth and active queries. It removes its test containers and network when finished.

Configure `PROBE_BENCH_ENGINES`, `PROBE_BENCH_CONCURRENCY`, `PROBE_BENCH_SECONDS`, `PROBE_BENCH_WARMUP_SECONDS`, `PROBE_BENCH_CPUS`, `PROBE_BENCH_MEMORY`, `PROBE_BENCH_ENGINE_THREADS`, and `PROBE_BENCH_SQL` to vary the comparison. Set `PROBE_BENCH_OUTPUT` to save the machine-readable results as JSON. To benchmark an already built image, use `mise exec -- node infrastructure/bench/pool.mjs IMAGE_TAG`. `PROBE_BENCH_SKIP_FIXTURE_BUILD=1` reuses the existing fixture images.

---

Previous · [Service boundaries](architecture.md)   |   [Contents](../README.md)
