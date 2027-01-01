# Contributing to Probe

Use the [bug report form](https://github.com/Transductive/probe/issues/new/choose)
for a reproducible issue. Use synthetic SQL and remove credentials, private
catalog names and customer data. [Report security issues privately](SECURITY.md).

## Run Locally

With Docker and Compose installed, run the following from a checkout
of the branch you are testing. The standalone service needs no external
catalog for the [first query](docs/queries.md#http-api).

```sh
docker compose -f infrastructure/compose.yaml up -d --build
```

Open [the Query Console](http://localhost:8080) and run the built-in sample query. Stop the stack with `docker compose -f infrastructure/compose.yaml down`.

For a fixed release, clone the [alpha](https://github.com/Transductive/probe/releases/tag/v0.0.1-alpha)
with `git clone --branch v0.0.1-alpha https://github.com/Transductive/probe.git`
and run the same command from that checkout. Keep both listeners private.
The [deployment guide](docs/deployment.md) covers credentials, limits and persistent storage.

## Build and Test

The root [mise.toml](mise.toml) pins Rust, Node.js and pnpm, and exposes the development and Compose workflows. Install [mise](https://mise.jdx.dev/) and run `mise install` from the repository root. The build, test and lint tasks use the same container toolchains as the release and CI workflows.

| Command | Action |
| --- | --- |
| `mise run build` | Build the release image and console |
| `mise run test` | Run embedded, ingress-only, and monitor-enabled Rust tests |
| `mise run lint` | Check Rust formatting and Clippy, Rustdoc, TypeScript, and Compose configuration |
| `mise run docs` | Generate searchable Rust API and implementation documentation in `target/rustdoc/probe/index.html` |
| `mise run up` | Build and start standalone Probe |
| `mise run up:observability` | Start Probe with Prometheus, Loki, Tempo, and Grafana |
| `mise run up:rabbitmq` | Start Probe with RabbitMQ admission |
| `mise run up:full` | Start Probe with both optional overlays |
| `mise run ps` | Show running Probe services |
| `mise run logs` | Follow service logs |
| `mise run down` | Stop and remove the Probe stack while retaining named volumes |

The Compose tasks load `infrastructure/.env` when present and use Compose defaults otherwise. The build, test and lint tasks reuse successful Docker build steps. To start an already built image, run `mise run --skip-deps up`. Use `mise tasks` to list available tasks. You can also build and run directly on the host.

To run the service on the host, use the Rust version in `mise.toml`.

```sh
cargo run --locked
```

Probe listens on `127.0.0.1:8080` for HTTP (including cleartext HTTP/2) and `127.0.0.1:50051` for Flight. The API has no authentication. The built-in `local` catalog and `public` database support SQL expressions and generated data for development.

See [service boundaries](docs/architecture.md) for the source map and
[tests and benchmarks](docs/testing.md) for integration fixtures.

## Debugging in RustRover

Inspect an engine that rejects a query even though it has no active queries. This test runs the embedded engine in memory without a catalog service.

1. Open the repository root in RustRover. Use the Rust version pinned in [mise.toml](mise.toml) and keep the default `embedded` feature enabled.
2. In [engine.rs](src/local/engine.rs), set a breakpoint on `assert_eq!(load.memory_reserved_bytes, 600 * 1024);` in the memory pressure test.
3. Open **Run → Edit Configurations**, add a [Cargo configuration](https://www.jetbrains.com/help/rust/performing-tests.html) and set the working directory to the repository root. Paste the following line into **Command**. RustRover supplies the `cargo` executable.

```text
test --locked --lib --config profile.test.package.probe.debug=2 memory_pressure_rejects_admission_even_without_active_queries
```

Choose **Debug** on that configuration. Inspect `load.active_queries`, `load.memory_reserved_bytes` and `load.saturated`. The engine has zero active queries and 614,400 bytes reserved, above its 50% threshold for a 1 MiB pool. Step through the admission check and the release of the reservation. The next request is admitted.

The development profile disables debug information. This [Cargo override](https://doc.rust-lang.org/cargo/reference/profiles.html#overrides) restores symbols for the probe package for this test build only. Keep it in the IDE configuration so the shared build stays unchanged.

## Console and Generated References

For frontend development, run `pnpm install` and `pnpm dev` in `web/` while Probe is running. To serve the UI with a locally compiled Probe, run `pnpm build` in `web/`. The service serves `web/dist` by default (override with `PROBE_UI_DIR`).

The Flight reference is generated from the Apache Arrow Rust version pinned in Cargo.lock. When upgrading the Arrow Flight crate, update `web/public/docs/flight/Flight.proto` and regenerate `reference.html` with the pinned generator image.

```sh
docker run --rm -v "$PWD/web/public/docs/flight:/protos:ro" -v "$PWD/web/public/docs/flight:/out" pseudomuto/protoc-gen-doc:1.5.1 --doc_opt=html,reference.html Flight.proto
```

To run Probe on the host with the local observability services, use both Compose files and specify `collector prometheus loki tempo grafana` after `up -d`. Set `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317`, `PROBE_GRAFANA_ENABLED=true`, and `PROBE_GRAFANA_URL` when launching Probe. Grafana provisions the datasources automatically.

## Pull Requests

1. Fork the repository and create a focused branch from `main`.
2. Run the relevant checks with `mise run test` and `mise run lint`. Choose the relevant [integration fixtures](docs/testing.md) and run `mise run docs` for public interface changes.
3. Submit a pull request with the change, tests, and relevant screenshots or sanitized reproduction details.
4. Resolve review threads and keep the branch current with `main`. Squash merging requires passing CI and approval from [@MarquisC](https://github.com/MarquisC), the code owner.

Documentation-only PRs and pushes keep version, Compose, workflow and secret checks.
The project site is checked separately. Code changes, tags and manual runs
use the full build, dependency audits and integration suite.

Every change to `main` goes through a pull request. Only @MarquisC can override review or CI requirements on a PR. Direct pushes, force-pushes and deletion of `main` are blocked for everyone.

Open dependency updates manually. When upgrading Arrow, DataFusion or Iceberg, check that the versions work together and run the integration tests.

AI-assisted contributions are welcome. Contributors remain responsible for understanding their changes, testing them, and communicating relevant limitations. Keep real credentials, workplace SQL, and customer data out of public issues, tests, and pull requests.

Contributions are licensed under [Apache-2.0](LICENSE).

## Releasing Probe

1. Merge a PR that sets the same version in `Cargo.toml`, `web/package.json` and `web/public/docs/openapi.json`. Update the lockfile and guide examples as needed.
2. Push one new tag named `v<version>` at the intended commit on `main`. For example, version `0.1.0-rc.1` uses `v0.1.0-rc.1`. Leave publication to [Probe CI](.github/workflows/ci.yaml). Creating a release in the GitHub UI would bypass the checks.
3. Watch the **tag run**. Rust tests, dependency and workflow checks, and release integration tests must all pass. CI verifies the tag still resolves to the tested commit on `main`, then creates a source release with generated notes. Versions with a prerelease suffix are marked as prereleases.

For a transient failure, rerun the original tag run. Manual workflow dispatch runs validation only. CI leaves existing releases and drafts untouched. For a code fix, merge a new version and push a new tag.
