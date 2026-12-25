# Probe Agent Guide

Probe is a read-only Apache Iceberg query service with Apache DataFusion, Arrow batch iterators, and a modular monolith architecture.

## Repository Workflow

- Create a task branch from `main` and submit changes through a pull request. The protected branch requires passing CI and uses squash merges.
- Keep each change focused and reuse existing service ports and native DataFusion and Iceberg functionality. Preserve the read-only SQL surface and demand-driven batch delivery.
- Check the relevant Rust and frontend code with `mise run test` and `mise run lint`. Generate Rust documentation with `mise run docs` when updating public interfaces.
- Exercise the affected integration fixtures when changing admission, catalog, or streaming behavior. Keep startup configuration examples and API documentation consistent with the implementation.
- Use only synthetic or sanitized query data, logs, screenshots, and test credentials. Report failures and incomplete verification clearly in the pull request.

## Code Map

- `src/contract.rs` defines the query, catalog, and administration service ports.
- `src/ingress/` implements HTTP, GraphQL, Flight, and ingress limits.
- `src/local/` owns engine admission, execution, catalogs, cursor ownership, and resource accounting.
- `web/` contains the admin console and API references.
- `infrastructure/` contains Compose overlays, disposable smoke fixtures, and observability configuration.
