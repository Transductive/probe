# Service Boundaries

Probe runs as a modular monolith by default. [The binary](../src/main.rs) wires the HTTP, GraphQL, and Flight [ingress](../src/ingress/mod.rs) to the [embedded backend](../src/local/mod.rs). The ingress accepts separate [query, catalog, and admin service ports](../src/contract.rs). It handles public routes, protocol errors, Arrow encoding, and client metadata. The embedded backend owns the Foyer result cache, admission, engine routing, query deadlines, cursor storage, and Iceberg catalog clients. Cache hits precede engine admission. A cacheable execution inserts each uncompressed Arrow IPC batch into Foyer as it is consumed and publishes an ordered query manifest at successful completion.

The ingress library builds without the `embedded` feature, which removes DataFusion and the Iceberg catalog SDKs from its dependency tree. The query port exchanges Arrow schemas and pull-based batch sources. Dropping a batch source is the cancellation boundary. Cursor claims are asynchronous and use a shared opaque token across HTTP and Flight.

The embedded backend uses DataFusion 56 and Arrow 60. The matching Apache [DataFusion Iceberg connector](https://github.com/apache/datafusion-iceberg) and its Iceberg Rust dependency are pinned to exact upstream revisions until a compatible connector release is published. Probe uses the connector's native `IcebergDataSource` and supplies a single-partition file task iterator to keep manifest discovery bounded and preserve its configured storage concurrency. DataFusion continues to parallelize the rest of the query plan. Each request pins the native table with its catalog-vended storage configuration and binds cancellation to its storage factory, so Iceberg's background tasks also release I/O permits when a request ends.

A standalone ingress can use a remote implementation of these ports. Its query adapter would select an execution replica for each new submission and keep the stream attached to it. Cursor tokens and query IDs need issuer affinity so a cursor that starts over HTTP can be claimed over Flight and the inspector can find the owning replica. A claimed cursor stays single-use. Each replica runs its own engine admission policy and catalog clients. The bundled binary supplies the in-process implementation.

## Developer Documentation

Run `mise run docs` and open `target/rustdoc/probe/index.html` to browse the service ports, configuration, resource reporting, and internal implementation modules. Rustdoc includes the private modules for contributors and CI checks public API documentation coverage and documentation links.

| Area | Entry Point |
| --- | --- |
| Service startup, composition and drain | [src/main.rs](../src/main.rs) |
| Protocol-independent service ports and wire types | [src/contract.rs](../src/contract.rs) |
| HTTP, GraphQL, Flight routing and capacity | [src/ingress/mod.rs](../src/ingress/mod.rs) |
| Shared result memory accounting | [src/limits.rs](../src/limits.rs) |
| Engine lifecycle and admission | [src/local/engine.rs](../src/local/engine.rs) |
| FIFO queue implementations | [src/local/admission/mod.rs](../src/local/admission/mod.rs) |
| Preview and cursor ownership | [src/local/results.rs](../src/local/results.rs) |
| Exact-query cache and TTL index | [src/local/query_cache.rs](../src/local/query_cache.rs) |
| Catalog management and recovery | [src/local/catalog.rs](../src/local/catalog.rs) |
| Storage request backpressure | [src/local/storage_io.rs](../src/local/storage_io.rs) |
| Fleet observations and scaling | [src/ingress/backend_monitor.rs](../src/ingress/backend_monitor.rs) |

---

Previous · [Configuration reference](configuration.md)   |   [Contents](../README.md)   |   Next · [Tests and benchmarks](testing.md)
