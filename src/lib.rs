//! Probe is a read-only SQL query service for Apache Iceberg, built on Apache DataFusion.
//!
//! # Architecture
//!
//! - [`contract`] defines the query, catalog management, and administration ports.
//! - [`ingress`] implements HTTP/2 SQL, GraphQL, Arrow Flight, and the admin console API.
//! - [`limits`] accounts for retained Arrow batches and transport encoding memory.
//! - The `local` module (the default `embedded` feature) implements the ports using
//!   a pool of DataFusion engines, catalog clients, and a pluggable admission queue.
//!
//! The ingress depends on the service ports, so another backend implementation can
//! be supplied without changing the protocol adapters. Results are pulled through
//! [`contract::BatchSource`] one batch at a time. A small preview may be returned
//! inline or transferred to a single-use cursor without executing the SQL again.
//!
//! # Resource Ownership
//!
//! An admitted query holds its engine reservation while planning or executing and
//! while its live execution stream waits for demand. Result iterators, cursor leases,
//! and encoding buffers also have independent bounds. Dropping an owner releases its
//! resources, and cancellation propagates through the query and storage paths.
//! Execution completion and result delivery are tracked separately.
//!
//! # Features
//!
//! - `embedded` (default) includes the local engine pool, Iceberg REST and Glue
//!   catalogs, admission providers, telemetry, and the executable.
//! - `monitor` adds rolling backend observations and advisory scaling estimates.
//! - With default features disabled, the service ports and protocol adapters can
//!   be used without linking DataFusion or the Iceberg catalog SDKs.
//!
//! Probe's query surface is read-only. Catalog management is a separate port.
//! Authentication and RBAC are deployment concerns for v0.0.1-alpha.

pub mod contract;
mod encoding;
pub mod ingress;
pub mod limits;

#[cfg(feature = "embedded")]
pub mod local;
