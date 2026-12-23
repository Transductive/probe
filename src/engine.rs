use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use anyhow::{Result, ensure};
use datafusion::{
    arrow::{datatypes::SchemaRef, record_batch::RecordBatch},
    catalog::memory::MemoryCatalogProviderList,
    execution::{SendableRecordBatchStream, SessionStateBuilder, context::SQLOptions},
    prelude::SessionContext,
    sql::{parser::Statement, sqlparser::ast},
};
use futures::StreamExt;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, UpDownCounter},
};
use serde::{Deserialize, Serialize};

use crate::catalog::Catalogs;

#[derive(Clone, Deserialize)]
pub struct QueryRequest {
    pub catalog: String,
    pub database: String,
    pub sql: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    RoundRobin,
    LeastUsed,
}

#[derive(Serialize)]
pub struct EngineLoad {
    id: usize,
    active_queries: usize,
    total_queries: u64,
}

struct Engine {
    id: usize,
    context: SessionContext,
    active: AtomicUsize,
    total: AtomicU64,
}

struct Metrics {
    active: UpDownCounter<i64>,
    queries: Counter<u64>,
    duration: Histogram<f64>,
    planning: Histogram<f64>,
    first_batch: Histogram<f64>,
    rows: Counter<u64>,
    batches: Counter<u64>,
    bytes: Counter<u64>,
}

impl Metrics {
    fn new() -> Self {
        let meter = opentelemetry::global::meter("probe");
        Self {
            active: meter.i64_up_down_counter("probe.query.active").build(),
            queries: meter.u64_counter("probe.query.completed").build(),
            duration: meter
                .f64_histogram("probe.query.duration")
                .with_unit("s")
                .build(),
            planning: meter
                .f64_histogram("probe.query.planning.duration")
                .with_unit("s")
                .build(),
            first_batch: meter
                .f64_histogram("probe.query.first_batch.duration")
                .with_unit("s")
                .build(),
            rows: meter.u64_counter("probe.query.rows").build(),
            batches: meter.u64_counter("probe.query.batches").build(),
            bytes: meter
                .u64_counter("probe.query.arrow_bytes")
                .with_unit("By")
                .build(),
        }
    }
}

struct Lease {
    engine: Arc<Engine>,
    metrics: Arc<Metrics>,
    attributes: [KeyValue; 2],
    started: Instant,
    outcome: &'static str,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.engine.active.fetch_sub(1, Ordering::Relaxed);
        self.metrics.active.add(-1, &self.attributes);
        let attrs = [
            self.attributes[0].clone(),
            self.attributes[1].clone(),
            KeyValue::new("outcome", self.outcome),
        ];
        self.metrics.queries.add(1, &attrs);
        self.metrics
            .duration
            .record(self.started.elapsed().as_secs_f64(), &attrs);
    }
}

pub struct EnginePool {
    engines: Vec<Arc<Engine>>,
    policy: Policy,
    next: Mutex<usize>,
    metrics: Arc<Metrics>,
    catalogs: Catalogs,
}

impl EnginePool {
    pub fn new(size: usize, policy: Policy, catalogs: Catalogs) -> Result<Self> {
        ensure!(size > 0, "pool must contain at least one engine");
        let engines = (0..size)
            .map(|id| {
                Arc::new(Engine {
                    id,
                    context: SessionContext::new(),
                    active: AtomicUsize::new(0),
                    total: AtomicU64::new(0),
                })
            })
            .collect();
        Ok(Self {
            engines,
            policy,
            next: Mutex::new(0),
            metrics: Arc::new(Metrics::new()),
            catalogs,
        })
    }

    pub fn loads(&self) -> Vec<EngineLoad> {
        self.engines
            .iter()
            .map(|engine| EngineLoad {
                id: engine.id,
                active_queries: engine.active.load(Ordering::Relaxed),
                total_queries: engine.total.load(Ordering::Relaxed),
            })
            .collect()
    }

    pub fn policy(&self) -> Policy {
        self.policy
    }

    fn lease(&self, transport: &'static str) -> Lease {
        let mut next = self.next.lock().expect("pool lock poisoned");
        let offset = *next;
        let index = match self.policy {
            Policy::RoundRobin => offset,
            Policy::LeastUsed => (0..self.engines.len())
                .map(|i| (offset + i) % self.engines.len())
                .min_by_key(|&i| self.engines[i].active.load(Ordering::Relaxed))
                .unwrap(),
        };
        *next = (index + 1) % self.engines.len();
        let engine = self.engines[index].clone();
        engine.active.fetch_add(1, Ordering::Relaxed);
        engine.total.fetch_add(1, Ordering::Relaxed);
        let attributes = [
            KeyValue::new("engine.id", engine.id as i64),
            KeyValue::new("transport", transport),
        ];
        self.metrics.active.add(1, &attributes);
        Lease {
            engine,
            metrics: self.metrics.clone(),
            attributes,
            started: Instant::now(),
            outcome: "error",
        }
    }

    pub async fn execute(
        &self,
        request: QueryRequest,
        transport: &'static str,
    ) -> Result<QueryStream> {
        ensure!(
            !request.catalog.is_empty() && !request.database.is_empty(),
            "catalog and database are required"
        );
        ensure!(!request.sql.trim().is_empty(), "SQL is required");
        let mut lease = self.lease(transport);
        let engine_state = lease.engine.context.state();
        let config = engine_state
            .config()
            .clone()
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema(&request.catalog, &request.database);
        // Preserve the engine's planner and runtime, with isolated request catalog resolution.
        let context = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(engine_state)
                .with_config(config)
                .with_catalog_list(Arc::new(MemoryCatalogProviderList::new()))
                .build(),
        );
        let state = context.state();
        let statement =
            state.sql_to_statement(&request.sql, &state.config().options().sql_parser.dialect)?;
        ensure!(
            matches!(statement, Statement::Statement(ref sql) if matches!(sql.as_ref(), ast::Statement::Query(_))),
            "only a single read-only SQL query is allowed"
        );
        let provider = self
            .catalogs
            .provider(&request.catalog, &request.database)
            .await?;
        context.register_catalog(&request.catalog, provider);
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        let plan = state.statement_to_plan(statement).await?;
        options.verify_plan(&plan)?;
        let dataframe = context.execute_logical_plan(plan).await?;
        let stream = dataframe.execute_stream().await?;
        lease
            .metrics
            .planning
            .record(lease.started.elapsed().as_secs_f64(), &lease.attributes);
        lease.outcome = "cancelled";
        Ok(QueryStream {
            stream,
            lease: Some(lease),
            first: true,
        })
    }
}

pub struct QueryStream {
    stream: SendableRecordBatchStream,
    lease: Option<Lease>,
    first: bool,
}

impl QueryStream {
    pub fn schema(&self) -> SchemaRef {
        self.stream.schema()
    }

    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if self.lease.is_none() {
            return None;
        }
        match self.stream.next().await {
            Some(Ok(batch)) => {
                if let Some(lease) = &self.lease {
                    if self.first {
                        lease
                            .metrics
                            .first_batch
                            .record(lease.started.elapsed().as_secs_f64(), &lease.attributes);
                        self.first = false;
                    }
                    lease
                        .metrics
                        .rows
                        .add(batch.num_rows() as u64, &lease.attributes);
                    lease.metrics.batches.add(1, &lease.attributes);
                    lease
                        .metrics
                        .bytes
                        .add(batch.get_array_memory_size() as u64, &lease.attributes);
                }
                Some(Ok(batch))
            }
            Some(Err(error)) => {
                self.finish("error");
                Some(Err(error.into()))
            }
            None => {
                self.finish("success");
                None
            }
        }
    }

    fn finish(&mut self, outcome: &'static str) {
        if let Some(mut lease) = self.lease.take() {
            lease.outcome = outcome;
        }
    }
}
