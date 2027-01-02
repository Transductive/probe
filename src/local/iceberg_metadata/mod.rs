//! Native Iceberg metadata table providers for Probe's request-local DataFusion catalog.
//!
//! Metadata scans share the query worker, runtime memory pool, and storage adapter
//! with data scans. They use Iceberg's manifest readers, never a Parquet reader.
//!
//! Upstream metadata-table support is tracked in
//! [Iceberg Rust #823](https://github.com/apache/iceberg-rust/issues/823).
//! Revisit this provider as compatible releases expose the required tables and
//! incremental metadata scans, preserving Probe's memory and cancellation controls.

mod batch;
mod names;
mod rows;
mod scan;
mod values;

pub(crate) use names::{Relation, parse_query};

use std::{fmt, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::{Session, TableProvider},
    common::{Result, tree_node::TreeNodeRecursion},
    execution::{SendableRecordBatchStream, TaskContext, memory_pool::MemoryConsumer},
    logical_expr::{Expr, TableType},
    physical_expr::{EquivalenceProperties, PhysicalExpr},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet},
        stream::RecordBatchStreamAdapter,
    },
};
use futures::Stream;
use iceberg::{spec::SnapshotRef, table::Table};

use batch::BatchBuffer;
use names::Kind;
use scan::metadata_rows;
use values::{PartitionLayout, invalid};

/// A request-local provider backed by the same immutable Iceberg table as normal scans.
#[derive(Debug, Clone)]
pub(crate) struct MetadataProvider {
    table: Table,
    kind: Kind,
    snapshot: Option<SnapshotRef>,
    layout: PartitionLayout,
    schema: SchemaRef,
}

impl MetadataProvider {
    pub(crate) fn new(table: Table, relation: &Relation) -> Result<Self> {
        let metadata = table.metadata();
        let snapshot = if relation.kind.snapshot_scoped() {
            match relation.snapshot {
                Some(id) => Some(
                    metadata
                        .snapshot_by_id(id)
                        .cloned()
                        .ok_or_else(|| invalid(format!("snapshot {id} does not exist")))?,
                ),
                None => metadata.current_snapshot().cloned(),
            }
        } else {
            None
        };
        let layout = if matches!(
            relation.kind,
            Kind::Files | Kind::DataFiles | Kind::DeleteFiles | Kind::Partitions
        ) {
            PartitionLayout::new(metadata)?
        } else {
            PartitionLayout::default()
        };
        let schema = rows::schema(relation.kind, &layout);
        Ok(Self {
            table,
            kind: relation.kind,
            snapshot,
            layout,
            schema,
        })
    }
}

#[async_trait]
impl TableProvider for MetadataProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => self.schema.clone(),
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            if self.kind == Kind::Partitions {
                EmissionType::Final
            } else {
                EmissionType::Incremental
            },
            Boundedness::Bounded,
        ));
        Ok(Arc::new(MetadataScan {
            provider: self.clone(),
            limit,
            batch_size: state.config().batch_size().clamp(1, 256),
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            scope: None,
        }))
    }
}

/// Single-partition execution plan that decodes one manifest at a time on demand.
#[derive(Debug)]
pub(super) struct MetadataScan {
    provider: MetadataProvider,
    limit: Option<usize>,
    batch_size: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    scope: Option<opentelemetry::Context>,
}

impl MetadataScan {
    /// Attach the query scope before execution, including when DataFusion polls in a spawned task.
    pub(super) fn with_scope(&self, scope: opentelemetry::Context) -> Self {
        Self {
            provider: self.provider.clone(),
            limit: self.limit,
            batch_size: self.batch_size,
            properties: self.properties.clone(),
            metrics: self.metrics.clone(),
            scope: Some(scope),
        }
    }
}

impl DisplayAs for MetadataScan {
    fn fmt_as(&self, _: DisplayFormatType, writer: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            writer,
            "IcebergMetadataScan: table={}, kind={:?}, snapshot={:?}",
            self.provider.table.identifier(),
            self.provider.kind,
            self.provider
                .snapshot
                .as_ref()
                .map(|snapshot| snapshot.snapshot_id())
        )
    }
}

impl ExecutionPlan for MetadataScan {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn name(&self) -> &str {
        "IcebergMetadataScan"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(invalid("metadata scan has no children"));
        }
        Ok(self)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(invalid("metadata scan has one partition"));
        }
        let provider = self.provider.clone();
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let manifest_count = datafusion::physical_plan::metrics::MetricBuilder::new(&self.metrics)
            .counter("manifests_read", partition);
        let list_count = datafusion::physical_plan::metrics::MetricBuilder::new(&self.metrics)
            .counter("manifest_lists_read", partition);
        let memory = context.runtime_env().memory_pool.clone();
        let schema = self.schema();
        let mut buffer = BatchBuffer::new(
            schema.clone(),
            self.batch_size,
            self.limit,
            MemoryConsumer::new("IcebergMetadataScan batches").register(&memory),
        );
        let mut rows = Box::pin(metadata_rows(
            provider,
            schema.clone(),
            memory,
            manifest_count,
            list_count,
            self.scope
                .clone()
                .unwrap_or_else(opentelemetry::Context::current),
        ));
        let stream = async_stream::try_stream! {
            while !buffer.done() {
                let next = futures::future::poll_fn(|cx| {
                    let _timer = baseline.elapsed_compute().timer();
                    rows.as_mut().poll_next(cx)
                }).await;
                let Some(row) = next else { break };
                let batch = {
                    let _timer = baseline.elapsed_compute().timer();
                    buffer.push(row?)?
                };
                if let Some(batch) = batch {
                    baseline.record_output(batch.num_rows());
                    yield batch;
                    buffer.release();
                }
            }
            drop(rows);
            let last = {
                let _timer = baseline.elapsed_compute().timer();
                buffer.flush()?
            };
            if let Some(batch) = last {
                baseline.record_output(batch.num_rows());
                yield batch;
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
