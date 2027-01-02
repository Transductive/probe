//! Native Iceberg metadata table providers for Probe's request-local DataFusion catalog.
//!
//! Metadata scans share the query worker, runtime memory pool, and storage adapter
//! with data scans. They use Iceberg's manifest readers, never a Parquet reader.

mod names;
mod rows;
mod values;

pub(crate) use names::{Relation, resolve};

use std::{collections::HashMap, fmt, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        datatypes::SchemaRef,
        record_batch::{RecordBatch, RecordBatchOptions},
    },
    catalog::{Session, TableProvider},
    common::{Result, ScalarValue},
    execution::{
        SendableRecordBatchStream, TaskContext,
        memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    },
    logical_expr::{Expr, TableType},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        metrics::{BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricsSet},
        stream::RecordBatchStreamAdapter,
    },
};
use futures::{Stream, StreamExt};
use iceberg::{
    spec::{ManifestContentType, SnapshotRef},
    table::Table,
};
use opentelemetry::trace::FutureExt;

use names::Kind;
use rows::{PartitionStats, Row};
use values::{PartitionLayout, external, invalid};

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
        let schema = rows::schema(relation.kind, &layout)?;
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
        projection: Option<&Vec<usize>>,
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
            projection: projection.cloned(),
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
    projection: Option<Vec<usize>>,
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
            projection: self.projection.clone(),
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
        let mut buffer = BatchBuffer::new(
            provider.schema.clone(),
            self.projection.clone(),
            self.batch_size,
            self.limit,
            MemoryConsumer::new("IcebergMetadataScan batches").register(&memory),
        );
        let schema = buffer.schema.clone();
        let mut rows = Box::pin(metadata_rows(
            provider,
            memory,
            manifest_count,
            list_count,
            self.scope
                .clone()
                .unwrap_or_else(opentelemetry::Context::current),
        ));
        let stream = async_stream::try_stream! {
            while !buffer.done() {
                let Some(row) = rows.next().await else { break };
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
            if let Some(batch) = buffer.flush()? {
                baseline.record_output(batch.num_rows());
                yield batch;
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// Advance the snapshot/manifest iterators only as the physical operator requests rows.
fn metadata_rows(
    provider: MetadataProvider,
    memory: Arc<dyn MemoryPool>,
    manifest_count: Count,
    list_count: Count,
    scope: opentelemetry::Context,
) -> impl Stream<Item = Result<Row>> {
    async_stream::try_stream! {
        let metadata = provider.table.metadata();
        match provider.kind {
            Kind::Snapshots => {
                for snapshot in metadata.snapshots() {
                    yield rows::snapshot(snapshot)?;
                }
            }
            Kind::History => {
                let reservation = MemoryConsumer::new("Iceberg history ancestors").register(&memory);
                reservation.try_grow(metadata.snapshots().len().saturating_mul(32))?;
                let ancestors = rows::ancestors(metadata);
                for log in metadata.history() {
                    yield rows::history(metadata, &ancestors, log)?;
                }
            }
            Kind::Refs => {
                for (name, reference) in rows::refs(metadata)? {
                    yield rows::reference(name, reference);
                }
            }
            kind => {
                let Some(snapshot) = &provider.snapshot else { return };
                let manifests = provider.table.manifest_list_reader(snapshot)
                    .load().with_context(scope.clone()).await.map_err(external)?;
                list_count.add(1);
                let list_memory = MemoryConsumer::new("Iceberg manifest list").register(&memory);
                list_memory.try_grow(manifests.entries().iter().map(manifest_list_entry_size).sum())?;
                let partitions_memory = MemoryConsumer::new("Iceberg partition aggregation").register(&memory);
                let mut partitions: HashMap<(Vec<i32>, Vec<ScalarValue>), PartitionStats> = HashMap::new();
                for manifest in manifests.entries() {
                    if kind == Kind::Manifests {
                        yield rows::manifest(metadata, manifest)?;
                        continue;
                    }
                    if (kind == Kind::DataFiles && manifest.content != ManifestContentType::Data)
                        || (kind == Kind::DeleteFiles && manifest.content != ManifestContentType::Deletes)
                    {
                        continue;
                    }
                    // Native Avro readers materialize one manifest. Reserve its encoded length
                    // before IO, then account for the decoded entries until they are released.
                    let manifest_memory = MemoryConsumer::new("Iceberg manifest").register(&memory);
                    manifest_memory.try_grow(usize::try_from(manifest.manifest_length).map_err(external)?)?;
                    let decoded = provider.table.manifest_reader().read(manifest)
                        .with_context(scope.clone()).await.map_err(external)?;
                    manifest_count.add(1);
                    manifest_memory.try_grow(decoded.entries().iter().map(|entry| file_entry_size(entry)).sum())?;
                    let spec = decoded.metadata().partition_spec();
                    for (index, entry) in decoded.entries().iter().enumerate() {
                        // Partition aggregation may consume many entries before yielding a row.
                        // Cooperate with the worker's cancellation/deadline select in that case.
                        if index != 0 && index.is_multiple_of(256) {
                            tokio::task::yield_now().await;
                        }
                        if !entry.is_alive() { continue; }
                        let file = entry.data_file();
                        if kind == Kind::Partitions {
                            let values = provider.layout.values(spec, file.partition())?;
                            let ids = provider.layout.projected_ids(spec);
                            let key = (ids, values);
                            if !partitions.contains_key(&key) {
                                let size = key.1.iter().map(ScalarValue::size).sum::<usize>()
                                    .saturating_add(key.0.len() * 4).saturating_add(256);
                                partitions_memory.try_grow(size)?;
                            }
                            let added = entry.snapshot_id()
                                .and_then(|id| metadata.snapshot_by_id(id)).map(AsRef::as_ref);
                            partitions.entry(key).or_default().update(spec.spec_id(), file, added)?;
                        } else {
                            yield rows::file(&provider.layout, spec, file)?;
                        }
                    }
                }
                drop(manifests);
                list_memory.free();
                for ((_, values), stats) in partitions {
                    yield stats.row(&provider.layout, &values)?;
                }
            }
        }
    }
}

/// Approximate retained native manifest-list memory (the native decoder owns allocation).
fn manifest_list_entry_size(entry: &iceberg::spec::ManifestFile) -> usize {
    std::mem::size_of_val(entry)
        + entry.manifest_path.len()
        + entry.partitions.as_ref().map_or(0, |partitions| {
            partitions
                .iter()
                .map(|field| {
                    std::mem::size_of_val(field)
                        + field.lower_bound.as_ref().map_or(0, |bytes| bytes.len())
                        + field.upper_bound.as_ref().map_or(0, |bytes| bytes.len())
                })
                .sum()
        })
}

/// Approximate retained native manifest entry and its variable-sized statistics.
fn file_entry_size(entry: &iceberg::spec::ManifestEntry) -> usize {
    let file = entry.data_file();
    std::mem::size_of_val(entry)
        + file.file_path().len()
        + (file.column_sizes().len()
            + file.value_counts().len()
            + file.null_value_counts().len()
            + file.nan_value_counts().len())
            * 48
        + file
            .lower_bounds()
            .values()
            .chain(file.upper_bounds().values())
            .map(|datum| {
                64 + match datum.literal() {
                    iceberg::spec::PrimitiveLiteral::String(value) => value.len(),
                    iceberg::spec::PrimitiveLiteral::Binary(value) => value.len(),
                    _ => 0,
                }
            })
            .sum::<usize>()
        + file.split_offsets().map_or(0, std::mem::size_of_val)
        + file.key_metadata().map_or(0, |bytes| bytes.len())
}

/// A bounded row-to-Arrow adapter, honoring projection (including zero-column scans)
/// and safe limits supplied by DataFusion, without materializing the query result.
struct BatchBuffer {
    schema: SchemaRef,
    projection: Vec<usize>,
    columns: Vec<Vec<ScalarValue>>,
    rows: usize,
    produced: usize,
    batch_size: usize,
    limit: usize,
    memory: MemoryReservation,
}

impl BatchBuffer {
    fn new(
        schema: SchemaRef,
        projection: Option<Vec<usize>>,
        batch_size: usize,
        limit: Option<usize>,
        memory: MemoryReservation,
    ) -> Self {
        let projection = projection.unwrap_or_else(|| (0..schema.fields().len()).collect());
        let columns = projection.iter().map(|_| Vec::new()).collect();
        let schema = Arc::new(
            schema
                .project(&projection)
                .expect("projection already validated"),
        );
        Self {
            schema,
            projection,
            columns,
            rows: 0,
            produced: 0,
            batch_size,
            limit: limit.unwrap_or(usize::MAX),
            memory,
        }
    }
    fn done(&self) -> bool {
        self.produced >= self.limit
    }
    fn push(&mut self, row: Row) -> Result<Option<RecordBatch>> {
        for (column, index) in self.columns.iter_mut().zip(&self.projection) {
            let value = row
                .get(*index)
                .ok_or_else(|| invalid("metadata row does not match schema"))?;
            self.memory.try_grow(value.size())?;
            column.push(value.clone());
        }
        self.rows += 1;
        self.produced += 1;
        if self.rows == self.batch_size || self.done() {
            self.flush()
        } else {
            Ok(None)
        }
    }
    fn flush(&mut self) -> Result<Option<RecordBatch>> {
        if self.rows == 0 {
            return Ok(None);
        }
        let arrays = self
            .columns
            .iter_mut()
            .map(|column| ScalarValue::iter_to_array(std::mem::take(column)))
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new_with_options(
            self.schema.clone(),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(self.rows)),
        )?;
        self.memory.try_resize(batch.get_array_memory_size())?;
        self.rows = 0;
        Ok(Some(batch))
    }
    fn release(&self) {
        self.memory.free();
    }
}
