//! Native Iceberg DataFusion source with bounded, demand-driven file discovery.
//!
//! Probe keeps a single output partition for an Iceberg scan, as in the previous
//! connector. The upstream multi-partition lazy provider uses an unbounded file
//! task queue; the native reader can already read multiple files concurrently.

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result},
    datasource::source::DataSourceExec,
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
    physical_plan::{ExecutionPlan, Partitioning},
};
use futures::{StreamExt, stream::BoxStream};
use iceberg::{
    scan::{FileScanTask, TableScan},
    table::Table,
};
use iceberg_datafusion::{
    DataFileConcurrencyLimit, IcebergDataFusionConfig, IcebergTableProvider, IcebergTableSource,
    read::{
        FileScanTaskProvider, FileScanTaskProviderContext, IcebergDataSource,
        convert_filters_to_predicate,
    },
    to_datafusion_error,
};
use opentelemetry::{Context, KeyValue, trace::FutureExt};

use super::{StorageIoConfig, query_tracing::SpanScope};

/// Request-pinned Iceberg table with the connector's native reader and filter conversion.
#[derive(Debug)]
pub(super) struct BoundedIcebergTableProvider {
    native: IcebergTableProvider,
    storage: StorageIoConfig,
}

impl BoundedIcebergTableProvider {
    pub(super) fn new(table: Table, storage: StorageIoConfig) -> Result<Self> {
        Ok(Self {
            native: IcebergTableProvider::from_table(table, None)?,
            storage,
        })
    }
}

#[async_trait]
impl TableProvider for BoundedIcebergTableProvider {
    fn schema(&self) -> SchemaRef {
        self.native.schema()
    }
    fn table_type(&self) -> TableType {
        self.native.table_type()
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.native.supports_filters_pushdown(filters)
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let IcebergTableSource::Static { table, snapshot_id } = self.native.source() else {
            return Err(DataFusionError::Internal(
                "expected a request-pinned Iceberg table".into(),
            ));
        };
        let schema = match projection {
            Some(columns) => Arc::new(self.schema().project(columns)?),
            None => self.schema(),
        };
        let mut scan = table
            .scan()
            .select(schema.fields().iter().map(|field| field.name()))
            .with_concurrency_limit(self.storage.manifest_concurrency);
        if let Some(id) = snapshot_id {
            scan = scan.snapshot_id(*id);
        }
        if let Some(predicate) = convert_filters_to_predicate(filters) {
            scan = scan.with_filter(predicate);
        }
        let scan = scan.build().map_err(to_datafusion_error)?;
        let tasks = Arc::new(BoundedIcebergTasks {
            table: table.clone(),
            scan: Arc::new(scan),
            tracker: Arc::new(ScanTracker::default()),
        });
        // Keep the session's DataFusion Parquet/batch settings. Enforce Probe's existing
        // per-reader IO limits via the upstream connector's typed configuration.
        let mut iceberg = IcebergDataFusionConfig::from_config_or_default(state.config()).clone();
        iceberg.execution.data_file_concurrency_limit =
            DataFileConcurrencyLimit::Fixed(self.storage.file_concurrency);
        iceberg.execution.parquet.range_fetch_concurrency = self.storage.range_concurrency;
        let config = state.config().clone().with_option_extension(iceberg);
        let source = IcebergDataSource::builder(
            &config,
            schema,
            table.file_io().clone(),
            table.reader_builder(),
            tasks,
        )
        .with_fetch(limit)
        .build()?;
        Ok(DataSourceExec::from_data_source(source))
    }
}

/// Live counters shared by the task iterator and its physical scan profile.
#[derive(Debug, Default)]
pub(super) struct ScanTracker {
    pub(super) started: AtomicU64,
    pub(super) planned: AtomicU64,
    pub(super) selected_files: AtomicU64,
    pub(super) selected_bytes: AtomicU64,
    pub(super) read_wait_micros: AtomicU64,
}

/// Streams Iceberg's native file tasks directly to the connector's reader.
pub(super) struct BoundedIcebergTasks {
    pub(super) table: Table,
    scan: Arc<TableScan>,
    pub(super) tracker: Arc<ScanTracker>,
}

impl BoundedIcebergTasks {
    pub(super) fn snapshot_id(&self) -> Option<i64> {
        self.scan.snapshot().map(|snapshot| snapshot.snapshot_id())
    }
}

impl fmt::Debug for BoundedIcebergTasks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundedIcebergTasks")
            .field("table", self.table.identifier())
            .field("snapshot_id", &self.snapshot_id())
            .finish()
    }
}

impl FileScanTaskProvider for BoundedIcebergTasks {
    fn partitioning(&self) -> Partitioning {
        Partitioning::UnknownPartitioning(1)
    }

    fn open(
        self: Arc<Self>,
        partition: usize,
        _context: FileScanTaskProviderContext,
    ) -> Result<BoxStream<'static, Result<FileScanTask>>> {
        if partition != 0 {
            return Err(DataFusionError::Execution(
                "invalid Iceberg scan partition".into(),
            ));
        }
        let parent = Context::current();
        let stream = async_stream::try_stream! {
            let mut planning = SpanScope::new(&parent, "probe.iceberg.plan_files", []);
            let mut files = self.scan.plan_files().with_context(planning.context()).await.map_err(to_datafusion_error)?;
            let mut selected = 0_i64;
            while let Some(task) = files.next().with_context(planning.context()).await {
                let task = task.map_err(to_datafusion_error)?;
                selected = selected.saturating_add(1);
                self.tracker.selected_files.fetch_add(1, Ordering::Relaxed);
                self.tracker.selected_bytes.fetch_add(task.file_size_in_bytes(), Ordering::Relaxed);
                yield task;
            }
            planning.attribute(KeyValue::new("probe.iceberg.files_selected", selected));
            planning.finish("completed", false);
            self.tracker.planned.fetch_add(1, Ordering::Release);
        };
        Ok(stream.boxed())
    }

    fn fmt_as(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            ", table={}, snapshot={:?}",
            self.table.identifier(),
            self.snapshot_id()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use iceberg::{
        Runtime, TableCreation, TableIdent,
        io::FileIO,
        spec::{Schema, TableMetadataBuilder},
    };

    #[tokio::test]
    async fn native_source_keeps_bounded_file_discovery_with_parallel_engine_settings() {
        let schema: Schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        }))
        .unwrap();
        let metadata = TableMetadataBuilder::from_table_creation(
            TableCreation::builder()
                .name("events".into())
                .location("file:///tmp/probe-df56-test/events".into())
                .schema(schema)
                .build(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = Table::builder()
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["test", "events"]).unwrap())
            .file_io(FileIO::new_with_fs())
            .runtime(Runtime::current())
            .build()
            .unwrap();
        let provider = BoundedIcebergTableProvider::new(table, StorageIoConfig::default()).unwrap();
        let session =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        let plan = provider
            .scan(&session.state(), Some(&[0]), &[], Some(1))
            .await
            .unwrap();
        assert_eq!(plan.properties().output_partitioning().partition_count(), 1);
        let exec = plan.downcast_ref::<DataSourceExec>().unwrap();
        use std::any::Any;
        let source = (exec.data_source().as_ref() as &dyn Any)
            .downcast_ref::<IcebergDataSource>()
            .unwrap();
        assert_eq!(source.fetch(), Some(1));
        assert_eq!(source.schema().fields().len(), 1);
        assert!((source.file_scan_task_provider() as &dyn Any).is::<BoundedIcebergTasks>());
    }
}
