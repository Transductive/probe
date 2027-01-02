//! Profile the native Iceberg DataSource without replacing its reader or fetch.

use std::{
    any::Any,
    fmt,
    sync::{Arc, atomic::Ordering},
    time::Instant,
};

use crate::local::{
    iceberg_source::{BoundedIcebergTasks, ScanTracker},
    query_tracing::SpanScope,
};
use datafusion::{
    common::tree_node::TreeNodeRecursion,
    datasource::source::DataSourceExec,
    error::{DataFusionError, Result},
    execution::{SendableRecordBatchStream, TaskContext},
    physical_expr::PhysicalExpr,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, metrics::MetricsSet,
        stream::RecordBatchStreamAdapter,
    },
};
use futures::StreamExt;
use iceberg::table::Table;
use iceberg_datafusion::read::IcebergDataSource;
use opentelemetry::{Context, KeyValue, trace::FutureExt};
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub(super) struct IcebergScanProfile {
    pub operator_id: usize,
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub table_uuid: uuid::Uuid,
    pub snapshot_id: Option<String>,
    pub snapshot_data_files: Option<u64>,
    pub scans_started: u64,
    pub files_selected: u64,
    pub files_pruned: Option<u64>,
    pub selected_file_bytes: u64,
    pub bytes_read: Option<u64>,
    pub read_wait_ms: u64,
}

/// The connector reports native reader bytes, including deletion files and cancelled reads.
fn bytes_scanned(plan: &dyn ExecutionPlan) -> Option<u64> {
    let metrics = plan.metrics()?.aggregate_by_name();
    metrics
        .iter()
        .find(|metric| metric.value().name() == "bytes_scanned")
        .map(|metric| metric.value().as_usize() as u64)
}

/// Finalize a read span after dropping the native stream, which flushes the last byte metric.
struct ReadGuard {
    stream: Option<SendableRecordBatchStream>,
    plan: Arc<dyn ExecutionPlan>,
    bytes_before: u64,
    span: SpanScope,
    completed: bool,
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        drop(self.stream.take());
        if let Some(bytes) = bytes_scanned(self.plan.as_ref()) {
            self.span.attribute(KeyValue::new(
                "probe.iceberg.bytes_read",
                bytes.saturating_sub(self.bytes_before).min(i64::MAX as u64) as i64,
            ));
        }
        self.span.finish(
            if self.completed {
                "completed"
            } else {
                "interrupted"
            },
            !self.completed,
        );
    }
}

/// Delegates execution to the optimized native scan and attaches query-local tracing.
#[derive(Debug)]
pub(super) struct ProfiledIcebergScan {
    original: Arc<dyn ExecutionPlan>,
    catalog: String,
    table: Table,
    snapshot_id: Option<i64>,
    tracker: Arc<ScanTracker>,
    context: Context,
}

impl ProfiledIcebergScan {
    pub(super) fn try_new(
        original: Arc<dyn ExecutionPlan>,
        catalog: &str,
        context: Context,
    ) -> Option<Self> {
        let source = original.downcast_ref::<DataSourceExec>()?.data_source();
        let iceberg = (source.as_ref() as &dyn Any).downcast_ref::<IcebergDataSource>()?;
        let tasks = (iceberg.file_scan_task_provider() as &dyn Any)
            .downcast_ref::<BoundedIcebergTasks>()?;
        Some(Self {
            catalog: catalog.to_owned(),
            table: tasks.table.clone(),
            snapshot_id: tasks.snapshot_id(),
            tracker: tasks.tracker.clone(),
            context,
            original,
        })
    }

    pub(super) fn profile(&self, operator_id: usize) -> IcebergScanProfile {
        let table = &self.table;
        let snapshot_data_files = match self.snapshot_id {
            Some(id) => table
                .metadata()
                .snapshot_by_id(id)
                .and_then(|snapshot| {
                    snapshot
                        .summary()
                        .additional_properties
                        .get("total-data-files")
                })
                .and_then(|count| count.parse::<u64>().ok()),
            None => Some(0),
        };
        let scans_started = self.tracker.started.load(Ordering::Relaxed);
        let plans_completed = self.tracker.planned.load(Ordering::Acquire);
        let files_selected = self.tracker.selected_files.load(Ordering::Relaxed);
        let files_pruned = if scans_started > 0 && plans_completed == scans_started {
            snapshot_data_files
                .and_then(|total| total.checked_mul(scans_started))
                .and_then(|total| total.checked_sub(files_selected))
        } else {
            None
        };
        IcebergScanProfile {
            operator_id,
            catalog: self.catalog.clone(),
            database: table.identifier().namespace().to_string(),
            table: table.identifier().name().to_owned(),
            table_uuid: table.metadata().uuid(),
            snapshot_id: self.snapshot_id.map(|id| id.to_string()),
            snapshot_data_files,
            scans_started,
            files_selected,
            files_pruned,
            selected_file_bytes: self.tracker.selected_bytes.load(Ordering::Relaxed),
            bytes_read: bytes_scanned(self.original.as_ref()),
            read_wait_ms: self.tracker.read_wait_micros.load(Ordering::Relaxed) / 1000,
        }
    }
}

impl DisplayAs for ProfiledIcebergScan {
    fn fmt_as(&self, format: DisplayFormatType, writer: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(writer, "IcebergTableScan: ")?;
        self.original.fmt_as(format, writer)
    }
}

impl ExecutionPlan for ProfiledIcebergScan {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.original.apply_expressions(f)
    }
    fn name(&self) -> &str {
        "IcebergTableScan"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.original.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Plan("Iceberg scan is a leaf".into()));
        }
        Ok(self)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        self.original.metrics()
    }

    fn execute(
        &self,
        partition: usize,
        task_context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Execution(
                "invalid Iceberg scan partition".into(),
            ));
        }
        let original = self.original.clone();
        let table = self.table.clone();
        let snapshot_id = self.snapshot_id;
        let catalog = self.catalog.clone();
        let tracker = self.tracker.clone();
        let context = self.context.clone();
        let stream = async_stream::try_stream! {
            let mut scan_span = SpanScope::new(&context, "probe.iceberg.scan", [
                KeyValue::new("probe.catalog", catalog),
                KeyValue::new("probe.database", table.identifier().namespace().to_string()),
                KeyValue::new("probe.table", table.identifier().name().to_owned()),
            ]);
            if let Some(id) = snapshot_id { scan_span.attribute(KeyValue::new("probe.iceberg.snapshot_id", id)); }
            tracker.started.fetch_add(1, Ordering::Relaxed);
            let bytes_before = bytes_scanned(original.as_ref()).unwrap_or_default();
            let batches = {
                // File task planning captures this parent; the read stream is polled
                // separately under its read span so storage sees the query token.
                let _scope = scan_span.context().attach();
                original.execute(partition, task_context)
            };
            let mut read = ReadGuard { stream: Some(batches?), plan: original, bytes_before,
                span: SpanScope::new(&scan_span.context(), "probe.iceberg.read", []), completed: false };
            loop {
                let started = Instant::now();
                let next = read.stream.as_mut().unwrap().next().with_context(read.span.context()).await;
                tracker.read_wait_micros.fetch_add(started.elapsed().as_micros().min(u64::MAX as u128) as u64, Ordering::Relaxed);
                let Some(batch) = next else { break; };
                yield batch?;
            }
            read.completed = true;
            drop(read);
            scan_span.finish("completed", false);
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}
