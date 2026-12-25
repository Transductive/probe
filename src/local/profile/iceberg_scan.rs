//! Profiled Iceberg scan integration using native file planning and Arrow reading.
//!
//! Record actual selected files, pruning, storage bytes, and scan wait time while
//! honoring projection, predicate, snapshot, and pushed-down limit.

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use crate::local::query_tracing::SpanScope;
use datafusion::{
    error::{DataFusionError, Result},
    execution::{SendableRecordBatchStream, TaskContext},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
        stream::RecordBatchStreamAdapter,
    },
};
use futures::StreamExt;
use iceberg::{
    Runtime,
    arrow::{ArrowReaderBuilder, ScanMetrics},
    scan::FileScanTaskStream,
};
use iceberg_datafusion::physical_plan::IcebergTableScan;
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

#[derive(Debug, Default)]
struct ReadMetrics {
    finished_bytes: u64,
    observed: bool,
    active: HashMap<u64, ScanMetrics>,
}

#[derive(Debug, Default)]
struct ScanTracker {
    started: AtomicU64,
    planned: AtomicU64,
    selected_files: AtomicU64,
    selected_bytes: AtomicU64,
    read_wait_micros: AtomicU64,
    reads: Mutex<ReadMetrics>,
}

impl ScanTracker {
    fn record_wait(&self, started: Instant) {
        self.read_wait_micros.fetch_add(
            started.elapsed().as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }

    fn begin_read(self: &Arc<Self>, id: u64, metrics: ScanMetrics, span: SpanScope) -> ReadGuard {
        let mut reads = self.reads.lock().unwrap();
        reads.observed = true;
        reads.active.insert(id, metrics);
        ReadGuard {
            tracker: self.clone(),
            id,
            span,
            completed: false,
        }
    }

    fn bytes_read(&self) -> Option<u64> {
        let reads = self.reads.lock().unwrap();
        reads.observed.then(|| {
            reads
                .active
                .values()
                .fold(reads.finished_bytes, |sum, metrics| {
                    sum.saturating_add(metrics.bytes_read())
                })
        })
    }
}

struct ReadGuard {
    tracker: Arc<ScanTracker>,
    id: u64,
    span: SpanScope,
    completed: bool,
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        let mut reads = self.tracker.reads.lock().unwrap();
        if let Some(metrics) = reads.active.remove(&self.id) {
            reads.finished_bytes = reads.finished_bytes.saturating_add(metrics.bytes_read());
            self.span.attribute(KeyValue::new(
                "probe.iceberg.bytes_read",
                metrics.bytes_read().min(i64::MAX as u64) as i64,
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

/// Executes Iceberg's native file planner and Arrow reader using the original
/// optimized scan's snapshot, projection, predicate, limit and default reader options.
/// The upstream DataFusion bridge drops the native ScanResult metrics.
#[derive(Debug)]
pub(super) struct ProfiledIcebergScan {
    original: Arc<dyn ExecutionPlan>,
    catalog: String,
    tracker: Arc<ScanTracker>,
    context: Context,
    storage: crate::local::StorageIoConfig,
    batch_size: usize,
}

impl ProfiledIcebergScan {
    pub fn new(
        original: Arc<dyn ExecutionPlan>,
        catalog: &str,
        context: Context,
        storage: crate::local::StorageIoConfig,
        batch_size: usize,
    ) -> Self {
        Self {
            original,
            catalog: catalog.to_owned(),
            tracker: Arc::new(ScanTracker::default()),
            context,
            storage,
            batch_size,
        }
    }

    fn scan(&self) -> &IcebergTableScan {
        self.original
            .downcast_ref::<IcebergTableScan>()
            .expect("Iceberg scan")
    }

    pub fn profile(&self, operator_id: usize) -> IcebergScanProfile {
        let scan = self.scan();
        let table = scan.table();
        let snapshot_id = scan
            .snapshot_id()
            .or_else(|| table.metadata().current_snapshot_id());
        let snapshot_data_files = match snapshot_id {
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
            snapshot_id: snapshot_id.map(|id| id.to_string()),
            snapshot_data_files,
            scans_started,
            files_selected,
            files_pruned,
            selected_file_bytes: self.tracker.selected_bytes.load(Ordering::Relaxed),
            bytes_read: self.tracker.bytes_read(),
            read_wait_ms: self.tracker.read_wait_micros.load(Ordering::Relaxed) / 1000,
        }
    }
}

impl DisplayAs for ProfiledIcebergScan {
    fn fmt_as(&self, format: DisplayFormatType, writer: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.original.fmt_as(format, writer)
    }
}

impl ExecutionPlan for ProfiledIcebergScan {
    fn name(&self) -> &str {
        self.original.name()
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

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Execution(
                "invalid Iceberg scan partition".into(),
            ));
        }
        let scan = self.scan();
        let table = scan.table().clone();
        let snapshot_id = scan
            .snapshot_id()
            .or_else(|| table.metadata().current_snapshot_id());
        let projection = scan.projection().map(<[String]>::to_vec);
        let predicate = scan.predicates().cloned();
        let mut remaining = scan.limit();
        let tracker = self.tracker.clone();
        let context = self.context.clone();
        let catalog = self.catalog.clone();
        let storage = self.storage;
        let batch_size = self.batch_size;
        let stream = async_stream::try_stream! {
            let mut scan_span = SpanScope::new(&context, "probe.iceberg.scan", [
                KeyValue::new("probe.catalog", catalog),
                KeyValue::new("probe.database", table.identifier().namespace().to_string()),
                KeyValue::new("probe.table", table.identifier().name().to_owned()),
            ]);
            if let Some(snapshot) = snapshot_id { scan_span.attribute(KeyValue::new("probe.iceberg.snapshot_id", snapshot)); }
            let id = tracker.started.fetch_add(1, Ordering::Relaxed);
            let mut builder = table.scan().with_concurrency_limit(storage.manifest_concurrency).with_data_file_concurrency_limit(storage.file_concurrency);
            if let Some(snapshot_id) = snapshot_id { builder = builder.snapshot_id(snapshot_id); }
            if let Some(projection) = projection { builder = builder.select(projection); }
            if let Some(predicate) = predicate { builder = builder.with_filter(predicate); }
            let scan = builder.build().map_err(iceberg_error)?;
            let started = Instant::now();
            let mut planning_span = SpanScope::new(&scan_span.context(), "probe.iceberg.plan_files", []);
            let mut files = scan.plan_files().with_context(planning_span.context()).await.map_err(iceberg_error)?;
            tracker.record_wait(started);
            let file_tracker = tracker.clone();
            let tasks: FileScanTaskStream = Box::pin(async_stream::try_stream! {
                let mut selected = 0_i64;
                loop {
                    let task = files.next().with_context(planning_span.context()).await;
                    let Some(task) = task else { break; };
                    let task = task?;
                    selected = selected.saturating_add(1);
                    file_tracker.selected_files.fetch_add(1, Ordering::Relaxed);
                    file_tracker.selected_bytes.fetch_add(task.file_size_in_bytes(), Ordering::Relaxed);
                    yield task;
                }
                planning_span.attribute(KeyValue::new("probe.iceberg.files_selected", selected));
                planning_span.finish("completed", false);
                file_tracker.planned.fetch_add(1, Ordering::Release);
            });
            let result = ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
                .with_data_file_concurrency_limit(storage.file_concurrency)
                .with_range_fetch_concurrency(storage.range_concurrency)
                .with_batch_size(batch_size)
                .build().read(tasks).map_err(iceberg_error)?;
            let mut read = tracker.begin_read(id, result.metrics().clone(), SpanScope::new(&scan_span.context(), "probe.iceberg.read", []));
            let mut batches = result.stream();
            // End the iterator as soon as the pushed-down limit is satisfied.
            while remaining != Some(0) {
                let started = Instant::now();
                let batch = batches.next().with_context(read.span.context()).await;
                tracker.record_wait(started);
                let Some(batch) = batch else { break; };
                let batch = batch.map_err(iceberg_error)?;
                if let Some(left) = &mut remaining {
                    let count = (*left).min(batch.num_rows());
                    *left -= count;
                    yield batch.slice(0, count);
                } else { yield batch; }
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

fn iceberg_error(error: iceberg::Error) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}
