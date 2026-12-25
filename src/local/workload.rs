//! Cumulative workload counters, latency histograms, and slot timing observations.
//!
//! Execution, metadata, ingress, and catalog demand are classified separately so
//! rolling fleet recommendations can attribute pressure to its source.

use std::{
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use super::activity::ActivityLog;
use crate::contract::{
    IngressRequestKind, LATENCY_BOUNDS_MICROS, LatencyHistogram, MetadataLoad, SlotLoad,
    WorkloadLoad, WorkloadTiming,
};

#[derive(Default)]
pub(super) struct WorkloadTracker {
    state: Mutex<FinishedWorkload>,
    capacity_rejected: AtomicU64,
    unavailable_rejected: AtomicU64,
    ingress_query_rejected: AtomicU64,
    ingress_cursor_rejected: AtomicU64,
    ingress_other_rejected: AtomicU64,
    catalog_busy_rejected: AtomicU64,
    catalog_unavailable_rejected: AtomicU64,
    bytes: AtomicU64,
}

#[derive(Default)]
struct FinishedWorkload {
    timing: WorkloadTiming,
    completed: u64,
    rows: u64,
    bytes: u64,
    metadata: MetadataLoad,
}

pub(super) struct MetadataAttempt<'a> {
    tracker: &'a WorkloadTracker,
    settled: bool,
}

impl MetadataAttempt<'_> {
    pub fn settle(mut self) {
        self.settled = true;
    }
}

impl Drop for MetadataAttempt<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.tracker.state.lock().unwrap().metadata.cancelled += 1;
        }
    }
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().min(u64::MAX as u128) as u64
}

fn record(histogram: &mut LatencyHistogram, duration: Duration) {
    let micros = micros(duration);
    let index = LATENCY_BOUNDS_MICROS.partition_point(|&bound| micros > bound);
    histogram.buckets[index] = histogram.buckets[index].saturating_add(1);
    histogram.sum_micros = histogram.sum_micros.saturating_add(micros);
}

impl WorkloadTracker {
    pub fn ingress_rejected(&self, kind: IngressRequestKind) {
        let counter = match kind {
            IngressRequestKind::Submission => &self.ingress_query_rejected,
            IngressRequestKind::Cursor => &self.ingress_cursor_rejected,
            IngressRequestKind::Metadata => {
                let mut state = self.state.lock().unwrap();
                state.metadata.submitted += 1;
                state.metadata.capacity_rejected += 1;
                state.metadata.ingress_rejected += 1;
                return;
            }
            IngressRequestKind::Other => &self.ingress_other_rejected,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
    pub fn admission_wait(&self, transport: &str, duration: Duration) {
        let mut state = self.state.lock().unwrap();
        let histogram = if transport.ends_with("_schema") {
            &mut state.metadata.admission_wait
        } else {
            &mut state.timing.admission_wait
        };
        record(histogram, duration);
    }
    pub fn queue_wait(&self, transport: &str, duration: Duration) {
        let mut state = self.state.lock().unwrap();
        let histogram = if transport.ends_with("_schema") {
            state.metadata.queued -= 1;
            &mut state.metadata.queue_wait
        } else {
            &mut state.timing.queue_wait
        };
        record(histogram, duration);
    }

    pub fn queued(&self, transport: &str) {
        if transport.ends_with("_schema") {
            self.state.lock().unwrap().metadata.queued += 1;
        }
    }
    pub fn first_batch(&self, duration: Duration) {
        record(&mut self.state.lock().unwrap().timing.first_batch, duration);
    }
    pub fn bytes(&self, bytes: u64) {
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
    pub fn rejected(&self, capacity: bool) {
        let counter = if capacity {
            &self.capacity_rejected
        } else {
            &self.unavailable_rejected
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn metadata_attempt(
        &self,
        catalog: &str,
        database: &str,
        sql: &str,
    ) -> MetadataAttempt<'_> {
        let fingerprint =
            crate::contract::stable_fingerprint(&["schema", catalog, database, sql.trim()]);
        let mut state = self.state.lock().unwrap();
        let metadata = &mut state.metadata;
        metadata.submitted += 1;
        let bucket = fingerprint as usize % metadata.query_mix.len();
        metadata.query_mix[bucket] += 1;
        MetadataAttempt {
            tracker: self,
            settled: false,
        }
    }

    pub fn catalog_rejected(&self, capacity: bool) {
        if capacity {
            self.catalog_busy_rejected.fetch_add(1, Ordering::Relaxed);
        } else {
            self.catalog_unavailable_rejected
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn metadata_invalid(&self) {
        self.state.lock().unwrap().metadata.failed += 1;
    }

    pub fn metadata_admitted(&self) {
        let mut state = self.state.lock().unwrap();
        state.metadata.admitted += 1;
        state.metadata.active += 1;
    }

    pub fn metadata_rejected(&self, capacity: bool) {
        let mut state = self.state.lock().unwrap();
        if capacity {
            state.metadata.capacity_rejected += 1;
        } else {
            state.metadata.unavailable_rejected += 1;
        }
    }

    pub fn metadata_catalog_rejected(&self, capacity: bool) {
        let mut state = self.state.lock().unwrap();
        let metadata = &mut state.metadata;
        if capacity {
            metadata.capacity_rejected += 1;
            metadata.catalog_busy_rejected += 1;
        } else {
            metadata.unavailable_rejected += 1;
            metadata.catalog_unavailable_rejected += 1;
        }
    }

    pub fn metadata_finished(&self, duration: Duration, outcome: &str) {
        let mut state = self.state.lock().unwrap();
        let metadata = &mut state.metadata;
        metadata.active -= 1;
        record(&mut metadata.slot_duration, duration);
        match outcome {
            "success" => metadata.completed += 1,
            "cancelled" | "user_cancelled" | "shutdown" | "client_disconnected" => {
                metadata.cancelled += 1
            }
            _ => metadata.failed += 1,
        }
    }

    pub fn finished(
        &self,
        elapsed: Duration,
        phases: [Duration; 4],
        completed: bool,
        rows: u64,
        bytes: u64,
    ) {
        let [planning, execution, cursor_wait, delivery_wait] = phases;
        let mut state = self.state.lock().unwrap();
        let timing = &mut state.timing;
        record(&mut timing.slot_duration, elapsed);
        record(&mut timing.execution, planning.saturating_add(execution));
        let slots = &mut timing.slot_micros;
        slots.planning = slots.planning.saturating_add(micros(planning));
        slots.execution = slots.execution.saturating_add(micros(execution));
        slots.cursor_wait = slots.cursor_wait.saturating_add(micros(cursor_wait));
        slots.delivery_wait = slots.delivery_wait.saturating_add(micros(delivery_wait));
        if completed {
            state.completed = state.completed.saturating_add(1);
            state.rows = state.rows.saturating_add(rows);
            state.bytes = state.bytes.saturating_add(bytes);
        }
    }

    pub fn snapshot(&self, activity: &ActivityLog, engine_count: usize) -> WorkloadLoad {
        let mut counters = activity.workload_counters();
        counters.ingress_query_rejected = self.ingress_query_rejected.load(Ordering::Relaxed);
        counters.ingress_cursor_rejected = self.ingress_cursor_rejected.load(Ordering::Relaxed);
        counters.ingress_other_rejected = self.ingress_other_rejected.load(Ordering::Relaxed);
        counters.catalog_busy_rejected = self.catalog_busy_rejected.load(Ordering::Relaxed);
        counters.catalog_unavailable_rejected =
            self.catalog_unavailable_rejected.load(Ordering::Relaxed);
        counters.submitted = counters
            .submitted
            .saturating_add(counters.ingress_query_rejected);
        counters.capacity_rejected = self
            .capacity_rejected
            .load(Ordering::Relaxed)
            .saturating_add(counters.ingress_query_rejected);
        counters.unavailable_rejected = self
            .unavailable_rejected
            .load(Ordering::Relaxed)
            .saturating_add(counters.catalog_unavailable_rejected);
        counters.arrow_bytes = self.bytes.load(Ordering::Relaxed);
        let state = self.state.lock().unwrap();
        counters.completed = state.completed;
        counters.completed_rows = state.rows;
        counters.completed_bytes = state.bytes;
        let timing = state.timing.clone();
        let metadata = state.metadata.clone();
        drop(state);
        let mut active_slots = SlotLoad::default();
        for [planning, execution, cursor_wait, delivery_wait] in activity.slot_counts(engine_count)
        {
            active_slots.planning += planning;
            active_slots.execution += execution;
            active_slots.cursor_wait += cursor_wait;
            active_slots.delivery_wait += delivery_wait;
        }
        WorkloadLoad {
            counters,
            active_slots,
            timing,
            latency_bounds_micros: LATENCY_BOUNDS_MICROS,
            metadata,
        }
    }
}
