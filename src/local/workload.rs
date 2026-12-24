use std::{
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use super::activity::ActivityLog;
use crate::contract::{
    LATENCY_BOUNDS_MICROS, LatencyHistogram, SlotLoad, WorkloadLoad, WorkloadTiming,
};

#[derive(Default)]
pub(super) struct WorkloadTracker {
    timing: Mutex<WorkloadTiming>,
    capacity_rejected: AtomicU64,
    unavailable_rejected: AtomicU64,
    bytes: AtomicU64,
    completed_rows: AtomicU64,
    completed_bytes: AtomicU64,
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
    pub fn admission_wait(&self, duration: Duration) {
        record(&mut self.timing.lock().unwrap().admission_wait, duration);
    }
    pub fn queue_wait(&self, duration: Duration) {
        record(&mut self.timing.lock().unwrap().queue_wait, duration);
    }
    pub fn first_batch(&self, duration: Duration) {
        record(&mut self.timing.lock().unwrap().first_batch, duration);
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

    pub fn finished(
        &self,
        elapsed: Duration,
        phases: [Duration; 4],
        completed: bool,
        rows: u64,
        bytes: u64,
    ) {
        let [planning, execution, cursor_wait, delivery_wait] = phases;
        let mut timing = self.timing.lock().unwrap();
        record(&mut timing.slot_duration, elapsed);
        record(&mut timing.execution, planning.saturating_add(execution));
        let slots = &mut timing.slot_micros;
        slots.planning = slots.planning.saturating_add(micros(planning));
        slots.execution = slots.execution.saturating_add(micros(execution));
        slots.cursor_wait = slots.cursor_wait.saturating_add(micros(cursor_wait));
        slots.delivery_wait = slots.delivery_wait.saturating_add(micros(delivery_wait));
        if completed {
            self.completed_rows.fetch_add(rows, Ordering::Relaxed);
            self.completed_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self, activity: &ActivityLog, engine_count: usize) -> WorkloadLoad {
        let mut counters = activity.workload_counters();
        counters.capacity_rejected = self.capacity_rejected.load(Ordering::Relaxed);
        counters.unavailable_rejected = self.unavailable_rejected.load(Ordering::Relaxed);
        counters.arrow_bytes = self.bytes.load(Ordering::Relaxed);
        counters.completed_rows = self.completed_rows.load(Ordering::Relaxed);
        counters.completed_bytes = self.completed_bytes.load(Ordering::Relaxed);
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
            timing: self.timing.lock().unwrap().clone(),
            latency_bounds_micros: LATENCY_BOUNDS_MICROS,
        }
    }
}
