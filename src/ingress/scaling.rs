use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

use crate::contract::{LATENCY_BOUNDS_MICROS, LatencyHistogram, WorkloadLoad};

#[derive(Clone, Copy, Serialize)]
pub struct ScalingPolicy {
    pub pressure_fraction: f64,
    pub queue_wait_target_ms: u64,
    pub rejection_fraction: f64,
    pub throttle_fraction: f64,
    pub consumer_wait_fraction: f64,
    pub minimum_observations: u64,
    pub workload_tolerance: f64,
    pub marginal_efficiency: f64,
    pub baseline_max_age_seconds: u64,
}

impl Default for ScalingPolicy {
    fn default() -> Self {
        Self {
            pressure_fraction: 0.8,
            queue_wait_target_ms: 250,
            rejection_fraction: 0.05,
            throttle_fraction: 0.2,
            consumer_wait_fraction: 0.7,
            minimum_observations: 10,
            workload_tolerance: 0.25,
            marginal_efficiency: 0.5,
            baseline_max_age_seconds: 86_400,
        }
    }
}

impl ScalingPolicy {
    pub(super) fn validate(self) -> Result<()> {
        for value in [
            self.pressure_fraction,
            self.rejection_fraction,
            self.throttle_fraction,
            self.consumer_wait_fraction,
            self.workload_tolerance,
            self.marginal_efficiency,
        ] {
            ensure!(
                value > 0.0 && value <= 1.0,
                "scaling fractions must be in (0, 1]"
            );
        }
        ensure!(
            self.minimum_observations > 0
                && self.queue_wait_target_ms > 0
                && self.baseline_max_age_seconds > 0,
            "scaling queue wait target, minimum observations and baseline age must be positive"
        );
        Ok(())
    }
}

#[derive(Clone, Default, Serialize)]
pub(super) struct Rates {
    pub submitted_per_second: f64,
    pub admitted_per_second: f64,
    pub completed_per_second: f64,
    pub failed_per_second: f64,
    pub cancelled_per_second: f64,
    pub capacity_rejected_per_second: f64,
    pub unavailable_rejected_per_second: f64,
    pub rows_per_second: f64,
    pub batches_per_second: f64,
    pub arrow_bytes_per_second: f64,
}

impl Rates {
    pub fn add(&mut self, other: &Self) {
        self.submitted_per_second += other.submitted_per_second;
        self.admitted_per_second += other.admitted_per_second;
        self.completed_per_second += other.completed_per_second;
        self.failed_per_second += other.failed_per_second;
        self.cancelled_per_second += other.cancelled_per_second;
        self.capacity_rejected_per_second += other.capacity_rejected_per_second;
        self.unavailable_rejected_per_second += other.unavailable_rejected_per_second;
        self.rows_per_second += other.rows_per_second;
        self.batches_per_second += other.batches_per_second;
        self.arrow_bytes_per_second += other.arrow_bytes_per_second;
    }
}

#[derive(Clone, Default, Serialize)]
pub(super) struct Latencies {
    pub admission_wait_p95_ms: Option<f64>,
    pub queue_wait_p95_ms: Option<f64>,
    pub slot_duration_p95_ms: Option<f64>,
    pub execution_p95_ms: Option<f64>,
    pub first_batch_p95_ms: Option<f64>,
}

#[derive(Clone, Default)]
pub(super) struct Histograms {
    admission: [u64; 16],
    queue: [u64; 16],
    slot: [u64; 16],
    execution: [u64; 16],
    first_batch: [u64; 16],
}

fn delta(first: &LatencyHistogram, last: &LatencyHistogram) -> Option<[u64; 16]> {
    let mut result = [0; 16];
    for ((count, first), last) in result.iter_mut().zip(first.buckets).zip(last.buckets) {
        *count = last.checked_sub(first)?;
    }
    Some(result)
}

fn p95(buckets: &[u64; 16]) -> Option<f64> {
    let count: u128 = buckets.iter().map(|count| u128::from(*count)).sum();
    if count == 0 {
        return None;
    }
    let rank = (count * 95).div_ceil(100);
    let mut cumulative = 0u128;
    for (index, count) in buckets.iter().enumerate() {
        cumulative += u128::from(*count);
        if cumulative >= rank {
            return Some(
                LATENCY_BOUNDS_MICROS[index.min(LATENCY_BOUNDS_MICROS.len() - 1)] as f64 / 1_000.0,
            );
        }
    }
    None
}

impl Histograms {
    pub fn add(&mut self, other: &Self) {
        for (target, source) in [
            (&mut self.admission, &other.admission),
            (&mut self.queue, &other.queue),
            (&mut self.slot, &other.slot),
            (&mut self.execution, &other.execution),
            (&mut self.first_batch, &other.first_batch),
        ] {
            for (target, source) in target.iter_mut().zip(source) {
                *target = target.saturating_add(*source);
            }
        }
    }

    pub fn latencies(&self) -> Latencies {
        Latencies {
            admission_wait_p95_ms: p95(&self.admission),
            queue_wait_p95_ms: p95(&self.queue),
            slot_duration_p95_ms: p95(&self.slot),
            execution_p95_ms: p95(&self.execution),
            first_batch_p95_ms: p95(&self.first_batch),
        }
    }
    fn queue_samples(&self) -> u64 {
        self.queue.iter().copied().sum()
    }
}

#[derive(Clone, Serialize)]
pub(super) struct WorkloadWindow {
    pub submitted: u64,
    pub completed: u64,
    pub capacity_rejected: u64,
    pub capacity_rejection_fraction: f64,
    pub queue_wait_samples: u64,
    pub average_completed_rows: Option<f64>,
    pub average_completed_bytes: Option<f64>,
    pub completed_slot_consumer_wait_fraction: Option<f64>,
    pub rates: Rates,
    pub latencies: Latencies,
    #[serde(skip)]
    pub histograms: Histograms,
    #[serde(skip)]
    mix: [u64; 32],
}

impl WorkloadWindow {
    pub fn between(first: &WorkloadLoad, last: &WorkloadLoad, elapsed: Duration) -> Option<Self> {
        if elapsed.is_zero()
            || first.latency_bounds_micros != LATENCY_BOUNDS_MICROS
            || last.latency_bounds_micros != LATENCY_BOUNDS_MICROS
        {
            return None;
        }
        let a = first.counters;
        let b = last.counters;
        let submitted = b.submitted.checked_sub(a.submitted)?;
        let completed = b.completed.checked_sub(a.completed)?;
        let capacity_rejected = b.capacity_rejected.checked_sub(a.capacity_rejected)?;
        let completed_rows = b.completed_rows.checked_sub(a.completed_rows)?;
        let completed_bytes = b.completed_bytes.checked_sub(a.completed_bytes)?;
        let mut mix = [0; 32];
        for ((bucket, first), last) in mix.iter_mut().zip(a.query_mix).zip(b.query_mix) {
            *bucket = last.checked_sub(first)?;
        }
        let histograms = Histograms {
            admission: delta(&first.timing.admission_wait, &last.timing.admission_wait)?,
            queue: delta(&first.timing.queue_wait, &last.timing.queue_wait)?,
            slot: delta(&first.timing.slot_duration, &last.timing.slot_duration)?,
            execution: delta(&first.timing.execution, &last.timing.execution)?,
            first_batch: delta(&first.timing.first_batch, &last.timing.first_batch)?,
        };
        let seconds = elapsed.as_secs_f64();
        let rate = |count: u64| count as f64 / seconds;
        let a_slots = first.timing.slot_micros;
        let b_slots = last.timing.slot_micros;
        let wait = b_slots.cursor_wait.checked_sub(a_slots.cursor_wait)? as f64
            + b_slots.delivery_wait.checked_sub(a_slots.delivery_wait)? as f64;
        let active = wait
            + b_slots.planning.checked_sub(a_slots.planning)? as f64
            + b_slots.execution.checked_sub(a_slots.execution)? as f64;
        Some(Self {
            submitted,
            completed,
            capacity_rejected,
            capacity_rejection_fraction: if submitted > 0 {
                (capacity_rejected as f64 / submitted as f64).min(1.0)
            } else {
                0.0
            },
            queue_wait_samples: histograms.queue_samples(),
            average_completed_rows: (completed > 0)
                .then_some(completed_rows as f64 / completed as f64),
            average_completed_bytes: (completed > 0)
                .then_some(completed_bytes as f64 / completed as f64),
            completed_slot_consumer_wait_fraction: (active > 0.0).then(|| wait / active),
            rates: Rates {
                submitted_per_second: rate(submitted),
                admitted_per_second: rate(b.admitted.checked_sub(a.admitted)?),
                completed_per_second: rate(completed),
                failed_per_second: rate(b.failed.checked_sub(a.failed)?),
                cancelled_per_second: rate(b.cancelled.checked_sub(a.cancelled)?),
                capacity_rejected_per_second: rate(capacity_rejected),
                unavailable_rejected_per_second: rate(
                    b.unavailable_rejected.checked_sub(a.unavailable_rejected)?,
                ),
                rows_per_second: rate(b.rows.checked_sub(a.rows)?),
                batches_per_second: rate(b.batches.checked_sub(a.batches)?),
                arrow_bytes_per_second: rate(b.arrow_bytes.checked_sub(a.arrow_bytes)?),
            },
            latencies: histograms.latencies(),
            histograms,
            mix,
        })
    }

    pub fn demand_exceeds_target(&self, policy: ScalingPolicy) -> bool {
        (self.queue_wait_samples >= policy.minimum_observations
            && self
                .latencies
                .queue_wait_p95_ms
                .is_some_and(|p95| p95 >= policy.queue_wait_target_ms as f64))
            || (self.submitted >= policy.minimum_observations
                && self.capacity_rejection_fraction >= policy.rejection_fraction)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct SizeBaseline {
    pub engines: usize,
    completed: u64,
    submitted_per_second: f64,
    completed_per_second: f64,
    average_completed_rows: Option<f64>,
    average_completed_bytes: Option<f64>,
    mix: [u64; 32],
    pub demand: bool,
    measured_at_seconds: u64,
}

impl SizeBaseline {
    pub fn fresh(&self, policy: ScalingPolicy) -> bool {
        now_seconds().saturating_sub(self.measured_at_seconds) <= policy.baseline_max_age_seconds
    }

    pub fn new(engines: usize, workload: &WorkloadWindow, demand: bool) -> Self {
        Self {
            engines,
            completed: workload.completed,
            submitted_per_second: workload.rates.submitted_per_second,
            completed_per_second: workload.rates.completed_per_second,
            average_completed_rows: workload.average_completed_rows,
            average_completed_bytes: workload.average_completed_bytes,
            mix: workload.mix,
            demand,
            measured_at_seconds: now_seconds(),
        }
    }
}

fn now_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Clone, Default, Serialize)]
pub(super) struct MarginalComparison {
    pub status: &'static str,
    pub baseline_engines: Option<usize>,
    pub current_engines: usize,
    pub baseline_completed_per_second: Option<f64>,
    pub current_completed_per_second: Option<f64>,
    pub workload_mix_distance: Option<f64>,
    pub marginal_efficiency: Option<f64>,
    pub diminishing_returns: bool,
}

fn comparable(a: f64, b: f64, tolerance: f64) -> bool {
    let largest = a.max(b);
    largest == 0.0 || (a - b).abs() / largest <= tolerance
}

fn mix_distance(a: &[u64; 32], b: &[u64; 32]) -> Option<f64> {
    let total_a: u128 = a.iter().map(|n| u128::from(*n)).sum();
    let total_b: u128 = b.iter().map(|n| u128::from(*n)).sum();
    if total_a == 0 || total_b == 0 {
        return None;
    }
    Some(
        a.iter()
            .zip(b)
            .map(|(a, b)| (*a as f64 / total_a as f64 - *b as f64 / total_b as f64).abs())
            .sum::<f64>()
            / 2.0,
    )
}

pub(super) fn marginal(
    baseline: Option<&SizeBaseline>,
    current: Option<&WorkloadWindow>,
    engines: usize,
    complete: bool,
    demand: bool,
    policy: ScalingPolicy,
) -> MarginalComparison {
    let mut report = MarginalComparison {
        status: "no_baseline",
        current_engines: engines,
        current_completed_per_second: current.map(|w| w.rates.completed_per_second),
        ..Default::default()
    };
    let Some(baseline) = baseline else {
        return report;
    };
    report.baseline_engines = Some(baseline.engines);
    report.baseline_completed_per_second = Some(baseline.completed_per_second);
    if baseline.engines == 0 || engines <= baseline.engines {
        report.status = "no_expansion";
        return report;
    }
    if !complete {
        report.status = "warming_up";
        return report;
    }
    if !baseline.fresh(policy) {
        report.status = "stale_baseline";
        return report;
    }
    let Some(current) = current else {
        report.status = "insufficient_data";
        return report;
    };
    let old = baseline;
    if !baseline.demand
        || !demand
        || old.completed < policy.minimum_observations
        || current.completed < policy.minimum_observations
        || old.completed_per_second <= 0.0
    {
        report.status = "insufficient_demand";
        return report;
    }
    report.workload_mix_distance = mix_distance(&old.mix, &current.mix);
    if !report
        .workload_mix_distance
        .is_some_and(|distance| distance <= policy.workload_tolerance)
        || !comparable(
            old.submitted_per_second,
            current.rates.submitted_per_second,
            policy.workload_tolerance,
        )
        || !comparable(
            old.average_completed_bytes.unwrap_or(0.0),
            current.average_completed_bytes.unwrap_or(0.0),
            policy.workload_tolerance,
        )
        || !comparable(
            old.average_completed_rows.unwrap_or(0.0),
            current.average_completed_rows.unwrap_or(0.0),
            policy.workload_tolerance,
        )
    {
        report.status = "incomparable_workload";
        return report;
    }
    let relative_capacity = (engines - baseline.engines) as f64 / baseline.engines as f64;
    let relative_gain =
        (current.rates.completed_per_second - old.completed_per_second) / old.completed_per_second;
    let efficiency = relative_gain / relative_capacity;
    report.status = "measured";
    report.marginal_efficiency = Some(efficiency);
    report.diminishing_returns = efficiency < policy.marginal_efficiency;
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::{SlotLoad, WorkloadCounters, WorkloadTiming};

    fn load(submitted: u64, completed: u64, mix_bucket: usize) -> WorkloadLoad {
        let mut counters = WorkloadCounters {
            submitted,
            completed,
            admitted: completed,
            capacity_rejected: submitted - completed,
            completed_rows: completed * 10,
            completed_bytes: completed * 128,
            ..Default::default()
        };
        counters.query_mix[mix_bucket] = submitted;
        let mut timing = WorkloadTiming::default();
        timing.queue_wait.buckets[5] = completed;
        timing.slot_micros = SlotLoad {
            execution: completed * 100,
            delivery_wait: completed * 300,
            ..Default::default()
        };
        WorkloadLoad {
            counters,
            timing,
            active_slots: SlotLoad::default(),
            latency_bounds_micros: LATENCY_BOUNDS_MICROS,
        }
    }

    fn window(completed: u64, mix: usize) -> WorkloadWindow {
        WorkloadWindow::between(
            &load(0, 0, mix),
            &load(200, completed, mix),
            Duration::from_secs(10),
        )
        .unwrap()
    }

    #[test]
    fn expansion_measures_marginal_throughput_only_for_comparable_demand() {
        let policy = ScalingPolicy::default();
        let old = window(80, 0);
        assert_eq!(old.rates.completed_per_second, 8.0);
        assert_eq!(old.completed_slot_consumer_wait_fraction, Some(0.75));
        assert!(old.demand_exceeds_target(policy));
        let baseline = SizeBaseline::new(2, &old, true);
        let baseline: SizeBaseline =
            serde_json::from_slice(&serde_json::to_vec(&baseline).unwrap()).unwrap();
        let weak = marginal(Some(&baseline), Some(&window(90, 0)), 4, true, true, policy);
        assert_eq!(weak.status, "measured");
        assert_eq!(weak.marginal_efficiency, Some(0.125));
        assert!(weak.diminishing_returns);
        let strong = marginal(
            Some(&baseline),
            Some(&window(160, 0)),
            4,
            true,
            true,
            policy,
        );
        assert_eq!(strong.marginal_efficiency, Some(1.0));
        assert!(!strong.diminishing_returns);
        assert_eq!(
            marginal(Some(&baseline), Some(&window(90, 1)), 4, true, true, policy).status,
            "incomparable_workload"
        );
        assert_eq!(
            marginal(
                Some(&baseline),
                Some(&window(90, 0)),
                4,
                true,
                false,
                policy
            )
            .status,
            "insufficient_demand"
        );
    }

    #[test]
    fn window_counts_rejections_between_polls_and_detects_reset() {
        let policy = ScalingPolicy::default();
        let first = load(100, 100, 0);
        let last = load(120, 110, 0);
        let interval = Duration::from_secs(5);
        let window = WorkloadWindow::between(&first, &last, interval).unwrap();
        assert_eq!(window.rates.capacity_rejected_per_second, 2.0);
        assert_eq!(window.capacity_rejection_fraction, 0.5);
        assert!(window.demand_exceeds_target(policy));
        assert!(WorkloadWindow::between(&last, &first, interval).is_none());
    }
}
