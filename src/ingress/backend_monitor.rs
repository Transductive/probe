//! Periodic engine discovery and advisory scaling observations across replicas.
//!
//! Counter deltas and utilization samples are evaluated over a rolling window.
//! Backend UUID changes invalidate a window, and resource-domain identities avoid
//! counting shared host resources as independent replica capacity.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axum::{Json, Router, extract::State, http::header, routing::get};
use futures::{StreamExt, stream};
use reqwest::{Client, redirect::Policy};
use serde::{Deserialize, Serialize};
use url::Url;

use super::scaling::{
    Histograms, Latencies, MarginalComparison, Rates, ScalingPolicy, SizeBaseline, WorkloadWindow,
    aggregate_counters, marginal,
};
use crate::contract::{EnginePoolLoad, EngineSaturationReason, WorkloadLoad};

const HEADROOM_FRACTION: f64 = 0.85;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// Collect backend snapshots and estimate fleet and local pool capacity needs.
///
/// This monitor only publishes recommendations. Each backend continues to own
/// its own admission policy and engine lifecycle.
pub struct BackendMonitor {
    client: Client,
    endpoints: Vec<Url>,
    interval: Duration,
    window: Duration,
    engine_limit: usize,
    policy: ScalingPolicy,
    state_path: Option<PathBuf>,
    targets: Mutex<Vec<Target>>,
}

impl BackendMonitor {
    /// Configure monitored backend endpoints, observation windows, pool expansion
    /// ceiling, scaling policy, and optional persisted comparison baselines.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid endpoints, intervals, limits, or scaling thresholds.
    pub fn new(
        endpoints: &str,
        interval: Duration,
        window: Duration,
        engine_limit: usize,
        policy: ScalingPolicy,
        state_path: Option<PathBuf>,
    ) -> Result<Self> {
        ensure!(
            interval >= Duration::from_millis(500),
            "monitor interval must be at least 500 ms"
        );
        ensure!(
            window / 2 >= interval,
            "monitor window must span at least two intervals"
        );
        ensure!(
            window.as_secs_f64() / interval.as_secs_f64() <= 720.0,
            "monitor window can retain at most 720 intervals"
        );
        ensure!(engine_limit > 0, "monitor engine limit must be positive");
        policy.validate()?;
        let mut endpoints: Vec<_> = endpoints
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(parse_endpoint)
            .collect::<Result<_>>()?;
        endpoints.sort_unstable();
        endpoints.dedup();
        let targets = endpoints.iter().map(|_| Target::default()).collect();
        Ok(Self {
            client: Client::builder()
                .redirect(Policy::none())
                .timeout(interval.min(Duration::from_secs(3)))
                .build()?,
            endpoints,
            interval,
            window,
            engine_limit,
            policy,
            state_path,
            targets: Mutex::new(targets),
        })
    }

    /// Poll configured endpoints until this future is cancelled.
    /// An empty endpoint list returns immediately.
    pub async fn run(&self) {
        if self.endpoints.is_empty() {
            return;
        }
        // Load baselines on startup, after the binary has installed its log subscriber.
        if let Some(path) = self.state_path.as_deref() {
            let mut saved = load_state(path).await;
            let mut targets = self.targets.lock().unwrap();
            for (endpoint, target) in self.endpoints.iter().zip(targets.iter_mut()) {
                if let Some(saved) = saved.remove(endpoint.as_str()) {
                    target.last_window = saved.last_window;
                    target.comparison_baseline = saved.comparison_baseline;
                }
            }
        }
        let mut ticker = tokio::time::interval(self.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_saved = None;
        loop {
            ticker.tick().await;
            let mut samples = stream::iter(0..self.endpoints.len())
                .map(|index| async move {
                    let pool = self.poll(&self.endpoints[index]).await;
                    (index, pool, Instant::now())
                })
                .buffer_unordered(16);
            while let Some((index, sample, sampled_at)) = samples.next().await {
                let mut targets = self.targets.lock().unwrap();
                targets[index].record(sample, sampled_at, self.window, self.interval, self.policy);
            }
            if last_saved.is_none_or(|at: Instant| at.elapsed() >= self.window)
                && self.persist().await
            {
                last_saved = Some(Instant::now());
            }
        }
    }

    /// Persist available comparison baselines, returning whether a state file was written.
    pub async fn persist(&self) -> bool {
        let Some(path) = self.state_path.as_deref() else {
            return false;
        };
        let saved = {
            let targets = self.targets.lock().unwrap();
            self.endpoints
                .iter()
                .zip(targets.iter())
                .filter(|(_, target)| {
                    target.last_window.is_some() || target.comparison_baseline.is_some()
                })
                .map(|(endpoint, target)| {
                    (
                        endpoint.to_string(),
                        SavedTarget {
                            last_window: target.last_window.clone(),
                            comparison_baseline: target.comparison_baseline.clone(),
                        },
                    )
                })
                .collect::<HashMap<_, _>>()
        };
        if saved.is_empty() {
            return false;
        }
        if let Err(error) = save_state(path, &saved).await {
            tracing::warn!(path = %path.display(), %error, "could not persist scaling baselines");
            return false;
        }
        true
    }

    async fn poll(&self, endpoint: &Url) -> Option<EnginePoolLoad> {
        let mut response = self.client.get(endpoint.clone()).send().await.ok()?;
        if !response.status().is_success() {
            return None;
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if body.len() + chunk.len() > MAX_RESPONSE_BYTES {
                return None;
            }
            body.extend_from_slice(&chunk);
        }
        let pool: EnginePoolLoad = serde_json::from_slice(&body).ok()?;
        (!pool.engines.is_empty()).then_some(pool)
    }

    pub(super) fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route("/v1/backends", get(snapshot))
            .with_state(self)
    }

    fn snapshot(&self) -> serde_json::Value {
        let now = Instant::now();
        let targets = self.targets.lock().unwrap();
        let mut seen = HashSet::new();
        let mut backends = Vec::with_capacity(targets.len());
        let mut ensemble = Ensemble::default();
        let mut ready = Vec::new();
        for (endpoint, target) in self.endpoints.iter().zip(targets.iter()) {
            let Some(pool) = target
                .pool
                .as_ref()
                .filter(|_| target.fresh(now, self.interval))
            else {
                backends
                    .push(serde_json::json!({ "endpoint": endpoint.as_str(), "reachable": false }));
                continue;
            };
            let unique = seen.insert(pool.backend_uuid);
            let statistics = target.statistics(self.window, self.policy);
            let signature = baseline_signature(pool);
            let marginal = marginal(
                target
                    .comparison_baseline
                    .as_ref()
                    .filter(|baseline| signature.as_ref() == Some(&baseline.signature)),
                statistics.workload.as_ref(),
                pool.engines.len(),
                statistics.complete,
                statistics.demand_exceeds_capacity
                    && !statistics.consumer_limited
                    && !statistics.storage_limited
                    && !statistics.ingress_limited
                    && !statistics.catalog_limited,
                self.policy,
            );
            let expansion = target.expansion(pool, self.engine_limit, &statistics, &marginal);
            backends.push(serde_json::json!({
                "endpoint": endpoint.as_str(), "reachable": true, "duplicate": !unique,
                "pool": pool, "window": statistics, "engine_expansion": expansion, "marginal_throughput": marginal,
            }));
            if !unique || pool.draining {
                continue;
            }
            ensemble.add(pool, &statistics);
            ready.push((pool.backend_uuid, statistics, expansion));
        }
        let complete = targets
            .iter()
            .all(|target| target.fresh(now, self.interval));
        let (recommendation, expand_backends) = recommend(&ready, complete);
        serde_json::json!({
            "poll_interval_ms": self.interval.as_millis(), "window_ms": self.window.as_millis(),
            "max_engines_per_backend": self.engine_limit, "ensemble": ensemble,
            "scaling_policy": self.policy,
            "recommendation": recommendation, "expand_backends": expand_backends, "backends": backends,
        })
    }
}

#[derive(Default, Serialize, Deserialize)]
struct SavedTarget {
    last_window: Option<SizeBaseline>,
    comparison_baseline: Option<SizeBaseline>,
}

async fn load_state(path: &Path) -> HashMap<String, SavedTarget> {
    match tokio::fs::read(path).await {
        Ok(bytes) => match serde_json::from_slice(&bytes) {
            Ok(saved) => saved,
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "could not decode scaling baselines");
                HashMap::new()
            }
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "could not read scaling baselines");
            HashMap::new()
        }
    }
}

async fn save_state(path: &Path, saved: &HashMap<String, SavedTarget>) -> Result<()> {
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    tokio::fs::create_dir_all(parent).await?;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let temporary = parent.join(format!(".probe-monitor-{}-{stamp}.tmp", std::process::id()));
    tokio::fs::write(&temporary, serde_json::to_vec(saved)?).await?;
    if let Err(error) = tokio::fs::rename(&temporary, path).await {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(error.into());
    }
    Ok(())
}

async fn snapshot(State(monitor): State<Arc<BackendMonitor>>) -> impl axum::response::IntoResponse {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(monitor.snapshot()),
    )
}

fn parse_endpoint(endpoint: &str) -> Result<Url> {
    let mut url =
        Url::parse(endpoint).context("PROBE_MONITOR_ENDPOINTS requires HTTP or HTTPS URLs")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "PROBE_MONITOR_ENDPOINTS requires HTTP or HTTPS URLs without credentials, queries, or fragments"
    );
    match url.path() {
        "/" => url.set_path("/engines"),
        path if path.ends_with("/engines") => (),
        _ => anyhow::bail!("monitor endpoint must be an origin or a URL ending in /engines"),
    }
    Ok(url)
}

#[derive(Default)]
struct Target {
    pool: Option<EnginePoolLoad>,
    samples: VecDeque<Observation>,
    last_window: Option<SizeBaseline>,
    comparison_baseline: Option<SizeBaseline>,
}

fn baseline_signature(pool: &EnginePoolLoad) -> Option<String> {
    let fingerprint = pool.configuration_fingerprint.as_ref()?;
    let domain = pool
        .resources
        .as_ref()
        .and_then(|resources| resources.resource_domain.as_ref());
    let capacity = pool
        .capacity
        .map(|capacity| (capacity.cpu_limit_cores, capacity.memory_limit_bytes));
    Some(
        serde_json::json!({"version":3,"fingerprint":fingerprint,"domain":domain,"capacity":capacity})
            .to_string(),
    )
}

struct Observation {
    at: Instant,
    queued: usize,
    saturated: usize,
    rejected: u64,
    pressured: bool,
    resource_pressured: bool,
    storage_pressured: bool,
    storage_waiting: usize,
    storage_shared_waiting: usize,
    storage_circuits_open: usize,
    throttled_fraction: Option<f64>,
    consumer_wait_slots: u64,
    active_slots: u64,
    workload: Option<WorkloadLoad>,
    headroom: Option<(f64, f64)>,
    engine_memory_bytes: u64,
    engine_overhead_bytes: u64,
    engine_spill_bytes: u64,
    spill_headroom_bytes: Option<u64>,
    usage: EngineUsage,
}

#[derive(Default, Serialize)]
struct EngineUsage {
    active_queries: usize,
    engine_cpu_used_cores: f64,
    engine_cpu_samples: usize,
    engine_memory_reserved_bytes: u64,
    engine_spill_bytes: u64,
}

impl EngineUsage {
    fn add_pool(&mut self, pool: &EnginePoolLoad) {
        for engine in &pool.engines {
            self.active_queries += engine.active_queries;
            self.engine_memory_reserved_bytes = self
                .engine_memory_reserved_bytes
                .saturating_add(engine.memory_reserved_bytes as u64);
            self.engine_spill_bytes = self
                .engine_spill_bytes
                .saturating_add(engine.storage.spill_bytes);
            if let Some(cpu) = engine.cpu_utilization {
                self.engine_cpu_used_cores += cpu * engine.cpu_threads as f64;
                self.engine_cpu_samples += 1;
            }
        }
    }
}

#[derive(Default, Serialize)]
struct MeanEngineUsage {
    mean_active_queries: f64,
    mean_engine_cpu_used_cores: f64,
    mean_engine_cpu_samples: f64,
    mean_engine_memory_reserved_bytes: f64,
    mean_engine_spill_bytes: f64,
}

impl MeanEngineUsage {
    fn add(&mut self, usage: &Self) {
        self.mean_active_queries += usage.mean_active_queries;
        self.mean_engine_cpu_used_cores += usage.mean_engine_cpu_used_cores;
        self.mean_engine_cpu_samples += usage.mean_engine_cpu_samples;
        self.mean_engine_memory_reserved_bytes += usage.mean_engine_memory_reserved_bytes;
        self.mean_engine_spill_bytes += usage.mean_engine_spill_bytes;
    }
}

impl Target {
    fn fresh(&self, now: Instant, interval: Duration) -> bool {
        self.samples
            .back()
            .is_some_and(|sample| now - sample.at <= interval * 2)
    }

    fn record(
        &mut self,
        pool: Option<EnginePoolLoad>,
        now: Instant,
        window: Duration,
        interval: Duration,
        policy: ScalingPolicy,
    ) {
        let Some(pool) = pool else {
            self.pool = None;
            self.samples.clear();
            return;
        };
        let signature = baseline_signature(&pool);
        if self
            .last_window
            .as_ref()
            .is_some_and(|baseline| signature.as_ref() != Some(&baseline.signature))
        {
            self.last_window = None;
            self.samples.clear();
        }
        if self
            .comparison_baseline
            .as_ref()
            .is_some_and(|baseline| signature.as_ref() != Some(&baseline.signature))
        {
            self.comparison_baseline = None;
        }
        if !self.fresh(now, interval)
            || self.pool.as_ref().is_some_and(|previous| {
                previous.backend_uuid != pool.backend_uuid
                    || previous.draining != pool.draining
                    || previous.engines.len() != pool.engines.len()
            })
        {
            if let Some(previous) = &self.last_window
                && previous.engines != pool.engines.len()
            {
                self.comparison_baseline = Some(previous.clone());
            }
            self.samples.clear();
        }
        let admission = &pool.admission;
        let rejected = self.samples.back().map_or(0, |previous| {
            pool.workload
                .as_ref()
                .zip(previous.workload.as_ref())
                .map_or_else(
                    || admission.rejected.saturating_sub(previous.rejected),
                    |(current, previous)| {
                        let current = aggregate_counters(current);
                        let previous = aggregate_counters(previous);
                        current
                            .capacity_rejected
                            .saturating_sub(current.ingress_query_rejected)
                            .saturating_sub(
                                previous
                                    .capacity_rejected
                                    .saturating_sub(previous.ingress_query_rejected),
                            )
                    },
                )
        });
        let backend_saturated = pool
            .resources
            .as_ref()
            .is_some_and(|resources| resources.saturated);
        let storage = pool
            .resources
            .as_ref()
            .map(|resources| resources.storage)
            .unwrap_or_default();
        let storage_pressured = storage.io_shared_waiting > 0
            || (storage.io_limit > 0
                && storage.io_in_flight >= storage.io_limit
                && storage.io_waiting > 0);
        let resource_pressured = backend_saturated
            || storage_pressured
            || pool.engines.iter().any(|engine| {
                engine.saturation_reasons.iter().any(|reason| {
                    matches!(
                        reason,
                        EngineSaturationReason::Cpu
                            | EngineSaturationReason::Memory
                            | EngineSaturationReason::Disk
                    )
                })
            });
        let throttled_fraction = pool.resources.as_ref().and_then(|resources| {
            resources
                .cpu_constraints
                .iter()
                .filter_map(|cpu| cpu.throttled_period_fraction)
                .reduce(f64::max)
        });
        let (consumer_wait_slots, active_slots) =
            pool.workload.as_ref().map_or((0, 0), |workload| {
                let slots = workload.active_slots;
                let waiting = slots.cursor_wait.saturating_add(slots.delivery_wait);
                (
                    waiting,
                    waiting
                        .saturating_add(slots.execution)
                        .saturating_add(slots.planning),
                )
            });
        let pressured = !pool.draining
            && admission.enabled
            && (backend_saturated || pool.engines.iter().all(|engine| engine.saturated))
            && (admission.queued > 0 || rejected > 0);
        let headroom = if let Some(resources) = &pool.resources {
            resources
                .cpu_headroom_cores
                .zip(resources.memory_headroom_bytes.map(|bytes| bytes as f64))
        } else {
            pool.capacity.map(|capacity| {
                (
                    capacity.cpu_limit_cores * HEADROOM_FRACTION - capacity.cpu_used_cores,
                    capacity.memory_limit_bytes as f64 * HEADROOM_FRACTION
                        - capacity.memory_used_bytes as f64,
                )
            })
        };
        let mut usage = EngineUsage::default();
        usage.add_pool(&pool);
        let engine_overhead_bytes = estimated_engine_overhead(&pool);
        let engine_memory_bytes = pool
            .engines
            .iter()
            .map(|engine| engine.memory_limit_bytes as u64)
            .max()
            .unwrap_or(0)
            .saturating_add(engine_overhead_bytes);
        let engine_spill_bytes = pool
            .engines
            .iter()
            .map(|engine| engine.storage.spill_bytes)
            .max()
            .unwrap_or(0);
        let spill_headroom_bytes = pool
            .resources
            .as_ref()
            .and_then(|resources| resources.disk)
            .map(|disk| {
                disk.spill_admission_headroom_bytes
                    .unwrap_or(disk.spill_headroom_bytes)
            });
        self.samples.push_back(Observation {
            at: now,
            queued: admission.queued,
            saturated: admission.saturated_engines,
            rejected: pool
                .workload
                .as_ref()
                .map_or(admission.rejected, |workload| {
                    aggregate_counters(workload).capacity_rejected
                }),
            pressured,
            resource_pressured,
            storage_pressured,
            storage_waiting: storage.io_waiting,
            storage_shared_waiting: storage.io_shared_waiting,
            storage_circuits_open: storage.io_circuits_open,
            throttled_fraction,
            consumer_wait_slots,
            active_slots,
            workload: pool.workload.clone(),
            headroom,
            engine_memory_bytes,
            engine_overhead_bytes,
            engine_spill_bytes,
            spill_headroom_bytes,
            usage,
        });
        while self
            .samples
            .get(1)
            .is_some_and(|sample| now - sample.at >= window)
        {
            self.samples.pop_front();
        }
        self.pool = Some(pool);
        let statistics = self.statistics(window, policy);
        if let Some(pool) = &self.pool
            && statistics.complete
            && !pool.draining
            && !statistics.storage_limited
            && !statistics.ingress_limited
            && !statistics.catalog_limited
            && let Some(workload) = statistics.workload
            && let Some(signature) = signature
        {
            let demand = statistics.demand_exceeds_capacity
                && !statistics.consumer_limited
                && workload.completed >= policy.minimum_observations;
            if demand
                || self.last_window.as_ref().is_none_or(|previous| {
                    previous.engines != pool.engines.len()
                        || !previous.demand
                        || !previous.fresh(policy)
                })
            {
                self.last_window = Some(SizeBaseline::new(
                    pool.engines.len(),
                    &workload,
                    demand,
                    signature,
                ));
            }
        }
    }

    fn statistics(&self, window: Duration, policy: ScalingPolicy) -> WindowStatistics {
        let first = self.samples.front().unwrap();
        let last = self.samples.back().unwrap();
        let count = self.samples.len();
        let complete = last.at - first.at >= window;
        let pressure_fraction =
            self.samples.iter().filter(|s| s.pressured).count() as f64 / count as f64;
        let resource_pressure_fraction =
            self.samples.iter().filter(|s| s.resource_pressured).count() as f64 / count as f64;
        let storage_pressure_fraction =
            self.samples.iter().filter(|s| s.storage_pressured).count() as f64 / count as f64;
        let storage_limited = storage_pressure_fraction >= policy.pressure_fraction;
        let throttle_samples = self
            .samples
            .iter()
            .filter_map(|sample| sample.throttled_fraction);
        let throttle_count = throttle_samples.clone().count();
        let mean_throttled_period_fraction =
            (throttle_count > 0).then(|| throttle_samples.sum::<f64>() / throttle_count as f64);
        let cpu_throttled = throttle_count >= count.div_ceil(2).max(2)
            && mean_throttled_period_fraction
                .is_some_and(|fraction| fraction >= policy.throttle_fraction);
        let consumer_wait: u128 = self
            .samples
            .iter()
            .map(|s| u128::from(s.consumer_wait_slots))
            .sum();
        let active: u128 = self
            .samples
            .iter()
            .map(|s| u128::from(s.active_slots))
            .sum();
        let workload = first
            .workload
            .as_ref()
            .zip(last.workload.as_ref())
            .and_then(|(first_workload, last_workload)| {
                WorkloadWindow::between(first_workload, last_workload, last.at - first.at)
            });
        let consumer_wait_fraction = (active > 0)
            .then(|| consumer_wait as f64 / active as f64)
            .or_else(|| {
                workload
                    .as_ref()
                    .and_then(|window| window.completed_slot_consumer_wait_fraction)
            });
        let compute_demand = pressure_fraction >= policy.pressure_fraction
            || workload
                .as_ref()
                .is_some_and(|workload| workload.demand_exceeds_target(policy));
        let ingress_demand = workload
            .as_ref()
            .is_some_and(|workload| workload.ingress_demand_exceeds_target(policy));
        let ingress_limited = ingress_demand && !compute_demand;
        let catalog_demand = workload
            .as_ref()
            .is_some_and(|workload| workload.catalog_demand_exceeds_target(policy));
        let catalog_limited = catalog_demand && !compute_demand;
        let demand_exceeds_capacity = compute_demand || ingress_demand || catalog_demand;
        let consumer_limited = consumer_wait_fraction
            .is_some_and(|fraction| fraction >= policy.consumer_wait_fraction)
            && resource_pressure_fraction < (1.0 - policy.pressure_fraction).max(0.01)
            && !cpu_throttled;
        let mut usage = MeanEngineUsage::default();
        let sample_count = count as f64;
        for sample in &self.samples {
            usage.mean_active_queries += sample.usage.active_queries as f64 / sample_count;
            usage.mean_engine_cpu_used_cores += sample.usage.engine_cpu_used_cores / sample_count;
            usage.mean_engine_cpu_samples += sample.usage.engine_cpu_samples as f64 / sample_count;
            usage.mean_engine_memory_reserved_bytes +=
                sample.usage.engine_memory_reserved_bytes as f64 / sample_count;
            usage.mean_engine_spill_bytes += sample.usage.engine_spill_bytes as f64 / sample_count;
        }
        WindowStatistics {
            complete,
            samples: count,
            pressure_fraction,
            resource_pressure_fraction,
            storage_pressure_fraction,
            storage_limited,
            mean_storage_io_waiting: self
                .samples
                .iter()
                .map(|s| s.storage_waiting as f64)
                .sum::<f64>()
                / count as f64,
            mean_storage_shared_waiting: self
                .samples
                .iter()
                .map(|s| s.storage_shared_waiting as f64)
                .sum::<f64>()
                / count as f64,
            storage_circuits_open: last.storage_circuits_open,
            mean_throttled_period_fraction,
            cpu_throttled,
            consumer_wait_fraction,
            consumer_limited,
            ingress_limited,
            catalog_limited,
            demand_exceeds_capacity,
            workload,
            mean_queued: self.samples.iter().map(|s| s.queued as f64).sum::<f64>() / count as f64,
            mean_saturated_engines: self.samples.iter().map(|s| s.saturated as f64).sum::<f64>()
                / count as f64,
            rejected: last.rejected.saturating_sub(first.rejected),
            usage,
        }
    }

    fn expansion(
        &self,
        pool: &EnginePoolLoad,
        limit: usize,
        statistics: &WindowStatistics,
        marginal: &MarginalComparison,
    ) -> Expansion {
        let cpu_cores = pool
            .engines
            .iter()
            .map(|engine| engine.cpu_threads)
            .max()
            .unwrap();
        let memory_bytes = self
            .samples
            .iter()
            .map(|sample| sample.engine_memory_bytes)
            .max()
            .unwrap();
        let overhead_bytes = self
            .samples
            .iter()
            .map(|sample| sample.engine_overhead_bytes)
            .max()
            .unwrap();
        let spill_bytes = self
            .samples
            .iter()
            .map(|sample| sample.engine_spill_bytes)
            .max()
            .unwrap();
        let spill_headroom = self
            .samples
            .iter()
            .filter_map(|sample| sample.spill_headroom_bytes)
            .min();
        let headroom = self.samples.iter().map(|sample| sample.headroom).try_fold(
            (f64::INFINITY, f64::INFINITY),
            |(cpu, memory), sample| {
                sample.map(|(next_cpu, next_memory)| (cpu.min(next_cpu), memory.min(next_memory)))
            },
        );
        let capacity = match headroom {
            _ if spill_headroom
                .is_some_and(|available| available == 0 || available < spill_bytes) =>
            {
                Capacity::Limited
            }
            Some((cpu, memory)) if cpu >= cpu_cores as f64 && memory >= memory_bytes as f64 => {
                Capacity::Fits
            }
            Some(_) => Capacity::Limited,
            None => Capacity::Unknown,
        };
        Expansion {
            capacity: if statistics.catalog_limited {
                Capacity::CatalogLimited
            } else if statistics.ingress_limited {
                Capacity::IngressLimited
            } else if statistics.storage_limited {
                Capacity::StorageLimited
            } else if pool.engines.len() >= limit {
                Capacity::EngineLimit
            } else if statistics.cpu_throttled {
                Capacity::CpuThrottled
            } else if marginal.diminishing_returns {
                Capacity::DiminishingReturns
            } else {
                capacity
            },
            required_cpu_cores: cpu_cores,
            required_memory_bytes: memory_bytes,
            estimated_overhead_bytes: overhead_bytes,
            required_spill_bytes: spill_bytes,
            spill_headroom_bytes: spill_headroom,
            resource_domain: pool
                .resources
                .as_ref()
                .and_then(|resources| resources.resource_domain.clone()),
            cpu_headroom_cores: headroom.map(|(cpu, _)| cpu.max(0.0)),
            memory_headroom_bytes: headroom.map(|(_, memory)| memory.max(0.0) as u64),
        }
    }
}

fn estimated_engine_overhead(pool: &EnginePoolLoad) -> u64 {
    let explicit_overhead = pool
        .engines
        .iter()
        .map(|engine| {
            [
                engine.buffered_result_bytes,
                engine.storage.metadata_cache.bytes,
                engine.storage.statistics_cache.bytes,
                engine.storage.file_list_cache.bytes,
            ]
            .into_iter()
            .fold(0, u64::saturating_add)
        })
        .max()
        .unwrap_or(0);
    let process_overhead = pool.resources.as_ref().map_or(0, |resources| {
        let footprint = [
            resources.process.rss_bytes,
            resources.process.rust_heap_live_bytes,
            resources.process.private_committed_bytes,
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(0);
        let reserved = pool
            .engines
            .iter()
            .map(|engine| engine.memory_reserved_bytes as u64)
            .fold(0, u64::saturating_add);
        footprint
            .saturating_sub(reserved)
            .div_ceil(pool.engines.len().max(1) as u64)
    });
    // The measured process footprint already includes caches and result buffers.
    // Use the greater estimate to avoid counting the same allocations twice.
    explicit_overhead.max(process_overhead)
}

#[derive(Serialize)]
struct WindowStatistics {
    complete: bool,
    samples: usize,
    pressure_fraction: f64,
    resource_pressure_fraction: f64,
    storage_pressure_fraction: f64,
    storage_limited: bool,
    mean_storage_io_waiting: f64,
    mean_storage_shared_waiting: f64,
    storage_circuits_open: usize,
    mean_throttled_period_fraction: Option<f64>,
    cpu_throttled: bool,
    consumer_wait_fraction: Option<f64>,
    consumer_limited: bool,
    ingress_limited: bool,
    catalog_limited: bool,
    demand_exceeds_capacity: bool,
    workload: Option<WorkloadWindow>,
    mean_queued: f64,
    mean_saturated_engines: f64,
    rejected: u64,
    #[serde(flatten)]
    usage: MeanEngineUsage,
}

#[derive(Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Capacity {
    Fits,
    Limited,
    Unknown,
    EngineLimit,
    CpuThrottled,
    DiminishingReturns,
    StorageLimited,
    IngressLimited,
    CatalogLimited,
}

#[derive(Serialize)]
struct Expansion {
    capacity: Capacity,
    required_cpu_cores: usize,
    required_memory_bytes: u64,
    estimated_overhead_bytes: u64,
    required_spill_bytes: u64,
    spill_headroom_bytes: Option<u64>,
    resource_domain: Option<String>,
    cpu_headroom_cores: Option<f64>,
    memory_headroom_bytes: Option<u64>,
}

#[derive(Default, Serialize)]
struct Ensemble {
    ready_backends: usize,
    engines: usize,
    saturated_engines: usize,
    #[serde(flatten)]
    current_usage: EngineUsage,
    #[serde(flatten)]
    mean_usage: MeanEngineUsage,
    queued: usize,
    mean_queued: f64,
    mean_saturated_engines: f64,
    rejected: u64,
    storage_limited_backends: usize,
    ingress_limited_backends: usize,
    catalog_limited_backends: usize,
    mean_storage_io_waiting: f64,
    mean_storage_shared_waiting: f64,
    storage_circuits_open: usize,
    workload_backends: usize,
    metadata_active: u64,
    metadata_queued: u64,
    rates: Rates,
    latencies: Latencies,
    completed_per_engine_per_second: f64,
    #[serde(skip)]
    histograms: Histograms,
}

impl Ensemble {
    fn add(&mut self, pool: &EnginePoolLoad, statistics: &WindowStatistics) {
        self.ready_backends += 1;
        self.engines += pool.engines.len();
        self.saturated_engines += pool.admission.saturated_engines;
        self.current_usage.add_pool(pool);
        self.mean_usage.add(&statistics.usage);
        self.queued += pool.admission.queued;
        self.mean_queued += statistics.mean_queued;
        self.mean_saturated_engines += statistics.mean_saturated_engines;
        self.rejected = self.rejected.saturating_add(statistics.rejected);
        if let Some(workload) = &pool.workload {
            self.metadata_active += workload.metadata.active;
            self.metadata_queued += workload.metadata.queued;
        }
        self.storage_limited_backends += usize::from(statistics.storage_limited);
        self.ingress_limited_backends += usize::from(statistics.ingress_limited);
        self.catalog_limited_backends += usize::from(statistics.catalog_limited);
        self.mean_storage_io_waiting += statistics.mean_storage_io_waiting;
        self.mean_storage_shared_waiting += statistics.mean_storage_shared_waiting;
        self.storage_circuits_open += statistics.storage_circuits_open;
        if let Some(workload) = &statistics.workload {
            self.workload_backends += 1;
            self.rates.add(&workload.rates);
            self.histograms.add(&workload.histograms);
            self.latencies = self.histograms.latencies();
        }
        if self.engines > 0 {
            self.completed_per_engine_per_second =
                self.rates.completed_per_second / self.engines as f64;
        }
    }
}

fn recommend(
    ready: &[(uuid::Uuid, WindowStatistics, Expansion)],
    complete: bool,
) -> (&'static str, Vec<uuid::Uuid>) {
    let outcome = if !complete || ready.is_empty() {
        "insufficient_data"
    } else if ready.iter().any(|(_, window, _)| !window.complete) {
        "warming_up"
    } else if ready
        .iter()
        .any(|(_, window, _)| !window.demand_exceeds_capacity)
    {
        "no_sustained_pressure"
    } else {
        let eligible: Vec<_> = ready
            .iter()
            .filter(|(_, statistics, _)| {
                !statistics.consumer_limited
                    && !statistics.storage_limited
                    && !statistics.ingress_limited
                    && !statistics.catalog_limited
            })
            .collect();
        if eligible.is_empty() {
            return (
                if ready
                    .iter()
                    .any(|(_, statistics, _)| statistics.storage_limited)
                {
                    "storage_bottleneck"
                } else if ready
                    .iter()
                    .any(|(_, statistics, _)| statistics.catalog_limited)
                {
                    "catalog_bottleneck"
                } else if ready
                    .iter()
                    .any(|(_, statistics, _)| statistics.ingress_limited)
                {
                    "ingress_bottleneck"
                } else {
                    "consumer_bottleneck"
                },
                Vec::new(),
            );
        }
        let mut domains = HashSet::new();
        let mut expandable: Vec<_> = eligible
            .iter()
            .filter(|(_, _, expansion)| expansion.capacity == Capacity::Fits)
            .filter(|(_, _, expansion)| {
                expansion
                    .resource_domain
                    .as_ref()
                    .is_some_and(|domain| domains.insert(domain.clone()))
            })
            .map(|(uuid, _, _)| *uuid)
            .collect();
        // Without a resource-domain identity, two replicas may share the same
        // host budget. Offer one expansion and remeasure after the change.
        if expandable.is_empty()
            && let Some((uuid, _, _)) = eligible
                .iter()
                .find(|(_, _, expansion)| expansion.capacity == Capacity::Fits)
        {
            expandable.push(*uuid);
        }
        if !expandable.is_empty() {
            return ("add_engine", expandable);
        }
        if eligible
            .iter()
            .any(|(_, _, expansion)| expansion.capacity == Capacity::Unknown)
        {
            "insufficient_data"
        } else {
            "add_backend"
        }
    };
    (outcome, Vec::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::{
        AdmissionLoad, BackendCapacity, EngineKind, EngineLoad, Policy, SaturationPolicy,
    };
    use uuid::Uuid;

    const INTERVAL: Duration = Duration::from_secs(5);
    const WINDOW: Duration = Duration::from_secs(30);

    #[test]
    fn expansion_estimates_include_overhead_and_select_one_replica_per_domain() {
        let now = Instant::now();
        let mut targets = [Target::default(), Target::default()];
        for tick in 0..=6 {
            for (i, target) in targets.iter_mut().enumerate() {
                let mut sample = pool(Uuid::from_u128(i as u128 + 1), 8.0, 3);
                sample.engines[0].buffered_result_bytes = 50;
                sample.engines[0].storage.metadata_cache.bytes = 100;
                sample.resources = Some(crate::contract::BackendResourceLoad {
                    cpu_headroom_cores: Some(6.0),
                    memory_headroom_bytes: Some(1000),
                    resource_domain: Some("shared-node".into()),
                    process: crate::contract::ProcessMemoryLoad {
                        rss_bytes: Some(400),
                        ..Default::default()
                    },
                    ..Default::default()
                });
                target.record(
                    Some(sample),
                    now + tick * INTERVAL,
                    WINDOW,
                    INTERVAL,
                    ScalingPolicy::default(),
                );
            }
        }
        let ready = targets
            .iter()
            .map(|target| observation(target, 6))
            .collect::<Vec<_>>();
        assert_eq!(ready[0].2.required_memory_bytes, 750);
        assert_eq!(ready[0].2.estimated_overhead_bytes, 250);
        assert_eq!(
            recommend(&ready, true),
            ("add_engine", vec![Uuid::from_u128(1)])
        );
    }

    fn pool(uuid: Uuid, cpu_limit: f64, queued: usize) -> EnginePoolLoad {
        EnginePoolLoad {
            backend_uuid: uuid,
            configuration_fingerprint: Some("test-config".into()),
            draining: false,
            policy: Policy::RoundRobin,
            engines: vec![EngineLoad {
                id: 0,
                uuid,
                kind: EngineKind::DataFusion,
                active_queries: 1,
                total_queries: 9,
                concurrency_limit: 1,
                target_partitions: 2,
                batch_size: 8192,
                memory_reserved_bytes: 150,
                memory_limit_bytes: 500,
                memory_utilization: 0.3,
                memory_threshold: 0.85,
                cpu_threads: 2,
                cpu_sampled_threads: 2,
                cpu_seconds: 60.0,
                cpu_utilization: Some(0.5),
                cpu_threshold: 0.85,
                resource_pressure: 0.5,
                awaiting_cpu_sample: false,
                saturation: 1.0,
                saturated: true,
                saturation_reasons: vec![],
                accepting_queries: false,
                buffered_result_bytes: 0,
                storage: Default::default(),
            }],
            admission: AdmissionLoad {
                enabled: true,
                saturation_policy: SaturationPolicy::Queue,
                saturated_engines: 1,
                sampling_engines: 0,
                queue_deadline_ms: 30000,
                queued,
                queue_capacity: 64,
                client_queue_capacity: Some(16),
                queue_backend: "memory".into(),
                concurrency_per_engine: 1,
                cpu_threshold: 0.85,
                memory_threshold: 0.85,
                rejected: 0,
            },
            capacity: Some(BackendCapacity {
                cpu_limit_cores: cpu_limit,
                cpu_used_cores: 1.0,
                memory_limit_bytes: 2000,
                memory_used_bytes: 300,
            }),
            resources: None,
            workload: None,
        }
    }

    fn observation(target: &Target, limit: usize) -> (Uuid, WindowStatistics, Expansion) {
        let pool = target.pool.as_ref().unwrap();
        let statistics = target.statistics(WINDOW, ScalingPolicy::default());
        let expansion = target.expansion(pool, limit, &statistics, &MarginalComparison::default());
        (pool.backend_uuid, statistics, expansion)
    }

    #[test]
    fn ingress_rejections_without_engine_pressure_do_not_scale_compute() {
        let now = Instant::now();
        let id = Uuid::from_u128(1);
        let mut target = Target::default();
        for tick in 0..=6 {
            let mut sample = pool(id, 8.0, 0);
            sample.engines[0].saturated = false;
            sample.engines[0].active_queries = 0;
            sample.admission.saturated_engines = 0;
            let count = u64::from(tick) * 10;
            sample.workload = Some(WorkloadLoad {
                counters: crate::contract::WorkloadCounters {
                    submitted: count,
                    capacity_rejected: count,
                    ingress_query_rejected: count,
                    ..Default::default()
                },
                active_slots: Default::default(),
                timing: Default::default(),
                metadata: Default::default(),
                latency_bounds_micros: crate::contract::LATENCY_BOUNDS_MICROS,
            });
            target.record(
                Some(sample),
                now + tick * INTERVAL,
                WINDOW,
                INTERVAL,
                ScalingPolicy::default(),
            );
        }
        let observed = observation(&target, 6);
        assert!(observed.1.ingress_limited);
        assert!(observed.2.capacity == Capacity::IngressLimited);
        assert_eq!(recommend(&[observed], true), ("ingress_bottleneck", vec![]));
    }

    #[test]
    fn catalog_rejections_without_engine_pressure_do_not_scale_compute() {
        let now = Instant::now();
        let mut target = Target::default();
        let id = Uuid::from_u128(2);
        for tick in 0..=6 {
            let mut sample = pool(id, 8.0, 0);
            sample.engines[0].saturated = false;
            sample.engines[0].active_queries = 0;
            sample.admission.saturated_engines = 0;
            let count = u64::from(tick) * 10;
            sample.workload = Some(WorkloadLoad {
                counters: crate::contract::WorkloadCounters {
                    submitted: count,
                    catalog_unavailable_rejected: count,
                    unavailable_rejected: count,
                    ..Default::default()
                },
                active_slots: Default::default(),
                timing: Default::default(),
                metadata: Default::default(),
                latency_bounds_micros: crate::contract::LATENCY_BOUNDS_MICROS,
            });
            target.record(
                Some(sample),
                now + tick * INTERVAL,
                WINDOW,
                INTERVAL,
                ScalingPolicy::default(),
            );
        }
        let observed = observation(&target, 6);
        assert!(observed.1.catalog_limited);
        assert_eq!(recommend(&[observed], true), ("catalog_bottleneck", vec![]));
    }

    #[test]
    fn metadata_pressure_drives_expansion_and_distinguishes_ingress_and_catalog_limits() {
        for (kind, expected) in [
            ("engine", "add_engine"),
            ("ingress", "ingress_bottleneck"),
            ("catalog", "catalog_bottleneck"),
        ] {
            let now = Instant::now();
            let id = Uuid::from_u128(1);
            let mut target = Target::default();
            for tick in 0..=6 {
                let work_queued = usize::from(kind == "engine") * 3;
                let mut sample = pool(id, 8.0, work_queued);
                let count = u64::from(tick) * 10;
                let mut metadata = crate::contract::MetadataLoad {
                    submitted: count,
                    ..Default::default()
                };
                if kind == "engine" {
                    metadata.active = 1;
                    metadata.queued = work_queued as u64;
                    metadata.admitted = count;
                    metadata.completed = count;
                    metadata.query_mix[0] = count;
                    metadata.queue_wait.buckets[7] = count;
                } else {
                    sample.engines[0].saturated = false;
                    sample.engines[0].active_queries = 0;
                    sample.admission.saturated_engines = 0;
                    metadata.capacity_rejected = count;
                    if kind == "ingress" {
                        metadata.ingress_rejected = count;
                    } else {
                        metadata.catalog_busy_rejected = count;
                    }
                }
                sample.workload = Some(WorkloadLoad {
                    counters: Default::default(),
                    active_slots: crate::contract::SlotLoad {
                        planning: metadata.active,
                        ..Default::default()
                    },
                    timing: Default::default(),
                    metadata,
                    latency_bounds_micros: crate::contract::LATENCY_BOUNDS_MICROS,
                });
                target.record(
                    Some(sample),
                    now + tick * INTERVAL,
                    WINDOW,
                    INTERVAL,
                    ScalingPolicy::default(),
                );
            }
            let observed = observation(&target, 6);
            let window = observed.1.workload.as_ref().unwrap();
            assert!(window.rates.metadata_submitted_per_second > 0.0);
            assert_eq!(
                window.rates.submitted_per_second,
                window.rates.metadata_submitted_per_second
            );
            assert_eq!(window.rates.rows_per_second, 0.0);
            assert_eq!(recommend(&[observed], true).0, expected, "{kind}");
        }
    }

    #[test]
    fn sustained_shared_storage_wait_suppresses_compute_expansion() {
        let now = Instant::now();
        let mut constrained = Target::default();
        let mut transient = Target::default();
        for tick in 0..=6 {
            for (id, target) in [&mut constrained, &mut transient].into_iter().enumerate() {
                let mut sample = pool(Uuid::from_u128(id as u128 + 1), 8.0, 3);
                sample.resources = Some(crate::contract::BackendResourceLoad {
                    cpu_headroom_cores: Some(6.0),
                    memory_headroom_bytes: Some(1500),
                    storage: crate::contract::EngineStorageLoad {
                        io_limit: 8,
                        io_in_flight: 8,
                        io_waiting: 2,
                        io_shared_waiting: if id == 0 || tick == 0 { 2 } else { 0 },
                        ..Default::default()
                    },
                    ..Default::default()
                });
                if id == 1 && tick != 0 {
                    sample.resources.as_mut().unwrap().storage.io_in_flight = 2;
                }
                target.record(
                    Some(sample),
                    now + tick * INTERVAL,
                    WINDOW,
                    INTERVAL,
                    ScalingPolicy::default(),
                );
            }
        }
        let limited = observation(&constrained, 6);
        assert!(limited.1.storage_limited);
        assert!(limited.2.capacity == Capacity::StorageLimited);
        assert_eq!(recommend(&[limited], true), ("storage_bottleneck", vec![]));
        let healthy = observation(&transient, 6);
        assert!(!healthy.1.storage_limited);
        assert_eq!(
            recommend(&[observation(&constrained, 6), healthy], true),
            ("add_engine", vec![Uuid::from_u128(2)])
        );
    }

    #[test]
    fn recommendation_requires_fleet_pressure_and_chooses_which_capacity_to_add() {
        let now = Instant::now();
        let first_id = Uuid::parse_str("597793e1-d0cc-4216-b3b1-4c80e99bc287").unwrap();
        let second_id = Uuid::parse_str("952da508-155c-4a0d-bc38-d38fec18d897").unwrap();
        let mut room = Target::default();
        let mut constrained = Target::default();
        let mut spare = Target::default();
        for tick in 0..=6 {
            let at = now + tick * INTERVAL;
            let queued = if tick == 0 { 0 } else { 3 };
            room.record(
                Some(pool(first_id, 8.0, queued)),
                at,
                WINDOW,
                INTERVAL,
                ScalingPolicy::default(),
            );
            constrained.record(
                Some(pool(second_id, 2.0, queued)),
                at,
                WINDOW,
                INTERVAL,
                ScalingPolicy::default(),
            );
            spare.record(
                Some(pool(second_id, 8.0, 0)),
                at,
                WINDOW,
                INTERVAL,
                ScalingPolicy::default(),
            );
            if tick < 6 {
                assert_eq!(recommend(&[observation(&room, 6)], true).0, "warming_up");
            }
        }
        let both = [observation(&room, 6), observation(&constrained, 6)];
        assert_eq!(recommend(&both, true), ("add_engine", vec![first_id]));
        assert_eq!(recommend(&both, false).0, "insufficient_data");
        assert_eq!(
            recommend(&[observation(&room, 1), observation(&constrained, 6)], true).0,
            "add_backend"
        );
        assert_eq!(
            recommend(&[observation(&room, 6), observation(&spare, 6)], true).0,
            "no_sustained_pressure"
        );

        let at = now + 7 * INTERVAL;
        let mut unmeasured = pool(first_id, 8.0, 3);
        unmeasured.capacity = None;
        room.record(
            Some(unmeasured),
            at,
            WINDOW,
            INTERVAL,
            ScalingPolicy::default(),
        );
        assert_eq!(
            recommend(&[observation(&room, 6)], true).0,
            "insufficient_data"
        );

        room.record(
            Some(pool(second_id, 8.0, 3)),
            at + INTERVAL,
            WINDOW,
            INTERVAL,
            ScalingPolicy::default(),
        );
        assert_eq!(recommend(&[observation(&room, 6)], true).0, "warming_up");
        room.record(
            None,
            at + 2 * INTERVAL,
            WINDOW,
            INTERVAL,
            ScalingPolicy::default(),
        );
        assert!(room.pool.is_none());
        assert!(room.samples.is_empty());
    }

    #[test]
    fn throttling_and_consumer_wait_classify_sustained_demand() {
        let now = Instant::now();
        let id = Uuid::nil();
        let policy = ScalingPolicy::default();
        let mut target = Target::default();
        for tick in 0..=6 {
            target.record(
                Some(pool(id, 8.0, 3)),
                now + tick * INTERVAL,
                WINDOW,
                INTERVAL,
                policy,
            );
        }
        for sample in &mut target.samples {
            sample.throttled_fraction = Some(0.5);
        }
        let throttled = observation(&target, 6);
        assert!(throttled.1.cpu_throttled);
        assert!(throttled.2.capacity == Capacity::CpuThrottled);
        assert_eq!(recommend(&[throttled], true).0, "add_backend");
        for sample in &mut target.samples {
            sample.throttled_fraction = Some(0.0);
            sample.active_slots = 4;
            sample.consumer_wait_slots = 3;
        }
        let consumer_limited = observation(&target, 6);
        assert!(consumer_limited.1.consumer_limited);
        assert_eq!(
            recommend(&[consumer_limited], true).0,
            "consumer_bottleneck"
        );
    }
}
