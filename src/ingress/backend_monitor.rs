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
    marginal,
};
use crate::contract::{EnginePoolLoad, EngineSaturationReason, WorkloadLoad};

const HEADROOM_FRACTION: f64 = 0.85;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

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
            let samples: Vec<_> = stream::iter(0..self.endpoints.len())
                .map(|index| async move {
                    let pool = self.poll(&self.endpoints[index]).await;
                    (index, pool, Instant::now())
                })
                .buffer_unordered(16)
                .collect()
                .await;
            {
                let mut targets = self.targets.lock().unwrap();
                for (index, sample, sampled_at) in samples {
                    targets[index].record(
                        sample,
                        sampled_at,
                        self.window,
                        self.interval,
                        self.policy,
                    );
                }
            }
            if last_saved.is_none_or(|at: Instant| at.elapsed() >= self.window)
                && self.persist().await
            {
                last_saved = Some(Instant::now());
            }
        }
    }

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
            let marginal = marginal(
                target.comparison_baseline.as_ref(),
                statistics.workload.as_ref(),
                pool.engines.len(),
                statistics.complete,
                statistics.demand_exceeds_capacity && !statistics.consumer_limited,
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

struct Observation {
    at: Instant,
    queued: usize,
    saturated: usize,
    rejected: u64,
    pressured: bool,
    resource_pressured: bool,
    throttled_fraction: Option<f64>,
    consumer_wait_slots: u64,
    active_slots: u64,
    workload: Option<WorkloadLoad>,
    headroom: Option<(f64, f64)>,
    usage: EngineUsage,
}

#[derive(Default, Serialize)]
struct EngineUsage {
    active_queries: usize,
    engine_cpu_used_cores: f64,
    engine_cpu_samples: usize,
    engine_memory_reserved_bytes: u64,
}

impl EngineUsage {
    fn add_pool(&mut self, pool: &EnginePoolLoad) {
        for engine in &pool.engines {
            self.active_queries += engine.active_queries;
            self.engine_memory_reserved_bytes = self
                .engine_memory_reserved_bytes
                .saturating_add(engine.memory_reserved_bytes as u64);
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
}

impl MeanEngineUsage {
    fn add(&mut self, usage: &Self) {
        self.mean_active_queries += usage.mean_active_queries;
        self.mean_engine_cpu_used_cores += usage.mean_engine_cpu_used_cores;
        self.mean_engine_cpu_samples += usage.mean_engine_cpu_samples;
        self.mean_engine_memory_reserved_bytes += usage.mean_engine_memory_reserved_bytes;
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
                        current
                            .counters
                            .capacity_rejected
                            .saturating_sub(previous.counters.capacity_rejected)
                    },
                )
        });
        let backend_saturated = pool
            .resources
            .as_ref()
            .is_some_and(|resources| resources.saturated);
        let resource_pressured = backend_saturated
            || pool.engines.iter().any(|engine| {
                engine.saturation_reasons.iter().any(|reason| {
                    matches!(
                        reason,
                        EngineSaturationReason::Cpu | EngineSaturationReason::Memory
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
        self.samples.push_back(Observation {
            at: now,
            queued: admission.queued,
            saturated: admission.saturated_engines,
            rejected: admission.rejected,
            pressured,
            resource_pressured,
            throttled_fraction,
            consumer_wait_slots,
            active_slots,
            workload: pool.workload.clone(),
            headroom,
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
            && let Some(workload) = statistics.workload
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
                self.last_window = Some(SizeBaseline::new(pool.engines.len(), &workload, demand));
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
        let demand_exceeds_capacity = pressure_fraction >= policy.pressure_fraction
            || workload
                .as_ref()
                .is_some_and(|workload| workload.demand_exceeds_target(policy));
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
        }
        WindowStatistics {
            complete,
            samples: count,
            pressure_fraction,
            resource_pressure_fraction,
            mean_throttled_period_fraction,
            cpu_throttled,
            consumer_wait_fraction,
            consumer_limited,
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
        let memory_bytes = pool
            .engines
            .iter()
            .map(|engine| engine.memory_limit_bytes)
            .max()
            .unwrap();
        let headroom = self.samples.iter().map(|sample| sample.headroom).try_fold(
            (f64::INFINITY, f64::INFINITY),
            |(cpu, memory), sample| {
                sample.map(|(next_cpu, next_memory)| (cpu.min(next_cpu), memory.min(next_memory)))
            },
        );
        let capacity = match headroom {
            Some((cpu, memory)) if cpu >= cpu_cores as f64 && memory >= memory_bytes as f64 => {
                Capacity::Fits
            }
            Some(_) => Capacity::Limited,
            None => Capacity::Unknown,
        };
        Expansion {
            capacity: if pool.engines.len() >= limit {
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
            cpu_headroom_cores: headroom.map(|(cpu, _)| cpu.max(0.0)),
            memory_headroom_bytes: headroom.map(|(_, memory)| memory.max(0.0) as u64),
        }
    }
}

#[derive(Serialize)]
struct WindowStatistics {
    complete: bool,
    samples: usize,
    pressure_fraction: f64,
    resource_pressure_fraction: f64,
    mean_throttled_period_fraction: Option<f64>,
    cpu_throttled: bool,
    consumer_wait_fraction: Option<f64>,
    consumer_limited: bool,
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
}

#[derive(Serialize)]
struct Expansion {
    capacity: Capacity,
    required_cpu_cores: usize,
    required_memory_bytes: usize,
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
    workload_backends: usize,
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
            .filter(|(_, statistics, _)| !statistics.consumer_limited)
            .collect();
        if eligible.is_empty() {
            return ("consumer_bottleneck", Vec::new());
        }
        let expandable: Vec<_> = eligible
            .iter()
            .filter(|(_, _, expansion)| expansion.capacity == Capacity::Fits)
            .map(|(uuid, _, _)| *uuid)
            .collect();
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

    fn pool(uuid: Uuid, cpu_limit: f64, queued: usize) -> EnginePoolLoad {
        EnginePoolLoad {
            backend_uuid: uuid,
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
