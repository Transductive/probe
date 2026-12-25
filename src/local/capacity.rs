//! Backend-wide CPU, memory, and resource-domain sampling.
//!
//! Platform measurements preserve their scopes. The most utilized constraint
//! gates admission, and available headroom is the minimum across applicable constraints.

use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

use crate::contract::{
    BackendResourceLoad, CgroupMemoryLoad, CpuLoad, EngineSaturationReason, MemoryLoad,
    ProcessMemoryLoad, ResourceScope,
};

use super::allocator;

const SAMPLE_INTERVAL: Duration = Duration::from_millis(250);

/// Shared backend CPU and memory admission thresholds as utilization fractions.
#[derive(Clone, Copy)]
pub struct BackendResourceThresholds {
    /// Maximum measured CPU utilization before shared saturation.
    pub cpu: f64,
    /// Maximum measured memory pressure before shared saturation.
    pub memory: f64,
}

impl Default for BackendResourceThresholds {
    fn default() -> Self {
        Self {
            cpu: 0.85,
            memory: 0.85,
        }
    }
}

pub struct CapacitySampler {
    thresholds: BackendResourceThresholds,
    resource_domain: Option<String>,
    state: Mutex<Sample>,
}

struct Sample {
    sampled_at: Option<Instant>,
    platform: PlatformSampler,
    report: BackendResourceLoad,
}

#[derive(Default)]
struct Measurements {
    cpu: Vec<CpuLoad>,
    memory: Vec<MemoryLoad>,
    process: ProcessMemoryLoad,
    cgroup: Option<CgroupMemoryLoad>,
}

impl CapacitySampler {
    pub fn new(thresholds: BackendResourceThresholds) -> Self {
        let sampler = Self {
            thresholds,
            resource_domain: resource_domain(),
            state: Mutex::new(Sample {
                sampled_at: None,
                platform: PlatformSampler::new(),
                report: BackendResourceLoad::default(),
            }),
        };
        sampler.refresh();
        sampler
    }

    pub fn refresh(&self) {
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        if state
            .sampled_at
            .is_some_and(|at| now - at < SAMPLE_INTERVAL)
        {
            return;
        }
        let elapsed = state.sampled_at.map(|at| now - at);
        state.report = summarize(state.platform.measure(elapsed), self.thresholds);
        state.sampled_at = Some(now);
    }

    pub fn saturated(&self) -> bool {
        self.state.lock().unwrap().report.saturated
    }

    pub fn load(&self) -> BackendResourceLoad {
        let mut report = self.state.lock().unwrap().report.clone();
        report.process.rust_heap_live_bytes = allocator::live_bytes();
        report.resource_domain = self.resource_domain.clone();
        report
    }

    #[cfg(test)]
    pub(super) fn override_measurements(&self, cpu: Option<CpuLoad>, memory: Option<MemoryLoad>) {
        let mut state = self.state.lock().unwrap();
        state.report = summarize(
            Measurements {
                cpu: cpu.into_iter().collect(),
                memory: memory.into_iter().collect(),
                ..Default::default()
            },
            self.thresholds,
        );
        state.sampled_at = Some(Instant::now());
    }
}

fn resource_domain() -> Option<String> {
    if let Ok(domain) = std::env::var("PROBE_RESOURCE_DOMAIN")
        && !domain.trim().is_empty()
    {
        return Some(domain.trim().to_owned());
    }
    #[cfg(target_os = "linux")]
    if let Ok(boot_id) = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        && !boot_id.trim().is_empty()
    {
        return Some(boot_id.trim().to_owned());
    }
    #[cfg(windows)]
    if let Ok(name) = std::env::var("COMPUTERNAME")
        && !name.trim().is_empty()
    {
        return Some(name.trim().to_owned());
    }
    None
}

fn summarize(
    measurements: Measurements,
    thresholds: BackendResourceThresholds,
) -> BackendResourceLoad {
    let cpu = measurements
        .cpu
        .iter()
        .copied()
        .max_by(|a, b| a.utilization.total_cmp(&b.utilization));
    let memory = measurements
        .memory
        .iter()
        .copied()
        .max_by(|a, b| a.utilization.total_cmp(&b.utilization));
    let mut saturation_reasons = Vec::new();
    if cpu.is_some_and(|cpu| cpu.utilization >= thresholds.cpu) {
        saturation_reasons.push(EngineSaturationReason::Cpu);
    }
    if memory.is_some_and(|memory| memory.utilization >= thresholds.memory) {
        saturation_reasons.push(EngineSaturationReason::Memory);
    }
    let cpu_headroom_cores = measurements
        .cpu
        .iter()
        .map(|cpu| (cpu.limit_cores * thresholds.cpu - cpu.used_cores).max(0.0))
        .reduce(f64::min);
    let memory_headroom_bytes = measurements
        .memory
        .iter()
        .map(|memory| {
            ((memory.limit_bytes as f64 * thresholds.memory) as u64)
                .saturating_sub(memory.pressure_bytes)
        })
        .min();
    BackendResourceLoad {
        cpu,
        memory,
        cpu_constraints: measurements.cpu,
        memory_constraints: measurements.memory,
        cpu_threshold: thresholds.cpu,
        memory_threshold: thresholds.memory,
        cpu_headroom_cores,
        memory_headroom_bytes,
        process: measurements.process,
        cgroup: measurements.cgroup,
        saturated: !saturation_reasons.is_empty(),
        saturation_reasons,
        ..Default::default()
    }
}

fn cpu_load(
    scope: ResourceScope,
    used: f64,
    limit: f64,
    throttled_period_fraction: Option<f64>,
) -> CpuLoad {
    CpuLoad {
        scope,
        used_cores: used,
        limit_cores: limit,
        utilization: used / limit,
        throttled_period_fraction,
    }
}

fn memory_load(scope: ResourceScope, used: u64, pressure: u64, limit: u64) -> MemoryLoad {
    MemoryLoad {
        scope,
        used_bytes: used,
        pressure_bytes: pressure,
        limit_bytes: limit,
        utilization: pressure as f64 / limit as f64,
    }
}

#[cfg(any(target_os = "linux", windows))]
#[derive(Clone, Copy)]
struct HostCpu {
    busy_ticks: u64,
    total_ticks: u64,
    cores: usize,
}

#[cfg(any(target_os = "linux", windows))]
impl HostCpu {
    fn load(self, previous: Self) -> Option<CpuLoad> {
        let total = self.total_ticks.checked_sub(previous.total_ticks)?;
        let busy = self.busy_ticks.checked_sub(previous.busy_ticks)?;
        if total == 0 || self.cores == 0 {
            return None;
        }
        Some(cpu_load(
            ResourceScope::Host,
            (busy as f64 / total as f64) * self.cores as f64,
            self.cores as f64,
            None,
        ))
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::{
        collections::HashMap,
        fs,
        path::{Component, Path, PathBuf},
    };

    #[derive(Clone, Copy)]
    struct GroupCpu {
        usage_micros: u64,
        periods: Option<u64>,
        throttled: Option<u64>,
    }

    pub(super) struct PlatformSampler {
        groups: Vec<PathBuf>,
        previous_groups: HashMap<PathBuf, GroupCpu>,
        previous_host: Option<HostCpu>,
    }

    impl PlatformSampler {
        pub fn new() -> Self {
            let groups = cgroup_path()
                .map(|path| {
                    path.ancestors()
                        .take_while(|p| p.starts_with("/sys/fs/cgroup"))
                        .map(Path::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            Self {
                groups,
                previous_groups: HashMap::new(),
                previous_host: None,
            }
        }

        pub fn measure(&mut self, elapsed: Option<Duration>) -> Measurements {
            let mut result = Measurements::default();
            let host = host_cpu();
            if let (Some(current), Some(previous)) = (host, self.previous_host)
                && let Some(load) = current.load(previous)
            {
                result.cpu.push(load);
            }
            self.previous_host = host;
            if let Some(memory) = host_memory() {
                result.memory.push(memory);
            }
            let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
            result.process = ProcessMemoryLoad {
                rss_bytes: kib_metric(&status, "VmRSS"),
                peak_rss_bytes: kib_metric(&status, "VmHWM"),
                anonymous_rss_bytes: kib_metric(&status, "RssAnon"),
                file_rss_bytes: kib_metric(&status, "RssFile"),
                shared_rss_bytes: kib_metric(&status, "RssShmem"),
                swap_bytes: kib_metric(&status, "VmSwap"),
                ..Default::default()
            };
            let mut current_groups = HashMap::new();
            for (index, group) in self.groups.iter().enumerate() {
                let scope = if index == 0 {
                    ResourceScope::Cgroup
                } else {
                    ResourceScope::ParentCgroup
                };
                if let Some(current) = group_cpu(group) {
                    if let (Some(previous), Some(elapsed)) =
                        (self.previous_groups.get(group), elapsed)
                        && let Some(used) = current.usage_micros.checked_sub(previous.usage_micros)
                    {
                        let used = used as f64 / (elapsed.as_secs_f64() * 1_000_000.0);
                        let throttled = current
                            .periods
                            .zip(previous.periods)
                            .zip(current.throttled.zip(previous.throttled))
                            .and_then(|((total, prior_total), (throttled, prior_throttled))| {
                                let periods = total.checked_sub(prior_total)?;
                                let throttled = throttled.checked_sub(prior_throttled)?;
                                (periods > 0).then_some(throttled as f64 / periods as f64)
                            });
                        if let Some(limit) = group_cpu_limit(group) {
                            result.cpu.push(cpu_load(scope, used, limit, throttled));
                        }
                        if index == 0
                            && let Some(cores) =
                                fs::read_to_string(group.join("cpuset.cpus.effective"))
                                    .ok()
                                    .as_deref()
                                    .and_then(count_cpus)
                        {
                            result.cpu.push(cpu_load(
                                ResourceScope::CpuAffinity,
                                used,
                                cores as f64,
                                throttled,
                            ));
                        }
                    }
                    current_groups.insert(group.clone(), current);
                }
                let current = read_number(group, "memory.current");
                let limit = read_number(group, "memory.max").filter(|limit| *limit > 0);
                let stat = fs::read_to_string(group.join("memory.stat")).unwrap_or_default();
                let inactive = metric(&stat, "inactive_file");
                if let (Some(current), Some(limit)) = (current, limit) {
                    // Cold file pages can be reclaimed; dirty and writeback pages
                    // remain charged until the write finishes.
                    let dirty = metric(&stat, "file_dirty")
                        .unwrap_or(0)
                        .saturating_add(metric(&stat, "file_writeback").unwrap_or(0));
                    let reclaimable = inactive.unwrap_or(0).saturating_sub(dirty);
                    result.memory.push(memory_load(
                        scope,
                        current,
                        current.saturating_sub(reclaimable),
                        limit,
                    ));
                }
                if index == 0 {
                    result.cgroup = Some(CgroupMemoryLoad {
                        current_bytes: current,
                        limit_bytes: limit,
                        anonymous_bytes: metric(&stat, "anon"),
                        file_cache_bytes: metric(&stat, "file"),
                        inactive_file_bytes: inactive,
                        mapped_file_bytes: metric(&stat, "file_mapped"),
                        shared_bytes: metric(&stat, "shmem"),
                        kernel_bytes: metric(&stat, "kernel"),
                    });
                }
            }
            self.previous_groups = current_groups;
            result
        }
    }

    fn cgroup_path() -> Option<PathBuf> {
        let membership = fs::read_to_string("/proc/self/cgroup").ok()?;
        let relative = Path::new(
            membership
                .lines()
                .find_map(|line| line.strip_prefix("0::/"))?,
        );
        if relative
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
        {
            return None;
        }
        let path = Path::new("/sys/fs/cgroup").join(relative);
        path.join("cpu.stat").is_file().then_some(path)
    }

    fn metric(input: &str, key: &str) -> Option<u64> {
        input.lines().find_map(|line| {
            let mut fields = line.split_whitespace();
            (fields.next()? == key)
                .then(|| fields.next()?.parse().ok())
                .flatten()
        })
    }

    fn kib_metric(input: &str, key: &str) -> Option<u64> {
        input.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name != key {
                return None;
            }
            let kib = value.split_whitespace().next()?.parse::<u64>().ok()?;
            kib.checked_mul(1024)
        })
    }

    fn count_cpus(input: &str) -> Option<usize> {
        let mut total = 0usize;
        for range in input.trim().split(',') {
            let (start, end) = range.split_once('-').unwrap_or((range, range));
            total = total.checked_add(
                end.parse::<usize>()
                    .ok()?
                    .checked_sub(start.parse::<usize>().ok()?)?
                    .checked_add(1)?,
            )?;
        }
        (total > 0).then_some(total)
    }

    fn group_cpu(path: &Path) -> Option<GroupCpu> {
        let stat = fs::read_to_string(path.join("cpu.stat")).ok()?;
        Some(GroupCpu {
            usage_micros: metric(&stat, "usage_usec")?,
            periods: metric(&stat, "nr_periods"),
            throttled: metric(&stat, "nr_throttled"),
        })
    }

    fn group_cpu_limit(path: &Path) -> Option<f64> {
        let input = fs::read_to_string(path.join("cpu.max")).ok()?;
        let mut fields = input.split_whitespace();
        let quota = fields.next()?.parse::<u64>().ok()?;
        let period = fields.next()?.parse::<u64>().ok()?;
        (quota > 0 && period > 0).then_some(quota as f64 / period as f64)
    }

    fn read_number(path: &Path, file: &str) -> Option<u64> {
        fs::read_to_string(path.join(file))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    fn host_cpu() -> Option<HostCpu> {
        let stat = fs::read_to_string("/proc/stat").ok()?;
        let mut lines = stat.lines();
        let values = lines
            .next()?
            .split_whitespace()
            .skip(1)
            .take(8)
            .map(str::parse::<u64>)
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let total = values.iter().sum::<u64>();
        let idle = values.get(3)?.saturating_add(*values.get(4).unwrap_or(&0));
        let cores = lines.take_while(|line| line.starts_with("cpu")).count();
        Some(HostCpu {
            busy_ticks: total.saturating_sub(idle),
            total_ticks: total,
            cores,
        })
    }

    fn host_memory() -> Option<MemoryLoad> {
        let info = fs::read_to_string("/proc/meminfo").ok()?;
        let total = kib_metric(&info, "MemTotal").filter(|n| *n > 0)?;
        let used = total.saturating_sub(kib_metric(&info, "MemFree")?);
        let pressure = total.saturating_sub(kib_metric(&info, "MemAvailable")?);
        Some(memory_load(ResourceScope::Host, used, pressure, total))
    }
}

#[cfg(target_os = "linux")]
use linux::PlatformSampler;

#[cfg(windows)]
mod windows {
    use super::*;
    use std::mem::size_of;
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::{
            ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS_EX},
            SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX},
            Threading::{GetCurrentProcess, GetSystemTimes},
        },
    };

    pub(super) struct PlatformSampler {
        previous_host: Option<HostCpu>,
    }

    impl PlatformSampler {
        pub fn new() -> Self {
            Self {
                previous_host: None,
            }
        }
        pub fn measure(&mut self, _: Option<Duration>) -> Measurements {
            let mut result = Measurements::default();
            let (mut idle, mut kernel, mut user) = (
                FILETIME::default(),
                FILETIME::default(),
                FILETIME::default(),
            );
            if unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) } != 0 {
                let ticks = |time: FILETIME| {
                    (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime)
                };
                let total = ticks(kernel) + ticks(user);
                let current = HostCpu {
                    busy_ticks: total.saturating_sub(ticks(idle)),
                    total_ticks: total,
                    cores: std::thread::available_parallelism().map_or(0, usize::from),
                };
                if let Some(previous) = self.previous_host
                    && let Some(load) = current.load(previous)
                {
                    result.cpu.push(load);
                }
                self.previous_host = Some(current);
            }
            let mut status = MEMORYSTATUSEX {
                dwLength: size_of::<MEMORYSTATUSEX>() as u32,
                ..Default::default()
            };
            if unsafe { GlobalMemoryStatusEx(&mut status) } != 0 && status.ullTotalPhys > 0 {
                let used = status.ullTotalPhys.saturating_sub(status.ullAvailPhys);
                result.memory.push(memory_load(
                    ResourceScope::Host,
                    used,
                    used,
                    status.ullTotalPhys,
                ));
            }
            let mut process = PROCESS_MEMORY_COUNTERS_EX {
                cb: size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32,
                ..Default::default()
            };
            if unsafe {
                GetProcessMemoryInfo(
                    GetCurrentProcess(),
                    (&mut process as *mut PROCESS_MEMORY_COUNTERS_EX).cast(),
                    process.cb,
                )
            } != 0
            {
                result.process.rss_bytes = Some(process.WorkingSetSize as u64);
                result.process.peak_rss_bytes = Some(process.PeakWorkingSetSize as u64);
                result.process.private_committed_bytes = Some(process.PrivateUsage as u64);
            }
            result
        }
    }
}

#[cfg(windows)]
use windows::PlatformSampler;

#[cfg(not(any(target_os = "linux", windows)))]
struct PlatformSampler;
#[cfg(not(any(target_os = "linux", windows)))]
impl PlatformSampler {
    fn new() -> Self {
        Self
    }
    fn measure(&mut self, _: Option<Duration>) -> Measurements {
        Measurements::default()
    }
}
