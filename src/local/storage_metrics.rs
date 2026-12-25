//! Native DataFusion cache and spill measurements plus shared filesystem headroom.
//!
//! The spill budget is divided into native engine quotas at boot. Current usage
//! and filesystem headroom are sampled for aggregate admission decisions.

use std::{
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use datafusion::execution::runtime_env::RuntimeEnv;

use crate::contract::{
    BackendResourceLoad, CacheLoad, DiskLoad, EngineSaturationReason, EngineStorageLoad,
};

use super::engine::SpillConfig;

pub(super) struct SpillBudget {
    directory: PathBuf,
    per_engine_bytes: u64,
    budget_bytes: u64,
    admission_limit_bytes: u64,
    minimum_free_bytes: u64,
    filesystem: Mutex<(Instant, Option<(u64, u64)>)>,
}

impl SpillBudget {
    pub fn new(config: &SpillConfig, engines: usize) -> Result<Option<Self>> {
        if !config.enabled {
            return Ok(None);
        }
        ensure!(
            config.admission_threshold > 0.0 && config.admission_threshold <= 1.0,
            "pool spill admission threshold must be in (0, 1]"
        );
        let directory = config.directory.clone().unwrap_or_else(std::env::temp_dir);
        std::fs::create_dir_all(&directory)
            .with_context(|| format!("create spill directory {}", directory.display()))?;
        let filesystem = filesystem_space(&directory);
        let available_budget = filesystem.map_or(config.pool_limit_bytes, |(_, available)| {
            available.saturating_sub(config.minimum_free_bytes)
        });
        let per_engine_bytes = (config.pool_limit_bytes.min(available_budget) / engines as u64)
            .min(config.limit_bytes.unwrap_or(u64::MAX));
        ensure!(
            per_engine_bytes > 0,
            "insufficient spill space for the configured engine pool"
        );
        let budget_bytes = per_engine_bytes * engines as u64;
        let admission_limit_bytes =
            ((budget_bytes as f64 * config.admission_threshold) as u64).clamp(1, budget_bytes);
        Ok(Some(Self {
            directory,
            per_engine_bytes,
            budget_bytes,
            admission_limit_bytes,
            minimum_free_bytes: config.minimum_free_bytes,
            filesystem: Mutex::new((Instant::now(), filesystem)),
        }))
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    pub fn per_engine_bytes(&self) -> u64 {
        self.per_engine_bytes
    }

    pub fn refresh(&self) {
        let mut sample = self.filesystem.lock().unwrap();
        if sample.0.elapsed() >= Duration::from_millis(250) {
            *sample = (Instant::now(), filesystem_space(&self.directory));
        }
    }

    pub fn report(&self, used_bytes: u64) -> DiskLoad {
        let filesystem = self.filesystem.lock().unwrap().1;
        let budget_headroom = self.budget_bytes.saturating_sub(used_bytes);
        let spill_headroom_bytes = filesystem.map_or(budget_headroom, |(_, available)| {
            budget_headroom.min(available.saturating_sub(self.minimum_free_bytes))
        });
        let admission_headroom_bytes = self
            .admission_limit_bytes
            .saturating_sub(used_bytes)
            .min(spill_headroom_bytes);
        DiskLoad {
            filesystem_capacity_bytes: filesystem.map(|(capacity, _)| capacity),
            filesystem_available_bytes: filesystem.map(|(_, available)| available),
            minimum_free_bytes: self.minimum_free_bytes,
            spill_budget_bytes: self.budget_bytes,
            spill_headroom_bytes,
            spill_admission_limit_bytes: Some(self.admission_limit_bytes),
            spill_admission_headroom_bytes: Some(admission_headroom_bytes),
            saturated: admission_headroom_bytes == 0,
        }
    }

    pub fn apply(&self, resources: &mut BackendResourceLoad) {
        let disk = self.report(resources.storage.spill_bytes);
        if disk.saturated {
            resources.saturated = true;
            resources
                .saturation_reasons
                .push(EngineSaturationReason::Disk);
        }
        resources.disk = Some(disk);
    }
}

#[cfg(unix)]
fn filesystem_space(directory: &Path) -> Option<(u64, u64)> {
    use std::{ffi::CString, mem::MaybeUninit, os::unix::ffi::OsStrExt};

    let directory = CString::new(directory.as_os_str().as_bytes()).ok()?;
    let mut stat = MaybeUninit::<libc::statvfs>::uninit();
    if unsafe { libc::statvfs(directory.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return None;
    }
    let stat = unsafe { stat.assume_init() };
    let block_size = u128::from(stat.f_frsize);
    Some((
        u64::try_from(u128::from(stat.f_blocks) * block_size).unwrap_or(u64::MAX),
        u64::try_from(u128::from(stat.f_bavail) * block_size).unwrap_or(u64::MAX),
    ))
}

#[cfg(windows)]
fn filesystem_space(directory: &Path) -> Option<(u64, u64)> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let directory = directory
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect::<Vec<_>>();
    let (mut available, mut capacity) = (0, 0);
    if unsafe {
        GetDiskFreeSpaceExW(
            directory.as_ptr(),
            &mut available,
            &mut capacity,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return None;
    }
    Some((capacity, available))
}

#[cfg(not(any(unix, windows)))]
fn filesystem_space(_: &Path) -> Option<(u64, u64)> {
    None
}

pub(super) fn sample_caches(runtime: &RuntimeEnv) -> EngineStorageLoad {
    let caches = &runtime.cache_manager;
    let metadata = caches.get_file_metadata_cache();
    let metadata_entries = metadata.list_entries();
    let mut load = EngineStorageLoad {
        metadata_cache: CacheLoad {
            bytes: metadata_entries
                .values()
                .map(|entry| entry.size_bytes as u64)
                .sum(),
            limit_bytes: metadata.cache_limit() as u64,
            entries: metadata_entries.len() as u64,
        },
        ..Default::default()
    };
    if let Some(statistics) = caches.get_file_statistic_cache() {
        let entries = statistics.list_entries();
        load.statistics_cache = CacheLoad {
            bytes: entries
                .values()
                .map(|entry| entry.statistics_size_bytes as u64)
                .sum(),
            limit_bytes: statistics.cache_limit() as u64,
            entries: entries.len() as u64,
        };
    }
    if let Some(files) = caches.get_list_files_cache() {
        let entries = files.list_entries();
        load.file_list_cache = CacheLoad {
            bytes: entries.values().map(|entry| entry.size_bytes as u64).sum(),
            limit_bytes: files.cache_limit() as u64,
            entries: entries.len() as u64,
        };
    }
    load
}

pub(super) fn add_storage(total: &mut EngineStorageLoad, engine: &EngineStorageLoad) {
    for (total, engine) in [
        (&mut total.metadata_cache, &engine.metadata_cache),
        (&mut total.statistics_cache, &engine.statistics_cache),
        (&mut total.file_list_cache, &engine.file_list_cache),
    ] {
        total.bytes = total.bytes.saturating_add(engine.bytes);
        total.limit_bytes = total.limit_bytes.saturating_add(engine.limit_bytes);
        total.entries = total.entries.saturating_add(engine.entries);
    }
    total.spilling_enabled |= engine.spilling_enabled;
    total.spill_bytes = total.spill_bytes.saturating_add(engine.spill_bytes);
    total.spill_limit_bytes = total
        .spill_limit_bytes
        .saturating_add(engine.spill_limit_bytes);
    total.spill_files = total.spill_files.saturating_add(engine.spill_files);
}
