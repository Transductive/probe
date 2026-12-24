use datafusion::execution::runtime_env::RuntimeEnv;

use crate::contract::{CacheLoad, EngineStorageLoad};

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
