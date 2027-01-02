//! Exact-query result cache. Each native Arrow IPC batch is an independent
//! Foyer entry. Completed query manifests govern visibility and TTL; readers
//! pull one entry at a time and never retain the entire encoded result.

use std::{
    collections::{BTreeMap, HashMap},
    io::Cursor,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use arrow::{
    datatypes::SchemaRef,
    ipc::{reader::StreamReader, writer::StreamWriter},
    record_batch::RecordBatch,
};
use bytes::Bytes;
use foyer::{
    BlockEngineConfig, Compression, DeviceBuilder, FileDeviceBuilder, HybridCache,
    HybridCacheBuilder, HybridCachePolicy, RecoverMode,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    contract::{CacheRejectionReason, ErrorKind, QueryCacheOptions, QueryRequest, ServiceError},
    limits::{BudgetedWriter, ResultBudget, hold_bytes, is_encoded_limit},
};

use super::activity::CacheTrace;

/// Backend-wide capacity and protection settings for exact-query caching.
#[derive(Clone, Debug)]
pub struct QueryCacheConfig {
    /// Foyer memory tier capacity in bytes. Zero disables query caching.
    pub memory_bytes: usize,
    /// Foyer disk tier capacity in bytes. Zero selects memory-only caching.
    pub disk_bytes: usize,
    /// Exclusive directory for this backend's disk cache file.
    pub directory: Option<PathBuf>,
    /// Maximum encoded IPC size of an individual batch or schema entry.
    pub max_entry_bytes: usize,
    /// Maximum number of live query manifests in the deadline index.
    pub max_entries: usize,
    /// Maximum client-requested TTL.
    pub max_ttl: Duration,
}

impl Default for QueryCacheConfig {
    fn default() -> Self {
        Self {
            memory_bytes: 64 * 1024 * 1024,
            disk_bytes: 0,
            directory: None,
            max_entry_bytes: 8 * 1024 * 1024,
            max_entries: 4096,
            max_ttl: Duration::from_secs(3600),
        }
    }
}

type Key = [u8; 32];

// Length-prefix all components; never normalize, parse, or trim the SQL.
fn key(request: &QueryRequest) -> Key {
    let mut hash = Sha256::new();
    for value in [&request.catalog, &request.database, &request.sql] {
        hash.update((value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    hash.finalize().into()
}

// A unique execution ID and contiguous ordinal make a manifest constant-size.
// Ordinal zero contains the schema, including for a zero-batch result.
type BatchKey = (u128, u64);
type BatchCache = HybridCache<BatchKey, Bytes>;

struct BatchGroup {
    cache: BatchCache,
    id: u128,
    count: u64,
    weight: usize,
    capacity: usize,
}

impl BatchGroup {
    fn new(cache: BatchCache, capacity: usize) -> Self {
        Self {
            cache,
            id: Uuid::new_v4().as_u128(),
            count: 0,
            weight: 0,
            capacity,
        }
    }

    fn insert(&mut self, bytes: Bytes) -> bool {
        // A group larger than the combined tiers cannot be complete. This
        // also bounds the number of ordinals visited during cleanup or lookup.
        let Some(weight) = self.weight.checked_add(entry_weight(&bytes)) else {
            return false;
        };
        if weight > self.capacity {
            return false;
        }
        self.cache.insert((self.id, self.count), bytes);
        self.count += 1;
        self.weight = weight;
        true
    }

    fn complete(&self) -> bool {
        (0..self.count).all(|ordinal| self.cache.contains(&(self.id, ordinal)))
    }
}

impl Drop for BatchGroup {
    fn drop(&mut self) {
        for ordinal in 0..self.count {
            self.cache.remove(&(self.id, ordinal));
        }
    }
}

fn entry_weight(bytes: &Bytes) -> usize {
    bytes.len().saturating_add(64)
}

#[derive(Clone)]
struct Entry {
    group: Arc<BatchGroup>,
    expires: Instant,
}

#[derive(Default)]
struct Deadlines {
    generation: u64,
    entries: HashMap<Key, Entry>,
    order: BTreeMap<(Instant, u128), Key>,
}

impl Deadlines {
    fn remove(&mut self, key: &Key) -> Option<Entry> {
        let entry = self.entries.remove(key)?;
        self.order.remove(&(entry.expires, entry.group.id));
        Some(entry)
    }

    fn insert(&mut self, key: Key, entry: Entry) {
        self.order.insert((entry.expires, entry.group.id), key);
        self.entries.insert(key, entry);
    }

    fn pop_first(&mut self) -> Option<Entry> {
        let (_, key) = self.order.pop_first()?;
        self.entries.remove(&key)
    }

    fn expired(&mut self, now: Instant) -> ExpiredEntries<'_> {
        ExpiredEntries {
            deadlines: self,
            now,
        }
    }
}

// Walk only the ordered due prefix. Removing an entry also removes its key
// mapping, so a stale deadline can never delete a replacement result.
struct ExpiredEntries<'a> {
    deadlines: &'a mut Deadlines,
    now: Instant,
}

impl Iterator for ExpiredEntries<'_> {
    type Item = Entry;

    fn next(&mut self) -> Option<Entry> {
        let ((expires, _), _) = self.deadlines.order.first_key_value()?;
        if *expires > self.now {
            return None;
        }
        self.deadlines.pop_first()
    }
}

#[derive(Default)]
struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
    bypasses: AtomicU64,
    inserted: AtomicU64,
    expired: AtomicU64,
    skipped: AtomicU64,
    evicted: AtomicU64,
}

pub(super) struct QueryCache {
    cache: BatchCache,
    config: QueryCacheConfig,
    deadlines: Mutex<Deadlines>,
    counters: Counters,
    events: opentelemetry::metrics::Counter<u64>,
}

/// A miss may populate only if the catalog generation is still unchanged.
#[derive(Clone, Copy)]
pub(super) struct CacheTicket {
    key: Key,
    generation: u64,
    ttl: Option<Duration>,
}

pub(super) enum Lookup {
    Hit(CacheReplay),
    Miss(CacheTicket),
    Bypass,
}

impl QueryCache {
    pub async fn new(
        mut config: QueryCacheConfig,
        budget: &ResultBudget,
    ) -> Result<Option<Arc<Self>>> {
        if config.memory_bytes == 0 {
            ensure!(
                config.disk_bytes == 0,
                "query cache disk tier requires a memory tier"
            );
            return Ok(None);
        }
        config.max_entry_bytes = config
            .max_entry_bytes
            .min(budget.limits.encoded_bytes)
            .min(config.memory_bytes.saturating_sub(64));
        ensure!(
            config.max_entry_bytes > 0
                && config.max_entries > 0
                && !config.max_ttl.is_zero()
                && Instant::now().checked_add(config.max_ttl).is_some(),
            "invalid query cache limits"
        );
        let builder = HybridCacheBuilder::new()
            .with_name("probe-query-results")
            .with_policy(HybridCachePolicy::WriteOnEviction)
            .with_flush_on_close(false)
            .memory(config.memory_bytes)
            .with_shards(1)
            .with_weighter(|_: &BatchKey, bytes: &Bytes| entry_weight(bytes))
            .storage()
            .with_compression(Compression::None)
            .with_recover_mode(RecoverMode::None);
        let cache = if config.disk_bytes > 0 {
            // The block includes the serialized entry and Foyer's framing/index.
            let block_size = config
                .max_entry_bytes
                .checked_add(8192 + 4095)
                .context("query cache entry limit overflows")?
                / 4096
                * 4096;
            let block_size = block_size.max(64 * 1024);
            ensure!(
                config.disk_bytes / block_size >= 3,
                "query cache disk limit must fit at least three entry blocks"
            );
            let directory = config
                .directory
                .as_ref()
                .context("query cache directory is required for disk caching")?;
            std::fs::create_dir_all(directory)?;
            let path = directory.join("query-results.foyer");
            if let Ok(metadata) = std::fs::symlink_metadata(&path) {
                ensure!(
                    metadata.is_file() && !metadata.file_type().is_symlink(),
                    "query cache path must be a regular file"
                );
            }
            let device = FileDeviceBuilder::new(path)
                .with_capacity(config.disk_bytes)
                .build()?;
            builder
                .with_engine_config(
                    BlockEngineConfig::new(device)
                        .with_block_size(block_size)
                        .with_buffer_pool_size(block_size)
                        .with_submit_queue_size_threshold(block_size),
                )
                .build()
                .await?
        } else {
            builder.build().await?
        };
        Ok(Some(Arc::new(Self {
            cache,
            config,
            deadlines: Mutex::default(),
            counters: Counters::default(),
            events: opentelemetry::global::meter("probe")
                .u64_counter("probe.query.cache.events")
                .build(),
        })))
    }

    fn event(&self, counter: &AtomicU64, outcome: &'static str) {
        counter.fetch_add(1, Ordering::Relaxed);
        self.events
            .add(1, &[opentelemetry::KeyValue::new("outcome", outcome)]);
    }

    fn skip(&self, reason: CacheRejectionReason) {
        self.counters.skipped.fetch_add(1, Ordering::Relaxed);
        self.events.add(
            1,
            &[
                opentelemetry::KeyValue::new("outcome", "skipped"),
                opentelemetry::KeyValue::new("reason", reason.as_str()),
            ],
        );
    }

    fn ttl(&self, options: QueryCacheOptions) -> Result<Option<Duration>, ServiceError> {
        let ttl = options.ttl_seconds.map(Duration::from_secs);
        if ttl.is_some_and(|ttl| ttl.is_zero() || ttl > self.config.max_ttl) {
            return Err(ServiceError::new(
                ErrorKind::InvalidArgument,
                format!(
                    "cache TTL must be between 1 and {} seconds",
                    self.config.max_ttl.as_secs()
                ),
            ));
        }
        Ok(ttl)
    }

    pub async fn lookup(
        self: &Arc<Self>,
        request: &QueryRequest,
        budget: &Arc<ResultBudget>,
    ) -> Result<Lookup, ServiceError> {
        if request.cache.bypass {
            self.event(&self.counters.bypasses, "bypass");
            return Ok(Lookup::Bypass);
        }
        let ttl = self.ttl(request.cache)?;
        let key = key(request);
        let (ticket, entry) = {
            let deadlines = self.deadlines.lock().unwrap();
            (
                CacheTicket {
                    key,
                    generation: deadlines.generation,
                    ttl,
                },
                deadlines.entries.get(&key).cloned(),
            )
        };
        if let Some(entry) = entry.filter(|entry| entry.expires > Instant::now()) {
            match self.bytes((entry.group.id, 0), budget).await {
                Ok(Some(bytes)) => {
                    // Verify every ordinal after the schema load, which may
                    // itself promote an entry and trigger another eviction.
                    // Only inspect the index; do not prefetch the result.
                    let group = entry.group.clone();
                    let schema = tokio::task::spawn_blocking(move || {
                        let reader = StreamReader::try_new(Cursor::new(bytes), None).ok()?;
                        group.complete().then(|| reader.schema())
                    })
                    .await;
                    if let Ok(Some(schema)) = schema {
                        let deadlines = self.deadlines.lock().unwrap();
                        if deadlines.generation == ticket.generation
                            && deadlines
                                .entries
                                .get(&key)
                                .is_some_and(|current| current.group.id == entry.group.id)
                            && entry.expires > Instant::now()
                        {
                            self.event(&self.counters.hits, "hit");
                            return Ok(Lookup::Hit(CacheReplay {
                                cache: self.clone(),
                                key,
                                group: entry.group,
                                schema,
                                next: 1,
                                budget: budget.clone(),
                            }));
                        }
                    } else {
                        self.discard(key, entry.group.id);
                    }
                }
                Ok(None) => self.discard(key, entry.group.id),
                Err(_) => {} // Temporary result-budget pressure is not eviction.
            }
        }
        self.event(&self.counters.misses, "miss");
        Ok(Lookup::Miss(ticket))
    }

    async fn bytes(
        &self,
        key: BatchKey,
        budget: &Arc<ResultBudget>,
    ) -> Result<Option<Bytes>, ServiceError> {
        let Ok(Some(value)) = self.cache.get(&key).await else {
            return Ok(None);
        };
        let reservation = budget.reserve(value.value().len())?;
        Ok(Some(hold_bytes(
            value.value().clone(),
            Arc::new(reservation),
        )))
    }

    fn discard(&self, key: Key, id: u128) {
        let removed = {
            let mut deadlines = self.deadlines.lock().unwrap();
            if deadlines
                .entries
                .get(&key)
                .is_some_and(|entry| entry.group.id == id)
            {
                deadlines.remove(&key)
            } else {
                None
            }
        };
        if removed.is_some() {
            self.event(&self.counters.evicted, "evicted");
        }
    }

    pub fn reap(&self) {
        let expired: Vec<_> = self
            .deadlines
            .lock()
            .unwrap()
            .expired(Instant::now())
            .collect();
        for _entry in expired {
            self.event(&self.counters.expired, "expired");
        }
    }

    // Namespace changes may affect cross-catalog SQL as well as queries using
    // the changed catalog as their default namespace.
    pub fn invalidate(&self) {
        let entries = {
            let mut deadlines = self.deadlines.lock().unwrap();
            deadlines.generation = deadlines.generation.wrapping_add(1);
            deadlines.order.clear();
            std::mem::take(&mut deadlines.entries)
        };
        drop(entries);
    }

    fn publish(&self, ticket: CacheTicket, group: BatchGroup) -> Result<(), CacheRejectionReason> {
        let ttl = ticket.ttl.ok_or(CacheRejectionReason::IncompleteResult)?;
        if !group.complete() {
            return Err(CacheRejectionReason::EvictedBeforeCompletion);
        }
        let now = Instant::now();
        let expires = now
            .checked_add(ttl)
            .ok_or(CacheRejectionReason::IncompleteResult)?;
        let mut removed = Vec::new();
        let mut deadlines = self.deadlines.lock().unwrap();
        if ticket.generation != deadlines.generation {
            return Err(CacheRejectionReason::CatalogChanged);
        }
        if deadlines
            .entries
            .get(&ticket.key)
            .is_some_and(|entry| entry.expires > now)
        {
            return Err(CacheRejectionReason::Superseded);
        }
        if let Some(entry) = deadlines.remove(&ticket.key) {
            removed.push(entry);
            self.event(&self.counters.expired, "expired");
        }
        for entry in deadlines.expired(now) {
            removed.push(entry);
            self.event(&self.counters.expired, "expired");
        }
        if deadlines.entries.len() >= self.config.max_entries
            && let Some(entry) = deadlines.pop_first()
        {
            removed.push(entry);
            self.event(&self.counters.evicted, "evicted");
        }
        let entry = Entry {
            group: Arc::new(group),
            expires,
        };
        deadlines.insert(ticket.key, entry);
        self.event(&self.counters.inserted, "inserted");
        Ok(())
    }

    pub fn snapshot(&self) -> serde_json::Value {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let (manifests, batches) = {
            let deadlines = self.deadlines.lock().unwrap();
            (
                deadlines.entries.len(),
                deadlines
                    .entries
                    .values()
                    .map(|entry| entry.group.count - 1)
                    .sum::<u64>(),
            )
        };
        serde_json::json!({
            "enabled": true, "memory_bytes": self.cache.memory().usage(), "memory_limit_bytes": self.config.memory_bytes,
            "disk_limit_bytes": self.config.disk_bytes, "disk_read_bytes": self.cache.statistics().disk_read_bytes(),
            "disk_write_bytes": self.cache.statistics().disk_write_bytes(), "max_entry_bytes": self.config.max_entry_bytes,
            "tracked_entries": manifests, "tracked_batches": batches, "max_entries": self.config.max_entries,
            "max_ttl_seconds": self.config.max_ttl.as_secs(), "hits": read(&self.counters.hits),
            "misses": read(&self.counters.misses), "bypasses": read(&self.counters.bypasses),
            "inserted": read(&self.counters.inserted), "expired": read(&self.counters.expired),
            "skipped": read(&self.counters.skipped), "evicted": read(&self.counters.evicted),
        })
    }
}

/// A best-effort capture attached to the original batch iterator. Each write
/// encodes and inserts one IPC stream, then releases its encoder reservation.
/// Only normal exhaustion publishes the manifest, and abandoned groups delete
/// their private entries when the capture is dropped.
pub(super) struct CacheCapture {
    cache: Arc<QueryCache>,
    ticket: CacheTicket,
    group: BatchGroup,
    budget: Arc<ResultBudget>,
    trace: Option<CacheTrace>,
}

impl CacheCapture {
    pub fn new(
        cache: Arc<QueryCache>,
        ticket: CacheTicket,
        schema: &SchemaRef,
        budget: Arc<ResultBudget>,
        trace: Option<CacheTrace>,
    ) -> Option<Self> {
        ticket.ttl?;
        let capacity = cache
            .config
            .memory_bytes
            .saturating_add(cache.config.disk_bytes);
        let mut capture = Self {
            group: BatchGroup::new(cache.cache.clone(), capacity),
            cache,
            ticket,
            budget,
            trace,
        };
        if let Err(reason) = capture.insert(schema, None) {
            capture.reject(reason);
            return None;
        }
        Some(capture)
    }

    pub fn write(mut self, batch: &RecordBatch) -> Option<Self> {
        match self.insert(&batch.schema(), Some(batch)) {
            Ok(()) => Some(self),
            Err(reason) => {
                self.reject(reason);
                None
            }
        }
    }

    pub fn finish(self) {
        if self.trace.as_ref().is_some_and(|trace| !trace.pending()) {
            return;
        }
        let result = self.cache.publish(self.ticket, self.group);
        if let Err(reason) = result {
            self.cache.skip(reason);
        }
        if let Some(trace) = &self.trace {
            trace.finish(result);
        }
    }

    pub fn reject(self, reason: CacheRejectionReason) {
        self.cache.skip(reason);
        if let Some(trace) = &self.trace {
            trace.finish(Err(reason));
        }
    }

    fn insert(
        &mut self,
        schema: &SchemaRef,
        batch: Option<&RecordBatch>,
    ) -> Result<(), CacheRejectionReason> {
        // A standalone IPC stream carries any batch-specific dictionaries. The
        // default Arrow IPC options write native, uncompressed buffers.
        let mut writer = StreamWriter::try_new(
            BudgetedWriter::with_limit(self.budget.clone(), self.cache.config.max_entry_bytes),
            schema,
        )
        .map_err(cache_encoding_error)?;
        if let Some(batch) = batch {
            writer.write(batch).map_err(cache_encoding_error)?;
        }
        let mut writer = writer.into_inner().map_err(cache_encoding_error)?;
        let (bytes, _reservation) = writer.take_parts();
        if !self.group.insert(Bytes::from(bytes)) {
            return Err(CacheRejectionReason::CapacityExhausted);
        }
        Ok(())
    }
}

fn cache_encoding_error(error: arrow::error::ArrowError) -> CacheRejectionReason {
    let error = anyhow::Error::from(error);
    if is_encoded_limit(&error) {
        return CacheRejectionReason::EntryTooLarge;
    }
    if error.chain().any(|cause| {
        cause
            .downcast_ref::<ServiceError>()
            .or_else(|| {
                cause
                    .downcast_ref::<std::io::Error>()?
                    .get_ref()?
                    .downcast_ref::<ServiceError>()
            })
            .is_some_and(|error| error.kind == ErrorKind::ResourceExhausted)
    }) {
        CacheRejectionReason::MemoryPressure
    } else {
        CacheRejectionReason::EncodingFailed
    }
}

/// A cursor retains the manifest across TTL expiry or catalog invalidation.
/// Foyer remains free to evict individual payloads during delivery. Such a
/// loss ends the replay with an explicit error and invalidates its manifest;
/// a later request can execute afresh without mixing result generations.
pub(super) struct CacheReplay {
    cache: Arc<QueryCache>,
    key: Key,
    group: Arc<BatchGroup>,
    schema: SchemaRef,
    next: u64,
    budget: Arc<ResultBudget>,
}

impl CacheReplay {
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if self.next == self.group.count {
            return None;
        }
        let bytes = match self
            .cache
            .bytes((self.group.id, self.next), &self.budget)
            .await
        {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Some(Err(self.lost_batch())),
            Err(error) => return Some(Err(error.into())),
        };
        let decoded = tokio::task::spawn_blocking(move || -> Result<RecordBatch> {
            let mut reader = StreamReader::try_new(Cursor::new(bytes), None)?;
            let batch = reader.next().context("missing cached IPC batch")??;
            ensure!(
                reader.next().is_none(),
                "unexpected additional cached IPC batch"
            );
            Ok(batch)
        })
        .await;
        match decoded {
            Ok(Ok(batch)) if batch.schema() == self.schema => {
                self.next += 1;
                Some(Ok(batch))
            }
            _ => Some(Err(self.lost_batch())),
        }
    }

    fn lost_batch(&mut self) -> anyhow::Error {
        self.cache.discard(self.key, self.group.id);
        self.next = self.group.count;
        ServiceError::new(
            ErrorKind::Unavailable,
            "cached result batch was evicted or unreadable; retry the query",
        )
        .into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::StringArray,
        datatypes::{DataType, Field, Schema},
    };

    #[tokio::test]
    async fn disk_spill_replays_ordered_batches_larger_than_memory() {
        let directory = std::env::temp_dir().join(format!("probe-foyer-test-{}", Uuid::new_v4()));
        let limits = QueryCacheConfig {
            memory_bytes: 96 * 1024,
            disk_bytes: 1024 * 1024,
            directory: Some(directory.clone()),
            max_entry_bytes: 32 * 1024,
            ..Default::default()
        };
        let disk_limit = limits.disk_bytes;
        let budget = ResultBudget::new(Default::default()).unwrap();
        let cache = QueryCache::new(limits, &budget).await.unwrap().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("data", DataType::Utf8, false)]));
        let request = request();
        let Lookup::Miss(ticket) = cache.lookup(&request, &budget).await.unwrap() else {
            panic!("unique key must miss")
        };
        let mut capture =
            CacheCapture::new(cache.clone(), ticket, &schema, budget.clone(), None).unwrap();
        let mut expected = Vec::new();
        for index in 0..8 {
            let payload = format!("{index}:{}", "x".repeat(16 * 1024));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(StringArray::from(vec![payload.as_str()]))],
            )
            .unwrap();
            capture = capture.write(&batch).unwrap();
            expected.push(batch);
            assert_eq!(
                budget.used(),
                0,
                "capture must release its encoder buffer after each insertion"
            );
        }
        assert!(capture.group.weight > cache.config.memory_bytes);
        assert!(capture.group.weight > cache.config.max_entry_bytes);
        assert!(cache.deadlines.lock().unwrap().entries.is_empty());
        capture.finish();
        cache.cache.storage().wait().await;
        assert!(cache.cache.statistics().disk_write_bytes() > 0);
        let Lookup::Hit(mut reader) = cache.lookup(&request, &budget).await.unwrap() else {
            panic!("complete result should replay across both tiers")
        };
        for expected in expected {
            assert_eq!(reader.next().await.unwrap().unwrap(), expected);
            assert_eq!(budget.used(), 0);
        }
        assert!(reader.next().await.is_none());
        assert!(cache.cache.statistics().disk_read_bytes() > 0);
        assert!(
            std::fs::metadata(directory.join("query-results.foyer"))
                .unwrap()
                .len()
                <= disk_limit as u64
        );
        drop(reader);
        cache.invalidate();
        cache.cache.close().await.unwrap();
        drop(cache);
        std::fs::remove_file(directory.join("query-results.foyer")).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    fn request() -> QueryRequest {
        QueryRequest {
            catalog: "local".into(),
            database: "public".into(),
            sql: "SELECT data FROM example".into(),
            cache: QueryCacheOptions {
                ttl_seconds: Some(60),
                bypass: false,
            },
        }
    }

    #[tokio::test]
    async fn missing_batches_invalidate_manifest_and_abandoned_capture_is_removed() {
        let budget = ResultBudget::new(Default::default()).unwrap();
        let cache = QueryCache::new(Default::default(), &budget)
            .await
            .unwrap()
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("data", DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["a"]))])
                .unwrap();
        let request = request();
        let Lookup::Miss(ticket) = cache.lookup(&request, &budget).await.unwrap() else {
            panic!("expected miss")
        };
        let capture = CacheCapture::new(cache.clone(), ticket, &schema, budget.clone(), None)
            .unwrap()
            .write(&batch)
            .unwrap();
        let abandoned_id = capture.group.id;
        assert!(cache.cache.contains(&(abandoned_id, 1)));
        drop(capture);
        assert!(!cache.cache.contains(&(abandoned_id, 0)));
        assert!(!cache.cache.contains(&(abandoned_id, 1)));

        let capture = CacheCapture::new(cache.clone(), ticket, &schema, budget.clone(), None)
            .unwrap()
            .write(&batch)
            .unwrap()
            .write(&batch)
            .unwrap();
        let id = capture.group.id;
        capture.finish();
        cache.cache.remove(&(id, 2));
        assert!(matches!(
            cache.lookup(&request, &budget).await.unwrap(),
            Lookup::Miss(_)
        ));
        assert!(!cache.cache.contains(&(id, 1)));

        let capture = CacheCapture::new(cache.clone(), ticket, &schema, budget.clone(), None)
            .unwrap()
            .write(&batch)
            .unwrap()
            .write(&batch)
            .unwrap();
        let id = capture.group.id;
        capture.finish();
        let Lookup::Hit(mut replay) = cache.lookup(&request, &budget).await.unwrap() else {
            panic!("expected hit")
        };
        assert_eq!(replay.next().await.unwrap().unwrap(), batch);
        cache.cache.remove(&(id, 2));
        let error = replay.next().await.unwrap().unwrap_err();
        assert_eq!(
            error.downcast_ref::<ServiceError>().unwrap().kind,
            ErrorKind::Unavailable
        );
        assert!(matches!(
            cache.lookup(&request, &budget).await.unwrap(),
            Lookup::Miss(_)
        ));
        drop(replay);
        assert!(!cache.cache.contains(&(id, 1)));
    }

    #[tokio::test]
    async fn deadline_iterator_drains_only_the_due_prefix() {
        let now = Instant::now();
        let budget = ResultBudget::new(Default::default()).unwrap();
        let cache = QueryCache::new(Default::default(), &budget)
            .await
            .unwrap()
            .unwrap();
        let mut deadlines = Deadlines::default();
        for (id, expires) in [(1, now), (2, now + Duration::from_secs(20)), (3, now)] {
            let mut group = BatchGroup::new(cache.cache.clone(), 1);
            group.id = id;
            deadlines.insert(
                [id as u8; 32],
                Entry {
                    group: Arc::new(group),
                    expires,
                },
            );
        }
        assert_eq!(
            deadlines
                .expired(now)
                .map(|entry| entry.group.id)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert_eq!(deadlines.entries.len(), 1);
        assert_eq!(deadlines.order.len(), 1);
    }
}
