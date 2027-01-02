//! Exact-query result cache. Completed Arrow IPC streams are immutable Foyer
//! entries; the separately bounded deadline index governs their visibility.
//! Readers retain their own reservation and can finish after an entry expires.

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
    BlockEngineConfig, DeviceBuilder, FileDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy, RecoverMode,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    contract::{ErrorKind, QueryCacheOptions, QueryRequest, ServiceError},
    limits::{BudgetedWriter, ResultBudget, hold_bytes},
};

/// Backend-wide capacity and protection settings for exact-query caching.
#[derive(Clone, Debug)]
pub struct QueryCacheConfig {
    /// Foyer memory tier capacity in bytes. Zero disables query caching.
    pub memory_bytes: usize,
    /// Foyer disk tier capacity in bytes. Zero selects memory-only caching.
    pub disk_bytes: usize,
    /// Exclusive directory for this backend's disk cache file.
    pub directory: Option<PathBuf>,
    /// Maximum encoded IPC size of one cacheable result.
    pub max_entry_bytes: usize,
    /// Maximum number of live deadline-index entries.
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

#[derive(Clone, Copy, PartialEq, Eq)]
struct Entry {
    id: u128,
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
        self.order.remove(&(entry.expires, entry.id));
        Some(entry)
    }

    fn insert(&mut self, key: Key, entry: Entry) {
        self.order.insert((entry.expires, entry.id), key);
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
    cache: HybridCache<u128, Bytes>,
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
    Hit(StreamReader<Cursor<Bytes>>),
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
            .with_weighter(|_: &u128, bytes: &Bytes| bytes.len().saturating_add(64))
            .storage()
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
        &self,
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
                deadlines.entries.get(&key).copied(),
            )
        };
        if let Some(entry) = entry.filter(|entry| entry.expires > Instant::now()) {
            match self.cache.get(&entry.id).await {
                Ok(Some(value)) => {
                    // Hold a reservation for retained IPC bytes even if Foyer evicts
                    // this entry while a cursor/stream is replaying it.
                    if let Ok(reservation) = budget.reserve(value.value().len()) {
                        let bytes = hold_bytes(value.value().clone(), Arc::new(reservation));
                        if let Ok(reader) = StreamReader::try_new(Cursor::new(bytes), None) {
                            let deadlines = self.deadlines.lock().unwrap();
                            if deadlines.generation == ticket.generation
                                && deadlines.entries.get(&key) == Some(&entry)
                                && entry.expires > Instant::now()
                            {
                                self.event(&self.counters.hits, "hit");
                                return Ok(Lookup::Hit(reader));
                            }
                        } else {
                            self.discard(key, entry);
                        }
                    }
                }
                Ok(None) | Err(_) => self.discard(key, entry),
            }
        }
        self.event(&self.counters.misses, "miss");
        Ok(Lookup::Miss(ticket))
    }

    fn discard(&self, key: Key, entry: Entry) {
        let mut deadlines = self.deadlines.lock().unwrap();
        if deadlines.entries.get(&key) == Some(&entry) {
            deadlines.remove(&key);
            self.cache.remove(&entry.id);
            self.event(&self.counters.evicted, "evicted");
        }
    }

    pub fn reap(&self) {
        let mut deadlines = self.deadlines.lock().unwrap();
        for entry in deadlines.expired(Instant::now()) {
            self.cache.remove(&entry.id);
            self.event(&self.counters.expired, "expired");
        }
    }

    // Namespace changes may affect cross-catalog SQL as well as queries using
    // the changed catalog as their default namespace.
    pub fn invalidate(&self) {
        let mut deadlines = self.deadlines.lock().unwrap();
        deadlines.generation = deadlines.generation.wrapping_add(1);
        while let Some(entry) = deadlines.pop_first() {
            self.cache.remove(&entry.id);
        }
    }

    fn publish(&self, ticket: CacheTicket, bytes: Bytes) {
        let Some(ttl) = ticket.ttl else {
            return;
        };
        let now = Instant::now();
        let Some(expires) = now.checked_add(ttl) else {
            return;
        };
        let mut deadlines = self.deadlines.lock().unwrap();
        if ticket.generation != deadlines.generation {
            return;
        }
        if deadlines
            .entries
            .get(&ticket.key)
            .is_some_and(|entry| entry.expires > now)
        {
            return; // Another successful execution already populated this exact key.
        }
        if let Some(entry) = deadlines.remove(&ticket.key) {
            self.cache.remove(&entry.id);
            self.event(&self.counters.expired, "expired");
        }
        for entry in deadlines.expired(now) {
            self.cache.remove(&entry.id);
            self.event(&self.counters.expired, "expired");
        }
        if deadlines.entries.len() >= self.config.max_entries
            && let Some(entry) = deadlines.pop_first()
        {
            self.cache.remove(&entry.id);
            self.event(&self.counters.evicted, "evicted");
        }
        let entry = Entry {
            id: Uuid::new_v4().as_u128(),
            expires,
        };
        self.cache.insert(entry.id, bytes);
        deadlines.insert(ticket.key, entry);
        self.event(&self.counters.inserted, "inserted");
    }

    pub fn snapshot(&self) -> serde_json::Value {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        serde_json::json!({
            "enabled": true, "memory_bytes": self.cache.memory().usage(), "memory_limit_bytes": self.config.memory_bytes,
            "disk_limit_bytes": self.config.disk_bytes, "disk_read_bytes": self.cache.statistics().disk_read_bytes(),
            "disk_write_bytes": self.cache.statistics().disk_write_bytes(), "max_entry_bytes": self.config.max_entry_bytes,
            "tracked_entries": self.deadlines.lock().unwrap().entries.len(), "max_entries": self.config.max_entries,
            "max_ttl_seconds": self.config.max_ttl.as_secs(), "hits": read(&self.counters.hits),
            "misses": read(&self.counters.misses), "bypasses": read(&self.counters.bypasses),
            "inserted": read(&self.counters.inserted), "expired": read(&self.counters.expired),
            "skipped": read(&self.counters.skipped), "evicted": read(&self.counters.evicted),
        })
    }
}

/// A best-effort, byte-bounded capture attached to the original batch iterator.
/// Only normal exhaustion publishes the complete IPC stream; dropping a partial
/// capture, including on cancellation or a query error, never exposes a result.
pub(super) struct CacheCapture {
    cache: Arc<QueryCache>,
    ticket: CacheTicket,
    writer: StreamWriter<BudgetedWriter>,
}

impl CacheCapture {
    pub fn new(
        cache: Arc<QueryCache>,
        ticket: CacheTicket,
        schema: &SchemaRef,
        budget: Arc<ResultBudget>,
    ) -> Option<Self> {
        ticket.ttl?;
        match StreamWriter::try_new(
            BudgetedWriter::with_limit(budget, cache.config.max_entry_bytes),
            schema,
        ) {
            Ok(writer) => Some(Self {
                cache,
                ticket,
                writer,
            }),
            Err(_) => {
                cache.event(&cache.counters.skipped, "skipped");
                None
            }
        }
    }

    pub fn write(mut self, batch: &RecordBatch) -> Option<Self> {
        if self.writer.write(batch).is_ok() {
            Some(self)
        } else {
            self.cache.event(&self.cache.counters.skipped, "skipped");
            None
        }
    }

    pub fn finish(self) {
        match self.writer.into_inner() {
            Ok(mut writer) => {
                let (bytes, _reservation) = writer.take_parts();
                self.cache.publish(self.ticket, Bytes::from(bytes));
            }
            Err(_) => self.cache.event(&self.cache.counters.skipped, "skipped"),
        }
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
    async fn disk_spill_replays_complete_ipc_and_respects_capacity() {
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
        let payload = "x".repeat(16 * 1024);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![payload.as_str()]))],
        )
        .unwrap();
        let mut queries = Vec::new();
        for index in 0..12 {
            let request = QueryRequest {
                catalog: "local".into(),
                database: "public".into(),
                sql: format!("SELECT {index}"),
                cache: QueryCacheOptions {
                    ttl_seconds: Some(60),
                    bypass: false,
                },
            };
            let Lookup::Miss(ticket) = cache.lookup(&request, &budget).await.unwrap() else {
                panic!("unique key must miss")
            };
            CacheCapture::new(cache.clone(), ticket, &schema, budget.clone())
                .unwrap()
                .write(&batch)
                .unwrap()
                .finish();
            cache.cache.storage().wait().await;
            queries.push(request);
        }
        assert!(cache.cache.statistics().disk_write_bytes() > 0);
        let mut replayed = false;
        for request in &queries {
            let entry = cache
                .deadlines
                .lock()
                .unwrap()
                .entries
                .get(&key(request))
                .copied()
                .unwrap();
            if cache.cache.memory().get(&entry.id).is_none()
                && let Lookup::Hit(mut reader) = cache.lookup(request, &budget).await.unwrap()
            {
                assert_eq!(reader.next().unwrap().unwrap(), batch);
                assert!(reader.next().is_none());
                replayed = true;
                break;
            }
        }
        assert!(
            replayed,
            "a spilled result should be found and decoded from disk"
        );
        assert!(cache.cache.statistics().disk_read_bytes() > 0);
        assert!(
            std::fs::metadata(directory.join("query-results.foyer"))
                .unwrap()
                .len()
                <= disk_limit as u64
        );
        cache.cache.close().await.unwrap();
        drop(cache);
        std::fs::remove_file(directory.join("query-results.foyer")).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn deadline_iterator_drains_only_the_due_prefix() {
        let now = Instant::now();
        let mut deadlines = Deadlines::default();
        for (id, expires) in [(1, now), (2, now + Duration::from_secs(20)), (3, now)] {
            deadlines.insert([id as u8; 32], Entry { id, expires });
        }
        assert_eq!(
            deadlines
                .expired(now)
                .map(|entry| entry.id)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert_eq!(deadlines.entries.len(), 1);
        assert_eq!(deadlines.order.len(), 1);
    }
}
