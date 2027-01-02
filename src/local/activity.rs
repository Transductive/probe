//! Query lifecycle, delivery attribution, retaining inspector history, and live events.
//!
//! Execution and delivery have separate outcomes. A completed execution with an
//! unclaimed cursor remains active for inspection until its delivery is settled.
//! Completed history is bounded independently from active query entries.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use opentelemetry::{Context, KeyValue};
use serde::Serialize;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::profile::{ProfileStore, QueryProfile};
use super::query_tracing::{SpanScope, parent_context, trace_identity};
pub(super) use crate::contract::QueryStatus;
use crate::contract::{
    CachePopulation, CacheRejectionReason, CacheStatus, DeliveryChannel, DeliveryStatus,
    QueryClient, QueryProgress, WorkloadCounters,
};

const ACTIVE_DISPLAY_LIMIT: usize = 128;
const EVENT_CAPACITY: usize = 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(75);
const SQL_DETAIL_LIMIT: usize = 64 * 1024;

/// Retention policy for fully settled query inspector entries.
#[derive(Clone, Copy)]
pub struct HistoryConfig {
    /// Maximum completed entries retained alongside all active entries.
    pub capacity: usize,
    /// Optional time to retain entries after delivery finishes.
    pub ttl: Option<Duration>,
}

impl Default for HistoryConfig {
    fn default() -> Self {
        Self {
            capacity: 128,
            ttl: Some(Duration::from_secs(3600)),
        }
    }
}

#[derive(Serialize)]
struct HistoryLoad {
    capacity: usize,
    ttl_seconds: Option<u64>,
    retained_completed: usize,
}

struct HistoryEntry {
    id: String,
    completed_at: Instant,
    query: Arc<Mutex<QueryActivity>>,
}

struct QueryInput {
    sql: String,
    truncated: bool,
    client: QueryClient,
    cancellation: CancellationToken,
    profile: Arc<ProfileStore>,
    trace_id: Option<String>,
    trace_sampled: bool,
}

#[derive(Serialize)]
pub struct QueryDetail {
    query: QueryActivity,
    sql: String,
    sql_truncated: bool,
    client: QueryClient,
    profile: Option<QueryProfile>,
    trace_id: Option<String>,
    trace_sampled: bool,
}

impl QueryStatus {
    fn terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::Rejected
        )
    }
}

impl DeliveryStatus {
    fn active(self) -> bool {
        matches!(self, Self::Pending | Self::AwaitingCursor | Self::Streaming)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotPhase {
    Planning,
    Execution,
    CursorWait,
    DeliveryWait,
}

impl SlotPhase {
    pub const ALL: [Self; 4] = [
        Self::Planning,
        Self::Execution,
        Self::CursorWait,
        Self::DeliveryWait,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::Planning => "planning",
            Self::Execution => "execution",
            Self::CursorWait => "cursor_wait",
            Self::DeliveryWait => "delivery_wait",
        }
    }
}

#[derive(Clone, Default)]
struct SlotClock {
    phase: Option<(SlotPhase, Instant)>,
    elapsed: [Duration; SlotPhase::ALL.len()],
}

impl SlotClock {
    fn set_phase(&mut self, phase: Option<SlotPhase>) {
        if self.phase.map(|(current, _)| current) == phase {
            return;
        }
        let now = Instant::now();
        if let Some((current, since)) = self.phase {
            self.elapsed[current as usize] += now.duration_since(since);
        }
        self.phase = phase.map(|phase| (phase, now));
    }

    fn snapshot(&self) -> SlotTiming {
        let mut elapsed = self.elapsed;
        if let Some((phase, since)) = self.phase {
            elapsed[phase as usize] += since.elapsed();
        }
        SlotTiming {
            phase: self.phase.map(|(phase, _)| phase),
            planning_ms: elapsed[SlotPhase::Planning as usize].as_millis() as u64,
            execution_ms: elapsed[SlotPhase::Execution as usize].as_millis() as u64,
            cursor_wait_ms: elapsed[SlotPhase::CursorWait as usize].as_millis() as u64,
            delivery_wait_ms: elapsed[SlotPhase::DeliveryWait as usize].as_millis() as u64,
        }
    }
}

#[derive(Clone, Serialize)]
struct SlotTiming {
    phase: Option<SlotPhase>,
    planning_ms: u64,
    execution_ms: u64,
    cursor_wait_ms: u64,
    delivery_wait_ms: u64,
}

#[derive(Clone, Serialize)]
pub struct QueryActivity {
    id: String,
    backend_uuid: Uuid,
    transport: &'static str,
    metadata_only: bool,
    cache_hit: bool,
    cache: CachePopulation,
    catalog: String,
    database: String,
    status: QueryStatus,
    engine_id: Option<usize>,
    engine_uuid: Option<Uuid>,
    received_at_ms: u64,
    updated_at_ms: u64,
    queue_ms: Option<u64>,
    duration_ms: Option<u64>,
    stop_reason: Option<&'static str>,
    slot: Option<SlotTiming>,
    rows: u64,
    batches: u64,
    delivered_rows: u64,
    delivered_batches: u64,
    delivery_channel: Option<DeliveryChannel>,
    delivery_status: DeliveryStatus,
    delivery_finished_at_ms: Option<u64>,
    #[serde(skip)]
    finalized: bool,
    #[serde(skip)]
    input: Option<Arc<QueryInput>>,
    #[serde(skip)]
    slot_clock: SlotClock,
}

impl QueryActivity {
    fn public(&self) -> Self {
        let mut activity = self.clone();
        activity.input = None;
        activity.slot = self.engine_id.map(|_| self.slot_clock.snapshot());
        activity
    }
}

#[derive(Serialize)]
pub struct ActivitySnapshot {
    submitted: u64,
    admitted: u64,
    completed: u64,
    failed: u64,
    cancelled: u64,
    rejected: u64,
    rows: u64,
    batches: u64,
    recent: Vec<QueryActivity>,
    active: Vec<QueryActivity>,
    history: HistoryLoad,
    delivery: Vec<DeliverySnapshot>,
    abandoned_cursors: u64,
}

#[derive(Default)]
struct DeliveryCounter {
    rows: AtomicU64,
    batches: AtomicU64,
    completed: AtomicU64,
    interrupted: AtomicU64,
}

#[derive(Serialize)]
struct DeliverySnapshot {
    channel: DeliveryChannel,
    rows: u64,
    batches: u64,
    completed: u64,
    interrupted: u64,
}

#[derive(Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FlowEvent {
    State {
        query: QueryActivity,
    },
    Batch {
        query: QueryActivity,
        rows: u64,
        batches: u64,
    },
    Delivery {
        query: QueryActivity,
        channel: DeliveryChannel,
        rows: u64,
        batches: u64,
    },
}

pub struct ActivityLog {
    submitted: AtomicU64,
    admitted: AtomicU64,
    completed: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
    rejected: AtomicU64,
    rows: AtomicU64,
    batches: AtomicU64,
    query_mix: [AtomicU64; 32],
    recent: Mutex<VecDeque<HistoryEntry>>,
    history: HistoryConfig,
    active: Mutex<HashMap<String, Weak<Mutex<QueryActivity>>>>,
    delivery: [DeliveryCounter; 4],
    abandoned_cursors: AtomicU64,
    delivery_outcomes: opentelemetry::metrics::Counter<u64>,
    events: broadcast::Sender<FlowEvent>,
}

impl ActivityLog {
    pub fn new(history: HistoryConfig) -> Self {
        let (events, _) = broadcast::channel(EVENT_CAPACITY);
        Self {
            submitted: AtomicU64::default(),
            admitted: AtomicU64::default(),
            completed: AtomicU64::default(),
            failed: AtomicU64::default(),
            cancelled: AtomicU64::default(),
            rejected: AtomicU64::default(),
            rows: AtomicU64::default(),
            batches: AtomicU64::default(),
            query_mix: Default::default(),
            recent: Mutex::default(),
            history,
            active: Mutex::default(),
            delivery: Default::default(),
            abandoned_cursors: AtomicU64::default(),
            delivery_outcomes: opentelemetry::global::meter("probe")
                .u64_counter("probe.query.delivery.streams")
                .build(),
            events,
        }
    }
}

// Progress events are coalesced per query. Counters are still updated for every
// batch, and final progress is flushed even when a query finishes in milliseconds.
#[derive(Default)]
struct Progress {
    rows: u64,
    batches: u64,
    last_event: Option<Instant>,
}

impl Progress {
    fn record(&mut self, rows: u64, batches: u64) -> bool {
        self.rows += rows;
        self.batches += batches;
        self.last_event
            .is_none_or(|last| last.elapsed() >= PROGRESS_INTERVAL)
    }

    fn take(&mut self) -> Option<(u64, u64)> {
        if self.batches == 0 {
            return None;
        }
        self.last_event = Some(Instant::now());
        Some((
            std::mem::take(&mut self.rows),
            std::mem::take(&mut self.batches),
        ))
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl ActivityLog {
    pub fn workload_counters(&self) -> WorkloadCounters {
        WorkloadCounters {
            submitted: self.submitted.load(Ordering::Relaxed),
            admitted: self.admitted.load(Ordering::Relaxed),
            completed: self.completed.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            cancelled: self.cancelled.load(Ordering::Relaxed),
            rows: self.rows.load(Ordering::Relaxed),
            batches: self.batches.load(Ordering::Relaxed),
            query_mix: std::array::from_fn(|index| self.query_mix[index].load(Ordering::Relaxed)),
            ..Default::default()
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<FlowEvent> {
        self.events.subscribe()
    }

    fn publish(&self, event: impl FnOnce() -> FlowEvent) {
        if self.events.receiver_count() > 0 {
            let _ = self.events.send(event());
        }
    }

    fn state(&self, entry: &QueryActivity) {
        self.publish(|| FlowEvent::State {
            query: entry.public(),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub fn begin(
        self: &Arc<Self>,
        backend_uuid: Uuid,
        transport: &'static str,
        catalog: &str,
        database: &str,
        sql: &str,
        mut client: QueryClient,
        cache: CachePopulation,
    ) -> QueryTrace {
        let now = now_ms();
        let cache_hit = cache.status == CacheStatus::Hit;
        let metadata_only = transport.ends_with("_schema");
        if !metadata_only && !cache_hit {
            let bucket = crate::contract::stable_fingerprint(&[catalog, database, sql.trim()])
                as usize
                % self.query_mix.len();
            self.query_mix[bucket].fetch_add(1, Ordering::Relaxed);
        }
        let id = Uuid::new_v4().to_string();
        let span_name = match transport {
            "flight_schema" => "probe.flight.schema",
            "graphql_schema" | "graphql_subscription_schema" => "probe.graphql.schema",
            "http_schema" => "probe.http.schema",
            _ => "probe.query",
        };
        let telemetry = Arc::new(SpanScope::new(
            &parent_context(&client),
            span_name,
            [
                KeyValue::new("probe.query.id", id.clone()),
                KeyValue::new("probe.backend.uuid", backend_uuid.to_string()),
                KeyValue::new("probe.transport", transport),
                KeyValue::new("probe.query.cache_hit", cache_hit),
                KeyValue::new(
                    "probe.catalog",
                    catalog.chars().take(128).collect::<String>(),
                ),
                KeyValue::new(
                    "probe.database",
                    database.chars().take(128).collect::<String>(),
                ),
            ],
        ));
        let (trace_id, trace_sampled) = trace_identity(&telemetry.context());
        client.traceparent = None;
        client.tracestate = None;
        let sql_end = sql.floor_char_boundary(SQL_DETAIL_LIMIT.min(sql.len()));
        let entry = Arc::new(Mutex::new(QueryActivity {
            id: id.clone(),
            backend_uuid,
            transport: transport.strip_suffix("_schema").unwrap_or(transport),
            metadata_only,
            cache_hit,
            cache,
            catalog: catalog.chars().take(128).collect(),
            database: database.chars().take(128).collect(),
            status: QueryStatus::Received,
            engine_id: None,
            engine_uuid: None,
            received_at_ms: now,
            updated_at_ms: now,
            queue_ms: None,
            duration_ms: None,
            stop_reason: None,
            slot: None,
            rows: 0,
            batches: 0,
            delivered_rows: 0,
            delivered_batches: 0,
            delivery_channel: None,
            delivery_status: DeliveryStatus::NotStarted,
            delivery_finished_at_ms: None,
            finalized: false,
            input: Some(Arc::new(QueryInput {
                sql: sql[..sql_end].to_owned(),
                truncated: sql_end < sql.len(),
                client,
                cancellation: CancellationToken::new(),
                profile: Arc::new(ProfileStore::default()),
                trace_id,
                trace_sampled,
            })),
            slot_clock: SlotClock::default(),
        }));
        self.active
            .lock()
            .unwrap()
            .insert(id, Arc::downgrade(&entry));
        if !metadata_only && !cache_hit {
            self.submitted.fetch_add(1, Ordering::Relaxed);
        }
        self.state(&entry.lock().unwrap());
        QueryTrace {
            log: self.clone(),
            entry,
            telemetry,
            started: Instant::now(),
            finished: false,
            progress: Progress::default(),
        }
    }

    pub fn begin_cached(
        self: &Arc<Self>,
        backend_uuid: Uuid,
        call: crate::contract::QueryCall,
    ) -> QueryTrace {
        let mut cache = CachePopulation::requested(call.request.cache);
        cache.status = CacheStatus::Hit;
        self.begin(
            backend_uuid,
            call.origin.as_str(),
            &call.request.catalog,
            &call.request.database,
            &call.request.sql,
            call.client,
            cache,
        )
    }

    pub fn expire_history(&self) {
        self.expire_locked(&mut self.recent.lock().unwrap());
    }

    fn expire_locked(&self, recent: &mut VecDeque<HistoryEntry>) {
        if let Some(ttl) = self.history.ttl {
            while recent
                .back()
                .is_some_and(|entry| entry.completed_at.elapsed() >= ttl)
            {
                recent.pop_back();
            }
        }
    }

    fn retain_completed(&self, id: String, query: Arc<Mutex<QueryActivity>>) {
        if self.history.capacity == 0 {
            return;
        }
        let mut recent = self.recent.lock().unwrap();
        self.expire_locked(&mut recent);
        recent.push_front(HistoryEntry {
            id,
            completed_at: Instant::now(),
            query,
        });
        recent.truncate(self.history.capacity);
    }

    // The caller holds the entry lock. Execution, delivery, and cache capture
    // can settle independently. Start history TTL only after all three have
    // settled, and retain the terminal record exactly once.
    fn finalize_if_done(&self, entry: &mut QueryActivity, query: &Arc<Mutex<QueryActivity>>) {
        if entry.finalized
            || !entry.status.terminal()
            || entry.delivery_status.active()
            || entry.cache.status == CacheStatus::Pending
        {
            return;
        }
        entry.finalized = true;
        self.retain_completed(entry.id.clone(), query.clone());
        self.active.lock().unwrap().remove(&entry.id);
    }

    pub fn snapshot(&self) -> ActivitySnapshot {
        let history_entries: Vec<_> = {
            let mut recent = self.recent.lock().unwrap();
            self.expire_locked(&mut recent);
            recent.iter().map(|entry| entry.query.clone()).collect()
        };
        let active_entries: Vec<_> = self
            .active
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .take(ACTIVE_DISPLAY_LIMIT)
            .collect();
        let mut active: Vec<_> = active_entries
            .iter()
            .map(|entry| entry.lock().unwrap().public())
            .collect();
        active.retain(|entry| !entry.finalized);
        active.sort_by_key(|entry| entry.received_at_ms);
        let mut recent: Vec<_> = history_entries
            .iter()
            .map(|entry| entry.lock().unwrap().public())
            .collect();
        recent.extend(active.iter().cloned());
        recent.sort_by_key(|entry| std::cmp::Reverse(entry.received_at_ms));
        ActivitySnapshot {
            submitted: self.submitted.load(Ordering::Relaxed),
            admitted: self.admitted.load(Ordering::Relaxed),
            completed: self.completed.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            cancelled: self.cancelled.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            rows: self.rows.load(Ordering::Relaxed),
            batches: self.batches.load(Ordering::Relaxed),
            recent,
            active,
            history: HistoryLoad {
                capacity: self.history.capacity,
                ttl_seconds: self.history.ttl.map(|ttl| ttl.as_secs()),
                retained_completed: history_entries.len(),
            },
            abandoned_cursors: self.abandoned_cursors.load(Ordering::Relaxed),
            delivery: DeliveryChannel::ALL
                .iter()
                .map(|&channel| {
                    let counter = &self.delivery[channel as usize];
                    DeliverySnapshot {
                        channel,
                        rows: counter.rows.load(Ordering::Relaxed),
                        batches: counter.batches.load(Ordering::Relaxed),
                        completed: counter.completed.load(Ordering::Relaxed),
                        interrupted: counter.interrupted.load(Ordering::Relaxed),
                    }
                })
                .collect(),
        }
    }

    fn query_entry(&self, id: &str) -> Option<Arc<Mutex<QueryActivity>>> {
        let active = self.active.lock().unwrap().get(id).and_then(Weak::upgrade);
        active.or_else(|| {
            let mut recent = self.recent.lock().unwrap();
            self.expire_locked(&mut recent);
            recent
                .iter()
                .find(|entry| entry.id == id)
                .map(|entry| entry.query.clone())
        })
    }

    pub fn status(&self, id: &str) -> Option<QueryProgress> {
        let entry = self.query_entry(id)?;
        let query = entry.lock().unwrap();
        Some(QueryProgress {
            query_id: query.id.clone(),
            status: query.status,
            delivery_status: query.delivery_status,
            cache: query.cache,
        })
    }

    pub fn detail(&self, id: &str) -> Option<QueryDetail> {
        let entry = self.query_entry(id)?;
        let query = entry.lock().unwrap().clone();
        let input = query.input.clone()?;
        Some(QueryDetail {
            query: query.public(),
            sql: input.sql.clone(),
            sql_truncated: input.truncated,
            client: input.client.clone(),
            profile: input.profile.snapshot(),
            trace_id: input.trace_id.clone(),
            trace_sampled: input.trace_sampled,
        })
    }

    pub fn cancel(&self, id: &str) -> bool {
        let active = self.active.lock().unwrap().get(id).and_then(Weak::upgrade);
        let Some(entry) = active else {
            return false;
        };
        let entry = entry.lock().unwrap();
        if entry.finalized || (entry.status.terminal() && !entry.delivery_status.active()) {
            return false;
        }
        if let Some(input) = &entry.input {
            input.cancellation.cancel();
            return true;
        }
        false
    }

    pub fn slot_counts(&self, engine_count: usize) -> Vec<[u64; SlotPhase::ALL.len()]> {
        let entries: Vec<_> = self
            .active
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        let mut counts = vec![[0; SlotPhase::ALL.len()]; engine_count];
        for entry in entries {
            let entry = entry.lock().unwrap();
            if let (Some(engine), Some((phase, _))) = (entry.engine_id, entry.slot_clock.phase) {
                counts[engine][phase as usize] += 1;
            }
        }
        counts
    }
}

pub struct QueryTrace {
    log: Arc<ActivityLog>,
    entry: Arc<Mutex<QueryActivity>>,
    telemetry: Arc<SpanScope>,
    started: Instant,
    finished: bool,
    progress: Progress,
}

impl QueryTrace {
    pub fn context(&self) -> Context {
        self.telemetry.context()
    }

    pub fn id(&self) -> String {
        self.entry.lock().unwrap().id.clone()
    }

    pub fn cache_population(&self) -> CachePopulation {
        self.entry.lock().unwrap().cache
    }

    pub fn cancellation(&self) -> CancellationToken {
        self.entry
            .lock()
            .unwrap()
            .input
            .as_ref()
            .expect("active query input")
            .cancellation
            .clone()
    }

    pub fn profile(&self) -> Arc<ProfileStore> {
        self.entry
            .lock()
            .unwrap()
            .input
            .as_ref()
            .expect("active query input")
            .profile
            .clone()
    }

    pub fn admission_key(&self) -> String {
        self.entry
            .lock()
            .unwrap()
            .input
            .as_ref()
            .expect("active query input")
            .client
            .admission_key()
    }

    pub fn delivery_trace(&self) -> DeliveryTrace {
        let mut entry = self.entry.lock().unwrap();
        entry.delivery_status = DeliveryStatus::Pending;
        entry.updated_at_ms = now_ms();
        self.log.state(&entry);
        drop(entry);
        DeliveryTrace {
            log: self.log.clone(),
            entry: self.entry.clone(),
            telemetry: self.telemetry.clone(),
            span: None,
            channel: None,
            progress: Progress::default(),
            finished: false,
        }
    }

    pub fn status(&self, status: QueryStatus) {
        let mut entry = self.entry.lock().unwrap();
        entry.status = status;
        entry.updated_at_ms = now_ms();
        self.log.state(&entry);
    }

    pub fn assign(&self, engine_id: usize, engine_uuid: Uuid) {
        self.telemetry
            .attribute(KeyValue::new("probe.engine.id", engine_id as i64));
        self.telemetry
            .attribute(KeyValue::new("probe.engine.uuid", engine_uuid.to_string()));
        let mut entry = self.entry.lock().unwrap();
        entry.engine_id = Some(engine_id);
        entry.engine_uuid = Some(engine_uuid);
        entry.queue_ms = Some(self.started.elapsed().as_millis() as u64);
        entry.status = QueryStatus::Planning;
        entry.slot_clock.set_phase(Some(SlotPhase::Planning));
        entry.updated_at_ms = now_ms();
        if !entry.metadata_only {
            self.log.admitted.fetch_add(1, Ordering::Relaxed);
        }
        self.log.state(&entry);
    }

    pub fn slot_phase(&self, phase: SlotPhase) {
        self.entry.lock().unwrap().slot_clock.set_phase(Some(phase));
    }

    pub fn batch(&mut self, rows: u64) {
        let mut entry = self.entry.lock().unwrap();
        entry.rows += rows;
        entry.batches += 1;
        entry.updated_at_ms = now_ms();
        if !entry.cache_hit {
            self.log.rows.fetch_add(rows, Ordering::Relaxed);
            self.log.batches.fetch_add(1, Ordering::Relaxed);
        }
        if self.progress.record(rows, 1)
            && let Some((rows, batches)) = self.progress.take()
        {
            self.log.publish(|| FlowEvent::Batch {
                query: entry.public(),
                rows,
                batches,
            });
        }
    }

    pub fn finish(&mut self, status: QueryStatus) {
        self.finish_with_reason(status, None);
    }

    pub fn finish_with_reason(
        &mut self,
        status: QueryStatus,
        reason: Option<&'static str>,
    ) -> [Duration; SlotPhase::ALL.len()] {
        if self.finished {
            return self.entry.lock().unwrap().slot_clock.elapsed;
        }
        let outcome = match status {
            QueryStatus::Completed => "completed",
            QueryStatus::Failed => "failed",
            QueryStatus::Rejected => "rejected",
            _ => "cancelled",
        };
        self.telemetry
            .outcome(outcome, !matches!(status, QueryStatus::Completed));
        if let Some(reason) = reason {
            self.telemetry
                .attribute(KeyValue::new("probe.stop_reason", reason));
        }
        let counter = match status {
            QueryStatus::Completed => &self.log.completed,
            QueryStatus::Failed => &self.log.failed,
            QueryStatus::Rejected => &self.log.rejected,
            _ => &self.log.cancelled,
        };
        let mut entry = self.entry.lock().unwrap();
        if status != QueryStatus::Completed {
            entry.cache.reject(if status == QueryStatus::Cancelled {
                CacheRejectionReason::Cancelled
            } else {
                CacheRejectionReason::QueryFailed
            });
        }
        if !entry.metadata_only && !entry.cache_hit {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        if let Some((rows, batches)) = self.progress.take() {
            self.log.publish(|| FlowEvent::Batch {
                query: entry.public(),
                rows,
                batches,
            });
        }
        entry.slot_clock.set_phase(None);
        entry.status = status;
        entry.stop_reason = reason;
        entry.updated_at_ms = now_ms();
        entry.duration_ms = Some(self.started.elapsed().as_millis() as u64);
        self.telemetry.attribute(KeyValue::new(
            "probe.rows",
            entry.rows.min(i64::MAX as u64) as i64,
        ));
        self.telemetry.attribute(KeyValue::new(
            "probe.batches",
            entry.batches.min(i64::MAX as u64) as i64,
        ));
        self.finished = true;
        self.log.state(&entry);
        let elapsed = entry.slot_clock.elapsed;
        self.log.finalize_if_done(&mut entry, &self.entry);
        elapsed
    }
}

// Delivery follows the actual consuming endpoint. A cursor created via one
// transport may be claimed through another, even after preview execution ends.
pub struct DeliveryTrace {
    log: Arc<ActivityLog>,
    entry: Arc<Mutex<QueryActivity>>,
    telemetry: Arc<SpanScope>,
    span: Option<SpanScope>,
    channel: Option<DeliveryChannel>,
    progress: Progress,
    finished: bool,
}

// Population follows the consumer-owned capture, which may settle after the
// engine has reached EOF. Its guard prevents abandoned or interrupted captures
// from leaving a permanently pending status in the retained query history.
pub(super) struct CacheTrace {
    log: Arc<ActivityLog>,
    entry: Arc<Mutex<QueryActivity>>,
}

impl CacheTrace {
    pub fn pending(&self) -> bool {
        self.entry.lock().unwrap().cache.status == CacheStatus::Pending
    }

    pub fn finish(&self, result: Result<(), CacheRejectionReason>) {
        let mut entry = self.entry.lock().unwrap();
        if entry.cache.status != CacheStatus::Pending {
            return;
        }
        match result {
            Ok(()) => entry.cache.status = CacheStatus::Stored,
            Err(reason) => entry.cache.reject(reason),
        }
        entry.updated_at_ms = now_ms();
        self.log.state(&entry);
        self.log.finalize_if_done(&mut entry, &self.entry);
    }
}

impl Drop for CacheTrace {
    fn drop(&mut self) {
        let cancelled = self
            .entry
            .lock()
            .unwrap()
            .input
            .as_ref()
            .is_some_and(|input| input.cancellation.is_cancelled());
        self.finish(Err(if cancelled {
            CacheRejectionReason::Cancelled
        } else {
            CacheRejectionReason::IncompleteResult
        }));
    }
}

impl DeliveryTrace {
    pub fn cache_population(&self) -> CachePopulation {
        self.entry.lock().unwrap().cache
    }

    pub(super) fn cache_trace(&self) -> Option<CacheTrace> {
        (self.cache_population().status == CacheStatus::Pending).then(|| CacheTrace {
            log: self.log.clone(),
            entry: self.entry.clone(),
        })
    }
    pub fn begin(&mut self, channel: DeliveryChannel) {
        if self.finished {
            return;
        }
        if self.span.is_none() {
            self.span = Some(SpanScope::new(
                &self.telemetry.context(),
                "probe.query.delivery",
                [KeyValue::new("probe.transport", channel.as_str())],
            ));
        }
        if self.channel != Some(channel) {
            self.channel = Some(channel);
            let mut entry = self.entry.lock().unwrap();
            entry.delivery_status = DeliveryStatus::Streaming;
            entry.delivery_channel = Some(channel);
            entry.updated_at_ms = now_ms();
            self.log.state(&entry);
        }
    }

    pub fn finish(&mut self, channel: DeliveryChannel) {
        self.begin(channel);
        self.flush();
        self.record_outcome(true);
    }

    fn record_outcome(&mut self, completed: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        let mut entry = self.entry.lock().unwrap();
        let completed = completed
            && entry
                .input
                .as_ref()
                .is_none_or(|input| !input.cancellation.is_cancelled());
        let abandoned = matches!(entry.delivery_status, DeliveryStatus::AwaitingCursor)
            && self.channel.is_none();
        let outcome = if completed {
            "completed"
        } else if abandoned {
            "abandoned"
        } else {
            "interrupted"
        };
        entry.delivery_status = if completed {
            DeliveryStatus::Completed
        } else if abandoned {
            DeliveryStatus::Abandoned
        } else {
            DeliveryStatus::Interrupted
        };
        entry.delivery_finished_at_ms = Some(now_ms());
        entry.updated_at_ms = now_ms();
        self.telemetry
            .attribute(KeyValue::new("probe.delivery.outcome", outcome));
        if !completed {
            self.telemetry.error_status(outcome);
        }
        if abandoned {
            self.log.abandoned_cursors.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(mut span) = self.span.take() {
            span.attribute(KeyValue::new(
                "probe.rows",
                entry.delivered_rows.min(i64::MAX as u64) as i64,
            ));
            span.attribute(KeyValue::new(
                "probe.batches",
                entry.delivered_batches.min(i64::MAX as u64) as i64,
            ));
            span.finish(outcome, !completed);
        }
        if let Some(channel) = self.channel {
            let counter = &self.log.delivery[channel as usize];
            if completed {
                counter.completed.fetch_add(1, Ordering::Relaxed);
            } else {
                counter.interrupted.fetch_add(1, Ordering::Relaxed);
            }
            self.log.delivery_outcomes.add(
                1,
                &[
                    KeyValue::new("transport", channel.as_str()),
                    KeyValue::new("outcome", outcome),
                ],
            );
        } else if abandoned {
            self.log.delivery_outcomes.add(
                1,
                &[
                    KeyValue::new("transport", entry.transport),
                    KeyValue::new("outcome", outcome),
                ],
            );
        };
        self.log.state(&entry);
        self.log.finalize_if_done(&mut entry, &self.entry);
    }
    pub fn mark_cursor(&self, waiting: bool) {
        let mut entry = self.entry.lock().unwrap();
        if self.finished {
            return;
        }
        entry.delivery_status = if waiting {
            DeliveryStatus::AwaitingCursor
        } else {
            DeliveryStatus::Pending
        };
        if matches!(
            entry.status,
            QueryStatus::Streaming | QueryStatus::AwaitingCursor
        ) {
            entry.status = if waiting {
                QueryStatus::AwaitingCursor
            } else {
                QueryStatus::Streaming
            };
            entry.slot_clock.set_phase(Some(if waiting {
                SlotPhase::CursorWait
            } else {
                SlotPhase::DeliveryWait
            }));
        }
        entry.updated_at_ms = now_ms();
        self.log.state(&entry);
    }

    pub fn record(&mut self, channel: DeliveryChannel, rows: u64, batches: u64) {
        if self.finished || batches == 0 {
            return;
        }
        if self.channel != Some(channel) {
            self.flush();
            self.begin(channel);
            self.progress = Progress::default();
        }
        let counter = &self.log.delivery[channel as usize];
        counter.rows.fetch_add(rows, Ordering::Relaxed);
        counter.batches.fetch_add(batches, Ordering::Relaxed);
        {
            let mut entry = self.entry.lock().unwrap();
            entry.delivered_rows += rows;
            entry.delivered_batches += batches;
            entry.delivery_channel = Some(channel);
            entry.updated_at_ms = now_ms();
        }
        if self.progress.record(rows, batches) {
            self.flush();
        }
    }

    pub fn flush(&mut self) {
        if let (Some(channel), Some((rows, batches))) = (self.channel, self.progress.take()) {
            self.log.publish(|| FlowEvent::Delivery {
                query: self.entry.lock().unwrap().public(),
                channel,
                rows,
                batches,
            });
        }
    }
}

impl Drop for DeliveryTrace {
    fn drop(&mut self) {
        self.flush();
        self.record_outcome(false);
    }
}

impl Drop for QueryTrace {
    fn drop(&mut self) {
        if !self.finished {
            let reason = self
                .cancellation()
                .is_cancelled()
                .then_some("user_cancelled");
            self.finish_with_reason(QueryStatus::Cancelled, reason);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_query_retains_pending_population_until_it_settles() {
        let log = Arc::new(ActivityLog::new(HistoryConfig::default()));
        let mut query = log.begin(
            Uuid::new_v4(),
            "http",
            "local",
            "public",
            "select 1",
            QueryClient::default(),
            CachePopulation::requested(crate::contract::QueryCacheOptions {
                ttl_seconds: Some(300),
                bypass: false,
            }),
        );
        let mut delivery = query.delivery_trace();
        let capture = delivery.cache_trace().unwrap();
        query.finish(QueryStatus::Completed);
        delivery.finish(DeliveryChannel::Http);
        assert_eq!(
            log.status(&query.id()).unwrap().cache.status,
            CacheStatus::Pending
        );
        assert_eq!(log.snapshot().history.retained_completed, 0);
        capture.finish(Ok(()));
        drop(capture);
        let status = log.status(&query.id()).unwrap();
        assert_eq!(status.status, QueryStatus::Completed);
        assert_eq!(status.cache.status, CacheStatus::Stored);
        assert_eq!(log.snapshot().history.retained_completed, 1);
    }

    #[tokio::test]
    async fn history_limits_completed_entries_independently_of_active_queries() {
        let log = Arc::new(ActivityLog::new(HistoryConfig {
            capacity: 1,
            ttl: Some(Duration::from_millis(25)),
        }));
        let begin = || {
            log.begin(
                Uuid::new_v4(),
                "http",
                "local",
                "public",
                "select 1",
                QueryClient::default(),
                CachePopulation::default(),
            )
        };
        let mut active = begin();
        let mut first = begin();
        first.finish(QueryStatus::Completed);
        assert!(log.detail(&first.id()).is_some());
        let mut second = begin();
        second.finish(QueryStatus::Completed);
        assert!(log.detail(&first.id()).is_none());
        assert!(log.detail(&second.id()).is_some());
        assert_eq!(log.snapshot().history.retained_completed, 1);
        tokio::time::sleep(Duration::from_millis(30)).await;
        log.expire_history();
        assert!(log.detail(&second.id()).is_none());
        assert!(log.detail(&active.id()).is_some());
        assert_eq!(log.snapshot().completed, 2);
        active.finish(QueryStatus::Completed);
        assert!(log.detail(&active.id()).is_some());
    }

    #[test]
    fn zero_history_capacity_keeps_active_queries_only() {
        let log = Arc::new(ActivityLog::new(HistoryConfig {
            capacity: 0,
            ttl: None,
        }));
        let mut query = log.begin(
            Uuid::new_v4(),
            "http",
            "local",
            "public",
            "select 1",
            QueryClient::default(),
            CachePopulation::default(),
        );
        assert!(log.detail(&query.id()).is_some());
        query.finish(QueryStatus::Completed);
        assert!(log.detail(&query.id()).is_none());
        assert_eq!(log.snapshot().completed, 1);
    }

    #[test]
    fn completed_execution_retains_unclaimed_cursor_until_delivery_ends() {
        let log = Arc::new(ActivityLog::new(HistoryConfig {
            capacity: 0,
            ttl: None,
        }));
        let mut query = log.begin(
            Uuid::new_v4(),
            "http",
            "local",
            "public",
            "select 1",
            QueryClient::default(),
            CachePopulation::default(),
        );
        let delivery = query.delivery_trace();
        delivery.mark_cursor(true);
        query.finish(QueryStatus::Completed);
        let detail = log.detail(&query.id()).unwrap();
        assert_eq!(detail.query.status, QueryStatus::Completed);
        assert_eq!(detail.query.delivery_status, DeliveryStatus::AwaitingCursor);
        assert_eq!(log.snapshot().active.len(), 1);
        assert!(log.cancel(&query.id()));
        drop(delivery);
        assert!(log.detail(&query.id()).is_none());
        assert_eq!(log.snapshot().active.len(), 0);
        assert_eq!(log.snapshot().abandoned_cursors, 1);
    }

    #[tokio::test]
    async fn history_ttl_starts_after_delivery_and_finalizes_once() {
        let log = Arc::new(ActivityLog::new(HistoryConfig {
            capacity: 4,
            ttl: Some(Duration::from_millis(25)),
        }));
        let begin = || {
            log.begin(
                Uuid::new_v4(),
                "http",
                "local",
                "public",
                "select 1",
                QueryClient::default(),
                CachePopulation::default(),
            )
        };
        let mut query = begin();
        let mut delivery = query.delivery_trace();
        query.finish(QueryStatus::Completed);
        tokio::time::sleep(Duration::from_millis(35)).await;
        assert!(log.detail(&query.id()).is_some());
        delivery.finish(DeliveryChannel::Http);
        drop(delivery);
        assert_eq!(log.snapshot().history.retained_completed, 1);
        assert_eq!(
            log.detail(&query.id()).unwrap().query.delivery_status,
            DeliveryStatus::Completed
        );
        let mut other = begin();
        let mut delivery = other.delivery_trace();
        delivery.finish(DeliveryChannel::Http);
        assert!(log.detail(&other.id()).is_some());
        other.finish(QueryStatus::Completed);
        assert_eq!(log.snapshot().history.retained_completed, 2);
    }
}
