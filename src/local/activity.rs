use std::{
    collections::{HashMap, VecDeque},
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::contract::{DeliveryChannel, QueryClient, WorkloadCounters};

const HISTORY_LIMIT: usize = 128;
const EVENT_CAPACITY: usize = 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(75);
const SQL_DETAIL_LIMIT: usize = 64 * 1024;

struct QueryInput {
    sql: String,
    truncated: bool,
    client: QueryClient,
}

#[derive(Serialize)]
pub struct QueryDetail {
    query: QueryActivity,
    sql: String,
    sql_truncated: bool,
    client: QueryClient,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryStatus {
    Received,
    Queued,
    Planning,
    Streaming,
    AwaitingCursor,
    Completed,
    Failed,
    Cancelled,
    Rejected,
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
    delivery: Vec<DeliverySnapshot>,
}

#[derive(Default)]
struct DeliveryCounter {
    rows: AtomicU64,
    batches: AtomicU64,
}

#[derive(Serialize)]
struct DeliverySnapshot {
    channel: DeliveryChannel,
    rows: u64,
    batches: u64,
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
    recent: Mutex<VecDeque<Arc<Mutex<QueryActivity>>>>,
    active: Mutex<HashMap<String, Weak<Mutex<QueryActivity>>>>,
    delivery: [DeliveryCounter; 4],
    events: broadcast::Sender<FlowEvent>,
}

impl Default for ActivityLog {
    fn default() -> Self {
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
            active: Mutex::default(),
            delivery: Default::default(),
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

    pub fn begin(
        self: &Arc<Self>,
        backend_uuid: Uuid,
        transport: &'static str,
        catalog: &str,
        database: &str,
        sql: &str,
        client: QueryClient,
    ) -> QueryTrace {
        let now = now_ms();
        let mut fingerprint = DefaultHasher::new();
        (catalog, database, sql).hash(&mut fingerprint);
        let bucket = fingerprint.finish() as usize % self.query_mix.len();
        self.query_mix[bucket].fetch_add(1, Ordering::Relaxed);
        let id = Uuid::new_v4().to_string();
        let sql_end = sql.floor_char_boundary(SQL_DETAIL_LIMIT.min(sql.len()));
        let entry = Arc::new(Mutex::new(QueryActivity {
            id: id.clone(),
            backend_uuid,
            transport,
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
            input: Some(Arc::new(QueryInput {
                sql: sql[..sql_end].to_owned(),
                truncated: sql_end < sql.len(),
                client,
            })),
            slot_clock: SlotClock::default(),
        }));
        let mut recent = self.recent.lock().unwrap();
        recent.push_front(entry.clone());
        recent.truncate(HISTORY_LIMIT);
        self.active
            .lock()
            .unwrap()
            .insert(id, Arc::downgrade(&entry));
        self.submitted.fetch_add(1, Ordering::Relaxed);
        self.state(&entry.lock().unwrap());
        QueryTrace {
            log: self.clone(),
            entry,
            started: Instant::now(),
            finished: false,
            progress: Progress::default(),
        }
    }

    pub fn snapshot(&self) -> ActivitySnapshot {
        let recent = self
            .recent
            .lock()
            .unwrap()
            .iter()
            .map(|entry| entry.lock().unwrap().public())
            .collect();
        let active_entries: Vec<_> = self
            .active
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .take(HISTORY_LIMIT)
            .collect();
        let mut active: Vec<_> = active_entries
            .iter()
            .map(|entry| entry.lock().unwrap().public())
            .collect();
        active.sort_by_key(|entry| entry.received_at_ms);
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
            delivery: DeliveryChannel::ALL
                .iter()
                .map(|&channel| {
                    let counter = &self.delivery[channel as usize];
                    DeliverySnapshot {
                        channel,
                        rows: counter.rows.load(Ordering::Relaxed),
                        batches: counter.batches.load(Ordering::Relaxed),
                    }
                })
                .collect(),
        }
    }

    pub fn detail(&self, id: &str) -> Option<QueryDetail> {
        let active = self.active.lock().unwrap().get(id).and_then(Weak::upgrade);
        let entry = active.or_else(|| {
            self.recent
                .lock()
                .unwrap()
                .iter()
                .find(|entry| entry.lock().unwrap().id == id)
                .cloned()
        })?;
        let query = entry.lock().unwrap().clone();
        let input = query.input.clone()?;
        Some(QueryDetail {
            query: query.public(),
            sql: input.sql.clone(),
            sql_truncated: input.truncated,
            client: input.client.clone(),
        })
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
    started: Instant,
    finished: bool,
    progress: Progress,
}

impl QueryTrace {
    pub fn id(&self) -> String {
        self.entry.lock().unwrap().id.clone()
    }

    pub fn delivery_trace(&self) -> DeliveryTrace {
        DeliveryTrace {
            log: self.log.clone(),
            entry: self.entry.clone(),
            channel: None,
            progress: Progress::default(),
        }
    }

    pub fn status(&self, status: QueryStatus) {
        let mut entry = self.entry.lock().unwrap();
        entry.status = status;
        entry.updated_at_ms = now_ms();
        self.log.state(&entry);
    }

    pub fn assign(&self, engine_id: usize, engine_uuid: Uuid) {
        let mut entry = self.entry.lock().unwrap();
        entry.engine_id = Some(engine_id);
        entry.engine_uuid = Some(engine_uuid);
        entry.queue_ms = Some(self.started.elapsed().as_millis() as u64);
        entry.status = QueryStatus::Planning;
        entry.slot_clock.set_phase(Some(SlotPhase::Planning));
        entry.updated_at_ms = now_ms();
        self.log.admitted.fetch_add(1, Ordering::Relaxed);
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
        self.log.rows.fetch_add(rows, Ordering::Relaxed);
        self.log.batches.fetch_add(1, Ordering::Relaxed);
        if self.progress.record(rows, 1) {
            if let Some((rows, batches)) = self.progress.take() {
                self.log.publish(|| FlowEvent::Batch {
                    query: entry.public(),
                    rows,
                    batches,
                });
            }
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
        let counter = match status {
            QueryStatus::Completed => &self.log.completed,
            QueryStatus::Failed => &self.log.failed,
            QueryStatus::Rejected => &self.log.rejected,
            _ => &self.log.cancelled,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        let mut entry = self.entry.lock().unwrap();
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
        self.finished = true;
        self.log.state(&entry);
        self.log.active.lock().unwrap().remove(&entry.id);
        entry.slot_clock.elapsed
    }
}

// Delivery follows the actual consuming endpoint. A cursor created via one
// transport may be claimed through another, even after preview execution ends.
pub struct DeliveryTrace {
    log: Arc<ActivityLog>,
    entry: Arc<Mutex<QueryActivity>>,
    channel: Option<DeliveryChannel>,
    progress: Progress,
}

impl DeliveryTrace {
    pub fn mark_cursor(&self, waiting: bool) {
        let mut entry = self.entry.lock().unwrap();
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
            entry.updated_at_ms = now_ms();
            self.log.state(&entry);
        }
    }

    pub fn record(&mut self, channel: DeliveryChannel, rows: u64, batches: u64) {
        if batches == 0 {
            return;
        }
        if self.channel != Some(channel) {
            self.flush();
            self.channel = Some(channel);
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
    }
}

impl Drop for QueryTrace {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(QueryStatus::Cancelled);
        }
    }
}
