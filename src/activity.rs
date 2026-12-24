use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use tokio::sync::broadcast;
use uuid::Uuid;

const HISTORY_LIMIT: usize = 128;
const EVENT_CAPACITY: usize = 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(75);
const SQL_DETAIL_LIMIT: usize = 64 * 1024;

#[derive(Clone, Default, Serialize)]
pub struct QueryClient {
    remote_addr: Option<String>,
    client_id: Option<String>,
    user_agent: Option<String>,
}

impl QueryClient {
    pub fn new(
        remote_addr: Option<SocketAddr>,
        client_id: Option<&str>,
        user_agent: Option<&str>,
    ) -> Self {
        Self {
            remote_addr: remote_addr.map(|addr| addr.to_string()),
            client_id: client_id.map(|value| value.chars().take(256).collect()),
            user_agent: user_agent.map(|value| value.chars().take(512).collect()),
        }
    }
}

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

#[derive(Clone, Serialize)]
pub struct QueryActivity {
    id: String,
    transport: &'static str,
    catalog: String,
    database: String,
    status: QueryStatus,
    engine_id: Option<usize>,
    received_at_ms: u64,
    updated_at_ms: u64,
    queue_ms: Option<u64>,
    duration_ms: Option<u64>,
    rows: u64,
    batches: u64,
    delivered_rows: u64,
    delivered_batches: u64,
    delivery_channel: Option<DeliveryChannel>,
    #[serde(skip)]
    input: Option<Arc<QueryInput>>,
}

impl QueryActivity {
    fn public(&self) -> Self {
        let mut activity = self.clone();
        activity.input = None;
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

#[derive(Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryChannel {
    Http,
    Graphql,
    GraphqlSubscription,
    Flight,
}

impl DeliveryChannel {
    const ALL: [Self; 4] = [
        Self::Http,
        Self::Graphql,
        Self::GraphqlSubscription,
        Self::Flight,
    ];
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
        transport: &'static str,
        catalog: &str,
        database: &str,
        sql: &str,
        client: QueryClient,
    ) -> QueryTrace {
        let now = now_ms();
        let id = Uuid::new_v4().to_string();
        let sql_end = sql.floor_char_boundary(SQL_DETAIL_LIMIT.min(sql.len()));
        let entry = Arc::new(Mutex::new(QueryActivity {
            id: id.clone(),
            transport,
            catalog: catalog.chars().take(128).collect(),
            database: database.chars().take(128).collect(),
            status: QueryStatus::Received,
            engine_id: None,
            received_at_ms: now,
            updated_at_ms: now,
            queue_ms: None,
            duration_ms: None,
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

    pub fn assign(&self, engine_id: usize) {
        let mut entry = self.entry.lock().unwrap();
        entry.engine_id = Some(engine_id);
        entry.queue_ms = Some(self.started.elapsed().as_millis() as u64);
        entry.status = QueryStatus::Planning;
        entry.updated_at_ms = now_ms();
        self.log.admitted.fetch_add(1, Ordering::Relaxed);
        self.log.state(&entry);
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
        if self.finished {
            return;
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
        entry.status = status;
        entry.updated_at_ms = now_ms();
        entry.duration_ms = Some(self.started.elapsed().as_millis() as u64);
        self.finished = true;
        self.log.state(&entry);
        self.log.active.lock().unwrap().remove(&entry.id);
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
