use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use uuid::Uuid;

const HISTORY_LIMIT: usize = 128;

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
}

#[derive(Default)]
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
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl ActivityLog {
    pub fn begin(
        self: &Arc<Self>,
        transport: &'static str,
        catalog: &str,
        database: &str,
    ) -> QueryTrace {
        let now = now_ms();
        let entry = Arc::new(Mutex::new(QueryActivity {
            id: Uuid::new_v4().to_string(),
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
        }));
        let mut recent = self.recent.lock().unwrap();
        recent.push_front(entry.clone());
        recent.truncate(HISTORY_LIMIT);
        self.submitted.fetch_add(1, Ordering::Relaxed);
        QueryTrace {
            log: self.clone(),
            entry,
            started: Instant::now(),
            finished: false,
        }
    }

    pub fn snapshot(&self) -> ActivitySnapshot {
        let recent = self
            .recent
            .lock()
            .unwrap()
            .iter()
            .map(|entry| entry.lock().unwrap().clone())
            .collect();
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
        }
    }
}

pub struct QueryTrace {
    log: Arc<ActivityLog>,
    entry: Arc<Mutex<QueryActivity>>,
    started: Instant,
    finished: bool,
}

impl QueryTrace {
    pub fn id(&self) -> String {
        self.entry.lock().unwrap().id.clone()
    }

    pub fn status(&self, status: QueryStatus) {
        let mut entry = self.entry.lock().unwrap();
        entry.status = status;
        entry.updated_at_ms = now_ms();
    }

    pub fn assign(&self, engine_id: usize) {
        let mut entry = self.entry.lock().unwrap();
        entry.engine_id = Some(engine_id);
        entry.queue_ms = Some(self.started.elapsed().as_millis() as u64);
        entry.status = QueryStatus::Planning;
        entry.updated_at_ms = now_ms();
        self.log.admitted.fetch_add(1, Ordering::Relaxed);
    }

    pub fn batch(&self, rows: u64) {
        let mut entry = self.entry.lock().unwrap();
        entry.rows += rows;
        entry.batches += 1;
        entry.updated_at_ms = now_ms();
        self.log.rows.fetch_add(rows, Ordering::Relaxed);
        self.log.batches.fetch_add(1, Ordering::Relaxed);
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
        entry.status = status;
        entry.updated_at_ms = now_ms();
        entry.duration_ms = Some(self.started.elapsed().as_millis() as u64);
        self.finished = true;
    }
}

impl Drop for QueryTrace {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(QueryStatus::Cancelled);
        }
    }
}
