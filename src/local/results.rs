use std::{
    collections::{HashMap, VecDeque},
    sync::{Mutex, atomic::Ordering},
    time::{Duration, Instant},
};

use anyhow::{Result, bail};
use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use uuid::Uuid;

use crate::{
    contract::{DeliveryChannel, QueryIdentity},
    encoding::ndjson,
};

use super::engine::QueryStream;

pub struct Batches {
    schema: SchemaRef,
    buffered: VecDeque<RecordBatch>,
    buffered_bytes: u64,
    stream: QueryStream,
}

impl Batches {
    pub fn new(stream: QueryStream) -> Self {
        Self {
            schema: stream.schema(),
            buffered: VecDeque::new(),
            buffered_bytes: 0,
            stream,
        }
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub fn query_id(&self) -> &str {
        &self.stream.query_id
    }

    pub fn engine_id(&self) -> usize {
        self.stream.engine_id
    }

    pub fn engine_uuid(&self) -> Uuid {
        self.stream.engine_uuid
    }
    pub fn backend_uuid(&self) -> Uuid {
        self.stream.backend_uuid
    }
    pub fn identity(&self) -> QueryIdentity {
        QueryIdentity {
            query_id: self.query_id().to_owned(),
            engine_id: self.engine_id(),
            engine_uuid: self.engine_uuid(),
            backend_uuid: self.backend_uuid(),
        }
    }

    pub fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize) {
        self.stream.delivered(channel, rows, batches);
    }

    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        match self.buffered.pop_front() {
            Some(batch) => {
                let bytes = batch.get_array_memory_size() as u64;
                self.buffered_bytes -= bytes;
                self.stream
                    .buffered_result_bytes
                    .fetch_sub(bytes, Ordering::Relaxed);
                if let Err(error) = self.stream.check_open().await {
                    self.buffered.clear();
                    self.release_buffered_bytes();
                    return Some(Err(error));
                }
                Some(Ok(batch))
            }
            None => self.stream.next().await,
        }
    }

    pub async fn preview(
        mut self,
        max_rows: usize,
        max_bytes: usize,
        check_json: bool,
    ) -> Result<Preview> {
        let mut rows = 0usize;
        let mut bytes = 0usize;
        while let Some(batch) = self.stream.next().await {
            let batch = batch?;
            rows = rows.saturating_add(batch.num_rows());
            let batch_bytes = batch.get_array_memory_size();
            bytes = bytes.saturating_add(batch_bytes);
            self.buffered_bytes += batch_bytes as u64;
            self.stream
                .buffered_result_bytes
                .fetch_add(batch_bytes as u64, Ordering::Relaxed);
            self.buffered.push_back(batch);
            if rows > max_rows || bytes > max_bytes {
                return Ok(Preview::Cursor(self));
            }
        }
        // Check serialized JSON size as well, since string escaping can expand output.
        if check_json {
            let mut encoded_bytes = 0usize;
            for batch in &self.buffered {
                encoded_bytes = encoded_bytes.saturating_add(ndjson(batch)?.len());
                if encoded_bytes > max_bytes {
                    return Ok(Preview::Cursor(self));
                }
            }
        }
        Ok(Preview::Inline(self))
    }

    fn release_buffered_bytes(&mut self) {
        self.stream
            .buffered_result_bytes
            .fetch_sub(std::mem::take(&mut self.buffered_bytes), Ordering::Relaxed);
    }
}

impl Drop for Batches {
    fn drop(&mut self) {
        self.release_buffered_bytes();
    }
}

pub enum Preview {
    Inline(Batches),
    Cursor(Batches),
}

struct Entry {
    expires: Instant,
    batches: Batches,
}

pub struct Cursors {
    entries: Mutex<HashMap<String, Entry>>,
    ttl: Duration,
    capacity: usize,
}

impl Cursors {
    pub fn new(ttl: Duration, capacity: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            ttl,
            capacity,
        }
    }

    pub fn insert(&self, batches: Batches) -> Result<String> {
        let mut entries = self.entries.lock().expect("cursor lock poisoned");
        let now = Instant::now();
        entries.retain(|_, entry| entry.expires > now);
        if entries.len() >= self.capacity {
            bail!("cursor capacity reached");
        }
        let id = Uuid::new_v4().to_string();
        batches.stream.mark_cursor(true);
        entries.insert(
            id.clone(),
            Entry {
                expires: now + self.ttl,
                batches,
            },
        );
        Ok(id)
    }

    pub fn take(&self, id: &str) -> Option<Batches> {
        let entry = self
            .entries
            .lock()
            .expect("cursor lock poisoned")
            .remove(id)?;
        if entry.expires <= Instant::now() {
            return None;
        }
        entry.batches.stream.mark_cursor(false);
        Some(entry.batches)
    }

    pub fn pending(&self) -> usize {
        let now = Instant::now();
        self.entries
            .lock()
            .unwrap()
            .values()
            .filter(|entry| entry.expires > now)
            .count()
    }

    pub fn expire(&self) {
        let now = Instant::now();
        self.entries
            .lock()
            .expect("cursor lock poisoned")
            .retain(|_, entry| entry.expires > now);
    }

    pub fn clear(&self) {
        self.entries.lock().unwrap().clear();
    }
}
