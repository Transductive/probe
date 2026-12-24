use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::{Result, bail};
use datafusion::arrow::{
    datatypes::SchemaRef,
    json::writer::{JsonArray, LineDelimited, WriterBuilder},
    record_batch::RecordBatch,
};
use serde::Serialize;
use uuid::Uuid;

use crate::{activity::DeliveryChannel, engine::QueryStream};

#[derive(Clone, Serialize, async_graphql::SimpleObject)]
pub struct Column {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

pub fn columns(schema: &SchemaRef) -> Vec<Column> {
    schema
        .fields()
        .iter()
        .map(|field| Column {
            name: field.name().clone(),
            data_type: field.data_type().to_string(),
            nullable: field.is_nullable(),
        })
        .collect()
}

pub fn json_rows(batch: &RecordBatch) -> Result<Vec<serde_json::Value>> {
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, JsonArray>(Vec::new());
    writer.write(batch)?;
    writer.finish()?;
    Ok(serde_json::from_slice(&writer.into_inner())?)
}

pub fn ndjson(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, LineDelimited>(Vec::new());
    writer.write(batch)?;
    writer.finish()?;
    Ok(writer.into_inner())
}

pub struct Batches {
    schema: SchemaRef,
    buffered: VecDeque<RecordBatch>,
    stream: QueryStream,
}

impl Batches {
    pub fn new(stream: QueryStream) -> Self {
        Self {
            schema: stream.schema(),
            buffered: VecDeque::new(),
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

    pub fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize) {
        self.stream.delivered(channel, rows, batches);
    }

    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        match self.buffered.pop_front() {
            Some(batch) => Some(Ok(batch)),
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
            bytes = bytes.saturating_add(batch.get_array_memory_size());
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
}
