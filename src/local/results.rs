//! Result ownership, memory reservations, inline previews, and single-use cursors.
//!
//! Previewing pulls batches through the original worker and keeps the inspected
//! prefix with its memory reservations. Cursor promotion transfers those batches
//! and the remaining iterator together. No SQL reexecution is required.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Result, bail};
use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use uuid::Uuid;

use crate::{
    contract::{DeliveryChannel, ErrorKind, PreviewEncoding, QueryIdentity, ServiceError},
    encoding::measure_json,
    limits::{Reservation, ResultBudget},
};

use super::engine::{QueryStopped, QueryStream};

/// Original consumer-side iterator plus its retained preview prefix.
/// The current batch reservation survives until the next consumer poll or drop.
pub struct Batches {
    schema: SchemaRef,
    buffered: VecDeque<(RecordBatch, BatchReservation)>,
    buffered_bytes: u64,
    current: Option<BatchReservation>,
    budget: Arc<ResultBudget>,
    stream: QueryStream,
}

struct BatchReservation {
    _reservation: Reservation,
    counter: Arc<AtomicU64>,
    bytes: u64,
}

impl Drop for BatchReservation {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl Batches {
    pub fn new(stream: QueryStream, budget: Arc<ResultBudget>) -> Self {
        Self {
            schema: stream.schema(),
            buffered: VecDeque::new(),
            buffered_bytes: 0,
            current: None,
            budget,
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

    pub fn begin_delivery(&mut self, channel: DeliveryChannel) {
        self.stream.begin_delivery(channel);
    }

    pub fn finish_delivery(&mut self, channel: DeliveryChannel) {
        self.stream.finish_delivery(channel);
    }

    pub fn is_cancelled(&self) -> bool {
        self.stream.is_cancelled()
    }

    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        self.current = None;
        match self.buffered.pop_front() {
            Some((batch, reservation)) => {
                self.buffered_bytes -= reservation.bytes;
                if let Err(error) = self.stream.check_open().await {
                    self.buffered.clear();
                    self.buffered_bytes = 0;
                    return Some(Err(error));
                }
                self.current = Some(reservation);
                Some(Ok(batch))
            }
            None => match self.stream.next().await? {
                Ok(batch) => match self.reserve(&batch) {
                    Ok(reservation) => {
                        self.current = Some(reservation);
                        Some(Ok(batch))
                    }
                    Err(error) => Some(Err(error)),
                },
                Err(error) => Some(Err(error)),
            },
        }
    }

    fn reserve(&self, batch: &RecordBatch) -> Result<BatchReservation> {
        let bytes = batch.get_array_memory_size();
        let reservation = self.budget.reserve_batch(bytes)?;
        let counter = self.stream.buffered_result_bytes.clone();
        counter.fetch_add(bytes as u64, Ordering::Relaxed);
        Ok(BatchReservation {
            _reservation: reservation,
            counter,
            bytes: bytes as u64,
        })
    }

    pub async fn preview(
        mut self,
        max_rows: usize,
        max_bytes: usize,
        encoding: PreviewEncoding,
    ) -> Result<Preview> {
        let mut rows = 0usize;
        let mut bytes = 0usize;
        while let Some(batch) = self.stream.next().await {
            let batch = batch?;
            rows = rows.saturating_add(batch.num_rows());
            let batch_bytes = batch.get_array_memory_size();
            bytes = bytes.saturating_add(batch_bytes);
            if bytes > self.budget.limits.cursor_bytes {
                return Err(ServiceError::new(
                    ErrorKind::ResourceExhausted,
                    "cursor preview exceeds the retained byte limit; use direct streaming",
                )
                .into());
            }
            let reservation = self.reserve(&batch)?;
            self.buffered_bytes += reservation.bytes;
            self.buffered.push_back((batch, reservation));
            if rows > max_rows || bytes > max_bytes {
                return Ok(Preview::Cursor(self));
            }
        }
        // Check serialized JSON size as well, since string escaping can expand output.
        let mut json_rows_bytes = None;
        if !matches!(encoding, PreviewEncoding::Arrow) {
            let limit = max_bytes.min(self.budget.limits.encoded_bytes);
            let budget = self.budget.clone();
            let buffered = std::mem::take(&mut self.buffered);
            let canonical = matches!(encoding, PreviewEncoding::Json);
            let (buffered, fits, rows_bytes) = tokio::task::spawn_blocking(move || {
                let mut remaining = limit;
                let mut canonical_bytes = 0usize;
                let mut raw_array_bytes = 0usize;
                for (batch, _) in &buffered {
                    let measured = measure_json(batch, remaining, &budget, canonical);
                    let size = match measured {
                        Ok(Some(size)) => size,
                        Ok(None) => return Ok::<_, anyhow::Error>((buffered, false, None)),
                        // Inline sizing is optional. Keep the already-reserved
                        // batches available to a cursor if sizing runs out of workspace.
                        Err(error)
                            if error.downcast_ref::<ServiceError>().is_some_and(|error| {
                                error.kind == ErrorKind::ResourceExhausted
                            }) =>
                        {
                            return Ok((buffered, false, None));
                        }
                        Err(error) => return Err(error),
                    };
                    remaining -= size.raw;
                    if canonical {
                        canonical_bytes = canonical_bytes.saturating_add(size.canonical);
                        raw_array_bytes = raw_array_bytes
                            .saturating_add(size.raw)
                            .saturating_add(if batch.num_rows() == 0 { 2 } else { 1 });
                        if canonical_bytes.saturating_add(1) > limit || raw_array_bytes > limit {
                            return Ok((buffered, false, None));
                        }
                    }
                }
                let rows_bytes = canonical.then_some(if canonical_bytes == 0 {
                    2
                } else {
                    canonical_bytes + 1
                });
                Ok((buffered, true, rows_bytes))
            })
            .await??;
            self.buffered = buffered;
            if !fits {
                return Ok(Preview::Cursor(self));
            }
            json_rows_bytes = rows_bytes;
        }
        Ok(Preview::Inline(self, json_rows_bytes))
    }
}

pub enum Preview {
    Inline(Batches, Option<usize>),
    Cursor(Batches),
}

/// Pending result remains provisional while its ticket is being published.
/// The expiry timestamp is installed only after transport publication succeeds.
struct Entry {
    expires: Option<Instant>,
    batches: Batches,
}

/// Backend-local registry of provisional and published single-use cursor tokens.
/// Taking an entry under the registry lock transfers exclusive ownership.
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
        if batches.stream.is_cancelled() {
            return Err(QueryStopped::UserCancelled.into());
        }
        entries.retain(|_, entry| entry.expires.is_none_or(|expires| expires > now));
        if entries.len() >= self.capacity {
            bail!("cursor capacity reached");
        }
        let id = Uuid::new_v4().to_string();
        batches.stream.mark_cursor(true);
        entries.insert(
            id.clone(),
            Entry {
                expires: None,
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
        if entry
            .expires
            .is_some_and(|expires| expires <= Instant::now())
            || entry.batches.stream.is_cancelled()
        {
            return None;
        }
        entry.batches.stream.mark_cursor(false);
        Some(entry.batches)
    }

    pub fn revoke(&self, id: &str) {
        let entry = self.entries.lock().unwrap().remove(id);
        drop(entry);
    }

    pub fn publish(&self, id: &str) {
        if let Some(entry) = self.entries.lock().unwrap().get_mut(id) {
            let now = Instant::now();
            entry.expires = Some(now.checked_add(self.ttl).unwrap_or(now));
        }
    }

    pub fn pending(&self) -> usize {
        let now = Instant::now();
        self.entries
            .lock()
            .unwrap()
            .values()
            .filter(|entry| entry.expires.is_none_or(|expires| expires > now))
            .count()
    }

    pub fn expire(&self) {
        let now = Instant::now();
        self.entries
            .lock()
            .expect("cursor lock poisoned")
            .retain(|_, entry| entry.expires.is_none_or(|expires| expires > now));
    }

    pub fn clear(&self) {
        self.entries.lock().unwrap().clear();
    }

    pub fn cancel_query(&self, query_id: &str) -> bool {
        let mut entries = self.entries.lock().unwrap();
        let mut found = false;
        entries.retain(|_, entry| {
            if entry.batches.query_id() == query_id {
                entry.batches.stream.cancel();
                found = true;
                false
            } else {
                true
            }
        });
        found
    }
}
