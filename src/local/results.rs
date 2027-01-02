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
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    contract::{
        CachePopulation, CacheRejectionReason, DeliveryChannel, ErrorKind, PreviewEncoding,
        QueryIdentity, ServiceError,
    },
    encoding::measure_json,
    limits::{Reservation, ResultBudget, batch_memory_size},
};

use super::{
    activity::{DeliveryTrace, QueryStatus, QueryTrace},
    engine::{QueryStopped, QueryStream},
    query_cache::{CacheCapture, CacheReplay},
};

/// Original consumer-side iterator plus its retained preview prefix.
/// The current batch reservation survives until the next consumer poll or drop.
pub struct Batches {
    schema: SchemaRef,
    identity: QueryIdentity,
    buffered: VecDeque<(RecordBatch, BatchReservation)>,
    buffered_bytes: u64,
    current: Option<BatchReservation>,
    budget: Arc<ResultBudget>,
    stream: ResultStream,
    capture: Option<CacheCapture>,
    pending_capture: Option<CaptureTask>,
}

type CaptureTask = JoinHandle<(Option<CacheCapture>, RecordBatch, BatchReservation)>;
type ReplayTask = JoinHandle<(CacheReplay, Option<Result<RecordBatch>>)>;

struct BatchReservation {
    _reservation: Reservation,
    counter: Option<Arc<AtomicU64>>,
    bytes: u64,
}

impl Drop for BatchReservation {
    fn drop(&mut self) {
        if let Some(counter) = &self.counter {
            counter.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

// Both sources have a single demand-driven consumer. Cache replay has its own
// query activity and cancellation, but deliberately holds no engine reservation.
enum ResultStream {
    Live(Box<QueryStream>),
    Cached(Box<CachedStream>),
}

struct CachedStream {
    reader: Option<CacheReplay>,
    pending: Option<ReplayTask>,
    trace: QueryTrace,
    delivery: DeliveryTrace,
    cancellation: CancellationToken,
    shutdown: CancellationToken,
}

impl CachedStream {
    fn check_open(&self) -> Result<()> {
        if self.shutdown.is_cancelled() {
            return Err(QueryStopped::Shutdown.into());
        }
        if self.cancellation.is_cancelled() {
            return Err(QueryStopped::UserCancelled.into());
        }
        Ok(())
    }

    async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if let Err(error) = self.check_open() {
            self.reader.take();
            self.pending.take();
            return Some(Err(error));
        }
        if self.pending.is_none() {
            let mut reader = self.reader.take()?;
            self.pending = Some(tokio::spawn(async move {
                let batch = reader.next().await;
                (reader, batch)
            }));
        }
        // Preserve the pending poll if a caller cancels its next() future and
        // later resumes this iterator. No decoded batch can be discarded.
        let result = self.pending.as_mut()?.await;
        self.pending = None;
        match result {
            Ok((reader, Some(Ok(batch)))) => {
                if let Err(error) = self.check_open() {
                    return Some(Err(error));
                }
                self.reader = Some(reader);
                self.trace.batch(batch.num_rows() as u64);
                Some(Ok(batch))
            }
            Ok((_, None)) => {
                if let Err(error) = self.check_open() {
                    return Some(Err(error));
                }
                self.trace.finish(QueryStatus::Completed);
                None
            }
            Ok((_, Some(Err(error)))) => {
                self.trace.finish(QueryStatus::Failed);
                Some(Err(error))
            }
            Err(error) => {
                self.trace.finish(QueryStatus::Failed);
                Some(Err(error.into()))
            }
        }
    }
}

impl ResultStream {
    fn cache_population(&self) -> CachePopulation {
        match self {
            Self::Live(stream) => stream.cache_population(),
            Self::Cached(stream) => stream.trace.cache_population(),
        }
    }
    fn is_cancelled(&self) -> bool {
        match self {
            Self::Live(stream) => stream.is_cancelled(),
            Self::Cached(stream) => stream.check_open().is_err(),
        }
    }
    fn cancel(&self) {
        match self {
            Self::Live(stream) => stream.cancel(),
            Self::Cached(stream) => stream.cancellation.cancel(),
        }
    }
    fn mark_cursor(&self, waiting: bool) {
        match self {
            Self::Live(stream) => stream.mark_cursor(waiting),
            Self::Cached(stream) => stream.delivery.mark_cursor(waiting),
        }
    }
    async fn check_open(&mut self) -> Result<()> {
        match self {
            Self::Live(stream) => stream.check_open().await,
            Self::Cached(stream) => stream.check_open(),
        }
    }
    async fn next(&mut self) -> Option<Result<RecordBatch>> {
        match self {
            Self::Live(stream) => stream.next().await,
            Self::Cached(stream) => stream.next().await,
        }
    }
}

impl Batches {
    pub fn new(stream: QueryStream, budget: Arc<ResultBudget>) -> Self {
        Self {
            schema: stream.schema(),
            identity: QueryIdentity {
                query_id: stream.query_id.clone(),
                engine_id: Some(stream.engine_id),
                engine_uuid: Some(stream.engine_uuid),
                backend_uuid: stream.backend_uuid,
                cache_hit: false,
                cache: stream.cache_population(),
            },
            buffered: VecDeque::new(),
            buffered_bytes: 0,
            current: None,
            budget,
            stream: ResultStream::Live(Box::new(stream)),
            capture: None,
            pending_capture: None,
        }
    }

    pub fn with_capture(mut self, capture: Option<CacheCapture>) -> Self {
        self.capture = capture;
        self
    }

    pub fn cached(
        reader: CacheReplay,
        trace: QueryTrace,
        backend_uuid: Uuid,
        shutdown: CancellationToken,
        budget: Arc<ResultBudget>,
    ) -> Self {
        let identity = QueryIdentity {
            query_id: trace.id(),
            engine_id: None,
            engine_uuid: None,
            backend_uuid,
            cache_hit: true,
            cache: trace.cache_population(),
        };
        let schema = reader.schema();
        let cancellation = trace.cancellation();
        let delivery = trace.delivery_trace();
        Self {
            schema,
            identity,
            buffered: VecDeque::new(),
            buffered_bytes: 0,
            current: None,
            budget,
            stream: ResultStream::Cached(Box::new(CachedStream {
                reader: Some(reader),
                pending: None,
                trace,
                delivery,
                cancellation,
                shutdown,
            })),
            capture: None,
            pending_capture: None,
        }
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub fn query_id(&self) -> &str {
        &self.identity.query_id
    }

    pub fn identity(&self) -> QueryIdentity {
        let mut identity = self.identity.clone();
        identity.cache = self.cache_population();
        identity
    }

    pub fn cache_population(&self) -> CachePopulation {
        self.stream.cache_population()
    }

    pub fn delivered(&mut self, channel: DeliveryChannel, rows: usize, batches: usize) {
        match &mut self.stream {
            ResultStream::Live(stream) => stream.delivered(channel, rows, batches),
            ResultStream::Cached(stream) => {
                stream.delivery.record(channel, rows as u64, batches as u64)
            }
        }
    }

    pub fn begin_delivery(&mut self, channel: DeliveryChannel) {
        match &mut self.stream {
            ResultStream::Live(stream) => stream.begin_delivery(channel),
            ResultStream::Cached(stream) => stream.delivery.begin(channel),
        }
    }

    pub fn finish_delivery(&mut self, channel: DeliveryChannel) {
        match &mut self.stream {
            ResultStream::Live(stream) => stream.finish_delivery(channel),
            ResultStream::Cached(stream) => stream.delivery.finish(channel),
        }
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
                    if let Some(capture) = self.capture.take() {
                        capture.reject(if self.stream.is_cancelled() {
                            CacheRejectionReason::Cancelled
                        } else {
                            CacheRejectionReason::QueryFailed
                        });
                    }
                    return Some(Err(error));
                }
                self.current = Some(reservation);
                Some(Ok(batch))
            }
            None => match self.pull().await? {
                Ok((batch, reservation)) => {
                    self.current = Some(reservation);
                    Some(Ok(batch))
                }
                Err(error) => Some(Err(error)),
            },
        }
    }

    // Preview and streaming share this exact pull path, so a promoted cursor
    // never writes its already captured preview batches a second time.
    async fn pull(&mut self) -> Option<Result<(RecordBatch, BatchReservation)>> {
        if self.pending_capture.is_some() {
            return Some(self.finish_capture_batch().await);
        }
        match self.stream.next().await {
            Some(Ok(batch)) => {
                let reservation = match self.reserve(&batch) {
                    Err(_) if self.capture.is_some() => {
                        if let Some(capture) = self.capture.take() {
                            capture.reject(CacheRejectionReason::MemoryPressure);
                        }
                        self.reserve(&batch)
                    }
                    result => result,
                };
                match reservation {
                    Ok(reservation) => {
                        if let Some(capture) = self.capture.take() {
                            self.pending_capture = Some(tokio::task::spawn_blocking(move || {
                                let capture = capture.write(&batch);
                                (capture, batch, reservation)
                            }));
                            return Some(self.finish_capture_batch().await);
                        }
                        Some(Ok((batch, reservation)))
                    }
                    Err(error) => {
                        if let Some(capture) = self.capture.take() {
                            capture.reject(CacheRejectionReason::MemoryPressure);
                        }
                        Some(Err(error))
                    }
                }
            }
            Some(Err(error)) => {
                if let Some(capture) = self.capture.take() {
                    capture.reject(if self.stream.is_cancelled() {
                        CacheRejectionReason::Cancelled
                    } else {
                        CacheRejectionReason::QueryFailed
                    });
                }
                Some(Err(error))
            }
            None => {
                if let Some(capture) = self.capture.take() {
                    if self.stream.is_cancelled() {
                        capture.reject(CacheRejectionReason::Cancelled);
                    } else {
                        let _ = tokio::task::spawn_blocking(move || capture.finish()).await;
                    }
                }
                None
            }
        }
    }

    async fn finish_capture_batch(&mut self) -> Result<(RecordBatch, BatchReservation)> {
        // The worker owns both batch and reservation until this poll completes,
        // including if the caller drops a pending next() future or the stream.
        let result = self
            .pending_capture
            .as_mut()
            .expect("pending cache capture")
            .await;
        self.pending_capture = None;
        let (capture, batch, reservation) = result?;
        if self.stream.is_cancelled() {
            if let Some(capture) = capture {
                capture.reject(CacheRejectionReason::Cancelled);
            }
            return Err(QueryStopped::UserCancelled.into());
        }
        self.capture = capture;
        Ok((batch, reservation))
    }

    fn reserve(&self, batch: &RecordBatch) -> Result<BatchReservation> {
        let bytes = batch_memory_size(batch);
        let reservation = self.budget.reserve_batch(bytes)?;
        let counter = match &self.stream {
            ResultStream::Live(stream) => Some(stream.buffered_result_bytes.clone()),
            ResultStream::Cached(_) => None,
        };
        if let Some(counter) = &counter {
            counter.fetch_add(bytes as u64, Ordering::Relaxed);
        }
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
        while let Some(batch) = self.pull().await {
            let (batch, reservation) = batch?;
            rows = rows.saturating_add(batch.num_rows());
            let batch_bytes = batch_memory_size(&batch);
            bytes = bytes.saturating_add(batch_bytes);
            if bytes > self.budget.limits.cursor_bytes {
                return Err(ServiceError::new(
                    ErrorKind::ResourceExhausted,
                    "cursor preview exceeds the retained byte limit; use direct streaming",
                )
                .into());
            }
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
