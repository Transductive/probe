//! Shared result memory budget used by the backend and its ingress adapters.
//!
//! Reservations are released with their owners, including transport-owned byte
//! buffers. The budget is independent of DataFusion's native memory pool. It
//! covers retained batches, encoder workspace, and encoded result buffers.

use std::{
    collections::HashMap,
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use arrow::{array::ArrayData, record_batch::RecordBatch};

use crate::contract::{ErrorKind, ServiceError};

/// Count each backing allocation once within an Arrow batch, including
/// slices and buffers shared by IPC-decoded columns. Preserve Arrow's
/// per-array metadata accounting and retain the full allocation capacity.
pub(crate) fn batch_memory_size(batch: &RecordBatch) -> usize {
    fn buffers(data: &ArrayData, allocations: &mut HashMap<usize, usize>) {
        for buffer in data
            .buffers()
            .iter()
            .chain(data.nulls().map(|nulls| nulls.buffer()))
        {
            let capacity = buffer
                .capacity()
                .max(buffer.ptr_offset().saturating_add(buffer.len()));
            let size = allocations
                .entry(buffer.data_ptr().as_ptr() as usize)
                .or_default();
            *size = (*size).max(capacity);
        }
        for child in data.child_data() {
            buffers(child, allocations);
        }
    }

    let mut allocations = HashMap::new();
    let mut metadata = 0usize;
    for array in batch.columns() {
        metadata = metadata.saturating_add(
            array
                .get_array_memory_size()
                .saturating_sub(array.get_buffer_memory_size()),
        );
        buffers(&array.to_data(), &mut allocations);
    }
    allocations
        .into_values()
        .fold(metadata, usize::saturating_add)
}

#[derive(Debug)]
pub(crate) struct EncodedLimitExceeded;

impl std::fmt::Display for EncodedLimitExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("encoded result exceeds the configured byte limit")
    }
}

impl std::error::Error for EncodedLimitExceeded {}

pub(crate) fn is_encoded_limit(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.is::<EncodedLimitExceeded>()
            || cause
                .downcast_ref::<io::Error>()
                .and_then(io::Error::get_ref)
                .is_some_and(|inner| inner.is::<EncodedLimitExceeded>())
    })
}

/// Byte ceilings for retained and encoded results.
#[derive(Clone, Copy, Debug)]
pub struct ResultLimits {
    /// Shared total bytes that may be reserved concurrently across queries.
    pub total_bytes: usize,
    /// Maximum tracked memory size of one Arrow record batch.
    pub batch_bytes: usize,
    /// Maximum retained Arrow preview bytes per cursor.
    pub cursor_bytes: usize,
    /// Maximum encoded result message or inline response size.
    pub encoded_bytes: usize,
}

impl Default for ResultLimits {
    fn default() -> Self {
        Self {
            total_bytes: 256 * 1024 * 1024,
            batch_bytes: 32 * 1024 * 1024,
            cursor_bytes: 64 * 1024 * 1024,
            encoded_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Concurrent accounting for result buffers and encoding workspace.
///
/// Share the same instance with both the embedded backend and its ingress to
/// enforce a single aggregate ceiling. Usage reports reservations, which may
/// include conservative workspace estimates.
pub struct ResultBudget {
    /// Validated limits used by this budget.
    pub limits: ResultLimits,
    used: AtomicUsize,
}

impl ResultBudget {
    /// Construct an empty budget. Batch and cursor bounds must fit inside the
    /// shared total, and encoded messages must fit inside that total as well.
    ///
    /// # Errors
    ///
    /// Returns an error if limits are zero or inconsistent.
    pub fn new(limits: ResultLimits) -> anyhow::Result<Arc<Self>> {
        anyhow::ensure!(
            limits.batch_bytes > 0
                && limits.batch_bytes <= limits.cursor_bytes
                && limits.cursor_bytes <= limits.total_bytes
                && limits.encoded_bytes > 0
                && limits.encoded_bytes <= limits.total_bytes,
            "invalid result byte limits"
        );
        Ok(Arc::new(Self {
            limits,
            used: AtomicUsize::new(0),
        }))
    }

    /// Current reserved bytes, including buffers retained by the transport.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    fn charge(&self, bytes: usize) -> Result<(), ServiceError> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Relaxed, |used| {
                used.checked_add(bytes)
                    .filter(|total| *total <= self.limits.total_bytes)
            })
            .map_err(|_| {
                ServiceError::new(
                    ErrorKind::ResourceExhausted,
                    "shared result memory budget exhausted",
                )
            })?;
        Ok(())
    }

    pub(crate) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Reservation, ServiceError> {
        self.charge(bytes)?;
        Ok(Reservation {
            budget: self.clone(),
            bytes: AtomicUsize::new(bytes),
        })
    }

    pub(crate) fn reserve_batch(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<Reservation, ServiceError> {
        if bytes > self.limits.batch_bytes {
            return Err(ServiceError::new(
                ErrorKind::ResourceExhausted,
                "Arrow batch exceeds the configured byte limit",
            ));
        }
        self.reserve(bytes)
    }
}

pub(crate) struct Reservation {
    budget: Arc<ResultBudget>,
    bytes: AtomicUsize,
}

impl Reservation {
    pub(crate) fn grow(&mut self, bytes: usize) -> Result<(), ServiceError> {
        self.budget.charge(bytes)?;
        *self.bytes.get_mut() += bytes;
        Ok(())
    }
    // The encoder has finished; only the produced bytes remain owned by the transport.
    pub fn shrink_to(&self, bytes: usize) {
        let previous = self.bytes.fetch_min(bytes, Ordering::AcqRel);
        if previous > bytes {
            self.budget
                .used
                .fetch_sub(previous - bytes, Ordering::AcqRel);
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget
            .used
            .fetch_sub(*self.bytes.get_mut(), Ordering::AcqRel);
    }
}

// Own the reservation for as long as the transport holds these bytes.
struct ReservedBytes {
    bytes: bytes::Bytes,
    _reservation: Arc<Reservation>,
}

impl AsRef<[u8]> for ReservedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) fn hold_bytes(bytes: bytes::Bytes, reservation: Arc<Reservation>) -> bytes::Bytes {
    bytes::Bytes::from_owner(ReservedBytes {
        bytes,
        _reservation: reservation,
    })
}

/// Streaming encoders reserve output capacity as it grows, so a small batch
/// does not hold the entire configured per-encoder ceiling while waiting for I/O.
pub(crate) struct BudgetedWriter {
    bytes: Vec<u8>,
    budget: Arc<ResultBudget>,
    limit: usize,
    reservation: Option<Reservation>,
}

impl BudgetedWriter {
    pub fn new(budget: Arc<ResultBudget>) -> Self {
        let limit = budget.limits.encoded_bytes;
        Self::with_limit(budget, limit)
    }

    pub fn with_limit(budget: Arc<ResultBudget>, limit: usize) -> Self {
        let limit = limit.min(budget.limits.encoded_bytes);
        Self {
            bytes: Vec::new(),
            budget,
            limit,
            reservation: None,
        }
    }

    pub fn take_parts(&mut self) -> (Vec<u8>, Option<Reservation>) {
        let mut data = std::mem::take(&mut self.bytes);
        data.shrink_to_fit();
        let reservation = self.reservation.take();
        if let Some(guard) = &reservation {
            guard.shrink_to(data.capacity());
        }
        (data, reservation)
    }

    pub fn take(&mut self) -> bytes::Bytes {
        let (data, reservation) = self.take_parts();
        match reservation {
            Some(reservation) => hold_bytes(bytes::Bytes::from(data), Arc::new(reservation)),
            None => bytes::Bytes::new(),
        }
    }
}

impl io::Write for BudgetedWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let limit = self.limit;
        let needed = self.bytes.len().saturating_add(data.len());
        if needed > limit {
            return Err(io::Error::other(EncodedLimitExceeded));
        }
        let current = self.bytes.capacity();
        if needed > current {
            let capacity = current.saturating_mul(2).max(needed).min(limit);
            let growth = capacity - current;
            if let Some(reservation) = &mut self.reservation {
                reservation.grow(growth).map_err(io::Error::other)?;
            } else {
                self.reservation = Some(self.budget.reserve(growth).map_err(io::Error::other)?);
            }
            self.bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .map_err(io::Error::other)?;
            let extra = self.bytes.capacity().saturating_sub(capacity);
            if extra != 0 {
                self.reservation
                    .as_mut()
                    .expect("charged output buffer")
                    .grow(extra)
                    .map_err(io::Error::other)?;
            }
        }
        self.bytes.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn batch_memory_counts_shared_ipc_allocations_once() {
        use arrow::{
            array::{ArrayRef, Int64Array},
            ipc::{reader::StreamReader, writer::StreamWriter},
        };

        let array: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
        let batch =
            RecordBatch::try_from_iter(vec![("left", array.clone()), ("right", array)]).unwrap();
        let shared = batch_memory_size(&batch);
        assert!(shared >= 8192 * 8);
        assert!(shared < batch.get_array_memory_size());

        let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        let ipc = writer.into_inner().unwrap();
        let decoded = StreamReader::try_new(std::io::Cursor::new(ipc), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(batch, decoded);
        let memory = batch_memory_size(&decoded);
        assert!(memory >= 2 * 8192 * 8);
        assert!(memory < decoded.get_array_memory_size());
    }

    #[test]
    fn streaming_writer_reserves_actual_capacity_and_releases_transport_bytes() {
        let budget = ResultBudget::new(ResultLimits {
            total_bytes: 12,
            batch_bytes: 4,
            cursor_bytes: 8,
            encoded_bytes: 8,
        })
        .unwrap();
        let mut first = BudgetedWriter::new(budget.clone());
        let mut second = BudgetedWriter::new(budget.clone());
        first.write_all(b"abc").unwrap();
        second.write_all(b"def").unwrap();
        assert_eq!(budget.used(), 6);
        assert!(first.write_all(b"123456").is_err());
        let bytes = first.take();
        assert_eq!(bytes.as_ref(), b"abc");
        drop(second);
        assert_eq!(budget.used(), 3);
        drop(bytes);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn reservations_and_transport_bytes_enforce_shared_limits() {
        let budget = ResultBudget::new(ResultLimits {
            total_bytes: 12,
            batch_bytes: 4,
            cursor_bytes: 8,
            encoded_bytes: 8,
        })
        .unwrap();
        assert!(budget.reserve_batch(5).is_err());
        let batch = budget.reserve_batch(4).unwrap();
        let bytes = hold_bytes(
            bytes::Bytes::from_static(b"hello"),
            Arc::new(budget.reserve(8).unwrap()),
        );
        assert_eq!(budget.used(), 12);
        assert!(budget.reserve(1).is_err());
        let clone = bytes.clone();
        drop(bytes);
        assert_eq!(budget.used(), 12);
        drop(batch);
        drop(clone);
        assert_eq!(budget.used(), 0);
    }
}
