//! Bounded construction of projected Arrow batches with memory reservations.

use super::{rows::Row, values::invalid};
use datafusion::{
    arrow::{
        datatypes::SchemaRef,
        record_batch::{RecordBatch, RecordBatchOptions},
    },
    common::{Result, ScalarValue},
    execution::memory_pool::MemoryReservation,
};
/// A bounded row-to-Arrow adapter, honoring projection (including zero-column scans)
/// and safe limits supplied by DataFusion, without materializing the query result.
pub(super) struct BatchBuffer {
    schema: SchemaRef,
    columns: Vec<Vec<ScalarValue>>,
    rows: usize,
    produced: usize,
    batch_size: usize,
    limit: usize,
    memory: MemoryReservation,
}

impl BatchBuffer {
    pub(super) fn new(
        schema: SchemaRef,
        batch_size: usize,
        limit: Option<usize>,
        memory: MemoryReservation,
    ) -> Self {
        let columns = schema.fields().iter().map(|_| Vec::new()).collect();
        Self {
            schema,
            columns,
            rows: 0,
            produced: 0,
            batch_size,
            limit: limit.unwrap_or(usize::MAX),
            memory,
        }
    }
    pub(super) fn done(&self) -> bool {
        self.produced >= self.limit
    }
    pub(super) fn push(&mut self, row: Row) -> Result<Option<RecordBatch>> {
        if row.len() != self.columns.len() {
            return Err(invalid("metadata row does not match projected schema"));
        }
        self.memory
            .try_grow(row.iter().map(ScalarValue::size).sum())?;
        for (column, value) in self.columns.iter_mut().zip(row) {
            column.push(value);
        }
        self.rows += 1;
        self.produced += 1;
        if self.rows == self.batch_size || self.done() {
            self.flush()
        } else {
            Ok(None)
        }
    }
    pub(super) fn flush(&mut self) -> Result<Option<RecordBatch>> {
        if self.rows == 0 {
            return Ok(None);
        }
        // Arrow conversion temporarily retains both the scalar values and the output arrays.
        self.memory.try_grow(self.memory.size())?;
        let arrays = self
            .columns
            .iter_mut()
            .map(|column| ScalarValue::iter_to_array(std::mem::take(column)))
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new_with_options(
            self.schema.clone(),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(self.rows)),
        )?;
        self.memory.try_resize(batch.get_array_memory_size())?;
        self.rows = 0;
        Ok(Some(batch))
    }
    pub(super) fn release(&self) {
        self.memory.free();
    }
}
