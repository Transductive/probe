//! Dictionary compaction for oversized IPC candidates.
//!
//! Arrow slices share dictionary value buffers. When encoding a slice exceeds
//! the message limit, retain only referenced dictionary entries and remap keys,
//! including dictionaries nested inside list and struct arrays.

use std::sync::Arc;

use anyhow::Result;
use arrow::{
    array::{ArrayData, ArrayRef, UInt64Array, cast::AsArray, make_array},
    compute::{cast, take},
    datatypes::DataType,
    record_batch::RecordBatch,
};
use arrow_select::dictionary::garbage_collect_any_dictionary;

use crate::limits::{Reservation, ResultBudget};

pub(super) fn contains_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, _) => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_dictionary(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| contains_dictionary(field.data_type())),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => contains_dictionary(field.data_type()),
        _ => false,
    }
}

fn remap_workspace(data: &ArrayData) -> usize {
    let own = match data.data_type() {
        DataType::Dictionary(key, _) => data.child_data()[0]
            .len()
            .saturating_mul(key.primitive_width().unwrap_or(8).saturating_add(1)),
        _ => 0,
    };
    data.child_data()
        .iter()
        .map(remap_workspace)
        .fold(own, usize::saturating_add)
}

fn compact(array: ArrayRef) -> Result<ArrayRef> {
    if !contains_dictionary(array.data_type()) {
        return Ok(array);
    }
    if let Some(dictionary) = array.as_any_dictionary_opt() {
        let compacted = garbage_collect_any_dictionary(dictionary)?;
        let dictionary = compacted.as_any_dictionary();
        if contains_dictionary(dictionary.values().data_type()) {
            return Ok(dictionary.with_values(compact(dictionary.values().clone())?));
        }
        return Ok(compacted);
    }

    // List-view slices can retain unrelated child ranges. Materialize only
    // their selected values as a regular list before compacting and restore
    // the original list-view type afterward.
    let data_type = array.data_type().clone();
    let list_type = match &data_type {
        DataType::ListView(field) => Some(DataType::List(field.clone())),
        DataType::LargeListView(field) => Some(DataType::LargeList(field.clone())),
        _ => None,
    };
    let array = if let Some(list_type) = &list_type {
        cast(array.as_ref(), list_type)?
    } else {
        // A slice of a list, map, union or run array may retain children from
        // the entire input batch. Gather its logical rows first so dictionary
        // occupancy is measured only over the slice being encoded.
        let indices = UInt64Array::from_iter_values(0..array.len() as u64);
        take(array.as_ref(), &indices, None)?
    };
    let data = array.to_data();
    let children = data
        .child_data()
        .iter()
        .map(|child| compact(make_array(child.clone())).map(|array| array.to_data()))
        .collect::<Result<Vec<_>>>()?;
    let compacted = make_array(data.into_builder().child_data(children).build()?);
    if list_type.is_some() {
        Ok(cast(compacted.as_ref(), &data_type)?)
    } else {
        Ok(compacted)
    }
}

pub(super) fn compact_batch(
    batch: &RecordBatch,
    budget: &Arc<ResultBudget>,
) -> Result<(RecordBatch, Reservation)> {
    let scratch = batch
        .columns()
        .iter()
        .filter(|array| contains_dictionary(array.data_type()))
        .map(|array| {
            array
                .get_array_memory_size()
                .saturating_mul(2)
                .saturating_add(remap_workspace(&array.to_data()))
                .saturating_add(batch.num_rows().saturating_mul(8))
        })
        .fold(0, usize::saturating_add);
    let reservation = budget.reserve(scratch)?;
    let columns = batch
        .columns()
        .iter()
        .cloned()
        .map(compact)
        .collect::<Result<Vec<_>>>()?;
    Ok((RecordBatch::try_new(batch.schema(), columns)?, reservation))
}
