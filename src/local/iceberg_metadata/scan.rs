//! Demand-driven native Iceberg metadata scans and retained memory estimates.

use datafusion::{
    arrow::datatypes::SchemaRef,
    common::{Result, ScalarValue},
    execution::memory_pool::{MemoryConsumer, MemoryPool},
    physical_plan::metrics::Count,
};
use futures::Stream;
use iceberg::spec::{Literal, ManifestContentType, PrimitiveLiteral};
use opentelemetry::trace::FutureExt;
use std::{collections::HashMap, sync::Arc};

use super::{
    MetadataProvider,
    names::Kind,
    rows::{self, PartitionStats, Row},
    values::external,
};
/// Advance the snapshot/manifest iterators only as the physical operator requests rows.
pub(super) fn metadata_rows(
    provider: MetadataProvider,
    schema: SchemaRef,
    memory: Arc<dyn MemoryPool>,
    manifest_count: Count,
    list_count: Count,
    scope: opentelemetry::Context,
) -> impl Stream<Item = Result<Row>> {
    async_stream::try_stream! {
        let metadata = provider.table.metadata();
        match provider.kind {
            Kind::Snapshots => {
                for snapshot in metadata.snapshots() {
                    yield rows::snapshot(&schema, snapshot)?;
                }
            }
            Kind::History => {
                let reservation = MemoryConsumer::new("Iceberg history ancestors").register(&memory);
                let ancestors = if schema.field_with_name("is_current_ancestor").is_ok() {
                    reservation.try_grow(metadata.snapshots().len().saturating_mul(32))?;
                    rows::ancestors(metadata)
                } else { Default::default() };
                for log in metadata.history() {
                    yield rows::history(&schema, metadata, &ancestors, log)?;
                }
            }
            Kind::Refs => {
                let reservation = MemoryConsumer::new("Iceberg snapshot references").register(&memory);
                for (name, reference) in rows::refs(metadata, &reservation)? {
                    yield rows::reference(&schema, &name, &reference)?;
                }
            }
            kind => {
                let Some(snapshot) = &provider.snapshot else { return };
                let manifests = provider.table.manifest_list_reader(snapshot)
                    .load().with_context(scope.clone()).await.map_err(external)?;
                list_count.add(1);
                let list_memory = MemoryConsumer::new("Iceberg manifest list").register(&memory);
                list_memory.try_grow(manifests.entries().iter().map(manifest_list_entry_size).sum())?;
                let partitions_memory = MemoryConsumer::new("Iceberg partition aggregation").register(&memory);
                let mut partitions: HashMap<(Arc<[i32]>, Vec<ScalarValue>), PartitionStats> = HashMap::new();
                for manifest in manifests.entries() {
                    if kind == Kind::Manifests {
                        yield rows::manifest(&schema, metadata, manifest)?;
                        continue;
                    }
                    if (kind == Kind::DataFiles && manifest.content != ManifestContentType::Data)
                        || (kind == Kind::DeleteFiles && manifest.content != ManifestContentType::Deletes)
                    {
                        continue;
                    }
                    // Native Avro readers materialize one manifest. Reserve its encoded length
                    // before IO, then account for the decoded entries until they are released.
                    let manifest_memory = MemoryConsumer::new("Iceberg manifest").register(&memory);
                    manifest_memory.try_grow(usize::try_from(manifest.manifest_length).map_err(external)?)?;
                    let decoded = provider.table.manifest_reader().read(manifest)
                        .with_context(scope.clone()).await.map_err(external)?;
                    manifest_count.add(1);
                    manifest_memory.try_grow(decoded.entries().iter().map(|entry| file_entry_size(entry)).sum())?;
                    let spec = decoded.metadata().partition_spec();
                    let projection = provider.layout.projection(spec);
                    for (index, entry) in decoded.entries().iter().enumerate() {
                        // Partition aggregation may consume many entries before yielding a row.
                        // Cooperate with the worker's cancellation/deadline select in that case.
                        if index != 0 && index.is_multiple_of(256) {
                            tokio::task::yield_now().await;
                        }
                        if !entry.is_alive() { continue; }
                        let file = entry.data_file();
                        if kind == Kind::Partitions {
                            let values = projection.values(&provider.layout, file.partition())?;
                            let key = (projection.projected_ids.clone(), values);
                            let stats = match partitions.entry(key) {
                                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                                std::collections::hash_map::Entry::Vacant(entry) => {
                                    let size = entry.key().1.iter().map(ScalarValue::size).sum::<usize>()
                                        .saturating_add(entry.key().0.len() * 4).saturating_add(256);
                                    partitions_memory.try_grow(size)?;
                                    entry.insert(PartitionStats::default())
                                }
                            };
                            let added = entry.snapshot_id()
                                .and_then(|id| metadata.snapshot_by_id(id)).map(AsRef::as_ref);
                            stats.update(spec.spec_id(), file, added)?;
                        } else {
                            yield rows::file(&schema, &provider.layout, &projection, file)?;
                        }
                    }
                }
                drop(manifests);
                list_memory.free();
                for ((_, values), stats) in partitions {
                    yield stats.row(&schema, &provider.layout, &values)?;
                }
            }
        }
    }
}

/// Approximate retained native manifest-list memory (the native decoder owns allocation).
fn manifest_list_entry_size(entry: &iceberg::spec::ManifestFile) -> usize {
    std::mem::size_of_val(entry)
        + entry.manifest_path.len()
        + entry.key_metadata.as_ref().map_or(0, Vec::capacity)
        + entry.partitions.as_ref().map_or(0, |partitions| {
            partitions
                .iter()
                .map(|field| {
                    std::mem::size_of_val(field)
                        + field.lower_bound.as_ref().map_or(0, |bytes| bytes.len())
                        + field.upper_bound.as_ref().map_or(0, |bytes| bytes.len())
                })
                .sum()
        })
}

/// Approximate retained native manifest entry and its variable-sized statistics.
fn file_entry_size(entry: &iceberg::spec::ManifestEntry) -> usize {
    let file = entry.data_file();
    std::mem::size_of_val(entry)
        + file.file_path().len()
        + std::mem::size_of_val(file.partition().fields())
        + file
            .partition()
            .iter()
            .flatten()
            .map(|literal| match literal {
                Literal::Primitive(value) => primitive_heap_size(value),
                _ => 0,
            })
            .sum::<usize>()
        + (file.column_sizes().capacity()
            + file.value_counts().capacity()
            + file.null_value_counts().capacity()
            + file.nan_value_counts().capacity())
            * 48
        + (file.lower_bounds().capacity() + file.upper_bounds().capacity()) * 64
        + file
            .lower_bounds()
            .values()
            .chain(file.upper_bounds().values())
            .map(|datum| primitive_heap_size(datum.literal()))
            .sum::<usize>()
        + file.split_offsets().map_or(0, std::mem::size_of_val)
        + file.key_metadata().map_or(0, |bytes| bytes.len())
        + file
            .equality_ids()
            .map_or(0, |ids| std::mem::size_of_val(ids.as_slice()))
        + file.referenced_data_file().map_or(0, |path| path.len())
}

fn primitive_heap_size(value: &PrimitiveLiteral) -> usize {
    match value {
        PrimitiveLiteral::String(value) => value.capacity(),
        PrimitiveLiteral::Binary(value) => value.capacity(),
        _ => 0,
    }
}
