//! Spark-compatible metadata schemas and rows derived from native Iceberg objects.

use std::{
    collections::{HashMap, HashSet},
    io::{self, Write},
    sync::Arc,
};

use datafusion::{
    arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit},
    common::{Result, ScalarValue as S},
    execution::memory_pool::MemoryReservation,
};
use iceberg::spec::{
    DataContentType, DataFile, Datum, FieldSummary, Literal, ManifestContentType, ManifestFile,
    Snapshot, SnapshotReference, SnapshotRetention, TableMetadata, Type,
};

use super::{
    names::Kind,
    values::{
        PartitionLayout, PartitionProjection, bounds, counts, external, invalid, list, list_type,
        long, map_type, partition_type, strings, structure,
    },
};

pub(super) type Row = Vec<S>;

fn f(name: &str, ty: DataType) -> Field {
    Field::new(name, ty, true)
}
fn i(name: &str) -> Field {
    f(name, DataType::Int32)
}
fn l(name: &str) -> Field {
    f(name, DataType::Int64)
}
fn s(name: &str) -> Field {
    f(name, DataType::Utf8)
}
fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
}
fn timestamp(name: &str) -> Field {
    f(name, timestamp_type())
}
fn summary_fields() -> Fields {
    vec![
        f("contains_null", DataType::Boolean),
        f("contains_nan", DataType::Boolean),
        s("lower_bound"),
        s("upper_bound"),
    ]
    .into()
}

pub(super) fn schema(kind: Kind, layout: &PartitionLayout) -> SchemaRef {
    let fields = match kind {
        Kind::Snapshots => vec![
            timestamp("committed_at"),
            l("snapshot_id"),
            l("parent_id"),
            s("operation"),
            s("manifest_list"),
            f("summary", map_type(DataType::Utf8, DataType::Utf8)),
        ],
        Kind::History => vec![
            timestamp("made_current_at"),
            l("snapshot_id"),
            l("parent_id"),
            f("is_current_ancestor", DataType::Boolean),
        ],
        Kind::Refs => vec![
            s("name"),
            s("type"),
            l("snapshot_id"),
            l("max_reference_age_in_ms"),
            i("min_snapshots_to_keep"),
            l("max_snapshot_age_in_ms"),
        ],
        Kind::Manifests => vec![
            i("content"),
            s("path"),
            l("length"),
            i("partition_spec_id"),
            l("added_snapshot_id"),
            i("added_data_files_count"),
            i("existing_data_files_count"),
            i("deleted_data_files_count"),
            i("added_delete_files_count"),
            i("existing_delete_files_count"),
            i("deleted_delete_files_count"),
            f(
                "partition_summaries",
                list_type(DataType::Struct(summary_fields())),
            ),
        ],
        Kind::Files | Kind::DataFiles | Kind::DeleteFiles => {
            let count_map = map_type(DataType::Int32, DataType::Int64);
            let bounds_map = map_type(DataType::Int32, DataType::Binary);
            let mut fields = vec![i("content"), s("file_path"), s("file_format"), i("spec_id")];
            if !layout.is_empty() {
                fields.push(f("partition", DataType::Struct(layout.fields.clone())));
            }
            fields.extend([
                l("record_count"),
                l("file_size_in_bytes"),
                f("column_sizes", count_map.clone()),
                f("value_counts", count_map.clone()),
                f("null_value_counts", count_map.clone()),
                f("nan_value_counts", count_map),
                f("lower_bounds", bounds_map.clone()),
                f("upper_bounds", bounds_map),
                f("key_metadata", DataType::Binary),
                f("split_offsets", list_type(DataType::Int64)),
                f("equality_ids", list_type(DataType::Int32)),
                i("sort_order_id"),
                l("first_row_id"),
                s("referenced_data_file"),
                l("content_offset"),
                l("content_size_in_bytes"),
            ]);
            fields
        }
        Kind::Partitions => {
            let mut fields = Vec::new();
            if !layout.is_empty() {
                fields.extend([
                    f("partition", DataType::Struct(layout.fields.clone())),
                    i("spec_id"),
                ]);
            }
            fields.extend([
                l("record_count"),
                i("file_count"),
                l("total_data_file_size_in_bytes"),
                l("position_delete_record_count"),
                i("position_delete_file_count"),
                l("equality_delete_record_count"),
                i("equality_delete_file_count"),
                timestamp("last_updated_at"),
                l("last_updated_snapshot_id"),
            ]);
            fields
        }
    };
    Arc::new(Schema::new(fields))
}

/// Build only requested columns, in DataFusion's projected order (including duplicates).
/// Coupling each value to its field name avoids relying on parallel schema/row positions.
fn project(schema: &Schema, mut value: impl FnMut(&str) -> Result<S>) -> Result<Row> {
    schema
        .fields()
        .iter()
        .map(|field| value(field.name()))
        .collect()
}

fn unknown_column(name: &str) -> datafusion::common::DataFusionError {
    invalid(format!("unknown Iceberg metadata column {name}"))
}

fn ts(ms: Option<i64>) -> Result<S> {
    let micros = ms
        .map(|ms| {
            ms.checked_mul(1000)
                .ok_or_else(|| invalid("snapshot timestamp overflows microseconds"))
        })
        .transpose()?;
    Ok(S::TimestampMicrosecond(micros, Some("+00:00".into())))
}

pub(super) fn snapshot(schema: &Schema, snapshot: &Snapshot) -> Result<Row> {
    let summary = snapshot.summary();
    project(schema, |name| {
        Ok(match name {
            "committed_at" => ts(Some(snapshot.timestamp_ms()))?,
            "snapshot_id" => S::Int64(Some(snapshot.snapshot_id())),
            "parent_id" => S::Int64(snapshot.parent_snapshot_id()),
            "operation" => S::Utf8(Some(summary.operation.as_str().into())),
            "manifest_list" => S::Utf8(Some(snapshot.manifest_list().into())),
            "summary" => strings(&summary.additional_properties)?,
            _ => return Err(unknown_column(name)),
        })
    })
}

pub(super) fn ancestors(metadata: &TableMetadata) -> HashSet<i64> {
    let mut ancestors = HashSet::new();
    let mut current = metadata.current_snapshot();
    while let Some(snapshot) = current {
        if !ancestors.insert(snapshot.snapshot_id()) {
            break;
        }
        current = snapshot
            .parent_snapshot_id()
            .and_then(|id| metadata.snapshot_by_id(id));
    }
    ancestors
}

pub(super) fn history(
    schema: &Schema,
    metadata: &TableMetadata,
    ancestors: &HashSet<i64>,
    log: &iceberg::spec::SnapshotLog,
) -> Result<Row> {
    project(schema, |name| {
        Ok(match name {
            "made_current_at" => ts(Some(log.timestamp_ms))?,
            "snapshot_id" => S::Int64(Some(log.snapshot_id)),
            "parent_id" => S::Int64(
                metadata
                    .snapshot_by_id(log.snapshot_id)
                    .and_then(|snapshot| snapshot.parent_snapshot_id()),
            ),
            "is_current_ancestor" => S::Boolean(Some(ancestors.contains(&log.snapshot_id))),
            _ => return Err(unknown_column(name)),
        })
    })
}

/// The pinned Iceberg Rust revision does not expose reference iteration. Its public metadata serialization
/// is the only way to enumerate named branches and tags without a second catalog lookup.
pub(super) fn refs(
    metadata: &TableMetadata,
    memory: &MemoryReservation,
) -> Result<HashMap<String, SnapshotReference>> {
    #[derive(serde::Deserialize)]
    struct References {
        refs: Option<HashMap<String, SnapshotReference>>,
    }
    // Deserialize only refs; avoid building a second full JSON value tree for every snapshot.
    let mut output = ReferenceJson {
        bytes: Vec::new(),
        memory,
    };
    serde_json::to_writer(&mut output, metadata).map_err(external)?;
    let mut refs = serde_json::from_slice::<References>(&output.bytes)
        .map_err(external)?
        .refs
        .unwrap_or_default();
    drop(output);
    if let Some(id) = metadata.current_snapshot_id() {
        refs.entry("main".into()).or_insert_with(|| {
            SnapshotReference::new(id, SnapshotRetention::branch(None, None, None))
        });
    }
    memory.try_resize(
        refs.capacity()
            .saturating_mul(std::mem::size_of::<(String, SnapshotReference)>() + 16)
            .saturating_add(refs.keys().map(String::capacity).sum::<usize>()),
    )?;
    Ok(refs)
}

/// Charge the temporary serialized metadata before growing its buffer. The native
/// serializer's own internal table-metadata clone remains an upstream allocation.
struct ReferenceJson<'a> {
    bytes: Vec<u8>,
    memory: &'a MemoryReservation,
}

impl Write for ReferenceJson<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let required = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("serialized metadata size overflow"))?;
        if required > self.bytes.capacity() {
            let capacity = required.max(self.bytes.capacity().saturating_mul(2));
            self.memory.try_resize(capacity).map_err(io::Error::other)?;
            self.bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .map_err(io::Error::other)?;
            self.memory
                .try_resize(self.bytes.capacity())
                .map_err(io::Error::other)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn reference(schema: &Schema, name: &str, reference: &SnapshotReference) -> Result<Row> {
    let (kind, ref_age, min, age) = match reference.retention {
        SnapshotRetention::Branch {
            min_snapshots_to_keep,
            max_snapshot_age_ms,
            max_ref_age_ms,
        } => (
            "BRANCH",
            max_ref_age_ms,
            min_snapshots_to_keep,
            max_snapshot_age_ms,
        ),
        SnapshotRetention::Tag { max_ref_age_ms } => ("TAG", max_ref_age_ms, None, None),
    };
    project(schema, |column| {
        Ok(match column {
            "name" => S::Utf8(Some(name.to_owned())),
            "type" => S::Utf8(Some(kind.into())),
            "snapshot_id" => S::Int64(Some(reference.snapshot_id)),
            "max_reference_age_in_ms" => S::Int64(ref_age),
            "min_snapshots_to_keep" => S::Int32(min),
            "max_snapshot_age_in_ms" => S::Int64(age),
            _ => return Err(unknown_column(column)),
        })
    })
}

fn manifest_count(value: Option<u32>, matches: bool) -> Result<S> {
    Ok(S::Int32(if matches {
        value.map(i32::try_from).transpose().map_err(external)?
    } else {
        Some(0)
    }))
}

fn manifest_summaries(metadata: &TableMetadata, manifest: &ManifestFile) -> Result<S> {
    let summaries = manifest
        .partitions
        .as_ref()
        .map(|summaries| -> Result<Vec<S>> {
            let spec = metadata
                .partition_spec_by_id(manifest.partition_spec_id)
                .ok_or_else(|| invalid("manifest partition spec missing"))?;
            let partition_type = partition_type(metadata, spec)?;
            if summaries.len() != spec.fields().len() {
                return Err(invalid(
                    "manifest partition summary count does not match spec",
                ));
            }
            summaries
                .iter()
                .zip(spec.fields())
                .zip(partition_type.fields())
                .map(|((summary, field), ty)| {
                    let Type::Primitive(primitive) = ty.field_type.as_ref() else {
                        return Err(invalid("non-primitive partition field"));
                    };
                    let human = |bytes: Option<&[u8]>| -> Result<S> {
                        let value = bytes
                            .map(|bytes| Datum::try_from_bytes(bytes, primitive.clone()))
                            .transpose()
                            .map_err(external)?;
                        Ok(S::Utf8(value.map(|datum| {
                            field.transform.to_human_string(
                                &ty.field_type,
                                Some(&Literal::Primitive(datum.literal().clone())),
                            )
                        })))
                    };
                    let FieldSummary {
                        contains_null,
                        contains_nan,
                        lower_bound,
                        upper_bound,
                    } = summary;
                    structure(
                        &summary_fields(),
                        &[
                            S::Boolean(Some(*contains_null)),
                            S::Boolean(*contains_nan),
                            human(lower_bound.as_deref().map(Vec::as_slice))?,
                            human(upper_bound.as_deref().map(Vec::as_slice))?,
                        ],
                    )
                })
                .collect()
        })
        .transpose()?;
    list(summaries, &DataType::Struct(summary_fields()))
}

pub(super) fn manifest(
    schema: &Schema,
    metadata: &TableMetadata,
    manifest: &ManifestFile,
) -> Result<Row> {
    let data = manifest.content == ManifestContentType::Data;
    project(schema, |name| {
        Ok(match name {
            "content" => S::Int32(Some(manifest.content as i32)),
            "path" => S::Utf8(Some(manifest.manifest_path.clone())),
            "length" => S::Int64(Some(manifest.manifest_length)),
            "partition_spec_id" => S::Int32(Some(manifest.partition_spec_id)),
            "added_snapshot_id" => S::Int64(Some(manifest.added_snapshot_id)),
            "added_data_files_count" => manifest_count(manifest.added_files_count, data)?,
            "existing_data_files_count" => manifest_count(manifest.existing_files_count, data)?,
            "deleted_data_files_count" => manifest_count(manifest.deleted_files_count, data)?,
            "added_delete_files_count" => manifest_count(manifest.added_files_count, !data)?,
            "existing_delete_files_count" => manifest_count(manifest.existing_files_count, !data)?,
            "deleted_delete_files_count" => manifest_count(manifest.deleted_files_count, !data)?,
            "partition_summaries" => manifest_summaries(metadata, manifest)?,
            _ => return Err(unknown_column(name)),
        })
    })
}

pub(super) fn file(
    schema: &Schema,
    layout: &PartitionLayout,
    projection: &PartitionProjection,
    file: &DataFile,
) -> Result<Row> {
    project(schema, |name| {
        Ok(match name {
            "content" => S::Int32(Some(file.content_type() as i32)),
            "file_path" => S::Utf8(Some(file.file_path().into())),
            "file_format" => S::Utf8(Some(file.file_format().to_string().to_uppercase())),
            "spec_id" => S::Int32(Some(projection.spec_id)),
            "partition" => structure(
                &layout.fields,
                &projection.values(layout, file.partition())?,
            )?,
            "record_count" => S::Int64(Some(long(file.record_count())?)),
            "file_size_in_bytes" => S::Int64(Some(long(file.file_size_in_bytes())?)),
            "column_sizes" => counts(file.column_sizes())?,
            "value_counts" => counts(file.value_counts())?,
            "null_value_counts" => counts(file.null_value_counts())?,
            "nan_value_counts" => counts(file.nan_value_counts())?,
            "lower_bounds" => bounds(file.lower_bounds())?,
            "upper_bounds" => bounds(file.upper_bounds())?,
            "key_metadata" => S::Binary(file.key_metadata().map(<[u8]>::to_vec)),
            "split_offsets" => list(
                file.split_offsets()
                    .map(|values| values.iter().map(|v| S::Int64(Some(*v))).collect()),
                &DataType::Int64,
            )?,
            "equality_ids" => list(
                file.equality_ids()
                    .map(|values| values.into_iter().map(|v| S::Int32(Some(v))).collect()),
                &DataType::Int32,
            )?,
            "sort_order_id" => S::Int32(file.sort_order_id()),
            "first_row_id" => S::Int64(file.first_row_id()),
            "referenced_data_file" => S::Utf8(file.referenced_data_file()),
            "content_offset" => S::Int64(file.content_offset()),
            "content_size_in_bytes" => S::Int64(file.content_size_in_bytes()),
            _ => return Err(unknown_column(name)),
        })
    })
}

/// Aggregate live data and delete file counts; record counts are pre-delete, as in Spark.
#[derive(Default)]
pub(super) struct PartitionStats {
    spec: i32,
    records: [i64; 3],
    files: [i32; 3],
    bytes: i64,
    updated: Option<(i64, i64)>,
}

impl PartitionStats {
    pub(super) fn update(
        &mut self,
        spec_id: i32,
        file: &DataFile,
        snapshot: Option<&Snapshot>,
    ) -> Result<()> {
        let index = match file.content_type() {
            DataContentType::Data => 0,
            DataContentType::PositionDeletes => 1,
            DataContentType::EqualityDeletes => 2,
        };
        self.records[index] = self.records[index]
            .checked_add(long(file.record_count())?)
            .ok_or_else(|| invalid("partition record count overflow"))?;
        self.files[index] = self.files[index]
            .checked_add(1)
            .ok_or_else(|| invalid("partition file count overflow"))?;
        if index == 0 {
            self.bytes = self
                .bytes
                .checked_add(long(file.file_size_in_bytes())?)
                .ok_or_else(|| invalid("partition byte count overflow"))?;
        }
        if let Some(snapshot) = snapshot
            && self
                .updated
                .is_none_or(|(time, _)| snapshot.timestamp_ms() > time)
        {
            self.updated = Some((snapshot.timestamp_ms(), snapshot.snapshot_id()));
            self.spec = spec_id;
        }
        Ok(())
    }

    pub(super) fn row(
        self,
        schema: &Schema,
        layout: &PartitionLayout,
        values: &[S],
    ) -> Result<Row> {
        project(schema, |name| {
            Ok(match name {
                "partition" => structure(&layout.fields, values)?,
                "spec_id" => S::Int32(Some(self.spec)),
                "record_count" => S::Int64(Some(self.records[0])),
                "file_count" => S::Int32(Some(self.files[0])),
                "total_data_file_size_in_bytes" => S::Int64(Some(self.bytes)),
                "position_delete_record_count" => S::Int64(Some(self.records[1])),
                "position_delete_file_count" => S::Int32(Some(self.files[1])),
                "equality_delete_record_count" => S::Int64(Some(self.records[2])),
                "equality_delete_file_count" => S::Int32(Some(self.files[2])),
                "last_updated_at" => ts(self.updated.map(|(time, _)| time))?,
                "last_updated_snapshot_id" => S::Int64(self.updated.map(|(_, id)| id)),
                _ => return Err(unknown_column(name)),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use iceberg::spec::{DataFileBuilder, DataFileFormat, PartitionSpec};

    #[test]
    fn projected_file_rows_skip_unrequested_statistics_and_preserve_order() {
        let layout = PartitionLayout::default();
        let projection = layout.projection(&PartitionSpec::unpartition_spec());
        let schema = schema(Kind::Files, &layout);
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://test/example.parquet".to_owned())
            .file_format(DataFileFormat::Parquet)
            .record_count(42)
            .file_size_in_bytes(100)
            // This deliberately exceeds Iceberg's signed long representation. Other
            // projections must not construct this map or trigger its conversion error.
            .column_sizes(HashMap::from([(1, u64::MAX)]))
            .build()
            .unwrap();
        let projected = schema.project(&[4, 1, 4]).unwrap();
        let row = super::file(&projected, &layout, &projection, &file).unwrap();
        assert_eq!(
            row,
            vec![
                S::Int64(Some(42)),
                S::Utf8(Some("s3://test/example.parquet".into())),
                S::Int64(Some(42))
            ]
        );
        assert!(
            super::file(&schema.project(&[]).unwrap(), &layout, &projection, &file)
                .unwrap()
                .is_empty()
        );
        assert!(super::file(&schema, &layout, &projection, &file).is_err());
    }

    #[test]
    fn declared_map_types_match_native_values() {
        let schema = schema(Kind::Files, &PartitionLayout::default());
        assert_eq!(
            schema.field_with_name("column_sizes").unwrap().data_type(),
            &counts(&HashMap::new()).unwrap().data_type()
        );
        assert_eq!(
            schema.field_with_name("lower_bounds").unwrap().data_type(),
            &bounds(&HashMap::new()).unwrap().data_type()
        );
        assert_eq!(
            map_type(DataType::Utf8, DataType::Utf8),
            strings(&HashMap::new()).unwrap().data_type()
        );
    }

    #[test]
    fn reference_serialization_respects_the_engine_memory_pool() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(32));
        let memory = MemoryConsumer::new("reference test").register(&pool);
        let mut output = ReferenceJson {
            bytes: Vec::new(),
            memory: &memory,
        };
        output.write_all(b"small").unwrap();
        assert!(output.write_all(&[0; 64]).is_err());
        assert_eq!(output.bytes, b"small");
        drop(output);
        drop(memory);
        assert_eq!(pool.reserved(), 0);
    }
}
