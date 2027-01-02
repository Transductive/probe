//! Spark-compatible metadata schemas and rows derived from native Iceberg objects.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use datafusion::{
    arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit},
    common::{Result, ScalarValue as S},
};
use iceberg::spec::{
    DataContentType, DataFile, Datum, FieldSummary, Literal, ManifestContentType, ManifestFile,
    Snapshot, SnapshotReference, SnapshotRetention, TableMetadata, Type,
};

use super::{
    names::Kind,
    values::{
        PartitionLayout, bounds, counts, external, invalid, list, list_type, long, map_types,
        partition_type, strings, structure,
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

pub(super) fn schema(kind: Kind, layout: &PartitionLayout) -> Result<SchemaRef> {
    let (string_map, count_map, bounds_map) = map_types()?;
    let fields = match kind {
        Kind::Snapshots => vec![
            timestamp("committed_at"),
            l("snapshot_id"),
            l("parent_id"),
            s("operation"),
            s("manifest_list"),
            f("summary", string_map),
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
    Ok(Arc::new(Schema::new(fields)))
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

pub(super) fn snapshot(snapshot: &Snapshot) -> Result<Row> {
    let summary = snapshot.summary();
    Ok(vec![
        ts(Some(snapshot.timestamp_ms()))?,
        S::Int64(Some(snapshot.snapshot_id())),
        S::Int64(snapshot.parent_snapshot_id()),
        S::Utf8(Some(summary.operation.as_str().into())),
        S::Utf8(Some(snapshot.manifest_list().into())),
        strings(summary.additional_properties.clone())?,
    ])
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
    metadata: &TableMetadata,
    ancestors: &HashSet<i64>,
    log: &iceberg::spec::SnapshotLog,
) -> Result<Row> {
    let parent = metadata
        .snapshot_by_id(log.snapshot_id)
        .and_then(|snapshot| snapshot.parent_snapshot_id());
    Ok(vec![
        ts(Some(log.timestamp_ms))?,
        S::Int64(Some(log.snapshot_id)),
        S::Int64(parent),
        S::Boolean(Some(ancestors.contains(&log.snapshot_id))),
    ])
}

/// Iceberg 0.11 does not expose reference iteration. Its public metadata serialization
/// is the only way to enumerate named branches and tags without a second catalog lookup.
pub(super) fn refs(metadata: &TableMetadata) -> Result<HashMap<String, SnapshotReference>> {
    let mut json = serde_json::to_value(metadata).map_err(external)?;
    let mut refs: HashMap<String, SnapshotReference> = serde_json::from_value(
        json.get_mut("refs")
            .filter(|value| !value.is_null())
            .map(std::mem::take)
            .unwrap_or_else(|| serde_json::json!({})),
    )
    .map_err(external)?;
    if let Some(id) = metadata.current_snapshot_id() {
        refs.entry("main".into()).or_insert_with(|| {
            SnapshotReference::new(id, SnapshotRetention::branch(None, None, None))
        });
    }
    Ok(refs)
}

pub(super) fn reference(name: String, reference: SnapshotReference) -> Row {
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
    vec![
        S::Utf8(Some(name)),
        S::Utf8(Some(kind.into())),
        S::Int64(Some(reference.snapshot_id)),
        S::Int64(ref_age),
        S::Int32(min),
        S::Int64(age),
    ]
}

fn manifest_count(value: Option<u32>, matches: bool) -> Result<S> {
    Ok(S::Int32(if matches {
        value.map(i32::try_from).transpose().map_err(external)?
    } else {
        Some(0)
    }))
}

pub(super) fn manifest(metadata: &TableMetadata, manifest: &ManifestFile) -> Result<Row> {
    let data = manifest.content == ManifestContentType::Data;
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
    Ok(vec![
        S::Int32(Some(manifest.content as i32)),
        S::Utf8(Some(manifest.manifest_path.clone())),
        S::Int64(Some(manifest.manifest_length)),
        S::Int32(Some(manifest.partition_spec_id)),
        S::Int64(Some(manifest.added_snapshot_id)),
        manifest_count(manifest.added_files_count, data)?,
        manifest_count(manifest.existing_files_count, data)?,
        manifest_count(manifest.deleted_files_count, data)?,
        manifest_count(manifest.added_files_count, !data)?,
        manifest_count(manifest.existing_files_count, !data)?,
        manifest_count(manifest.deleted_files_count, !data)?,
        list(summaries, &DataType::Struct(summary_fields()))?,
    ])
}

pub(super) fn file(
    layout: &PartitionLayout,
    spec: &iceberg::spec::PartitionSpec,
    file: &DataFile,
) -> Result<Row> {
    let mut row = vec![
        S::Int32(Some(file.content_type() as i32)),
        S::Utf8(Some(file.file_path().into())),
        S::Utf8(Some(file.file_format().to_string().to_uppercase())),
        S::Int32(Some(spec.spec_id())),
    ];
    if !layout.is_empty() {
        row.push(structure(
            &layout.fields,
            &layout.values(spec, file.partition())?,
        )?);
    }
    row.extend([
        S::Int64(Some(long(file.record_count())?)),
        S::Int64(Some(long(file.file_size_in_bytes())?)),
        counts(file.column_sizes())?,
        counts(file.value_counts())?,
        counts(file.null_value_counts())?,
        counts(file.nan_value_counts())?,
        bounds(file.lower_bounds())?,
        bounds(file.upper_bounds())?,
        S::Binary(file.key_metadata().map(<[u8]>::to_vec)),
        list(
            file.split_offsets()
                .map(|values| values.iter().map(|v| S::Int64(Some(*v))).collect()),
            &DataType::Int64,
        )?,
        list(
            file.equality_ids()
                .map(|values| values.into_iter().map(|v| S::Int32(Some(v))).collect()),
            &DataType::Int32,
        )?,
        S::Int32(file.sort_order_id()),
        S::Int64(file.first_row_id()),
        S::Utf8(file.referenced_data_file()),
        S::Int64(file.content_offset()),
        S::Int64(file.content_size_in_bytes()),
    ]);
    Ok(row)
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

    pub(super) fn row(self, layout: &PartitionLayout, values: &[S]) -> Result<Row> {
        let mut row = Vec::new();
        if !layout.is_empty() {
            row.extend([
                structure(&layout.fields, values)?,
                S::Int32(Some(self.spec)),
            ]);
        }
        row.extend([
            S::Int64(Some(self.records[0])),
            S::Int32(Some(self.files[0])),
            S::Int64(Some(self.bytes)),
            S::Int64(Some(self.records[1])),
            S::Int32(Some(self.files[1])),
            S::Int64(Some(self.records[2])),
            S::Int32(Some(self.files[2])),
            ts(self.updated.map(|(time, _)| time))?,
            S::Int64(self.updated.map(|(_, id)| id)),
        ]);
        Ok(row)
    }
}
