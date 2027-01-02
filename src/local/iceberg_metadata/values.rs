//! Arrow representations of Iceberg file statistics and partition fields.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use datafusion::{
    arrow::{
        array::{
            BinaryBuilder, Int32Builder, Int64Builder, MapBuilder, StringBuilder, StructArray,
            builder::MapFieldNames,
        },
        datatypes::{DataType, Field, Fields, TimeUnit},
    },
    common::{DataFusionError, Result, ScalarValue},
};
use iceberg::{
    arrow::type_to_arrow_type,
    spec::{Datum, Literal, PartitionSpec, PrimitiveLiteral, Struct, TableMetadata, Transform},
};

pub(super) fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

pub(super) fn invalid(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(message.into())
}

pub(super) fn long(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(external)
}

pub(super) fn strings(values: &HashMap<String, String>) -> Result<ScalarValue> {
    let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for (key, value) in values {
        builder.keys().append_value(key);
        builder.values().append_value(value);
    }
    builder.append(true)?;
    Ok(ScalarValue::Map(Arc::new(builder.finish())))
}

pub(super) fn counts(values: &HashMap<i32, u64>) -> Result<ScalarValue> {
    let mut builder = MapBuilder::new(None, Int32Builder::new(), Int64Builder::new());
    for (&key, &value) in values {
        builder.keys().append_value(key);
        builder.values().append_value(long(value)?);
    }
    // The native reader represents both an omitted map and an empty map as empty.
    builder.append(!values.is_empty())?;
    Ok(ScalarValue::Map(Arc::new(builder.finish())))
}

pub(super) fn bounds(values: &HashMap<i32, Datum>) -> Result<ScalarValue> {
    let mut builder = MapBuilder::new(None, Int32Builder::new(), BinaryBuilder::new());
    for (&key, value) in values {
        builder.keys().append_value(key);
        builder
            .values()
            .append_value(value.to_bytes().map_err(external)?);
    }
    builder.append(!values.is_empty())?;
    Ok(ScalarValue::Map(Arc::new(builder.finish())))
}

pub(super) fn map_type(key: DataType, value: DataType) -> DataType {
    let names = MapFieldNames::default();
    DataType::Map(
        Arc::new(Field::new(
            names.entry,
            DataType::Struct(
                vec![
                    Field::new(names.key, key, false),
                    Field::new(names.value, value, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    )
}

pub(super) fn structure(fields: &Fields, values: &[ScalarValue]) -> Result<ScalarValue> {
    let arrays = values
        .iter()
        .map(|value| value.to_array())
        .collect::<Result<Vec<_>>>()?;
    Ok(ScalarValue::Struct(Arc::new(StructArray::try_new(
        fields.clone(),
        arrays,
        None,
    )?)))
}

pub(super) fn list_type(element: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", element, true)))
}

pub(super) fn list(values: Option<Vec<ScalarValue>>, element: &DataType) -> Result<ScalarValue> {
    Ok(match values {
        Some(values) => ScalarValue::List(ScalarValue::new_list(&values, element, true)),
        None => ScalarValue::try_new_null(&list_type(element.clone()))?,
    })
}

/// Unified partition struct keyed by Iceberg partition field IDs, including older specs.
#[derive(Debug, Clone, Default)]
pub(super) struct PartitionLayout {
    ids: Vec<i32>,
    pub(super) fields: Fields,
}

impl PartitionLayout {
    pub(super) fn new(metadata: &TableMetadata) -> Result<Self> {
        let mut specs: Vec<_> = metadata.partition_specs_iter().collect();
        specs.sort_by_key(|spec| spec.spec_id());
        let mut fields = BTreeMap::new();
        for spec in specs {
            let partition_type = partition_type(metadata, spec)?;
            for (field, partition) in spec.fields().iter().zip(partition_type.fields()) {
                if field.transform == Transform::Void {
                    continue;
                }
                let arrow_type = type_to_arrow_type(&partition.field_type).map_err(external)?;
                fields.insert(field.field_id, Field::new(&field.name, arrow_type, true));
            }
        }
        // Renamed fields retain their ID. Distinct historical fields may reuse a name.
        let original_names: HashSet<_> =
            fields.values().map(|field| field.name().clone()).collect();
        let mut used = HashSet::new();
        let mut output = Vec::with_capacity(fields.len());
        for (id, mut field) in fields.into_iter().rev() {
            if !used.insert(field.name().clone()) {
                let mut name = format!("{}_{id}", field.name());
                while original_names.contains(&name) || used.contains(&name) {
                    name.push('_');
                }
                field = field.with_name(name);
                used.insert(field.name().clone());
            }
            output.push((id, field));
        }
        output.reverse();
        let (ids, fields): (Vec<_>, Vec<_>) = output.into_iter().unzip();
        Ok(Self {
            ids,
            fields: fields.into(),
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// Resolve field positions once per manifest instead of for every file and column.
    pub(super) fn projection(&self, spec: &PartitionSpec) -> PartitionProjection {
        let positions: HashMap<_, _> = spec
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| field.transform != Transform::Void)
            .map(|(index, field)| (field.field_id, index))
            .collect();
        let indices: Vec<_> = self
            .ids
            .iter()
            .map(|id| positions.get(id).copied())
            .collect();
        let projected_ids = self
            .ids
            .iter()
            .zip(&indices)
            .filter_map(|(id, index)| index.map(|_| *id))
            .collect::<Vec<_>>()
            .into();
        PartitionProjection {
            spec_id: spec.spec_id(),
            source_len: spec.fields().len(),
            indices,
            projected_ids,
        }
    }
}

/// Mapping from the manifest's own partition spec into the unified metadata struct.
pub(super) struct PartitionProjection {
    pub(super) spec_id: i32,
    source_len: usize,
    indices: Vec<Option<usize>>,
    pub(super) projected_ids: Arc<[i32]>,
}

impl PartitionProjection {
    /// Normalize absent partition fields to null and preserve native Arrow types.
    pub(super) fn values(
        &self,
        layout: &PartitionLayout,
        partition: &Struct,
    ) -> Result<Vec<ScalarValue>> {
        if partition.fields().len() != self.source_len {
            return Err(invalid(
                "Iceberg partition value count does not match its spec",
            ));
        }
        self.indices
            .iter()
            .zip(&layout.fields)
            .map(|(index, field)| {
                let value = index.and_then(|index| partition.fields()[index].as_ref());
                partition_scalar(value, field.data_type())
            })
            .collect()
    }
}

/// Bind a historical spec to a compatible schema, preferring the current schema.
pub(super) fn partition_type(
    metadata: &TableMetadata,
    spec: &PartitionSpec,
) -> Result<iceberg::spec::StructType> {
    if let Ok(ty) = spec.partition_type(metadata.current_schema()) {
        return Ok(ty);
    }
    let mut schemas: Vec<_> = metadata.schemas_iter().collect();
    schemas.sort_by_key(|schema| std::cmp::Reverse(schema.schema_id()));
    schemas
        .into_iter()
        .find_map(|schema| spec.partition_type(schema).ok())
        .ok_or_else(|| invalid(format!("no schema binds partition spec {}", spec.spec_id())))
}

fn partition_scalar(value: Option<&Literal>, ty: &DataType) -> Result<ScalarValue> {
    let Some(value) = value else {
        return ScalarValue::try_new_null(ty);
    };
    let Literal::Primitive(value) = value else {
        return Err(invalid("non-primitive Iceberg partition value"));
    };
    let scalar = match (value, ty) {
        (PrimitiveLiteral::Int(v), DataType::Date32) => ScalarValue::Date32(Some(*v)),
        (PrimitiveLiteral::Long(v), DataType::Time64(_)) => {
            ScalarValue::Time64Microsecond(Some(*v))
        }
        (PrimitiveLiteral::Long(v), DataType::Timestamp(TimeUnit::Microsecond, tz)) => {
            ScalarValue::TimestampMicrosecond(Some(*v), tz.clone())
        }
        (PrimitiveLiteral::Long(v), DataType::Timestamp(TimeUnit::Nanosecond, tz)) => {
            ScalarValue::TimestampNanosecond(Some(*v), tz.clone())
        }
        (PrimitiveLiteral::Int128(v), DataType::Decimal128(precision, scale)) => {
            ScalarValue::Decimal128(Some(*v), *precision, *scale)
        }
        (PrimitiveLiteral::UInt128(v), DataType::FixedSizeBinary(16)) => {
            ScalarValue::FixedSizeBinary(16, Some(v.to_be_bytes().to_vec()))
        }
        (PrimitiveLiteral::Binary(v), DataType::FixedSizeBinary(size)) => {
            ScalarValue::FixedSizeBinary(*size, Some(v.clone()))
        }
        (PrimitiveLiteral::Boolean(v), _) => ScalarValue::Boolean(Some(*v)),
        (PrimitiveLiteral::Int(v), _) => ScalarValue::Int32(Some(*v)),
        (PrimitiveLiteral::Long(v), _) => ScalarValue::Int64(Some(*v)),
        (PrimitiveLiteral::Float(v), _) => ScalarValue::Float32(Some(v.into_inner())),
        (PrimitiveLiteral::Double(v), _) => ScalarValue::Float64(Some(v.into_inner())),
        (PrimitiveLiteral::String(v), _) => ScalarValue::Utf8(Some(v.clone())),
        (PrimitiveLiteral::Binary(v), _) => ScalarValue::Binary(Some(v.clone())),
        _ => {
            return Err(invalid(format!(
                "unsupported Iceberg partition value {value:?} for {ty}"
            )));
        }
    };
    if &scalar.data_type() == ty {
        Ok(scalar)
    } else {
        scalar.cast_to(ty)
    }
}
