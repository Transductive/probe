//! Bounded Arrow IPC, JSON, and NDJSON result encoding.
//!
//! JSON normalization preserves exact large integers and decimals, disambiguates
//! duplicate field names, and converts typed map keys into JSON object names.
//! Native Arrow preserves the original schema. Chunks are sized against the
//! encoded-byte ceiling and retain reservations for transport-owned bytes.

use std::{
    collections::{HashMap, HashSet},
    io::Write,
    sync::Arc,
};

use crate::limits::{
    BudgetedWriter, EncodedLimitExceeded, Reservation, ResultBudget, batch_memory_size,
    is_encoded_limit,
};
use anyhow::Result;
use arrow::{
    array::{Array, ArrayData, MapArray, make_array},
    datatypes::{DataType, FieldRef, Fields, Schema},
    error::ArrowError,
    json::writer::{
        Encoder, EncoderFactory, EncoderOptions, JsonArray, LineDelimited, NullableEncoder,
        WriterBuilder, make_encoder,
    },
    record_batch::RecordBatch,
    util::display::{ArrayFormatter, FormatOptions},
};

mod dictionary;

const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

#[derive(Debug)]
struct JsonEncoderFactory;

#[derive(Clone, Copy)]
enum NumberKind {
    Decimal,
    Signed,
    Unsigned,
    Float,
}

struct ExactNumberEncoder<'a> {
    values: ArrayFormatter<'a>,
    kind: NumberKind,
}

impl Encoder for ExactNumberEncoder<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        let text = self.values.value(idx).to_string();
        let (text, quoted) = match self.kind {
            NumberKind::Decimal => (text.as_str(), true),
            NumberKind::Signed => (
                text.as_str(),
                text.parse::<i64>()
                    .is_ok_and(|value| value.unsigned_abs() > MAX_SAFE_INTEGER),
            ),
            NumberKind::Unsigned => (
                text.as_str(),
                text.parse::<u64>()
                    .is_ok_and(|value| value > MAX_SAFE_INTEGER),
            ),
            NumberKind::Float => match text.as_str() {
                "NaN" | "nan" => ("NaN", true),
                "inf" | "Infinity" => ("Infinity", true),
                "-inf" | "-Infinity" => ("-Infinity", true),
                _ => (text.as_str(), false),
            },
        };
        if quoted {
            out.push(b'"');
        }
        out.extend_from_slice(text.as_bytes());
        if quoted {
            out.push(b'"');
        }
    }
}

/// JSON object names are strings. Use Arrow's display format for other key
/// types, adding suffixes only if their display strings collide.
struct StringifiedMapEncoder<'a> {
    offsets: &'a [i32],
    keys: ArrayFormatter<'a>,
    integer_keys: bool,
    values: NullableEncoder<'a>,
    explicit_nulls: bool,
}

impl Encoder for StringifiedMapEncoder<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        out.push(b'{');
        let mut first = true;
        let mut used_names = HashSet::new();
        for entry in self.offsets[idx] as usize..self.offsets[idx + 1] as usize {
            let is_null = self.values.is_null(entry);
            if is_null && !self.explicit_nulls {
                continue;
            }
            if !first {
                out.push(b',');
            }
            first = false;
            if self.integer_keys {
                // Integer keys have a unique decimal representation and need no escaping.
                write!(out, "\"{}\"", self.keys.value(entry))
                    .expect("writing to a Vec cannot fail");
            } else {
                let name = self.keys.value(entry).to_string();
                let mut unique = name.clone();
                let mut suffix = 2;
                while !used_names.insert(unique.clone()) {
                    unique = format!("{name}_{suffix}");
                    suffix += 1;
                }
                serde_json::to_writer(&mut *out, &unique)
                    .expect("writing a JSON string to a Vec cannot fail");
            }
            out.push(b':');
            if is_null {
                out.extend_from_slice(b"null");
            } else {
                self.values.encode(entry, out);
            }
        }
        out.push(b'}');
    }
}

impl EncoderFactory for JsonEncoderFactory {
    fn make_default_encoder<'a>(
        &self,
        _field: &'a FieldRef,
        array: &'a dyn Array,
        options: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
        if let Some(map) = array.as_any().downcast_ref::<MapArray>()
            && !matches!(
                map.key_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        {
            if map.keys().logical_null_count() != 0 || map.entries().null_count() != 0 {
                return Err(ArrowError::InvalidArgumentError(
                    "Encountered nulls in MapArray keys or entries".to_owned(),
                ));
            }
            let encoder = StringifiedMapEncoder {
                offsets: map.value_offsets(),
                keys: ArrayFormatter::try_new(map.keys().as_ref(), &FormatOptions::default())?,
                integer_keys: map.key_type().is_integer(),
                values: make_encoder(&map.entries().fields()[1], map.values().as_ref(), options)?,
                explicit_nulls: options.explicit_nulls(),
            };
            return Ok(Some(NullableEncoder::new(
                Box::new(encoder),
                map.nulls().cloned(),
            )));
        }
        let kind = match array.data_type() {
            DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _) => NumberKind::Decimal,
            DataType::Int64 => NumberKind::Signed,
            DataType::UInt64 => NumberKind::Unsigned,
            DataType::Float16 | DataType::Float32 | DataType::Float64 => NumberKind::Float,
            _ => return Ok(None),
        };
        let values = ArrayFormatter::try_new(array, &FormatOptions::default())?;
        Ok(Some(NullableEncoder::new(
            Box::new(ExactNumberEncoder { values, kind }),
            array.nulls().cloned(),
        )))
    }
}

/// JSON object keys must be unique. Preserve original names when possible and
/// reserve all original names before generating suffixes for duplicates.
fn unique_names(fields: &Fields) -> Vec<String> {
    let originals: HashSet<_> = fields.iter().map(|field| field.name().as_str()).collect();
    let mut occurrences = HashMap::<&str, usize>::new();
    fields
        .iter()
        .map(|field| {
            let name = field.name().as_str();
            let occurrence = occurrences.entry(name).or_default();
            *occurrence += 1;
            if *occurrence == 1 {
                return name.to_owned();
            }
            loop {
                let candidate = format!("{name}_{occurrence}");
                if !originals.contains(candidate.as_str()) {
                    return candidate;
                }
                *occurrence += 1;
            }
        })
        .collect()
}

fn json_field(field: &FieldRef, name: &str) -> FieldRef {
    let data_type = json_type(field.data_type());
    if field.name() == name && field.data_type() == &data_type {
        return field.clone();
    }
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_name(name)
            .with_data_type(data_type),
    )
}

fn json_fields(fields: &Fields) -> Fields {
    fields
        .iter()
        .zip(unique_names(fields))
        .map(|(field, name)| json_field(field, &name))
        .collect()
}

fn json_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Struct(fields) => DataType::Struct(json_fields(fields)),
        DataType::List(field) => DataType::List(json_field(field, field.name())),
        DataType::LargeList(field) => DataType::LargeList(json_field(field, field.name())),
        DataType::ListView(field) => DataType::ListView(json_field(field, field.name())),
        DataType::LargeListView(field) => DataType::LargeListView(json_field(field, field.name())),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(json_field(field, field.name()), *size)
        }
        DataType::Map(field, sorted) => DataType::Map(json_field(field, field.name()), *sorted),
        DataType::Dictionary(key, value) => {
            DataType::Dictionary(key.clone(), Box::new(json_type(value)))
        }
        DataType::RunEndEncoded(ends, values) => {
            DataType::RunEndEncoded(ends.clone(), json_field(values, values.name()))
        }
        other => other.clone(),
    }
}

pub(crate) fn json_schema(schema: &Schema) -> Schema {
    Schema::new_with_metadata(json_fields(schema.fields()), schema.metadata().clone())
}

// Rename nested schemas while retaining the original Arrow buffers and nulls.
fn json_array_data(data: ArrayData) -> Result<ArrayData> {
    let data_type = json_type(data.data_type());
    if data.data_type() == &data_type {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(json_array_data)
        .collect::<Result<Vec<_>>>()?;
    Ok(data
        .into_builder()
        .data_type(data_type)
        .child_data(children)
        .build()?)
}

fn json_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let normalized = json_schema(&schema);
    if schema.as_ref() == &normalized {
        return Ok(batch.clone());
    }
    let columns = batch
        .columns()
        .iter()
        .zip(normalized.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                Ok(column.clone())
            } else {
                Ok(make_array(json_array_data(column.to_data())?))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::new(normalized), columns)?)
}

pub(crate) struct EncodedRows {
    pub rows: Vec<serde_json::Value>,
    pub bytes: usize,
    pub reservations: Vec<Reservation>,
}

/// Count the exact JSON representation without retaining an encoded response.
pub(crate) fn serialized_size(value: &impl serde::Serialize) -> Result<usize> {
    #[derive(Default)]
    struct Counter(usize);
    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter::default();
    serde_json::to_writer(&mut counter, value)?;
    Ok(counter.0)
}

/// Encode only the next fitting slice. Retry exclusively on the encoded-size
/// limit, preserving failures caused by the shared memory budget or data.
pub(crate) fn fit_chunk<T>(
    batch: &RecordBatch,
    offset: usize,
    preferred_rows: usize,
    mut encode: impl FnMut(&RecordBatch) -> Result<T>,
) -> Result<(T, usize)> {
    let mut rows = preferred_rows.min(batch.num_rows() - offset);
    loop {
        match encode(&batch.slice(offset, rows)) {
            Ok(value) => return Ok((value, rows)),
            Err(error) if rows > 1 && is_encoded_limit(&error) => rows = rows.div_ceil(2),
            Err(error) => return Err(error),
        }
    }
}

/// IPC slicing retains shared dictionaries. Compact their referenced values
/// only when the original encoding cannot fit the configured message limit.
pub(crate) fn fit_ipc_chunk<T>(
    batch: &RecordBatch,
    offset: usize,
    preferred_rows: usize,
    budget: &Arc<ResultBudget>,
    mut encode: impl FnMut(&RecordBatch) -> Result<T>,
) -> Result<(T, usize)> {
    let has_dictionary = batch
        .schema()
        .fields()
        .iter()
        .any(|field| dictionary::contains_dictionary(field.data_type()));
    let mut compact = false;
    fit_chunk(batch, offset, preferred_rows, |slice| {
        if !compact {
            match encode(slice) {
                Err(error) if has_dictionary && is_encoded_limit(&error) => compact = true,
                result => return result,
            }
        }
        let (slice, _workspace) = dictionary::compact_batch(slice, budget)?;
        encode(&slice)
    })
}

// Before parsing, account for decoded strings, Value slots, array growth and
// map entries. Structural tokens outside quoted strings bound the number of
// nodes. Reserve additional space for GraphQL's corresponding Value tree.
fn json_tree_workspace(data: &[u8]) -> usize {
    let mut quoted = false;
    let mut escaped = false;
    let mut nodes = 1_usize;
    for &byte in data {
        if quoted {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                quoted = false;
            }
        } else if byte == b'"' {
            quoted = true;
        } else if matches!(byte, b'{' | b'[' | b',' | b':') {
            nodes = nodes.saturating_add(1);
        }
    }
    data.len()
        .saturating_mul(4)
        .saturating_add(nodes.saturating_mul(256))
}

pub(crate) fn json_rows(
    batch: &RecordBatch,
    limit: usize,
    budget: Arc<ResultBudget>,
) -> Result<EncodedRows> {
    let workspace = budget.reserve_batch(batch_memory_size(batch))?;
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .with_encoder_factory(Arc::new(JsonEncoderFactory))
        .build::<_, JsonArray>(BudgetedWriter::with_limit(budget.clone(), limit));
    writer.write(&json_batch(batch)?)?;
    writer.finish()?;
    let (data, encoded) = writer.into_inner().take_parts();
    let tree = budget.reserve(json_tree_workspace(&data))?;
    let rows = serde_json::from_slice(&data)?;
    let bytes = data.len();
    // The encoded JSON buffer and Arrow workspace are released here. The
    // parsed tree remains charged until the response has been serialized.
    drop(data);
    drop(encoded);
    drop(workspace);
    let reservations = vec![tree];
    Ok(EncodedRows {
        rows,
        bytes,
        reservations,
    })
}

pub(crate) fn ndjson(batch: &RecordBatch, budget: Arc<ResultBudget>) -> Result<bytes::Bytes> {
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .with_encoder_factory(Arc::new(JsonEncoderFactory))
        .build::<_, LineDelimited>(BudgetedWriter::new(budget));
    writer.write(&json_batch(batch)?)?;
    writer.finish()?;
    Ok(writer.into_inner().take())
}

pub(crate) fn arrow_chunk(
    batch: &RecordBatch,
    budget: Arc<ResultBudget>,
) -> Result<Vec<bytes::Bytes>> {
    use arrow::ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions, write_message};
    // A failed IPC write may partially mutate the dictionary tracker. Each
    // candidate slice has independent state and deterministic dictionary IDs.
    let generator = IpcDataGenerator::default();
    let options = IpcWriteOptions::default();
    let mut tracker = DictionaryTracker::new(false);
    generator.schema_to_bytes_with_dictionary_tracker(&batch.schema(), &mut tracker, &options);
    let (dictionaries, record) =
        generator.encode(batch, &mut tracker, &options, &mut Default::default())?;
    dictionaries
        .into_iter()
        .chain(std::iter::once(record))
        .map(|message| {
            let mut writer = BudgetedWriter::new(budget.clone());
            write_message(&mut writer, message, &options)?;
            Ok(writer.take())
        })
        .collect()
}

pub(crate) fn json_rows_chunk(
    batch: &RecordBatch,
    limit: usize,
    budget: Arc<ResultBudget>,
) -> Result<EncodedRows> {
    let encoded = json_rows(batch, budget.limits.encoded_bytes, budget)?;
    if serialized_size(&encoded.rows)? > limit {
        return Err(EncodedLimitExceeded.into());
    }
    Ok(encoded)
}

#[cfg(all(feature = "embedded", test))]
pub(crate) fn ndjson_size(
    batch: &RecordBatch,
    limit: usize,
    budget: &Arc<ResultBudget>,
) -> Result<Option<usize>> {
    Ok(measure_json(batch, limit, budget, false)?.map(|size| size.raw))
}

#[cfg(feature = "embedded")]
pub(crate) struct JsonPreviewSize {
    pub raw: usize,
    // Per-row canonical JSON lengths, each including a separator byte.
    pub canonical: usize,
}

#[cfg(feature = "embedded")]
pub(crate) fn measure_json(
    batch: &RecordBatch,
    limit: usize,
    budget: &Arc<ResultBudget>,
    canonical: bool,
) -> Result<Option<JsonPreviewSize>> {
    use arrow::{array::StructArray, datatypes::Field};

    if batch.num_rows() == 0 {
        return Ok(Some(JsonPreviewSize {
            raw: 0,
            canonical: 0,
        }));
    }
    if limit == 0 {
        return Ok(None);
    }
    // The buffered Arrow batch already has its own reservation. Charge
    // encoder workspace for just this batch and reuse a single row buffer.
    let _workspace = budget.reserve_batch(batch_memory_size(batch))?;
    let batch = json_batch(batch)?;
    let field = Arc::new(Field::new_struct(
        "",
        batch.schema().fields().clone(),
        false,
    ));
    let row_count = batch.num_rows();
    let array = StructArray::from(batch);
    let options = EncoderOptions::default()
        .with_explicit_nulls(true)
        .with_encoder_factory(Arc::new(JsonEncoderFactory));
    let mut encoder = make_encoder(&field, &array, &options)?;
    let mut reservation = budget.reserve(0)?;
    let mut scratch = Vec::new();
    let mut reserved_capacity = 0;
    let mut size = 0_usize;
    let mut canonical_size = 0_usize;
    for index in 0..row_count {
        scratch.clear();
        encoder.encode(index, &mut scratch);
        // Arrow's encoder accepts a Vec, so reconcile its actual capacity
        // after each row. The counter retains no accumulated encoded output.
        let capacity = scratch.capacity();
        if capacity > reserved_capacity {
            reservation.grow(capacity - reserved_capacity)?;
            reserved_capacity = capacity;
        }
        size = size.saturating_add(scratch.len()).saturating_add(1);
        if size > limit {
            return Ok(None);
        }
        if canonical {
            let _row = budget.reserve(json_tree_workspace(&scratch))?;
            let value: serde_json::Value = serde_json::from_slice(&scratch)?;
            canonical_size = canonical_size
                .saturating_add(serialized_size(&value)?)
                .saturating_add(1);
            if canonical_size > limit {
                return Ok(None);
            }
        }
    }
    Ok(Some(JsonPreviewSize {
        raw: size,
        canonical: canonical_size,
    }))
}

#[cfg(all(test, feature = "embedded"))]
mod tests {
    use super::*;
    use arrow::{
        array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder, UInt64Builder},
        array::{DictionaryArray, Int32Array, Int64Array, StringArray},
        datatypes::{Field, Int32Type},
        ipc::{reader::StreamReader, writer::StreamWriter},
    };

    #[test]
    fn arrow_slices_preserve_dictionary_arrays_in_a_single_ipc_stream() {
        let keys = Int32Array::from_iter_values((0..500).map(|index| index % 2));
        let dictionary = DictionaryArray::<Int32Type>::try_new(
            keys,
            Arc::new(StringArray::from(vec!["one", "two"])),
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            dictionary.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(dictionary)]).unwrap();
        let budget = ResultBudget::new(crate::limits::ResultLimits {
            encoded_bytes: 1000,
            ..Default::default()
        })
        .unwrap();
        let mut header =
            StreamWriter::try_new(BudgetedWriter::new(budget.clone()), &schema).unwrap();
        let mut output = header.get_mut().take().to_vec();
        let mut offset = 0;
        let mut preferred = 500;
        let mut slices = 0;
        while offset < batch.num_rows() {
            let (data, rows) = fit_chunk(&batch, offset, preferred, |slice| {
                arrow_chunk(slice, budget.clone())
            })
            .unwrap();
            for message in data {
                assert!(message.len() <= 1000);
                output.extend_from_slice(&message);
            }
            preferred = rows;
            offset += rows;
            slices += 1;
        }
        assert!(slices > 1);
        header.finish().unwrap();
        output.extend_from_slice(&header.get_mut().take());
        let reader = StreamReader::try_new(std::io::Cursor::new(output), None).unwrap();
        let mut position = 0;
        for batch in reader {
            let batch = batch.unwrap();
            let dictionary = batch
                .column(0)
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .unwrap();
            for index in 0..dictionary.len() {
                assert_eq!(dictionary.keys().value(index), position % 2);
                position += 1;
            }
        }
        assert_eq!(position, 500);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn ipc_compacts_large_dictionaries_including_nested_list_values() {
        use arrow::{array::ListArray, buffer::OffsetBuffer};
        let dictionary = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from_iter_values(0..500),
            Arc::new(StringArray::from_iter_values(
                (0..500).map(|index| format!("key{index}")),
            )),
        )
        .unwrap();
        let list = ListArray::try_new(
            Arc::new(Field::new("item", dictionary.data_type().clone(), false)),
            OffsetBuffer::new((0..=500).collect::<Vec<i32>>().into()),
            Arc::new(dictionary.clone()),
            None,
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", dictionary.data_type().clone(), false),
            Field::new("nested", list.data_type().clone(), false),
        ]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(dictionary), Arc::new(list)])
                .unwrap();
        let budget = ResultBudget::new(crate::limits::ResultLimits {
            encoded_bytes: 1000,
            ..Default::default()
        })
        .unwrap();
        let mut header =
            StreamWriter::try_new(BudgetedWriter::new(budget.clone()), &schema).unwrap();
        let mut output = header.get_mut().take().to_vec();
        let mut offset = 0;
        let mut preferred = 500;
        while offset < batch.num_rows() {
            let (data, rows) = fit_ipc_chunk(&batch, offset, preferred, &budget, |slice| {
                arrow_chunk(slice, budget.clone())
            })
            .unwrap();
            for message in data {
                assert!(message.len() <= 1000);
                output.extend_from_slice(&message);
            }
            preferred = rows;
            offset += rows;
        }
        header.finish().unwrap();
        output.extend_from_slice(&header.get_mut().take());
        let reader = StreamReader::try_new(std::io::Cursor::new(output), None).unwrap();
        let mut position = 0;
        for batch in reader {
            let batch = batch.unwrap();
            let dictionary = batch
                .column(0)
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .unwrap();
            let list = batch
                .column(1)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            for index in 0..dictionary.len() {
                let expected = format!("key{position}");
                let values = dictionary
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                assert_eq!(
                    values.value(dictionary.keys().value(index) as usize),
                    expected
                );
                let nested = list.value(index);
                let nested = nested
                    .as_any()
                    .downcast_ref::<DictionaryArray<Int32Type>>()
                    .unwrap();
                let values = nested
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                assert_eq!(values.value(nested.keys().value(0) as usize), expected);
                position += 1;
            }
        }
        assert_eq!(position, 500);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn integer_map_encoding_preserves_unsigned_keys_nulls_and_sliced_offsets() {
        let mut builder = MapBuilder::new(None, UInt64Builder::new(), StringBuilder::new());
        builder.keys().append_value(0);
        builder.values().append_value("omitted");
        builder.append(true).unwrap();
        builder.keys().append_value(u64::MAX);
        builder.values().append_value("maximum");
        builder.keys().append_value(42);
        builder.values().append_null();
        builder.append(true).unwrap();
        builder.append(false).unwrap();
        builder.append(true).unwrap();
        let array = builder.finish().slice(1, 3);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "m",
                array.data_type().clone(),
                true,
            )])),
            vec![Arc::new(array)],
        )
        .unwrap();
        let budget = ResultBudget::new(Default::default()).unwrap();
        let expected = b"{\"m\":{\"18446744073709551615\":\"maximum\",\"42\":null}}\n{\"m\":null}\n{\"m\":{}}\n";
        let encoded = ndjson(&batch, budget.clone()).unwrap();
        assert_eq!(encoded.as_ref(), expected);
        drop(encoded);
        assert_eq!(
            ndjson_size(&batch, expected.len(), &budget).unwrap(),
            Some(expected.len())
        );
        assert_eq!(
            ndjson_size(&batch, expected.len() - 1, &budget).unwrap(),
            None
        );
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn complex_map_keys_escape_json_and_preserve_colliding_display_values() {
        let mut builder = MapBuilder::new(
            None,
            ListBuilder::new(StringBuilder::new()),
            Int32Builder::new(),
        );
        for (parts, value) in [
            (&["a, b"][..], 1),
            (&["a", "b"][..], 2),
            (&["a\"\n"][..], 3),
        ] {
            for part in parts {
                builder.keys().values().append_value(part);
            }
            builder.keys().append(true);
            builder.values().append_value(value);
        }
        builder.append(true).unwrap();
        let array = builder.finish();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "m",
                array.data_type().clone(),
                false,
            )])),
            vec![Arc::new(array)],
        )
        .unwrap();
        let budget = ResultBudget::new(Default::default()).unwrap();
        let encoded = ndjson(&batch, budget.clone()).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"m":{"[a, b]":1,"[a, b]_2":2,"[a\"\n]":3}})
        );
        assert_eq!(
            ndjson_size(&batch, encoded.len(), &budget).unwrap(),
            Some(encoded.len())
        );
    }

    #[test]
    fn preview_counts_exact_ndjson_without_retaining_output_or_reserving_ceiling() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int64, false),
                Field::new("n", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![9_007_199_254_740_993, 42])),
                Arc::new(StringArray::from(vec![Some("a\"b\n"), None])),
            ],
        )
        .unwrap();
        let budget = ResultBudget::new(Default::default()).unwrap();
        let expected = ndjson(&batch, budget.clone()).unwrap().len();
        assert_eq!(budget.used(), 0);

        // Leave only a small working set available. Counting fits because
        // the preview does not reserve its full configured output ceiling.
        let held = budget.reserve(budget.limits.total_bytes - 4096).unwrap();
        let baseline = budget.used();
        assert_eq!(
            ndjson_size(&batch, budget.limits.encoded_bytes, &budget).unwrap(),
            Some(expected)
        );
        assert_eq!(budget.used(), baseline);
        assert_eq!(ndjson_size(&batch, expected - 1, &budget).unwrap(), None);
        assert_eq!(budget.used(), baseline);
        drop(held);
        assert_eq!(budget.used(), 0);
    }
}
