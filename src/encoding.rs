use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::Result;
use arrow::{
    datatypes::Schema,
    json::writer::{JsonArray, LineDelimited, WriterBuilder},
    record_batch::RecordBatch,
};

/// JSON object keys must be unique. Preserve original names when possible and
/// reserve all original names before generating suffixes for duplicates.
pub(crate) fn json_column_names(schema: &Schema) -> Vec<String> {
    let originals: HashSet<_> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    let mut occurrences = HashMap::<&str, usize>::new();
    schema
        .fields()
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

fn json_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let names = json_column_names(&schema);
    if schema
        .fields()
        .iter()
        .zip(&names)
        .all(|(field, name)| field.name() == name)
    {
        return Ok(batch.clone());
    }
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .zip(names)
        .map(|(field, name)| field.as_ref().clone().with_name(name))
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    Ok(RecordBatch::try_new(schema, batch.columns().to_vec())?)
}

pub fn json_rows(batch: &RecordBatch) -> Result<Vec<serde_json::Value>> {
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, JsonArray>(Vec::new());
    writer.write(&json_batch(batch)?)?;
    writer.finish()?;
    Ok(serde_json::from_slice(&writer.into_inner())?)
}

pub fn ndjson(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, LineDelimited>(Vec::new());
    writer.write(&json_batch(batch)?)?;
    writer.finish()?;
    Ok(writer.into_inner())
}
