use anyhow::Result;
use arrow::datatypes::SchemaRef;
use async_graphql::SimpleObject;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    contract::{DeliveryChannel, PreviewEncoding, QueryBatches, QueryCursor},
    encoding::{json_column_names, json_rows},
};

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Format {
    #[default]
    Json,
    #[serde(alias = "jsonnd")]
    Ndjson,
    #[serde(alias = "arrow_ipc")]
    Arrow,
}

impl Format {
    pub(super) fn preview_encoding(self) -> PreviewEncoding {
        match self {
            Self::Arrow => PreviewEncoding::Arrow,
            Self::Json | Self::Ndjson => PreviewEncoding::Json,
        }
    }
}

#[derive(Clone, Serialize, SimpleObject)]
pub(super) struct Column {
    name: String,
    data_type: String,
    nullable: bool,
}

pub(super) fn columns(schema: &SchemaRef) -> Vec<Column> {
    schema
        .fields()
        .iter()
        .map(|field| Column {
            name: field.name().clone(),
            data_type: field.data_type().to_string(),
            nullable: field.is_nullable(),
        })
        .collect()
}

pub(super) fn json_columns(schema: &SchemaRef) -> Vec<Column> {
    columns(schema)
        .into_iter()
        .zip(json_column_names(schema))
        .map(|(mut column, name)| {
            column.name = name;
            column
        })
        .collect()
}

#[derive(Serialize, SimpleObject)]
pub(super) struct ResultEnvelope {
    query_id: String,
    engine_id: usize,
    engine_uuid: String,
    backend_uuid: String,
    columns: Vec<Column>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<Vec<async_graphql::Json<Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    flight_ticket: Option<String>,
}

impl ResultEnvelope {
    pub(super) async fn inline(
        mut batches: QueryBatches,
        channel: DeliveryChannel,
    ) -> Result<Self> {
        let columns = json_columns(&batches.schema);
        let mut rows = Vec::new();
        let mut batch_count = 0;
        while let Some(batch) = batches.source.next().await {
            rows.extend(json_rows(&batch?)?.into_iter().map(async_graphql::Json));
            batch_count += 1;
        }
        batches.source.delivered(channel, rows.len(), batch_count);
        Ok(Self {
            query_id: batches.query_id.clone(),
            engine_id: batches.engine_id,
            engine_uuid: batches.engine_uuid.to_string(),
            backend_uuid: batches.backend_uuid.to_string(),
            columns,
            rows: Some(rows),
            cursor_url: None,
            flight_ticket: None,
        })
    }

    pub(super) fn cursor(cursor: QueryCursor, format: Format) -> Self {
        const SEGMENT_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
            .remove(b'-')
            .remove(b'_')
            .remove(b'.')
            .remove(b'~');
        let path_token = utf8_percent_encode(&cursor.token, SEGMENT_ENCODE);
        let columns = match format {
            Format::Arrow => columns(&cursor.schema),
            _ => json_columns(&cursor.schema),
        };
        let format = match format {
            Format::Arrow => "arrow",
            _ => "ndjson",
        };
        Self {
            query_id: cursor.identity.query_id,
            engine_id: cursor.identity.engine_id,
            engine_uuid: cursor.identity.engine_uuid.to_string(),
            backend_uuid: cursor.identity.backend_uuid.to_string(),
            columns,
            rows: None,
            cursor_url: Some(format!("/v1/cursors/{path_token}?format={format}")),
            flight_ticket: Some(cursor.token),
        }
    }
}
