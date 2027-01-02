//! Shared response envelopes, delivery accounting, and cursor publication leases.
//!
//! A provisional cursor is revoked if encoding or delivery fails. Publication
//! starts its expiry after successful transfer and release of tracked buffers.

use anyhow::Result;
use arrow::datatypes::{Schema, SchemaRef};
use async_graphql::SimpleObject;
use axum::{
    body::Body,
    http::header,
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::limits::{Reservation, ResultBudget};
use crate::{
    contract::{
        BatchSource, CachePopulation, CursorPublication, DeliveryChannel, PreviewEncoding,
        QueryBatches, QueryCursor, QuerySchema,
    },
    encoding::{json_rows, json_schema, serialized_size},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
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
            Self::Json => PreviewEncoding::Json,
            Self::Ndjson => PreviewEncoding::Ndjson,
        }
    }
}

#[derive(Clone, Serialize, SimpleObject)]
pub(super) struct Column {
    pub(super) name: String,
    pub(super) data_type: String,
    pub(super) nullable: bool,
}

pub(super) fn columns(schema: &Schema) -> Vec<Column> {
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
    columns(&json_schema(schema))
}

#[derive(Serialize, SimpleObject)]
#[graphql(name = "CachePopulation")]
pub(super) struct CachePopulationView {
    status: &'static str,
    reason: Option<&'static str>,
    requested_ttl_seconds: Option<u64>,
}

impl From<CachePopulation> for CachePopulationView {
    fn from(cache: CachePopulation) -> Self {
        Self {
            status: cache.status.as_str(),
            reason: cache.reason.map(|reason| reason.as_str()),
            requested_ttl_seconds: cache.requested_ttl_seconds,
        }
    }
}

#[derive(Serialize, SimpleObject)]
pub(super) struct ResultEnvelope {
    query_id: String,
    engine_id: Option<usize>,
    engine_uuid: Option<String>,
    backend_uuid: String,
    cache_hit: bool,
    cache: CachePopulationView,
    columns: Vec<Column>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<Vec<async_graphql::Json<Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    flight_ticket: Option<String>,
}

/// Owns the delivery lease after materialization and until the final encoded
/// response is emitted. Dropping it on any encoding or transport error records
/// an interrupted delivery through the backend source.
pub(super) struct InlineDelivery {
    source: Box<dyn BatchSource>,
    channel: DeliveryChannel,
    rows: usize,
    batches: usize,
}

impl InlineDelivery {
    pub fn is_cancelled(&self) -> bool {
        self.source.is_cancelled()
    }

    pub fn complete(mut self) {
        if !self.is_cancelled() {
            self.source.delivered(self.channel, self.rows, self.batches);
        }
        self.source.finish_delivery(self.channel);
    }
}

pub(super) enum ResultDelivery {
    Inline(InlineDelivery),
    Cursor(CursorPublication),
}

impl ResultDelivery {
    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Inline(delivery) if delivery.is_cancelled())
    }

    pub fn is_cursor(&self) -> bool {
        matches!(self, Self::Cursor(_))
    }

    pub fn complete(self) {
        match self {
            Self::Inline(delivery) => delivery.complete(),
            Self::Cursor(publication) => publication.publish(),
        }
    }
}

/// The cursor becomes published after a successful body and release of its
/// transport-owned buffers. Cancellation before completion revokes it.
#[derive(Default)]
pub(super) struct ResponsePublication {
    publication: Mutex<Option<CursorPublication>>,
    complete: AtomicBool,
}

impl ResponsePublication {
    pub fn set(&self, publication: CursorPublication) {
        drop(self.publication.lock().unwrap().replace(publication));
    }

    pub fn complete(&self) {
        self.complete.store(true, Ordering::Release);
    }

    pub fn has_cursor(&self) -> bool {
        self.publication.lock().unwrap().is_some()
    }

    pub fn track(self: &Arc<Self>, bytes: Bytes) -> Bytes {
        Bytes::from_owner(PublicationBytes {
            bytes,
            _publication: self.clone(),
        })
    }
}

impl Drop for ResponsePublication {
    fn drop(&mut self) {
        if self.complete.load(Ordering::Acquire)
            && let Some(publication) = self.publication.get_mut().unwrap().take()
        {
            publication.publish();
        }
    }
}

struct PublicationBytes {
    bytes: Bytes,
    _publication: Arc<ResponsePublication>,
}

impl AsRef<[u8]> for PublicationBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

pub(super) fn encoded_json_response(bytes: Bytes, delivery: Option<ResultDelivery>) -> Response {
    let stream = async_stream::try_stream! {
        match delivery {
            Some(ResultDelivery::Cursor(publication)) => {
                let tracked = Arc::new(ResponsePublication::default());
                tracked.set(publication);
                yield tracked.track(bytes);
                tracked.complete();
            }
            delivery => {
                if delivery.as_ref().is_some_and(ResultDelivery::is_cancelled) { Err(std::io::Error::other("query delivery cancelled"))?; }
                yield bytes;
                if let Some(delivery) = delivery { delivery.complete(); }
            }
        }
    };
    let stream = futures::StreamExt::map(
        stream,
        |item: std::result::Result<Bytes, std::io::Error>| item,
    );
    (
        [(header::CONTENT_TYPE, "application/json")],
        Body::from_stream(stream),
    )
        .into_response()
}

impl ResultEnvelope {
    pub(super) fn empty_inline(batches: &QueryBatches, include_rows: bool) -> Self {
        Self {
            query_id: batches.query_id.clone(),
            engine_id: batches.engine_id,
            engine_uuid: batches.engine_uuid.map(|id| id.to_string()),
            backend_uuid: batches.backend_uuid.to_string(),
            cache_hit: batches.cache_hit,
            cache: batches.cache_population().into(),
            columns: json_columns(&batches.schema),
            rows: include_rows.then(Vec::new),
            cursor_url: None,
            flight_ticket: None,
        }
    }

    pub(super) fn inline_size(batches: &QueryBatches, rows_bytes: usize) -> Result<usize> {
        Ok(serialized_size(&Self::empty_inline(batches, true))?
            .saturating_sub(2)
            .saturating_add(rows_bytes))
    }

    pub(super) fn schema(description: QuerySchema) -> Self {
        Self {
            query_id: description.identity.query_id,
            engine_id: description.identity.engine_id,
            engine_uuid: description.identity.engine_uuid.map(|id| id.to_string()),
            backend_uuid: description.identity.backend_uuid.to_string(),
            cache_hit: description.identity.cache_hit,
            cache: description.identity.cache.into(),
            columns: json_columns(&description.schema),
            rows: None,
            cursor_url: None,
            flight_ticket: None,
        }
    }

    pub(super) async fn inline(
        mut batches: QueryBatches,
        channel: DeliveryChannel,
        budget: Arc<ResultBudget>,
        include_rows: bool,
    ) -> Result<(Self, Vec<Reservation>, InlineDelivery)> {
        let mut envelope = Self::empty_inline(&batches, include_rows);
        let mut rows = Vec::new();
        let mut batch_count = 0;
        let mut remaining = budget.limits.encoded_bytes;
        let mut reservations = Vec::new();
        batches.source.begin_delivery(channel);
        while let Some(batch) = batches.source.next().await {
            let batch = batch?;
            if !include_rows {
                continue;
            }
            let budget = budget.clone();
            let encoded =
                tokio::task::spawn_blocking(move || json_rows(&batch, remaining, budget)).await??;
            remaining -= encoded.bytes;
            rows.extend(encoded.rows.into_iter().map(async_graphql::Json));
            reservations.extend(encoded.reservations);
            batch_count += 1;
        }
        envelope.cache = batches.cache_population().into();
        let delivery = InlineDelivery {
            source: batches.source,
            channel,
            rows: rows.len(),
            batches: batch_count,
        };
        envelope.rows = include_rows.then_some(rows);
        Ok((envelope, reservations, delivery))
    }

    pub(super) fn cursor(cursor: QueryCursor, format: Format) -> (Self, ResultDelivery) {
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
        (
            Self {
                query_id: cursor.identity.query_id,
                engine_id: cursor.identity.engine_id,
                engine_uuid: cursor.identity.engine_uuid.map(|id| id.to_string()),
                backend_uuid: cursor.identity.backend_uuid.to_string(),
                cache_hit: cursor.identity.cache_hit,
                cache: cursor.identity.cache.into(),
                columns,
                rows: None,
                cursor_url: Some(format!("/v1/cursors/{path_token}?format={format}")),
                flight_ticket: Some(cursor.token),
            },
            ResultDelivery::Cursor(cursor.publication),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn cursor_publication_waits_for_completion_and_transport_buffer_release() {
        for complete in [true, false] {
            let published = Arc::new(AtomicUsize::new(0));
            let revoked = Arc::new(AtomicUsize::new(0));
            let state = Arc::new(ResponsePublication::default());
            state.set(CursorPublication::with_publish(
                {
                    let published = published.clone();
                    move || {
                        published.fetch_add(1, Ordering::Relaxed);
                    }
                },
                {
                    let revoked = revoked.clone();
                    move || {
                        revoked.fetch_add(1, Ordering::Relaxed);
                    }
                },
            ));
            let bytes = state.track(Bytes::from_static(b"ticket"));
            if complete {
                state.complete();
            }
            drop(state);
            assert_eq!(published.load(Ordering::Relaxed), 0);
            assert_eq!(revoked.load(Ordering::Relaxed), 0);
            drop(bytes);
            assert_eq!(published.load(Ordering::Relaxed), usize::from(complete));
            assert_eq!(revoked.load(Ordering::Relaxed), usize::from(!complete));
        }
    }
}
