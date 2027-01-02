//! Embedded administration port and shared live console observations.
//!
//! Snapshots aggregate the pool first and include individual engine and query
//! activity. Lagged event subscribers receive replacement state.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::broadcast::error::RecvError;
use uuid::Uuid;

use crate::contract::{
    AdminEvent, AdminEvents, AdminService, EngineLoad, EnginePoolLoad, ErrorKind, ServiceError,
    ServiceResult,
};
use crate::limits::ResultBudget;

use super::{LocalBackend, engine::EnginePool, query_cache::QueryCache, results::Cursors};

pub(super) fn snapshot(
    engines: &EnginePool,
    cursors: &Cursors,
    budget: &ResultBudget,
    query_cache: Option<&QueryCache>,
) -> Value {
    let pool = engines.status();
    json!({
        "node_count": 1, "cluster_mode": "standalone", "policy": pool.policy,
        "backend_uuid": pool.backend_uuid, "draining": pool.draining, "capacity": pool.capacity,
        "resources": pool.resources, "workload": pool.workload,
        "engines": pool.engines, "admission": pool.admission,
        "traffic": engines.activity(), "pending_cursors": cursors.pending(),
        "catalog_writes_in_flight": engines.catalogs().active_writes(),
        "query_cache": query_cache.map_or_else(|| json!({"enabled": false}), QueryCache::snapshot),
        "result_memory": { "reserved_bytes": budget.used(), "limit_bytes": budget.limits.total_bytes,
            "batch_limit_bytes": budget.limits.batch_bytes, "cursor_limit_bytes": budget.limits.cursor_bytes,
            "encoded_limit_bytes": budget.limits.encoded_bytes },
    })
}

#[async_trait]
impl AdminService for LocalBackend {
    async fn ready(&self) -> bool {
        !self.pool.is_draining()
    }

    async fn engines(&self) -> ServiceResult<EnginePoolLoad> {
        Ok(self.pool.status())
    }

    async fn engine(&self, uuid: Uuid) -> ServiceResult<EngineLoad> {
        self.pool
            .load(uuid)
            .ok_or_else(|| ServiceError::new(ErrorKind::NotFound, "engine not found"))
    }

    async fn snapshot(&self) -> ServiceResult<Value> {
        Ok(snapshot(
            &self.pool,
            &self.cursors,
            &self.result_budget,
            self.query_cache.as_deref(),
        ))
    }

    async fn query_detail(&self, id: &str) -> ServiceResult<Value> {
        self.pool
            .query_detail(id)
            .map(|detail| json!(detail))
            .ok_or_else(|| {
                ServiceError::new(ErrorKind::NotFound, "query activity is no longer available")
            })
    }

    async fn cancel_query(&self, id: &str) -> ServiceResult<()> {
        // Signal first so a simultaneous cursor publication cannot outlive the cancel.
        let signalled = self.pool.cancel_query(id);
        let removed = self.cursors.cancel_query(id);
        if signalled || removed {
            Ok(())
        } else if self.pool.query_detail(id).is_some() {
            Err(ServiceError::new(
                ErrorKind::Conflict,
                "query is no longer active",
            ))
        } else {
            Err(ServiceError::new(ErrorKind::NotFound, "query not found"))
        }
    }

    fn events(self: Arc<Self>) -> AdminEvents {
        // Subscribe first so changes during the initial snapshot are observed.
        let mut receiver = self.pool.subscribe_activity();
        let mut snapshots = self.snapshots.clone();
        Box::pin(async_stream::stream! {
            drop(snapshots.borrow_and_update());
            self.pool.request_snapshot();
            if snapshots.changed().await.is_err() { return; }
            let initial = snapshots.borrow_and_update().clone();
            yield AdminEvent::SnapshotText(initial);
            loop {
                tokio::select! {
                    _ = self.pool.draining() => break,
                    result = snapshots.changed() => {
                        if result.is_err() { break; }
                        let value = snapshots.borrow_and_update().clone();
                        yield AdminEvent::SnapshotText(value);
                    }
                    event = receiver.recv() => match event {
                        Ok(event) => yield AdminEvent::Activity(json!(event)),
                        Err(RecvError::Lagged(_)) => {
                            receiver = self.pool.subscribe_activity();
                            let value = snapshots.borrow_and_update().clone();
                            yield AdminEvent::ResyncText(value);
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
            }
        })
    }
}
