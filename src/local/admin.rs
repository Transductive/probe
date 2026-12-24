use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::broadcast::error::RecvError;
use uuid::Uuid;

use crate::contract::{
    AdminEvent, AdminEvents, AdminService, EngineLoad, EnginePoolLoad, ErrorKind, ServiceError,
    ServiceResult,
};

use super::LocalBackend;

impl LocalBackend {
    fn admin_snapshot(&self) -> Value {
        let pool = self.pool.status();
        json!({
            "node_count": 1, "cluster_mode": "standalone", "policy": pool.policy,
            "backend_uuid": pool.backend_uuid, "draining": pool.draining, "capacity": pool.capacity,
            "resources": pool.resources, "workload": pool.workload,
            "engines": pool.engines, "admission": pool.admission,
            "traffic": self.pool.activity(), "pending_cursors": self.cursors.pending(),
        })
    }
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
        Ok(self.admin_snapshot())
    }

    async fn query_detail(&self, id: &str) -> ServiceResult<Value> {
        self.pool
            .query_detail(id)
            .map(|detail| json!(detail))
            .ok_or_else(|| {
                ServiceError::new(ErrorKind::NotFound, "query activity is no longer available")
            })
    }

    fn events(self: Arc<Self>) -> AdminEvents {
        // Subscribe first so changes during the initial snapshot are observed.
        let mut receiver = self.pool.subscribe_activity();
        Box::pin(async_stream::stream! {
            yield AdminEvent::Snapshot(self.admin_snapshot());
            let mut interval = tokio::time::interval(Duration::from_millis(250));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = self.pool.draining() => break,
                    _ = interval.tick() => yield AdminEvent::Snapshot(self.admin_snapshot()),
                    event = receiver.recv() => match event {
                        Ok(event) => yield AdminEvent::Activity(json!(event)),
                        Err(RecvError::Lagged(_)) => {
                            receiver = self.pool.subscribe_activity();
                            yield AdminEvent::Resync(self.admin_snapshot());
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
            }
        })
    }
}
