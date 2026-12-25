//! Per-catalog bulkhead and circuit breaker, shared by all engine clients.

use std::{
    error::Error as _,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use iceberg::ErrorKind as IcebergErrorKind;
use opentelemetry::{Context, KeyValue, metrics::Counter, trace::FutureExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use super::query_tracing::SpanScope;
use crate::contract::{CatalogCircuitLoad, ErrorKind, ServiceError};

/// Per-catalog concurrency and upstream dependency circuit breaker configuration.
#[derive(Clone, Copy, Debug)]
pub struct CatalogCircuitConfig {
    /// Enable opening and probing the circuit after qualifying failures.
    /// Concurrent call limiting remains active when disabled.
    pub enabled: bool,
    /// Consecutive qualifying upstream failures required to open the circuit.
    pub failure_threshold: usize,
    /// Time an open circuit waits before permitting a recovery probe.
    pub cooldown: Duration,
    /// Deadline for individual dependency calls.
    pub call_timeout: Duration,
    /// Concurrent call ceiling shared by the catalog's engine clients.
    pub max_in_flight: usize,
}

impl Default for CatalogCircuitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            failure_threshold: 3,
            cooldown: Duration::from_secs(30),
            call_timeout: Duration::from_secs(10),
            max_in_flight: 4,
        }
    }
}

impl CatalogCircuitConfig {
    pub(super) fn validate(self) -> Result<()> {
        ensure!(
            self.failure_threshold > 0
                && !self.cooldown.is_zero()
                && !self.call_timeout.is_zero()
                && self.max_in_flight > 0
                && self.max_in_flight <= Semaphore::MAX_PERMITS
                && Instant::now().checked_add(self.cooldown).is_some()
                && Instant::now().checked_add(self.call_timeout).is_some(),
            "catalog circuit limits and deadlines must be positive and within bounds"
        );
        Ok(())
    }
}

#[derive(Debug, Default)]
struct CircuitState {
    failures: usize,
    generation: u64,
    retry_at: Option<Instant>,
    probing: bool,
}

#[derive(Debug)]
pub(super) struct CatalogCircuit {
    name: String,
    storage: bool,
    config: CatalogCircuitConfig,
    state: Mutex<CircuitState>,
    permits: Arc<Semaphore>,
    opened: Counter<u64>,
    rejected: Counter<u64>,
    calls: Counter<u64>,
}

impl CatalogCircuit {
    pub fn new(name: &str, config: CatalogCircuitConfig) -> Arc<Self> {
        Self::new_scoped(name, config, false)
    }

    pub fn new_storage(name: &str, config: CatalogCircuitConfig) -> Arc<Self> {
        Self::new_scoped(name, config, true)
    }

    fn new_scoped(name: &str, config: CatalogCircuitConfig, storage: bool) -> Arc<Self> {
        let meter = opentelemetry::global::meter("probe");
        Arc::new(Self {
            name: name.to_owned(),
            storage,
            config,
            state: Mutex::default(),
            permits: Arc::new(Semaphore::new(config.max_in_flight)),
            opened: meter
                .u64_counter(if storage {
                    "probe.storage.circuit.opened"
                } else {
                    "probe.catalog.circuit.opened"
                })
                .build(),
            rejected: meter
                .u64_counter(if storage {
                    "probe.storage.circuit.rejected"
                } else {
                    "probe.catalog.circuit.rejected"
                })
                .build(),
            calls: meter
                .u64_counter(if storage {
                    "probe.storage.calls"
                } else {
                    "probe.catalog.calls"
                })
                .build(),
        })
    }

    fn unavailable(&self, reason: &'static str) -> ServiceError {
        self.rejected.add(
            1,
            &[
                KeyValue::new("catalog", self.name.clone()),
                KeyValue::new("reason", reason),
            ],
        );
        match reason {
            "busy" => ServiceError::new(
                ErrorKind::ResourceExhausted,
                if self.storage {
                    "catalog storage concurrency limit reached"
                } else {
                    "catalog metadata concurrency limit reached"
                },
            ),
            _ => ServiceError::new(
                ErrorKind::Unavailable,
                if self.storage {
                    "catalog storage circuit is open"
                } else {
                    "catalog circuit is open"
                },
            ),
        }
    }

    fn circuit_available(&self, state: &CircuitState) -> bool {
        !self.config.enabled
            || state
                .retry_at
                .is_none_or(|retry_at| Instant::now() >= retry_at && !state.probing)
    }

    /// Fast check before engine admission. Each actual metadata call also acquires
    /// a permit, including queries that waited for a slot while the circuit opened.
    pub fn check(&self) -> Result<(), ServiceError> {
        self.check_state()?;
        if self.permits.available_permits() == 0 {
            return Err(self.unavailable("busy"));
        }
        Ok(())
    }

    pub fn check_state(&self) -> Result<(), ServiceError> {
        if !self.circuit_available(&self.state.lock().unwrap()) {
            return Err(self.unavailable("open"));
        }
        Ok(())
    }

    fn acquire(self: &Arc<Self>) -> Result<CallPermit, ServiceError> {
        self.check_state()?;
        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| self.unavailable("busy"))?;
        self.enter(permit)
    }

    pub async fn wait_storage<G>(
        self: &Arc<Self>,
        on_wait: impl FnOnce() -> G,
    ) -> Result<CallPermit, ServiceError> {
        self.check_state()?;
        let permit = match self.permits.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => {
                let _waiting = on_wait();
                self.permits
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| self.unavailable("busy"))?
            }
            Err(TryAcquireError::Closed) => return Err(self.unavailable("busy")),
        };
        self.enter(permit)
    }

    fn enter(self: &Arc<Self>, permit: OwnedSemaphorePermit) -> Result<CallPermit, ServiceError> {
        let mut state = self.state.lock().unwrap();
        if !self.circuit_available(&state) {
            return Err(self.unavailable("open"));
        }
        let probe = self.config.enabled && state.retry_at.is_some();
        if probe {
            state.probing = true;
        }
        Ok(CallPermit {
            breaker: self.clone(),
            _permit: permit,
            generation: state.generation,
            probe,
            completed: false,
        })
    }

    pub fn record_call(&self, operation: &'static str, outcome: &'static str) {
        self.calls.add(
            1,
            &[
                KeyValue::new("catalog", self.name.clone()),
                KeyValue::new("operation", operation),
                KeyValue::new("outcome", outcome),
            ],
        );
    }

    pub fn load(&self) -> CatalogCircuitLoad {
        let state = self.state.lock().unwrap();
        CatalogCircuitLoad {
            state: if !self.config.enabled {
                "disabled"
            } else {
                match state.retry_at {
                    None => "closed",
                    Some(retry) if retry > Instant::now() => "open",
                    Some(_) => "half_open",
                }
            }
            .into(),
            consecutive_failures: state.failures,
            retry_after_ms: state.retry_at.map(|retry| {
                retry
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .min(u64::MAX as u128) as u64
            }),
            in_flight: self.config.max_in_flight - self.permits.available_permits(),
            max_in_flight: self.config.max_in_flight,
            failure_threshold: self.config.failure_threshold,
        }
    }

    pub async fn call<T>(
        self: &Arc<Self>,
        operation: &'static str,
        work: impl Future<Output = iceberg::Result<T>>,
    ) -> Result<T> {
        let mut span = SpanScope::new(
            &Context::current(),
            "probe.catalog.call",
            [
                KeyValue::new("probe.catalog", self.name.clone()),
                KeyValue::new("probe.catalog.operation", operation),
            ],
        );
        let mut permit = match self.acquire() {
            Ok(permit) => permit,
            Err(error) => {
                span.finish("rejected", true);
                return Err(error.into());
            }
        };
        let result =
            tokio::time::timeout(self.config.call_timeout, work.with_context(span.context())).await;
        let (healthy, outcome) = match &result {
            Ok(Ok(_)) => (true, "success"),
            Ok(Err(error))
                if error
                    .source()
                    .is_some_and(|source| source.is::<ServiceError>()) =>
            {
                (true, "storage_error")
            }
            Ok(Err(error)) if error.kind() == IcebergErrorKind::Unexpected => {
                (false, "upstream_error")
            }
            Ok(Err(_)) => (true, "domain_error"),
            Err(_) => (false, "timeout"),
        };
        permit.finish(healthy);
        span.finish(outcome, !healthy);
        self.record_call(operation, outcome);
        match result {
            Ok(Err(ref error))
                if let Some(service) = error
                    .source()
                    .and_then(|source| source.downcast_ref::<ServiceError>()) =>
            {
                Err(service.clone().into())
            }
            Ok(Err(error)) if error.kind() == IcebergErrorKind::Unexpected => {
                Err(ServiceError::new(ErrorKind::Upstream, "Iceberg catalog request failed").into())
            }
            Ok(result) => result.map_err(Into::into),
            Err(_) => Err(ServiceError::new(
                ErrorKind::DeadlineExceeded,
                "catalog metadata request timed out",
            )
            .into()),
        }
    }
}

pub(super) struct CallPermit {
    breaker: Arc<CatalogCircuit>,
    _permit: OwnedSemaphorePermit,
    generation: u64,
    probe: bool,
    completed: bool,
}

impl CallPermit {
    pub fn still_valid(&self) -> bool {
        self.breaker.state.lock().unwrap().generation == self.generation
    }

    pub fn finish(&mut self, healthy: bool) {
        self.completed = true;
        if !self.breaker.config.enabled {
            return;
        }
        let mut state = self.breaker.state.lock().unwrap();
        // Late results from work admitted before opening cannot reset the circuit.
        if state.generation != self.generation {
            return;
        }
        if healthy {
            state.failures = 0;
            if self.probe {
                state.retry_at = None;
                state.probing = false;
                state.generation = state.generation.wrapping_add(1);
                tracing::info!(catalog = %self.breaker.name, storage = self.breaker.storage, "Catalog circuit recovered");
            }
        } else {
            state.failures = state.failures.saturating_add(1);
            if self.probe || state.failures >= self.breaker.config.failure_threshold {
                state.retry_at = Some(Instant::now() + self.breaker.config.cooldown);
                state.probing = false;
                state.generation = state.generation.wrapping_add(1);
                self.breaker
                    .opened
                    .add(1, &[KeyValue::new("catalog", self.breaker.name.clone())]);
                tracing::warn!(catalog = %self.breaker.name, storage = self.breaker.storage, failures = state.failures, "Catalog circuit opened");
            }
        }
    }
}

impl Drop for CallPermit {
    fn drop(&mut self) {
        if self.probe && !self.completed {
            let mut state = self.breaker.state.lock().unwrap();
            if state.generation == self.generation {
                state.probing = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> CatalogCircuitConfig {
        CatalogCircuitConfig {
            failure_threshold: 1,
            cooldown: Duration::from_millis(20),
            call_timeout: Duration::from_millis(20),
            max_in_flight: 1,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn isolates_failures_and_allows_one_recovery_probe() {
        let failing = CatalogCircuit::new("failing", config());
        let healthy = CatalogCircuit::new("healthy", config());
        let error = failing
            .call("load_table", std::future::pending::<iceberg::Result<()>>())
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<ServiceError>().unwrap().kind,
            ErrorKind::DeadlineExceeded
        );
        assert_eq!(failing.load().state, "open");
        assert_eq!(failing.check().unwrap_err().kind, ErrorKind::Unavailable);
        assert!(healthy.call("load_table", async { Ok(()) }).await.is_ok());
        tokio::time::sleep(Duration::from_millis(25)).await;
        let probe = failing.acquire().unwrap();
        assert_eq!(failing.load().state, "half_open");
        assert_eq!(failing.check().unwrap_err().kind, ErrorKind::Unavailable);
        drop(probe);
        assert!(failing.check().is_ok());
        let missing = failing
            .call::<()>("load_table", async {
                Err(iceberg::Error::new(
                    IcebergErrorKind::TableNotFound,
                    "missing",
                ))
            })
            .await;
        assert!(missing.is_err());
        assert_eq!(failing.load().state, "closed");
        assert_eq!(failing.load().consecutive_failures, 0);
    }

    #[test]
    fn caps_concurrent_calls_even_when_breaker_disabled() {
        let circuit = CatalogCircuit::new(
            "bounded",
            CatalogCircuitConfig {
                enabled: false,
                ..config()
            },
        );
        let permit = circuit.acquire().unwrap();
        assert_eq!(
            circuit.check().unwrap_err().kind,
            ErrorKind::ResourceExhausted
        );
        assert_eq!(circuit.load().in_flight, 1);
        drop(permit);
        assert!(circuit.check().is_ok());
        assert_eq!(circuit.load().state, "disabled");
    }
}
