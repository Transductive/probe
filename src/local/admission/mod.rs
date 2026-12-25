//! FIFO admission providers. The engine pool owns the queue bound and decides
//! when there is capacity. A provider grants one waiter at a time a turn to
//! attempt that admission.

mod rabbitmq;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex as StdMutex},
};

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

pub use rabbitmq::RabbitMqConfig;

use rabbitmq::RabbitQueue;

/// Configured FIFO implementation for admission waiting turns.
#[derive(Default)]
pub enum AdmissionQueueConfig {
    /// Local FIFO queue using Tokio synchronization primitives.
    #[default]
    Memory,
    /// RabbitMQ-backed FIFO with connection recovery.
    RabbitMq(RabbitMqConfig),
    /// Caller-supplied queue provider implementing the same turn contract.
    Custom(Arc<dyn AdmissionQueue>),
}

impl AdmissionQueueConfig {
    pub(super) async fn connect(
        &self,
        capacity: usize,
        used: bool,
    ) -> Result<Arc<dyn AdmissionQueue>> {
        match self {
            Self::Memory => Ok(Arc::new(MemoryQueue::default())),
            Self::RabbitMq(config) => {
                let queue = RabbitQueue::new(config.clone(), capacity);
                if used {
                    queue.check_connection().await?;
                }
                Ok(Arc::new(queue))
            }
            Self::Custom(queue) => Ok(queue.clone()),
        }
    }
}

/// Failure to acquire or retain a queue turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueError {
    /// Queue cannot accept additional pending tickets.
    Full,
    /// Queue provider or its connection is unavailable.
    Unavailable,
}

impl std::fmt::Display for QueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Full => "admission queue is full",
            Self::Unavailable => "admission queue is unavailable",
        })
    }
}

impl std::error::Error for QueueError {}

/// Pluggable FIFO ordering for pending admission attempts.
///
/// The pool enforces total and per-client capacity and owns resource gating.
/// A provider gives its head waiter exclusive permission to attempt admission.
/// Cancelling a waiting future must release its place in the queue.
#[async_trait]
pub trait AdmissionQueue: Send + Sync {
    /// Stable provider label for discovery and metrics.
    fn name(&self) -> &'static str;

    /// Wait for the next turn in FIFO order. Dropping this future cancels the
    /// waiter. Dropping its returned turn lets the next waiter proceed.
    async fn wait_turn(&self) -> std::result::Result<QueueTurn, QueueError>;
}

/// Exclusive FIFO turn retained until admission succeeds or the attempt ends.
///
/// The provider-supplied guard is dropped with the turn, allowing the next
/// waiter to proceed. Remote implementations may also signal disconnection.
pub struct QueueTurn {
    _guard: Box<dyn Send>,
    disconnected: Option<CancellationToken>,
}

/// One client's queued tickets are bounded independently of the shared FIFO provider.
pub(super) struct ClientQueueLimits {
    capacity: usize,
    waiting: StdMutex<HashMap<String, usize>>,
}

impl ClientQueueLimits {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            waiting: StdMutex::new(HashMap::new()),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn reserve(&self, key: &str) -> Option<ClientQueuePermit<'_>> {
        let mut waiting = self.waiting.lock().unwrap();
        let count = waiting.entry(key.to_owned()).or_default();
        if *count >= self.capacity {
            return None;
        }
        *count += 1;
        Some(ClientQueuePermit {
            limits: self,
            key: key.to_owned(),
        })
    }
}

pub(super) struct ClientQueuePermit<'a> {
    limits: &'a ClientQueueLimits,
    key: String,
}

impl Drop for ClientQueuePermit<'_> {
    fn drop(&mut self) {
        let mut waiting = self.limits.waiting.lock().unwrap();
        if let Some(count) = waiting.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                waiting.remove(&self.key);
            }
        }
    }
}

impl QueueTurn {
    /// Wrap a provider guard whose destructor releases the turn.
    pub fn new(guard: impl Send + 'static) -> Self {
        Self {
            _guard: Box::new(guard),
            disconnected: None,
        }
    }

    /// Wrap a provider guard and signal when its remote queue session is lost.
    pub fn with_disconnect(guard: impl Send + 'static, disconnected: CancellationToken) -> Self {
        Self {
            _guard: Box::new(guard),
            disconnected: Some(disconnected),
        }
    }

    pub(super) fn is_disconnected(&self) -> bool {
        self.disconnected
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
    }

    pub(super) fn disconnected(&self) -> impl Future<Output = ()> + Send + '_ {
        let signal = self.disconnected.as_ref();
        async move {
            match signal {
                Some(signal) => signal.cancelled().await,
                None => std::future::pending().await,
            }
        }
    }
}

#[derive(Default)]
struct MemoryQueue {
    gate: Arc<Mutex<()>>,
}

#[async_trait]
impl AdmissionQueue for MemoryQueue {
    fn name(&self) -> &'static str {
        "memory"
    }

    async fn wait_turn(&self) -> std::result::Result<QueueTurn, QueueError> {
        Ok(QueueTurn::new(self.gate.clone().lock_owned().await))
    }
}
