//! FIFO admission providers. The engine pool owns the queue bound and decides
//! when there is capacity. A provider grants one waiter at a time a turn to
//! attempt that admission.

mod rabbitmq;

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

pub use rabbitmq::RabbitMqConfig;

use rabbitmq::RabbitQueue;

#[derive(Default)]
pub enum AdmissionQueueConfig {
    #[default]
    Memory,
    RabbitMq(RabbitMqConfig),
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueError {
    Full,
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

#[async_trait]
pub trait AdmissionQueue: Send + Sync {
    fn name(&self) -> &'static str;

    /// Wait for the next turn in FIFO order. Dropping this future cancels the
    /// waiter. Dropping its returned turn lets the next waiter proceed.
    async fn wait_turn(&self) -> std::result::Result<QueueTurn, QueueError>;
}

pub struct QueueTurn {
    _guard: Box<dyn Send>,
    disconnected: Option<CancellationToken>,
}

impl QueueTurn {
    pub fn new(guard: impl Send + 'static) -> Self {
        Self {
            _guard: Box::new(guard),
            disconnected: None,
        }
    }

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
