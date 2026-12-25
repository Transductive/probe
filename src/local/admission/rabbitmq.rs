//! RabbitMQ-backed FIFO admission turns.
//!
//! The broker orders pending tickets; the local pool owns executable queries and
//! resource reservations. Broker session loss invalidates its outstanding turns.

use std::{
    collections::VecDeque,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use futures::StreamExt;
use lapin::{
    BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, Consumer, Event,
    message::Delivery,
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions,
        ConfirmSelectOptions, QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable, ShortString},
};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use url::Url;
use uuid::Uuid;

use super::{AdmissionQueue, QueueError, QueueTurn};

/// RabbitMQ admission provider endpoint and operation timeout.
#[derive(Clone)]
pub struct RabbitMqConfig {
    url: Url,
    timeout: Duration,
}

impl RabbitMqConfig {
    /// Validate an AMQP(S) URL and positive timeout, adding a default heartbeat
    /// when the connection URL does not specify one.
    pub fn new(url: &str, timeout: Duration) -> Result<Self> {
        let mut url = Url::parse(url).context("invalid PROBE_RABBITMQ_URL")?;
        ensure!(
            matches!(url.scheme(), "amqp" | "amqps") && url.host_str().is_some(),
            "PROBE_RABBITMQ_URL requires an amqp:// or amqps:// endpoint"
        );
        ensure!(
            !timeout.is_zero(),
            "PROBE_RABBITMQ_TIMEOUT_MS must be positive"
        );
        if !url.query_pairs().any(|(key, _)| key == "heartbeat") {
            url.query_pairs_mut().append_pair("heartbeat", "10");
        }
        Ok(Self { url, timeout })
    }
}

pub(super) struct RabbitQueue {
    config: RabbitMqConfig,
    capacity: usize,
    state: AsyncMutex<SessionState>,
}

#[derive(Default)]
struct SessionState {
    session: Option<Arc<Session>>,
    retry_after: Option<Instant>,
}

impl RabbitQueue {
    pub(super) fn new(config: RabbitMqConfig, capacity: usize) -> Self {
        Self {
            config,
            capacity,
            state: AsyncMutex::new(SessionState::default()),
        }
    }

    pub(super) async fn check_connection(&self) -> Result<()> {
        self.session()
            .await
            .context("connect to the RabbitMQ admission queue")?;
        Ok(())
    }

    async fn session(&self) -> std::result::Result<Arc<Session>, QueueError> {
        let mut state = self.state.lock().await;
        if let Some(session) = &state.session
            && !session.disconnected.is_cancelled()
            && session.publisher.status().connected()
        {
            return Ok(session.clone());
        }
        if let Some(old) = state.session.take() {
            old.disconnected.cancel();
        }
        if state
            .retry_after
            .is_some_and(|retry| Instant::now() < retry)
        {
            return Err(QueueError::Unavailable);
        }
        match tokio::time::timeout(
            self.config.timeout,
            Session::connect(&self.config, self.capacity),
        )
        .await
        {
            Ok(Ok(session)) => {
                let session = Arc::new(session);
                state.session = Some(session.clone());
                state.retry_after = None;
                Ok(session)
            }
            _ => {
                state.retry_after = Some(Instant::now() + Duration::from_secs(1));
                tracing::warn!("RabbitMQ admission connection could not be established");
                Err(QueueError::Unavailable)
            }
        }
    }
}

#[async_trait]
impl AdmissionQueue for RabbitQueue {
    fn name(&self) -> &'static str {
        "rabbitmq"
    }

    async fn wait_turn(&self) -> std::result::Result<QueueTurn, QueueError> {
        let session = self.session().await?;
        let cancellation = CancellationToken::new();
        let _wake = CancellationWake {
            cancellation: cancellation.clone(),
            changed: session.changed.clone(),
        };
        let (sender, turn) = oneshot::channel();
        let ticket = Submission {
            id: Uuid::new_v4(),
            turn: sender,
            cancellation,
        };
        tokio::select! {
            biased;
            _ = session.disconnected.cancelled() => return Err(QueueError::Unavailable),
            submitted = session.submissions.send(ticket) => submitted.map_err(|_| QueueError::Unavailable)?,
        }
        tokio::select! {
            biased;
            _ = session.disconnected.cancelled() => Err(QueueError::Unavailable),
            turn = turn => turn.map_err(|_| QueueError::Unavailable),
        }
    }
}

struct Submission {
    id: Uuid,
    turn: oneshot::Sender<QueueTurn>,
    cancellation: CancellationToken,
}

impl Submission {
    fn cancelled(&self) -> bool {
        self.cancellation.is_cancelled() || self.turn.is_closed()
    }
}

struct CancellationWake {
    cancellation: CancellationToken,
    changed: Arc<Notify>,
}

impl Drop for CancellationWake {
    fn drop(&mut self) {
        self.cancellation.cancel();
        self.changed.notify_one();
    }
}

struct Session {
    publisher: Channel,
    submissions: mpsc::Sender<Submission>,
    changed: Arc<Notify>,
    disconnected: CancellationToken,
    _consumer: AbortOnDropHandle<()>,
}

impl Session {
    async fn connect(config: &RabbitMqConfig, capacity: usize) -> lapin::Result<Self> {
        let connection = Connection::connect(
            config.url.as_str(),
            ConnectionProperties::default().with_connection_name("Probe admission".into()),
        )
        .await?;
        let publisher = connection.create_channel().await?;
        publisher
            .confirm_select(ConfirmSelectOptions::default())
            .await?;

        // The connection owns the private queue. Deliveries remain unacknowledged
        // until admission or cancellation, even while the dispatcher reads later tickets.
        let subscriber = connection.create_channel().await?;
        let mut limits = FieldTable::default();
        limits.insert(
            "x-queue-type".into(),
            AMQPValue::LongString("classic".into()),
        );
        limits.insert(
            "x-max-length".into(),
            AMQPValue::LongLongInt(capacity as i64),
        );
        limits.insert(
            "x-overflow".into(),
            AMQPValue::LongString("reject-publish".into()),
        );
        let queue = subscriber
            .queue_declare(
                "".into(),
                QueueDeclareOptions::exclusive().auto_delete(),
                limits,
            )
            .await?
            .name()
            .clone();
        // The pool and bounded dispatcher channel enforce the waiting limit.
        // Unlimited AMQP prefetch lets the dispatcher acknowledge cancellations
        // behind a blocked head, including a queue larger than u16::MAX.
        subscriber.basic_qos(0, BasicQosOptions::default()).await?;
        let consumer = subscriber
            .basic_consume(
                queue.clone(),
                "probe-admission".into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await?;

        let (submissions, receiver) = mpsc::channel(capacity.max(1));
        let changed = Arc::new(Notify::new());
        let disconnected = CancellationToken::new();
        let consumer_task = AbortOnDropHandle::new(tokio::spawn(run_consumer(
            connection,
            BrokerQueue {
                publisher: publisher.clone(),
                queue: queue.clone(),
                consumer,
            },
            receiver,
            changed.clone(),
            disconnected.clone(),
            config.timeout,
        )));
        tracing::info!(queue = %queue, "RabbitMQ admission queue connected");
        Ok(Self {
            publisher,
            submissions,
            changed,
            disconnected,
            _consumer: consumer_task,
        })
    }
}

struct BrokerQueue {
    publisher: Channel,
    queue: ShortString,
    consumer: Consumer,
}

async fn run_consumer(
    connection: Connection,
    broker: BrokerQueue,
    submissions: mpsc::Receiver<Submission>,
    changed: Arc<Notify>,
    disconnected: CancellationToken,
    timeout: Duration,
) {
    let _cancel_on_exit = disconnected.clone().drop_guard();
    let events = connection.events_listener();
    futures::pin_mut!(events);
    tokio::select! {
        _ = disconnected.cancelled() => {}
        _ = async {
            let mut health = tokio::time::interval(Duration::from_millis(250));
            loop {
                tokio::select! {
                    _ = health.tick() => {
                        if !connection.status().connected() {
                            break;
                        }
                    }
                    event = events.next() => {
                        if matches!(event, None | Some(Event::Error(_))) {
                            break;
                        }
                    }
                }
            }
        } => {}
        _ = dispatch(broker, submissions, changed, &disconnected, timeout) => {}
    }
    disconnected.cancel();
    let _ = tokio::time::timeout(
        timeout,
        connection.close(200, "admission queue closed".into()),
    )
    .await;
}

struct WaitingDelivery {
    submission: Submission,
    delivery: Delivery,
}
struct ActiveDelivery {
    delivery: Delivery,
    released: oneshot::Receiver<()>,
}

async fn dispatch(
    broker: BrokerQueue,
    mut submissions: mpsc::Receiver<Submission>,
    changed: Arc<Notify>,
    disconnected: &CancellationToken,
    timeout: Duration,
) {
    let BrokerQueue {
        publisher,
        queue,
        mut consumer,
    } = broker;
    let mut waiting = VecDeque::<WaitingDelivery>::new();
    let mut active: Option<ActiveDelivery> = None;
    loop {
        // Cancelled tickets can be acknowledged independently of the current
        // head, so the physical backlog follows the logical waiting count.
        for _ in 0..waiting.len() {
            let Some(ticket) = waiting.pop_front() else {
                break;
            };
            if ticket.submission.cancelled() {
                if !ack(&ticket.delivery, timeout).await {
                    return;
                }
            } else {
                waiting.push_back(ticket);
            }
        }
        if active.is_none()
            && let Some(ticket) = waiting.pop_front()
        {
            let (guard, released) = oneshot::channel::<()>();
            if ticket
                .submission
                .turn
                .send(QueueTurn::with_disconnect(guard, disconnected.clone()))
                .is_ok()
            {
                active = Some(ActiveDelivery {
                    delivery: ticket.delivery,
                    released,
                });
            } else {
                if !ack(&ticket.delivery, timeout).await {
                    return;
                }
                continue;
            }
        }
        tokio::select! {
            biased;
            _ = async {
                if let Some(head) = &mut active { let _ = (&mut head.released).await; }
                else { std::future::pending::<()>().await; }
            } => {
                if let Some(head) = active.take() && !ack(&head.delivery, timeout).await { return; }
            }
            _ = changed.notified() => {}
            submission = submissions.recv() => {
                let Some(submission) = submission else { return; };
                if submission.cancelled() { continue; }
                // Wait for the corresponding delivery before publishing another
                // ticket. The broker's ready queue cannot fill with tombstones
                // even if callers repeatedly cancel while the head is blocked.
                let publish = async {
                    publisher.basic_publish("".into(), queue.clone(), BasicPublishOptions { mandatory: true, ..Default::default() }, submission.id.as_bytes(), BasicProperties::default()).await?.await
                };
                if !matches!(tokio::time::timeout(timeout, publish).await, Ok(Ok(Confirmation::Ack(None)))) { return; }
                let Ok(Some(Ok(delivery))) = tokio::time::timeout(timeout, consumer.next()).await else { return; };
                if delivery.data.as_slice() != submission.id.as_bytes() { return; }
                waiting.push_back(WaitingDelivery { submission, delivery });
            }
        }
    }
}

async fn ack(delivery: &Delivery, timeout: Duration) -> bool {
    matches!(
        tokio::time::timeout(timeout, delivery.ack(BasicAckOptions::default())).await,
        Ok(Ok(true))
    )
}
