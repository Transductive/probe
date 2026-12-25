//! Connection-level capacity and deadlines for HTTP and Flight listeners.
//!
//! Track initial header completion, active requests, idle time, and protocol
//! upgrades. Delivery watchdogs can close a stalled connection to release buffers
//! that the transport previously accepted.

use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use super::{idle_stream::IdleStream, response::ResponsePublication};
use axum::http::{Request, Response};
use axum::{
    extract::connect_info::Connected,
    serve::{IncomingStream, Listener},
};
use http_body_util::{BodyExt, StreamBody};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, UpDownCounter},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tonic::{Status, body::Body};
use tower::{Layer, Service};

#[derive(Clone, Debug)]
pub(super) struct ConnectionInfo {
    pub peer: SocketAddr,
    pub abort: CancellationToken,
    phase: watch::Sender<ConnectionPhase>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectionPhase {
    Initial,
    Active(usize),
    Idle(Instant),
    Upgraded,
}

impl ConnectionInfo {
    fn new(peer: SocketAddr) -> Self {
        Self {
            peer,
            abort: CancellationToken::new(),
            phase: watch::channel(ConnectionPhase::Initial).0,
        }
    }

    pub fn begin_request(&self) -> ConnectionRequest {
        self.phase.send_modify(|phase| {
            *phase = match *phase {
                ConnectionPhase::Initial | ConnectionPhase::Idle(_) => ConnectionPhase::Active(1),
                ConnectionPhase::Active(count) => ConnectionPhase::Active(count + 1),
                ConnectionPhase::Upgraded => ConnectionPhase::Upgraded,
            };
        });
        ConnectionRequest(self.phase.clone())
    }

    pub fn upgraded(&self) {
        self.phase.send_replace(ConnectionPhase::Upgraded);
    }

    fn watchdog(
        &self,
        header_timeout: Duration,
        idle_timeout: Duration,
        metrics: Arc<ConnectionMetrics>,
    ) -> AbortOnDropHandle<()> {
        let mut phases = self.phase.subscribe();
        let abort = self.abort.clone();
        let initial_deadline = Instant::now() + header_timeout;
        AbortOnDropHandle::new(tokio::spawn(async move {
            loop {
                let phase = *phases.borrow_and_update();
                let deadline = match phase {
                    ConnectionPhase::Initial => Some(initial_deadline),
                    ConnectionPhase::Idle(since) => Some(since + idle_timeout),
                    ConnectionPhase::Active(_) => None,
                    ConnectionPhase::Upgraded => return,
                };
                if let Some(deadline) = deadline {
                    tokio::select! {
                        _ = tokio::time::sleep_until(deadline) => {
                            if *phases.borrow() == phase {
                                let reason = if phase == ConnectionPhase::Initial { "headers" } else { "idle" };
                                metrics.timed_out.add(1, &[KeyValue::new("transport", metrics.transport), KeyValue::new("reason", reason)]);
                                abort.cancel();
                                return;
                            }
                        }
                        changed = phases.changed() => if changed.is_err() { return; },
                    }
                } else if phases.changed().await.is_err() {
                    return;
                }
            }
        }))
    }
}

pub(super) struct ConnectionRequest(watch::Sender<ConnectionPhase>);

impl Drop for ConnectionRequest {
    fn drop(&mut self) {
        self.0.send_modify(|phase| {
            if let ConnectionPhase::Active(count) = *phase {
                *phase = if count == 1 {
                    ConnectionPhase::Idle(Instant::now())
                } else {
                    ConnectionPhase::Active(count - 1)
                };
            }
        });
    }
}

pub(super) struct ConnectionIo {
    stream: TcpStream,
    info: ConnectionInfo,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send>>,
    _slot: OwnedSemaphorePermit,
    _watchdog: AbortOnDropHandle<()>,
    metrics: Arc<ConnectionMetrics>,
}

struct ConnectionMetrics {
    transport: &'static str,
    active: UpDownCounter<i64>,
    rejected: Counter<u64>,
    timed_out: Counter<u64>,
}

impl ConnectionIo {
    fn new(
        stream: TcpStream,
        peer: SocketAddr,
        slot: OwnedSemaphorePermit,
        header_timeout: Duration,
        idle_timeout: Duration,
        metrics: Arc<ConnectionMetrics>,
    ) -> Self {
        if let Err(error) = stream.set_nodelay(true) {
            tracing::debug!(%error, "could not enable TCP_NODELAY");
        }
        let info = ConnectionInfo::new(peer);
        let watchdog = info.watchdog(header_timeout, idle_timeout, metrics.clone());
        let cancelled = Box::pin(info.abort.clone().cancelled_owned());
        metrics
            .active
            .add(1, &[KeyValue::new("transport", metrics.transport)]);
        Self {
            stream,
            info,
            cancelled,
            _slot: slot,
            _watchdog: watchdog,
            metrics,
        }
    }

    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.info.abort.is_cancelled() || self.cancelled.as_mut().poll(cx).is_ready() {
            Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "connection deadline exceeded",
            ))
        } else {
            Ok(())
        }
    }
}

impl Drop for ConnectionIo {
    fn drop(&mut self) {
        self.metrics
            .active
            .add(-1, &[KeyValue::new("transport", self.metrics.transport)]);
    }
}

impl AsyncRead for ConnectionIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for ConnectionIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }
}

impl tonic::transport::server::Connected for ConnectionIo {
    type ConnectInfo = ConnectionInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        self.info.clone()
    }
}

pub(super) struct DeadlineListener {
    listener: TcpListener,
    slots: Arc<Semaphore>,
    header_timeout: Duration,
    idle_timeout: Duration,
    metrics: Arc<ConnectionMetrics>,
}

impl DeadlineListener {
    pub fn new(
        listener: TcpListener,
        capacity: usize,
        header_timeout: Duration,
        idle_timeout: Duration,
        transport: &'static str,
    ) -> Self {
        let meter = opentelemetry::global::meter("probe");
        Self {
            listener,
            slots: Arc::new(Semaphore::new(capacity)),
            header_timeout,
            idle_timeout,
            metrics: Arc::new(ConnectionMetrics {
                transport,
                active: meter
                    .i64_up_down_counter("probe.ingress.connections.active")
                    .build(),
                rejected: meter
                    .u64_counter("probe.ingress.connections.rejected")
                    .build(),
                timed_out: meter
                    .u64_counter("probe.ingress.connections.timeout")
                    .build(),
            }),
        }
    }
}

impl Listener for DeadlineListener {
    type Io = ConnectionIo;
    type Addr = ConnectionInfo;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, peer) = Listener::accept(&mut self.listener).await;
            if let Ok(slot) = self.slots.clone().try_acquire_owned() {
                let io = ConnectionIo::new(
                    stream,
                    peer,
                    slot,
                    self.header_timeout,
                    self.idle_timeout,
                    self.metrics.clone(),
                );
                let info = io.info.clone();
                return (io, info);
            }
            self.metrics
                .rejected
                .add(1, &[KeyValue::new("transport", self.metrics.transport)]);
            drop(stream);
            tokio::task::yield_now().await;
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(ConnectionInfo::new(self.listener.local_addr()?))
    }
}

impl Connected<IncomingStream<'_, DeadlineListener>> for ConnectionInfo {
    fn connect_info(stream: IncomingStream<'_, DeadlineListener>) -> Self {
        stream.remote_addr().clone()
    }
}

/// Observe gRPC request headers and hold the connection and provisional cursor
/// until the HTTP/2 response body (including successful trailers) is delivered.
#[derive(Clone)]
pub(super) struct FlightConnectionLayer {
    delivery_idle: Duration,
    request_body_timeout: Duration,
}

impl FlightConnectionLayer {
    pub fn new(delivery_idle: Duration, request_body_timeout: Duration) -> Self {
        Self {
            delivery_idle,
            request_body_timeout,
        }
    }
}

impl<S> Layer<S> for FlightConnectionLayer {
    type Service = FlightConnectionService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        FlightConnectionService {
            inner,
            delivery_idle: self.delivery_idle,
            request_body_timeout: self.request_body_timeout,
        }
    }
}

#[derive(Clone)]
pub(super) struct FlightConnectionService<S> {
    inner: S,
    delivery_idle: Duration,
    request_body_timeout: Duration,
}

impl<S> Service<Request<Body>> for FlightConnectionService<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<Body>) -> Self::Future {
        let connection = request.extensions().get::<ConnectionInfo>().cloned();
        let activity = connection.as_ref().map(ConnectionInfo::begin_request);
        let publication = Arc::new(ResponsePublication::default());
        request.extensions_mut().insert(publication.clone());
        let (parts, mut body) = request.into_parts();
        let deadline = Instant::now() + self.request_body_timeout;
        let input = async_stream::stream! {
            loop {
                match tokio::time::timeout_at(deadline, body.frame()).await {
                    Ok(Some(frame)) => { yield frame; }
                    Ok(None) => break,
                    Err(_) => {
                        yield Err(Status::deadline_exceeded("Flight request body deadline exceeded"));
                        break;
                    }
                }
            }
        };
        let request = Request::from_parts(parts, Body::new(StreamBody::new(input)));
        let response = self.inner.call(request);
        let idle = self.delivery_idle;
        Box::pin(async move {
            let (parts, mut body) = response.await?.into_parts();
            let stream = async_stream::stream! {
                let _activity = activity;
                while let Some(frame) = body.frame().await {
                    match frame {
                        Ok(frame) => {
                            if frame.trailers_ref().and_then(|trailers| trailers.get("grpc-status")).is_some_and(|status| status == "0") {
                                publication.complete();
                            }
                            let frame = if publication.has_cursor() { frame.map_data(|data| publication.track(data)) } else { frame };
                            yield Ok(frame);
                        }
                        Err(error) => { yield Err(error); break; }
                    }
                }
            };
            let stream = IdleStream::new(stream, idle, connection.map(|info| info.abort), || {
                Err(Status::deadline_exceeded(
                    "Flight response delivery idle deadline exceeded",
                ))
            });
            Ok(Response::from_parts(
                parts,
                Body::new(StreamBody::new(stream)),
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn socket_cap_and_header_deadline_release_connections() {
        let header_timeout = Duration::from_millis(100);
        let idle_timeout = Duration::from_millis(30);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut listener = DeadlineListener::new(listener, 1, header_timeout, idle_timeout, "test");
        let first = TcpStream::connect(address).await.unwrap();
        let (io, info) = listener.accept().await;
        let mut overflow = TcpStream::connect(address).await.unwrap();
        let accepting = tokio::spawn(async move { listener.accept().await });
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), overflow.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        tokio::time::timeout(Duration::from_secs(1), info.abort.cancelled())
            .await
            .unwrap();
        drop(io);
        drop(first);
        let next = TcpStream::connect(address).await.unwrap();
        let (_io, info) = tokio::time::timeout(Duration::from_secs(1), accepting)
            .await
            .unwrap()
            .unwrap();
        let request = info.begin_request();
        tokio::time::sleep(header_timeout * 2).await;
        assert!(!info.abort.is_cancelled());
        drop(request);
        tokio::time::timeout(Duration::from_secs(1), info.abort.cancelled())
            .await
            .unwrap();
        drop(next);
    }
}
