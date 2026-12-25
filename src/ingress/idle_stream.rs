//! Transport-independent stream delivery watchdog.
//!
//! The watchdog drops a stalled result source even if a peer stops polling the
//! response body. Progress while a source awaits execution is distinguished from
//! delivery stalls after output becomes ready.

use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use futures::{
    Stream,
    task::{ArcWake, waker},
};
use tokio::{sync::watch, time::Instant};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

type Source<T> = Pin<Box<dyn Stream<Item = T> + Send>>;

struct State<T> {
    source: Option<Source<T>>,
    expired: bool,
    waker: Option<Waker>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Deadline {
    at: Option<Instant>,
    generation: u64,
    waiting_for_source: bool,
}

// A pending source may finish asynchronously while the transport stops
// polling (for example, an IPC blocking job behind exhausted HTTP/2 credit).
// Arm the delivery deadline on that wake, even before the next body poll.
struct SourceWake {
    downstream: Waker,
    deadline: watch::Sender<Deadline>,
    generation: u64,
    idle: Duration,
}

impl ArcWake for SourceWake {
    fn wake_by_ref(this: &Arc<Self>) {
        this.deadline.send_if_modified(|deadline| {
            if deadline.generation == this.generation
                && deadline.waiting_for_source
                && deadline.at.is_none()
            {
                deadline.at = Some(Instant::now() + this.idle);
                true
            } else {
                false
            }
        });
        this.downstream.wake_by_ref();
    }
}

/// A response may never be polled again when the peer stops granting flow
/// control credit. Release its source and admission permit independently.
pub(super) struct IdleStream<T> {
    state: Arc<Mutex<State<T>>>,
    deadline: watch::Sender<Deadline>,
    idle: Duration,
    timeout_item: fn() -> T,
    _watchdog: AbortOnDropHandle<()>,
}

impl<T: Send + 'static> IdleStream<T> {
    pub fn new(
        source: impl Stream<Item = T> + Send + 'static,
        idle: Duration,
        connection_abort: Option<CancellationToken>,
        timeout_item: fn() -> T,
    ) -> Self {
        let initial = Deadline {
            at: Some(Instant::now() + idle),
            generation: 0,
            waiting_for_source: false,
        };
        let state = Arc::new(Mutex::new(State {
            source: Some(Box::pin(source)),
            expired: false,
            waker: None,
        }));
        let (deadline, mut deadlines) = watch::channel(initial);
        let weak = Arc::downgrade(&state);
        let watchdog = AbortOnDropHandle::new(tokio::spawn(async move {
            loop {
                let next = *deadlines.borrow_and_update();
                if let Some(at) = next.at {
                    tokio::select! {
                        _ = tokio::time::sleep_until(at) => {
                            let Some(state) = weak.upgrade() else { return; };
                            let (source, waker) = {
                                let mut state = state.lock().unwrap();
                                if *deadlines.borrow() != next { continue; }
                                state.expired = true;
                                (state.source.take(), state.waker.take())
                            };
                            drop(source);
                            if let Some(waker) = waker { waker.wake(); }
                            // A blocked HTTP/2 transport can retain yielded
                            // bytes without polling the body again. Give it a
                            // chance to reset the stream before aborting the
                            // connection to release the transport buffers.
                            if let Some(abort) = &connection_abort {
                                tokio::time::sleep(Duration::from_millis(100)).await;
                                if state.lock().unwrap().expired { abort.cancel(); }
                            }
                            return;
                        }
                        changed = deadlines.changed() => if changed.is_err() { return; },
                    }
                } else if deadlines.changed().await.is_err() {
                    return;
                }
            }
        }));
        Self {
            state,
            deadline,
            idle,
            timeout_item,
            _watchdog: watchdog,
        }
    }
}

impl<T> Stream for IdleStream<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let mut state = self.state.lock().unwrap();
        let current = *self.deadline.borrow();
        if current.at.is_some_and(|at| at <= Instant::now()) {
            state.expired = true;
            state.source.take();
        }
        if state.expired {
            state.expired = false;
            self.deadline.send_replace(Deadline {
                at: None,
                generation: current.generation,
                waiting_for_source: false,
            });
            return Poll::Ready(Some((self.timeout_item)()));
        }
        let Some(source) = state.source.as_mut() else {
            return Poll::Ready(None);
        };
        let generation = current.generation.wrapping_add(1);
        self.deadline.send_replace(Deadline {
            at: None,
            generation,
            waiting_for_source: true,
        });
        let source_waker = waker(Arc::new(SourceWake {
            downstream: cx.waker().clone(),
            deadline: self.deadline.clone(),
            generation,
            idle: self.idle,
        }));
        let result = source
            .as_mut()
            .poll_next(&mut Context::from_waker(&source_waker));
        state.waker = Some(cx.waker().clone());
        match &result {
            Poll::Ready(item) => {
                self.deadline.send_replace(Deadline {
                    at: item.as_ref().map(|_| Instant::now() + self.idle),
                    generation,
                    waiting_for_source: false,
                });
                if item.is_none() {
                    state.source.take();
                }
            }
            Poll::Pending => {}
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[tokio::test]
    async fn source_ready_without_another_body_poll_releases_the_stream() {
        let idle = Duration::from_millis(30);
        let (ready, pending) = tokio::sync::oneshot::channel();
        let source = async_stream::stream! {
            yield 1;
            pending.await.unwrap();
            yield 2;
        };
        let mut stream = IdleStream::new(source, idle, None, || 0);
        assert_eq!(stream.next().await, Some(1));
        let mut next = Box::pin(stream.next());
        assert!(futures::poll!(&mut next).is_pending());
        drop(next);
        tokio::time::sleep(idle * 2).await;
        assert!(
            stream.deadline.borrow().at.is_none(),
            "pending work is allowed to finish"
        );
        ready.send(()).unwrap();
        tokio::time::sleep(idle * 2).await;
        assert_eq!(stream.next().await, Some(0));
        assert_eq!(stream.next().await, None);
    }
}
