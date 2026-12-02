//! Session contract shared by duplex transports.
//!
//! [`JsonRpcProtocol::handle_message`] still returns one buffer. A transport
//! that can carry more than one frame calls [`SessionProtocol::on_message`]
//! and writes through [`Egress`].

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use tokio::sync::{Notify, mpsc};

use crate::server_transport::TransportContext;

/// Capacity of one stream's outbound frame queue.
pub const STREAM_BUFFER: usize = 32;

/// How many JSON documents one call may carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MessageFlow {
    /// `send` reads one response.
    Unary,
    /// Many JSON documents, order preserved.
    OrderedDuplex,
    /// Many JSON documents, order not promised.
    UnorderedDuplex,
}

/// The peer that was receiving frames is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EgressClosed;

impl std::fmt::Display for EgressClosed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("egress receiver is closed")
    }
}

impl std::error::Error for EgressClosed {}

/// Outbound frames of one call. The handler does not receive this value.
///
/// The transport calls [`Self::cancel`] when the peer stops this response.
/// The session watches [`Self::cancellation`] and cancels the call token it owns.
#[derive(Clone, Debug)]
pub struct Egress {
    tx: mpsc::Sender<Bytes>,
    stopped: CancellationToken,
}

impl Egress {
    /// Queue of `capacity` frames. A full queue waits in [`Self::send`].
    pub fn channel(capacity: usize) -> (Self, mpsc::Receiver<Bytes>) {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        (
            Self {
                tx,
                stopped: CancellationToken::new(),
            },
            rx,
        )
    }

    /// Token the session watches. Cancelling it does not finish the call by itself.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.stopped
    }

    /// The peer stopped this response. Waiters of [`Self::cancellation`] wake.
    pub fn cancel(&self) {
        self.stopped.cancel();
    }

    /// Wait for room, then enqueue `frame`.
    ///
    /// # Errors
    ///
    /// [`EgressClosed`] when the receiver has been dropped.
    pub async fn send(&self, frame: Bytes) -> Result<(), EgressClosed> {
        self.tx.send(frame).await.map_err(|_| EgressClosed)
    }

    /// Enqueue `frame` without waiting.
    ///
    /// # Errors
    ///
    /// [`EgressClosed`] when the receiver is gone or the queue is full.
    pub fn try_send(&self, frame: Bytes) -> Result<(), EgressClosed> {
        self.tx.try_send(frame).map_err(|_| EgressClosed)
    }
}

/// Future returned by [`SessionProtocol::on_message`].
pub type SessionFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<Bytes>, EgressClosed>> + Send + 'a>>;

/// One connection's message loop. Transport families implement this in later phases.
pub trait SessionProtocol: Send + Sync + 'static {
    /// Handle one request. Intermediate frames go to `egress`.
    ///
    /// `Ok(Some(bytes))` is a single document. `Ok(None)` means every frame,
    /// including a terminal one, was written to `egress`, or the message was
    /// a notification.
    fn on_message<'a>(
        &'a self,
        input: &'a [u8],
        egress: &'a Egress,
        context: &'a TransportContext,
    ) -> SessionFuture<'a>;
}

impl<T> SessionProtocol for std::sync::Arc<T>
where
    T: SessionProtocol + ?Sized,
{
    fn on_message<'a>(
        &'a self,
        input: &'a [u8],
        egress: &'a Egress,
        context: &'a TransportContext,
    ) -> SessionFuture<'a> {
        (**self).on_message(input, egress, context)
    }
}

/// Cooperative cancel flag. The session owns it; a stream only borrows it.
#[derive(Clone, Debug)]
pub struct CancellationToken {
    inner: Arc<TokenInner>,
}

#[derive(Debug)]
struct TokenInner {
    cancelled: AtomicBool,
    notify: Notify,
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationToken {
    /// A token that is not cancelled.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(TokenInner {
                cancelled: AtomicBool::new(false),
                notify: Notify::new(),
            }),
        }
    }

    /// Wake every [`Self::cancelled`] waiter.
    pub fn cancel(&self) {
        self.inner.cancelled.store(true, Ordering::SeqCst);
        self.inner.notify.notify_waiters();
    }

    /// Whether [`Self::cancel`] has run.
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    /// Resolves when the token is cancelled. A token that is already
    /// cancelled returns immediately.
    pub async fn cancelled(&self) {
        loop {
            let notified = self.inner.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

/// Counters the runtime health exporter reads. The QUIC server increments them.
#[derive(Debug, Default)]
pub struct RuntimeMetrics {
    streams_opened: AtomicU64,
    streams_finished: AtomicU64,
    streams_cancelled: AtomicU64,
    protocol_acks: AtomicU64,
}

impl RuntimeMetrics {
    /// Empty counters.
    pub fn new() -> Self {
        Self::default()
    }

    /// A bidirectional call stream was accepted.
    pub fn open_stream(&self) {
        self.streams_opened.fetch_add(1, Ordering::Relaxed);
    }

    /// A call stream finished without a reset.
    pub fn finish_stream(&self) {
        self.streams_finished.fetch_add(1, Ordering::Relaxed);
    }

    /// A call stream was reset.
    pub fn cancel_stream(&self) {
        self.streams_cancelled.fetch_add(1, Ordering::Relaxed);
    }

    /// A protocol ack frame was written.
    pub fn protocol_ack(&self) {
        self.protocol_acks.fetch_add(1, Ordering::Relaxed);
    }

    /// Snapshot for the health exporter.
    pub fn snapshot(&self) -> RuntimeMetricsSnapshot {
        RuntimeMetricsSnapshot {
            streams_opened: self.streams_opened.load(Ordering::Relaxed),
            streams_finished: self.streams_finished.load(Ordering::Relaxed),
            streams_cancelled: self.streams_cancelled.load(Ordering::Relaxed),
            protocol_acks: self.protocol_acks.load(Ordering::Relaxed),
        }
    }
}

/// Copy of [`RuntimeMetrics`] at one instant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RuntimeMetricsSnapshot {
    /// Bidirectional call streams accepted.
    pub streams_opened: u64,
    /// Call streams that finished without a reset.
    pub streams_finished: u64,
    /// Call streams reset by the peer.
    pub streams_cancelled: u64,
    /// Protocol ack frames written.
    pub protocol_acks: u64,
}
