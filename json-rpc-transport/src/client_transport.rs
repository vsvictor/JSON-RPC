//! Transport boundary for the client session.
//!
//! [`RpcClientTransport::send`] returns one buffer. A duplex transport overrides
//! [`RpcClientTransport::open_exchange`] and feeds one frame at a time.

use std::{future::Future, pin::Pin, sync::Arc};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

/// Future returned by one session notification observer.
pub type SessionObserveFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Callback for one JSON document that has no `id`.
///
/// The transport awaits it before reading the next document. A call's
/// `on_event` is a different callback.
#[derive(Clone)]
pub struct SessionObserver {
    call: Arc<dyn Fn(Bytes) -> SessionObserveFuture + Send + Sync>,
}

impl SessionObserver {
    /// `observe` runs once per document and is awaited by the reader.
    pub fn new<F, Fut>(observe: F) -> Self
    where
        F: Fn(Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self {
            call: Arc::new(move |bytes| Box::pin(observe(bytes))),
        }
    }

    /// Deliver one document. The reader does not take the next one until this returns.
    pub async fn observe(&self, bytes: Bytes) {
        (self.call)(bytes).await;
    }
}

use crate::{CancellationToken, MessageFlow};

/// Future returned by [`RpcClientTransport::send`].
pub type ClientTransportFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<Bytes>, TransportError>> + Send + 'a>>;

/// Future returned by [`RpcClientTransport::open_exchange`].
pub type ExchangeFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<mpsc::Receiver<Result<Bytes, TransportError>>, TransportError>>
            + Send
            + 'a,
    >,
>;

/// Future returned by [`RpcClientTransport::accept_inbound`].
pub type InboundFuture<'a> =
    Pin<Box<dyn Future<Output = Result<InboundMessage, TransportError>> + Send + 'a>>;

/// Future returned by a transport control call. Success is `Ok(())`.
pub type ControlFuture<'a> = Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>>;

/// One server-initiated document and the writer of the stream it arrived on.
pub struct InboundMessage {
    /// Request bytes, exactly as the transport read them.
    pub bytes: Bytes,
    reply: oneshot::Sender<Option<Bytes>>,
}

impl InboundMessage {
    /// Pair a request with the receiver the stream writer awaits.
    ///
    /// `None` finishes the stream without a document. That is the notification reply.
    pub fn new(bytes: Bytes) -> (Self, oneshot::Receiver<Option<Bytes>>) {
        let (reply, inbound) = oneshot::channel();
        (Self { bytes, reply }, inbound)
    }

    /// Write `body` on the stream that delivered [`Self::bytes`].
    pub fn respond(self, body: Option<Bytes>) {
        let _ = self.reply.send(body);
    }
}

/// Failure reported by a client transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportError {
    message: String,
}

impl TransportError {
    /// Transport failure with a display message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for TransportError {}

/// Sends one JSON-RPC buffer and returns at most one response buffer.
///
/// `None` is an empty transport response, such as HTTP 204.
pub trait RpcClientTransport: Send + Sync + 'static {
    /// Deliver `message`. The session applies the call deadline itself.
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a>;

    /// How this transport carries a response. The default is one buffer.
    fn message_flow(&self) -> MessageFlow {
        MessageFlow::Unary
    }

    /// Open one call. The default waits for [`Self::send`] and yields that body.
    ///
    /// A duplex transport returns the receiver before the response is read.
    /// `buffer` is the capacity of that frame queue. `cancel` resets the call.
    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        let _ = cancel;
        Box::pin(async move {
            let (tx, rx) = mpsc::channel(buffer.max(1));
            match self.send(message).await {
                Ok(Some(body)) => {
                    let _ = tx.send(Ok(body)).await;
                }
                Ok(None) => {}
                Err(error) => {
                    let _ = tx.send(Err(error)).await;
                }
            }
            Ok(rx)
        })
    }

    /// Next server-initiated document on an ordered duplex connection.
    ///
    /// The default never completes. Datagram transports are not asked.
    /// The session writes the reply with [`InboundMessage::respond`]; the
    /// transport copies those bytes to the stream that carried the request.
    fn accept_inbound<'a>(&'a self) -> InboundFuture<'a> {
        Box::pin(std::future::pending())
    }

    /// Whether [`Self::transport_ping`] can succeed on this carrier.
    fn supports_transport_ping(&self) -> bool {
        false
    }

    /// One transport ping. Pong bytes do not enter the JSON-RPC session.
    ///
    /// The default error text is `transport ping is not available`.
    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        let _ = self;
        Box::pin(std::future::ready(Err(TransportError::new(
            "transport ping is not available",
        ))))
    }

    /// One recovery attempt. The default calls [`Self::transport_ping`].
    fn restore<'a>(&'a self) -> ControlFuture<'a> {
        self.transport_ping()
    }

    /// Whether [`Self::reconnect`] can succeed on this carrier.
    fn supports_reconnect(&self) -> bool {
        false
    }

    /// Open the same session again. The default error text is
    /// `reconnect is not available`.
    fn reconnect<'a>(&'a self) -> ControlFuture<'a> {
        let _ = self;
        Box::pin(std::future::ready(Err(TransportError::new(
            "reconnect is not available",
        ))))
    }

    /// Finish the carrier. The default error text is `close is not available`.
    ///
    /// After a `close` that returns `Ok(())`, a later [`Self::send`] fails and
    /// a second `close` returns `Ok(())`.
    fn close<'a>(&'a self) -> ControlFuture<'a> {
        let _ = self;
        Box::pin(std::future::ready(Err(TransportError::new(
            "close is not available",
        ))))
    }

    /// Documents without `id` on a live duplex are passed here.
    ///
    /// The default discards the callback. A transport that never sees those
    /// documents keeps that default.
    fn set_session_observer(&self, observer: SessionObserver) {
        let _ = observer;
    }
}

impl<T> RpcClientTransport for std::sync::Arc<T>
where
    T: RpcClientTransport + ?Sized,
{
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        (**self).send(message)
    }

    fn message_flow(&self) -> MessageFlow {
        (**self).message_flow()
    }

    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        (**self).open_exchange(message, cancel, buffer)
    }

    fn accept_inbound<'a>(&'a self) -> InboundFuture<'a> {
        (**self).accept_inbound()
    }

    fn supports_transport_ping(&self) -> bool {
        (**self).supports_transport_ping()
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        (**self).transport_ping()
    }

    fn restore<'a>(&'a self) -> ControlFuture<'a> {
        (**self).restore()
    }

    fn supports_reconnect(&self) -> bool {
        (**self).supports_reconnect()
    }

    fn reconnect<'a>(&'a self) -> ControlFuture<'a> {
        (**self).reconnect()
    }

    fn close<'a>(&'a self) -> ControlFuture<'a> {
        (**self).close()
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        (**self).set_session_observer(observer);
    }
}
