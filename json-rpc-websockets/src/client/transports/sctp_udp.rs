//! `sctp` and `ws-sctp` on the userspace association.
//!
//! Used when the kernel rejects `IPPROTO_SCTP`. One user record is one JSON
//! document on `sctp`, or one `WSU2` frame on `ws-sctp`. A successful kernel
//! bind does not use this module.

use std::net::SocketAddr;

use bytes::Bytes;
use json_rpc_tcp::{FramedClient, UdpSctpStream};
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};

use crate::envelope::EnvelopeCodec;
use crate::sctp_frame::SctpJsonCodec;

/// One userspace `sctp` association. One user record is one JSON document.
pub struct UdpSctpClientTransport {
    inner: FramedClient<SctpJsonCodec>,
}

impl UdpSctpClientTransport {
    /// Connect to `address` over UDP when the kernel has no SCTP socket.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the association does not finish. The text is
    /// `SCTP association was not established`.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        let stream = UdpSctpStream::connect(address).await.map_err(failed)?;
        let (read, write) = stream.into_split();
        Ok(Self {
            inner: FramedClient::spawn(read, write, SctpJsonCodec),
        })
    }
}

impl RpcClientTransport for UdpSctpClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        self.inner.send(message)
    }

    fn message_flow(&self) -> MessageFlow {
        self.inner.message_flow()
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        self.inner.set_session_observer(observer)
    }

    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        self.inner.open_exchange(message, cancel, buffer)
    }

    fn supports_transport_ping(&self) -> bool {
        self.inner.supports_transport_ping()
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.transport_ping()
    }

    fn restore<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.restore()
    }

    fn supports_reconnect(&self) -> bool {
        self.inner.supports_reconnect()
    }

    fn reconnect<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.reconnect()
    }

    fn close<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.close()
    }
}

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}

/// One userspace `ws-sctp` association. Each user record is one `WSU2` frame.
pub struct WsUdpSctpClientTransport {
    inner: FramedClient<EnvelopeCodec>,
}

impl WsUdpSctpClientTransport {
    /// Connect to `address` and speak `WSU2` on the userspace association.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the association does not finish. The text is
    /// `SCTP association was not established`.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        let stream = UdpSctpStream::connect(address).await.map_err(failed)?;
        let (read, write) = stream.into_split();
        Ok(Self {
            inner: FramedClient::spawn(read.bare(), write, EnvelopeCodec),
        })
    }
}

impl RpcClientTransport for WsUdpSctpClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        self.inner.send(message)
    }

    fn message_flow(&self) -> MessageFlow {
        self.inner.message_flow()
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        self.inner.set_session_observer(observer)
    }

    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        self.inner.open_exchange(message, cancel, buffer)
    }

    fn supports_transport_ping(&self) -> bool {
        self.inner.supports_transport_ping()
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.transport_ping()
    }

    fn restore<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.restore()
    }

    fn supports_reconnect(&self) -> bool {
        self.inner.supports_reconnect()
    }

    fn reconnect<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.reconnect()
    }

    fn close<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.close()
    }
}
