//! `IPPROTO_SCTP` for one userspace client association.
//!
//! The CLI seam calls this. The catalog does not. `ws-sctp` does not call it.

use std::net::SocketAddr;

use bytes::Bytes;
use json_rpc_tcp::{FramedClient, UdpSctpStream};
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};

use crate::sctp_frame::SctpJsonCodec;

/// One userspace association carried as `IPPROTO_SCTP`.
pub struct IpSctpClientTransport {
    inner: FramedClient<SctpJsonCodec>,
}

impl IpSctpClientTransport {
    /// Connect to a kernel listener. The cookie from INIT-ACK is echoed.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the raw socket is refused or the association
    /// does not finish. On a host without this socket the text is
    /// `SCTP IPPROTO_SCTP crate path is not open`.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        let stream = UdpSctpStream::connect_ip(address).await.map_err(failed)?;
        let (read, write) = stream.into_split();
        Ok(Self {
            inner: FramedClient::spawn(read, write, SctpJsonCodec),
        })
    }
}

impl RpcClientTransport for IpSctpClientTransport {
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
