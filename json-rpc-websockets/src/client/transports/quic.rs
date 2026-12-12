//! `ws-quic`: the project envelope on one Quinn bidirectional stream.
//!
//! The endpoint was built with [`json_rpc_quic::apply_quic_profile`]. One
//! stream carries many `WSU2` frames. This is not an HTTP Upgrade and not
//! RFC 6455.

use std::net::SocketAddr;

use bytes::Bytes;
use json_rpc_tcp::FramedClient;
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};

use crate::envelope::EnvelopeCodec;
use crate::prefix::{FramePrefix, PrefixRead, PrefixWrite};

/// One `ws-quic` session.
pub struct WsQuicClientTransport {
    inner: FramedClient<EnvelopeCodec>,
    frames: FramePrefix,
    _endpoint: json_rpc_quic::Endpoint,
    _connection: json_rpc_quic::Connection,
}

impl WsQuicClientTransport {
    /// Open one bidirectional stream to `address` and speak `WSU2` on it.
    ///
    /// `endpoint` uses ALPN `json-rpc-ws`. `server_name` matches the
    /// certificate. The stream stays open for later documents.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the QUIC handshake or the stream open fails.
    pub async fn connect(
        endpoint: &json_rpc_quic::Endpoint,
        address: SocketAddr,
        server_name: &str,
    ) -> Result<Self, TransportError> {
        let endpoint = endpoint.clone();
        let connection = endpoint
            .connect(address, server_name)
            .map_err(failed)?
            .await
            .map_err(failed)?;
        let (send, recv) = connection.open_bi().await.map_err(failed)?;
        let frames = FramePrefix::new();
        let read = PrefixRead::new(recv, frames.read_buf());
        let write = PrefixWrite::new(send, frames.written_buf());
        Ok(Self {
            inner: FramedClient::spawn(read, write, EnvelopeCodec),
            frames,
            _endpoint: endpoint,
            _connection: connection,
        })
    }

    /// `WSU2` bytes written and read on this stream, before QUIC encryption.
    pub fn frame_prefix(&self) -> FramePrefix {
        self.frames.clone()
    }
}

impl RpcClientTransport for WsQuicClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        self.inner.send(message)
    }

    fn message_flow(&self) -> MessageFlow {
        self.inner.message_flow()
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        self.inner.set_session_observer(observer);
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
