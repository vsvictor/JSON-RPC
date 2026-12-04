//! `ws-http1`: RFC 6455 on a clear TCP socket.
//!
//! `tokio-tungstenite` writes the opening handshake. After it completes, the
//! reader and the writer are split and [`json_rpc_tcp::FramedClient`] demuxes
//! the JSON documents.

use std::net::SocketAddr;

use bytes::Bytes;
use json_rpc_tcp::{FramedClient, LineCodec};
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};
use tokio::net::TcpStream;

use crate::rfc6455::{self, attach_tungstenite};

/// One `ws-http1` connection.
pub struct WsHttp1ClientTransport {
    inner: FramedClient<LineCodec>,
}

impl WsHttp1ClientTransport {
    /// Connect to `address` and finish the WebSocket handshake.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the TCP connection or the handshake fails.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        let stream = TcpStream::connect(address).await.map_err(rfc6455::failed)?;
        let (socket, _response) = tokio_tungstenite::client_async_with_config(
            format!("ws://{address}/"),
            stream,
            Some(rfc6455::ws_config()),
        )
        .await
        .map_err(rfc6455::failed)?;
        let (read, write) = attach_tungstenite(socket);
        Ok(Self {
            inner: FramedClient::spawn(read, write, LineCodec),
        })
    }
}

impl RpcClientTransport for WsHttp1ClientTransport {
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
