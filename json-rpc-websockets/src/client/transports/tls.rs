//! `ws-tls`: RFC 6455 after a rustls handshake.
//!
//! The caller supplies the `rustls` config, including verification and ALPN.
//! This type does not install a process-wide crypto provider. The TCP socket
//! is already connected, so the URL host is the server name and the dialed
//! address can differ.

use std::{net::SocketAddr, sync::Arc};

use bytes::Bytes;
use json_rpc_tcp::{FramedClient, LineCodec};
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};
use tokio::net::TcpStream;

use crate::rfc6455::{self, attach_tungstenite};

/// One `ws-tls` connection.
pub struct WsTlsClientTransport {
    inner: FramedClient<LineCodec>,
}

impl WsTlsClientTransport {
    /// Connect to `address`, then handshake TLS and WebSocket as `server_name`.
    ///
    /// `server_name` is a DNS name or an IP literal without brackets.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the TCP connection, TLS, or the WebSocket
    /// handshake fails.
    pub async fn connect(
        address: SocketAddr,
        server_name: &str,
        config: Arc<rustls::ClientConfig>,
    ) -> Result<Self, TransportError> {
        let stream = TcpStream::connect(address).await.map_err(rfc6455::failed)?;
        let connector = tokio_tungstenite::Connector::Rustls(config);
        let (socket, _response) = tokio_tungstenite::client_async_tls_with_config(
            tls_request_url(server_name, address.port()),
            stream,
            Some(rfc6455::ws_config()),
            Some(connector),
        )
        .await
        .map_err(rfc6455::failed)?;
        let (read, write) = attach_tungstenite(socket);
        Ok(Self {
            inner: FramedClient::spawn(read, write, LineCodec),
        })
    }
}

impl RpcClientTransport for WsTlsClientTransport {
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

fn tls_request_url(server_name: &str, port: u16) -> String {
    if server_name.contains(':') {
        format!("wss://[{server_name}]:{port}/")
    } else {
        format!("wss://{server_name}:{port}/")
    }
}
