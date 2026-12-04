//! TLS client. The framed bytes are the same newline documents as TCP.
//!
//! The caller supplies the `rustls` config, including verification and ALPN.
//! This type does not install a process-wide crypto provider.

use std::{net::SocketAddr, sync::Arc};

use bytes::Bytes;
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};
use tokio::io::split;

use crate::duplex::{FramedClient, LineCodec};
use crate::profile::{TcpProfile, TcpSocketReport, connect_tcp};

/// One TLS connection over TCP.
pub struct TlsClientTransport {
    inner: FramedClient<LineCodec>,
}

impl TlsClientTransport {
    /// Connect with `config` and [`TcpProfile::default`].
    ///
    /// Put [`crate::TLS_ALPN`] on that config. The TCP profile runs before
    /// the TLS handshake.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the TCP connection or the handshake fails.
    pub async fn connect(
        address: SocketAddr,
        server_name: &str,
        config: Arc<rustls::ClientConfig>,
    ) -> Result<Self, TransportError> {
        Self::connect_with(address, server_name, config, &TcpProfile::default())
            .await
            .map(|(transport, _report)| transport)
    }

    /// Connect with `profile`. The report describes the TCP socket before TLS.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the TCP connection or the handshake fails,
    /// when multipath is required and the OS has no `IPPROTO_MPTCP`, or when
    /// TCP-AO keys are set on an OS without Kind 29.
    pub async fn connect_with(
        address: SocketAddr,
        server_name: &str,
        config: Arc<rustls::ClientConfig>,
        profile: &TcpProfile,
    ) -> Result<(Self, TcpSocketReport), TransportError> {
        let (stream, report) = connect_tcp(address, profile).await.map_err(failed)?;
        let name = rustls::pki_types::ServerName::try_from(server_name)
            .map_err(failed)?
            .to_owned();
        let stream = tokio_rustls::TlsConnector::from(config)
            .connect(name, stream)
            .await
            .map_err(failed)?;
        let (read, write) = split(stream);
        Ok((
            Self {
                inner: FramedClient::spawn(read, write, LineCodec),
            },
            report,
        ))
    }
}

impl RpcClientTransport for TlsClientTransport {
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
