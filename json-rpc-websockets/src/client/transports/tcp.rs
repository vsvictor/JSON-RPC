//! `ws-tcp`: the project envelope on a raw TCP socket. No HTTP Upgrade.

use std::net::SocketAddr;

use bytes::Bytes;
use json_rpc_tcp::{FramedClient, TcpProfile, TcpSocketReport, connect_tcp};
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};
use tokio::io::split;

use crate::envelope::EnvelopeCodec;

/// One `ws-tcp` connection.
pub struct WsTcpClientTransport {
    inner: FramedClient<EnvelopeCodec>,
}

impl WsTcpClientTransport {
    /// Connect with [`TcpProfile::default`] under the project envelope.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the socket cannot be connected.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with(address, &TcpProfile::default())
            .await
            .map(|(transport, _report)| transport)
    }

    /// Connect with `profile` on the TCP socket under the envelope.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the socket cannot be connected, when
    /// multipath is required and the OS has no `IPPROTO_MPTCP`, or when
    /// TCP-AO keys are set on an OS without Kind 29.
    pub async fn connect_with(
        address: SocketAddr,
        profile: &TcpProfile,
    ) -> Result<(Self, TcpSocketReport), TransportError> {
        let (stream, report) = connect_tcp(address, profile).await.map_err(failed)?;
        let (read, write) = split(stream);
        Ok((
            Self {
                inner: FramedClient::spawn(read, write, EnvelopeCodec),
            },
            report,
        ))
    }
}

impl RpcClientTransport for WsTcpClientTransport {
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
