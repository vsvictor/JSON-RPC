//! `sctp` and `ws-sctp` on one kernel SCTP association.
//!
//! `sctp` puts one JSON document in one user record and does not add a
//! newline. `ws-sctp` puts one `WSU2` frame in that record. The reader and
//! the writer are split, so both flows are ordered duplex.

use std::net::SocketAddr;

use bytes::Bytes;
use json_rpc_tcp::{FramedClient, SctpAuthKey, SctpProfile, SctpSocketReport, SctpStream};
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};

use crate::envelope::EnvelopeCodec;
use crate::prefix::{FramePrefix, PrefixWrite};
use crate::sctp_frame::{RecordRead, RecordWrite, SctpJsonCodec};

/// One `sctp` association. One user record is one JSON document.
pub struct SctpClientTransport {
    inner: FramedClient<SctpJsonCodec>,
    report: SctpSocketReport,
    frames: FramePrefix,
}

impl SctpClientTransport {
    /// Connect to `address` with the default SCTP profile.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when SCTP is not available or the handshake fails.
    /// The unavailable text is `SCTP is not available`.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with(&[address], &SctpProfile::default(), None).await
    }

    /// Connect `addresses` with `profile`. The AUTH key is a separate argument.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when SCTP is not available, the profile is rejected,
    /// or the handshake fails.
    pub async fn connect_with(
        addresses: &[SocketAddr],
        profile: &SctpProfile,
        key: Option<&SctpAuthKey>,
    ) -> Result<Self, TransportError> {
        let stream = SctpStream::connect_with(addresses, profile, key)
            .await
            .map_err(failed)?;
        Ok(Self::from_stream(stream))
    }

    /// Options read back from the association.
    pub fn socket_report(&self) -> &SctpSocketReport {
        &self.report
    }

    /// Plaintext JSON written and read on this association.
    pub fn frame_prefix(&self) -> FramePrefix {
        self.frames.clone()
    }

    fn from_stream(stream: SctpStream) -> Self {
        let report = stream.socket_report().clone();
        let frames = FramePrefix::new();
        let (read, write) = stream.into_split();
        let read = RecordRead::prefixed(read, Some(frames.read_buf()));
        let write = PrefixWrite::new(RecordWrite::new(write), frames.written_buf());
        Self {
            inner: FramedClient::spawn(read, write, SctpJsonCodec),
            report,
            frames,
        }
    }
}

impl RpcClientTransport for SctpClientTransport {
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

/// One `ws-sctp` association. Each JSON document is one `WSU2` frame.
pub struct WsSctpClientTransport {
    inner: FramedClient<EnvelopeCodec>,
    report: SctpSocketReport,
    frames: FramePrefix,
}

impl WsSctpClientTransport {
    /// Connect to `address` and speak `WSU2` on the association.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when SCTP is not available or the handshake fails.
    /// The unavailable text is `SCTP is not available`.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with(&[address], &SctpProfile::default(), None).await
    }

    /// Connect `addresses` with `profile` and speak `WSU2`.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when SCTP is not available, the profile is rejected,
    /// or the handshake fails.
    pub async fn connect_with(
        addresses: &[SocketAddr],
        profile: &SctpProfile,
        key: Option<&SctpAuthKey>,
    ) -> Result<Self, TransportError> {
        let stream = SctpStream::connect_with(addresses, profile, key)
            .await
            .map_err(failed)?;
        let report = stream.socket_report().clone();
        let frames = FramePrefix::new();
        let (read, write) = stream.into_split();
        let read = RecordRead::bytes(read, Some(frames.read_buf()));
        let write = PrefixWrite::new(RecordWrite::new(write), frames.written_buf());
        Ok(Self {
            inner: FramedClient::spawn(read, write, EnvelopeCodec),
            report,
            frames,
        })
    }

    /// Options read back from the association.
    pub fn socket_report(&self) -> &SctpSocketReport {
        &self.report
    }

    /// Plaintext `WSU2` bytes written and read on this association.
    pub fn frame_prefix(&self) -> FramePrefix {
        self.frames.clone()
    }
}

impl RpcClientTransport for WsSctpClientTransport {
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
