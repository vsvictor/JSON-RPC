//! `srt` and `ws-srt` on one libsrt socket.
//!
//! `srt` puts one JSON document in one libsrt message and does not add a
//! newline. `ws-srt` puts one `WSU2` frame in that message. The reader and
//! the writer are split, so both flows are ordered duplex.

use std::net::SocketAddr;

use bytes::Bytes;
use json_rpc_datagram::{
    SrtProfile, SrtSocketReport, SrtStream, WS_SRT_STREAM_ID, srt_unavailable,
};
use json_rpc_tcp::FramedClient;
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};

use crate::envelope::EnvelopeCodec;
use crate::prefix::{FramePrefix, PrefixWrite};
use crate::srt_frame::{MessageRead, MessageWrite, SrtJsonCodec};

/// One `srt` connection. One libsrt message is one JSON document.
pub struct SrtClientTransport {
    inner: FramedClient<SrtJsonCodec>,
    report: SrtSocketReport,
    frames: FramePrefix,
}

impl SrtClientTransport {
    /// Connect to `address` with the listener `passphrase` and an empty stream id.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when libsrt is not linked or the handshake fails.
    pub async fn connect(address: SocketAddr, passphrase: &str) -> Result<Self, TransportError> {
        Self::connect_with(address, passphrase, &SrtProfile::default(), "").await
    }

    /// Connect one socket with `profile` and `stream_id`.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when libsrt is not linked, the profile is rejected,
    /// or the handshake fails.
    pub async fn connect_with(
        address: SocketAddr,
        passphrase: &str,
        profile: &SrtProfile,
        stream_id: &str,
    ) -> Result<Self, TransportError> {
        if let Some(reason) = srt_unavailable() {
            return Err(TransportError::new(reason));
        }
        let (stream, report) = SrtStream::connect_with(address, passphrase, profile, stream_id)
            .await
            .map_err(failed)?;
        Ok(Self::from_stream(stream, report))
    }

    /// Connect a group, or the first address when bonding is unavailable.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when libsrt is not linked, the member list is too
    /// short, or `Require` cannot open a group.
    pub async fn connect_members(
        members: &[SocketAddr],
        passphrase: &str,
        profile: &SrtProfile,
        stream_id: &str,
    ) -> Result<Self, TransportError> {
        if let Some(reason) = srt_unavailable() {
            return Err(TransportError::new(reason));
        }
        let (stream, report) = SrtStream::connect_members(members, passphrase, profile, stream_id)
            .await
            .map_err(failed)?;
        Ok(Self::from_stream(stream, report))
    }

    /// Options read back after the handshake.
    pub fn socket_report(&self) -> &SrtSocketReport {
        &self.report
    }

    /// Plaintext JSON written and read on this socket, before libsrt encryption.
    pub fn frame_prefix(&self) -> FramePrefix {
        self.frames.clone()
    }

    fn from_stream(stream: SrtStream, report: SrtSocketReport) -> Self {
        let frames = FramePrefix::new();
        let (read, write) = stream.into_split();
        let read = MessageRead::prefixed(read, Some(frames.read_buf()));
        let write = PrefixWrite::new(MessageWrite::new(write), frames.written_buf());
        Self {
            inner: FramedClient::spawn(read, write, SrtJsonCodec),
            report,
            frames,
        }
    }
}

impl RpcClientTransport for SrtClientTransport {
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

/// One `ws-srt` connection. Each JSON document is one `WSU2` frame.
pub struct WsSrtClientTransport {
    inner: FramedClient<EnvelopeCodec>,
    report: SrtSocketReport,
    frames: FramePrefix,
}

impl WsSrtClientTransport {
    /// Connect to `address` and speak `WSU2` on the libsrt socket.
    ///
    /// The stream id is [`WS_SRT_STREAM_ID`].
    ///
    /// # Errors
    ///
    /// [`TransportError`] when libsrt is not linked or the handshake fails.
    pub async fn connect(address: SocketAddr, passphrase: &str) -> Result<Self, TransportError> {
        Self::connect_with(address, passphrase, &SrtProfile::default()).await
    }

    /// Connect with `profile`. The stream id stays [`WS_SRT_STREAM_ID`].
    ///
    /// # Errors
    ///
    /// [`TransportError`] when libsrt is not linked, the profile is rejected,
    /// or the handshake fails.
    pub async fn connect_with(
        address: SocketAddr,
        passphrase: &str,
        profile: &SrtProfile,
    ) -> Result<Self, TransportError> {
        if let Some(reason) = srt_unavailable() {
            return Err(TransportError::new(reason));
        }
        let (stream, report) =
            SrtStream::connect_with(address, passphrase, profile, WS_SRT_STREAM_ID)
                .await
                .map_err(failed)?;
        let frames = FramePrefix::new();
        let (read, write) = stream.into_split();
        let read = MessageRead::bytes(read, Some(frames.read_buf()));
        let write = PrefixWrite::new(MessageWrite::new(write), frames.written_buf());
        Ok(Self {
            inner: FramedClient::spawn(read, write, EnvelopeCodec),
            report,
            frames,
        })
    }

    /// Options read back after the handshake. `stream_id` is [`WS_SRT_STREAM_ID`].
    pub fn socket_report(&self) -> &SrtSocketReport {
        &self.report
    }

    /// Plaintext `WSU2` bytes written and read on this stream.
    ///
    /// libsrt encrypts the socket. This prefix is the application bytes
    /// before that encryption.
    pub fn frame_prefix(&self) -> FramePrefix {
        self.frames.clone()
    }
}

impl RpcClientTransport for WsSrtClientTransport {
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
