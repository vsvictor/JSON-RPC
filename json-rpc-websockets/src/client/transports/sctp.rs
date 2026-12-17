//! `sctp` and `ws-sctp` on one SCTP association.
//!
//! `sctp` puts one JSON document in one user record and does not add a
//! newline. `ws-sctp` puts one `WSU2` frame in that record. The reader and
//! the writer are split, so both flows are ordered duplex.
//!
//! [`SctpClientTransport::connect`] keeps the kernel association when that
//! handshake finishes. The userspace association is used only when the kernel
//! handshake is still pending or has already failed. [`SctpClientTransport::connect_with`]
//! stays on the kernel socket.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use json_rpc_tcp::{
    FramedClient, SctpAuthKey, SctpProfile, SctpSocketReport, SctpStream, UdpSctpStream,
};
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
    report: Option<SctpSocketReport>,
    frames: FramePrefix,
}

impl SctpClientTransport {
    /// Connect to `address` with the default SCTP profile.
    ///
    /// The kernel association wins when it finishes, including during one
    /// userspace retransmit after the UDP handshake is ready. A userspace
    /// association is returned only when the kernel handshake does not.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when both handshakes fail. The unavailable text
    /// stays `SCTP is not available` when the kernel socket does not open.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        match open_association(address).await? {
            Opened::Kernel(stream) => Ok(Self::from_stream(stream)),
            Opened::Userspace(stream) => Ok(Self::from_udp(stream)),
        }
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

    /// Options read back from the kernel association.
    pub fn socket_report(&self) -> &SctpSocketReport {
        self.report
            .as_ref()
            .expect("kernel SCTP association")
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
            report: Some(report),
            frames,
        }
    }

    fn from_udp(stream: UdpSctpStream) -> Self {
        let (read, write) = stream.into_split();
        Self {
            inner: FramedClient::spawn(read, write, SctpJsonCodec),
            report: None,
            frames: FramePrefix::new(),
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
    report: Option<SctpSocketReport>,
    frames: FramePrefix,
}

impl WsSctpClientTransport {
    /// Connect to `address` and speak `WSU2` on the association.
    ///
    /// The kernel association wins when it finishes. One user record stays
    /// one `WSU2` frame on either association.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when both handshakes fail. The unavailable text
    /// stays `SCTP is not available` when the kernel socket does not open.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        match open_association(address).await? {
            Opened::Kernel(stream) => Ok(Self::from_stream(stream)),
            Opened::Userspace(stream) => Ok(Self::from_udp(stream)),
        }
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
        Ok(Self::from_stream(
            SctpStream::connect_with(addresses, profile, key)
                .await
                .map_err(failed)?,
        ))
    }

    /// Options read back from the kernel association.
    pub fn socket_report(&self) -> &SctpSocketReport {
        self.report
            .as_ref()
            .expect("kernel SCTP association")
    }

    /// Plaintext `WSU2` bytes written and read on this association.
    pub fn frame_prefix(&self) -> FramePrefix {
        self.frames.clone()
    }

    fn from_stream(stream: SctpStream) -> Self {
        let report = stream.socket_report().clone();
        let frames = FramePrefix::new();
        let (read, write) = stream.into_split();
        let read = RecordRead::bytes(read, Some(frames.read_buf()));
        let write = PrefixWrite::new(RecordWrite::new(write), frames.written_buf());
        Self {
            inner: FramedClient::spawn(read, write, EnvelopeCodec),
            report: Some(report),
            frames,
        }
    }

    fn from_udp(stream: UdpSctpStream) -> Self {
        let (read, write) = stream.into_split();
        Self {
            inner: FramedClient::spawn(read.bare(), write, EnvelopeCodec),
            report: None,
            frames: FramePrefix::new(),
        }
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

enum Opened {
    Kernel(SctpStream),
    Userspace(UdpSctpStream),
}

/// One userspace retransmit. The kernel handshake still wins when it finishes
/// inside this wait. The number is the userspace retransmit and is not `12000`.
const KERNEL_AFTER_UDP: Duration = Duration::from_millis(200);

async fn open_association(address: SocketAddr) -> Result<Opened, TransportError> {
    let kernel = SctpStream::connect(address);
    tokio::pin!(kernel);
    let userspace = UdpSctpStream::connect(address);
    tokio::pin!(userspace);

    let userspace_ready = tokio::select! {
        biased;
        result = &mut kernel => {
            return match result {
                Ok(stream) => Ok(Opened::Kernel(stream)),
                Err(error) => match userspace.await {
                    Ok(stream) => Ok(Opened::Userspace(stream)),
                    Err(_) => Err(failed(error)),
                },
            };
        }
        result = &mut userspace => result,
    };

    match tokio::time::timeout(KERNEL_AFTER_UDP, &mut kernel).await {
        Ok(Ok(stream)) => Ok(Opened::Kernel(stream)),
        Ok(Err(error)) => match userspace_ready {
            Ok(stream) => Ok(Opened::Userspace(stream)),
            Err(_) => Err(failed(error)),
        },
        Err(_elapsed) => match userspace_ready {
            Ok(stream) => Ok(Opened::Userspace(stream)),
            Err(_) => kernel.await.map(Opened::Kernel).map_err(failed),
        },
    }
}
