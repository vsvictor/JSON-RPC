//! QUIC endpoint, connection, and streams on the in-tree `s2n-quic` engine.
//!
//! One stream and one path id per document live on this module.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use tokio::sync::Mutex as AsyncMutex;

use crate::profile::QuicProfile;

/// Close or reset code. The engine takes the low 32 bits.
#[derive(Clone, Copy, Debug)]
pub struct VarInt(pub u64);

impl VarInt {
    pub fn from_u32(value: u32) -> Self {
        Self(u64::from(value))
    }

    pub fn into_inner(self) -> u64 {
        self.0
    }

    pub(crate) fn as_u32(self) -> u32 {
        u32::try_from(self.0).unwrap_or(0)
    }
}

#[derive(Clone, Debug)]
pub struct ConnectError(String);

impl std::fmt::Display for ConnectError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ConnectError {}

#[derive(Debug)]
pub struct ConnectionError(String);

impl std::fmt::Display for ConnectionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ConnectionError {}

#[derive(Debug)]
pub enum WriteError {
    ZeroRttRejected,
    Closed(String),
}

impl std::error::Error for WriteError {}

impl std::fmt::Display for WriteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ZeroRttRejected => formatter.write_str("QUIC early data was rejected"),
            Self::Closed(message) => formatter.write_str(message),
        }
    }
}

#[derive(Debug)]
pub struct ReadError(String);

impl std::error::Error for ReadError {}

impl std::fmt::Display for ReadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug)]
pub enum SendDatagramError {
    UnsupportedByPeer,
    Disabled,
    TooLarge,
    ConnectionLost(String),
}

/// Numbers the connection report reads after the handshake.
#[derive(Clone, Copy, Debug)]
pub struct ConnectionStats {
    pub negotiated_version: u32,
    pub peer_initial_max_path_id: bool,
}

enum Side {
    Server(Arc<AsyncMutex<s2n_quic::Server>>),
    Client(s2n_quic::Client),
}

/// A bound QUIC endpoint. A server accepts. A client connects.
#[derive(Clone)]
pub struct Endpoint {
    side: Arc<Side>,
    profile: QuicProfile,
    /// Server address copied before the accept mutex. `None` on a client.
    ///
    /// `local_addr` runs on the Tokio runtime. Locking that mutex there panics.
    server_addr: Option<std::net::SocketAddr>,
}

impl Endpoint {
    pub(crate) fn server(
        server: s2n_quic::Server,
        profile: QuicProfile,
    ) -> Self {
        let server_addr = server.local_addr().ok();
        Self {
            side: Arc::new(Side::Server(Arc::new(AsyncMutex::new(server)))),
            profile,
            server_addr,
        }
    }

    pub(crate) fn client(client: s2n_quic::Client, profile: QuicProfile) -> Self {
        Self {
            side: Arc::new(Side::Client(client)),
            profile,
            server_addr: None,
        }
    }

    pub fn local_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        match self.side.as_ref() {
            Side::Server(_) => self.server_addr.ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::AddrNotAvailable,
                    "QUIC server address was not captured",
                )
            }),
            Side::Client(client) => client.local_addr(),
        }
    }

    pub fn connect(
        &self,
        address: std::net::SocketAddr,
        server_name: &str,
    ) -> Result<Connecting, ConnectError> {
        let Side::Client(client) = self.side.as_ref() else {
            return Err(ConnectError("QUIC endpoint is not a client".to_string()));
        };
        let connect = s2n_quic::client::Connect::new(address)
            .with_server_name(server_name)
            .with_offers_v2(self.profile.version_2)
            .with_send_version_information(self.profile.compatible_version_negotiation)
            .with_initial_max_path_id(crate::profile::initial_max_path_id(&self.profile));
        Ok(Connecting {
            state: ConnectState::Pending(client.connect(connect)),
            profile: self.profile.clone(),
        })
    }

    pub async fn accept(&self) -> Option<Incoming> {
        let Side::Server(server) = self.side.as_ref() else {
            return None;
        };
        let mut server = server.lock().await;
        let connection = server.accept().await?;
        Some(Incoming {
            connection: Connection::from_s2n(connection, &self.profile),
        })
    }

    pub fn close(&self, _code: VarInt, _reason: &[u8]) {}

    pub async fn wait_idle(&self) {
        if let Side::Client(client) = self.side.as_ref() {
            let mut client = client.clone();
            let _ = client.wait_idle().await;
        }
    }
}

impl std::fmt::Debug for Endpoint {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Endpoint")
    }
}

pub struct Incoming {
    connection: Connection,
}

impl Incoming {
    pub fn accept(self) -> Result<Connecting, ConnectionError> {
        let state = if self.connection.early {
            ConnectState::EarlyReady(self.connection)
        } else {
            ConnectState::Ready(self.connection)
        };
        Ok(Connecting {
            state,
            profile: QuicProfile::default(),
        })
    }
}

enum ConnectState {
    Pending(s2n_quic::client::ConnectionAttempt),
    /// The endpoint handed the connection over because 0-RTT keys exist.
    EarlyReady(Connection),
    Ready(Connection),
    Failed(String),
    Taken,
}

pub struct Connecting {
    state: ConnectState,
    profile: QuicProfile,
}

impl std::fmt::Debug for Connecting {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Connecting")
    }
}

impl Connecting {
    /// Wait until the endpoint knows whether this session has early-data keys.
    ///
    /// A call on a still-pending attempt does not run inside `into_0rtt`: that
    /// function stays immediate, so a connection without a ticket returns `Err`
    /// before this wait.
    pub async fn await_until_early_known(&mut self) {
        if !matches!(self.state, ConnectState::Pending(_)) {
            return;
        }
        let ConnectState::Pending(attempt) =
            std::mem::replace(&mut self.state, ConnectState::Taken)
        else {
            return;
        };
        match attempt.await {
            Ok(connection) => {
                let built = Connection::from_s2n(connection, &self.profile);
                self.state = if built.early {
                    ConnectState::EarlyReady(built)
                } else {
                    ConnectState::Ready(built)
                };
            }
            Err(error) => self.state = ConnectState::Failed(error.to_string()),
        }
    }

    /// `Ok` only when this session already has early-data keys.
    ///
    /// A pending attempt, a finished handshake without those keys, and
    /// `zero_rtt: false` stay `Err`. The `Err` value is this future.
    pub fn into_0rtt(mut self) -> Result<(Connection, ZeroRttAccepted), Self> {
        let early = match &self.state {
            ConnectState::EarlyReady(connection) | ConnectState::Ready(connection) => {
                connection.early
            }
            _ => false,
        };
        if !early {
            return Err(self);
        }
        match std::mem::replace(&mut self.state, ConnectState::Taken) {
            ConnectState::EarlyReady(connection) | ConnectState::Ready(connection) => {
                let accepted = ZeroRttAccepted {
                    handle: connection.handle.clone(),
                };
                Ok((connection, accepted))
            }
            other => {
                self.state = other;
                Err(self)
            }
        }
    }
}

impl Future for Connecting {
    type Output = Result<Connection, ConnectionError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match std::mem::replace(&mut this.state, ConnectState::Taken) {
            ConnectState::EarlyReady(connection) | ConnectState::Ready(connection) => {
                Poll::Ready(Ok(connection))
            }
            ConnectState::Failed(message) => Poll::Ready(Err(ConnectionError(message))),
            ConnectState::Pending(mut attempt) => {
                match Pin::new(&mut attempt).poll(cx) {
                    Poll::Pending => {
                        this.state = ConnectState::Pending(attempt);
                        Poll::Pending
                    }
                    Poll::Ready(Ok(connection)) => {
                        Poll::Ready(Ok(Connection::from_s2n(connection, &this.profile)))
                    }
                    Poll::Ready(Err(error)) => {
                        Poll::Ready(Err(ConnectionError(error.to_string())))
                    }
                }
            }
            ConnectState::Taken => Poll::Ready(Err(ConnectionError(
                "QUIC connect was already polled to completion".to_string(),
            ))),
        }
    }
}

/// Completes when the handshake is confirmed.
///
/// The first poll releases the client's hold so a disallowed buffer can
/// proceed on 1-RTT. `true` means confirmation, not a second copy of the bytes.
pub struct ZeroRttAccepted {
    handle: s2n_quic::connection::Handle,
}

impl Future for ZeroRttAccepted {
    type Output = bool;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this
            .handle
            .early_data_mut(|early: &mut s2n_quic::connection::EarlyData| {
                early.release_hold();
                early.poll_confirmed(cx)
            }) {
            Ok(Poll::Ready(())) => {
                let rejected = this
                    .handle
                    .early_data_mut(|early: &mut s2n_quic::connection::EarlyData| {
                        early.was_rejected()
                    })
                    .unwrap_or(false);
                Poll::Ready(!rejected)
            }
            Ok(Poll::Pending) => Poll::Pending,
            Err(_) => Poll::Ready(false),
        }
    }
}

/// Wakes the accept loop after the early response has taken its stream.
struct EarlyReply {
    loop_waker: Option<std::task::Waker>,
}

/// One QUIC connection. Clones share the opener and the acceptor.
#[derive(Clone)]
pub struct Connection {
    handle: s2n_quic::connection::Handle,
    acceptor: Arc<Mutex<s2n_quic::connection::StreamAcceptor>>,
    id: u64,
    version: u32,
    datagrams: bool,
    peer_path: bool,
    /// 0-RTT keys were installed before this connection was split.
    early: bool,
    early_open: Arc<AtomicBool>,
    inbound_done: Arc<AtomicBool>,
    early_reply_pending: Arc<AtomicBool>,
    early_reply: Arc<Mutex<EarlyReply>>,
}

impl Connection {
    fn from_s2n(connection: s2n_quic::Connection, profile: &QuicProfile) -> Self {
        let early = connection
            .early_data_mut(|early: &mut s2n_quic::connection::EarlyData| early.keys_ready())
            .unwrap_or(false);
        let version = connection.quic_version();
        let peer_path = connection.peer_offered_path_id();
        let (handle, acceptor) = connection.split();
        Self {
            handle,
            acceptor: Arc::new(Mutex::new(acceptor)),
            id: next_connection_id(),
            version,
            datagrams: profile.datagrams,
            peer_path,
            early,
            early_open: Arc::new(AtomicBool::new(false)),
            inbound_done: Arc::new(AtomicBool::new(false)),
            early_reply_pending: Arc::new(AtomicBool::new(false)),
            early_reply: Arc::new(Mutex::new(EarlyReply { loop_waker: None })),
        }
    }

    fn can_queue(&self) -> bool {
        self.handle
            .early_data_mut(|early: &mut s2n_quic::connection::EarlyData| early.can_queue())
            .unwrap_or(false)
    }

    pub fn stable_id(&self) -> u64 {
        self.id
    }

    pub async fn open_bi(&self) -> Result<(SendStream, RecvStream), ConnectionError> {
        if self.early && self.can_queue() {
            let claimed = self.early_open.compare_exchange(
                false,
                true,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            if claimed.is_ok() && self.can_queue() {
                return Ok((
                    SendStream::buffer(self.handle.clone()),
                    RecvStream::early_response(self.handle.clone()),
                ));
            }
        }
        let mut handle = self.handle.clone();
        let stream = handle
            .open_bidirectional_stream()
            .await
            .map_err(|error| ConnectionError(error.to_string()))?;
        let (recv, send) = stream.split();
        Ok((SendStream::new(send), RecvStream::new(recv)))
    }

    pub async fn open_uni(&self) -> Result<SendStream, ConnectionError> {
        let mut handle = self.handle.clone();
        let send = handle
            .open_send_stream()
            .await
            .map_err(|error| ConnectionError(error.to_string()))?;
        Ok(SendStream::new(send))
    }

    pub async fn accept_bi(&self) -> Result<(SendStream, RecvStream), ConnectionError> {
        std::future::poll_fn(|cx| self.poll_accept_bi(cx)).await
    }

    pub async fn accept_uni(&self) -> Result<RecvStream, ConnectionError> {
        std::future::poll_fn(|cx| self.poll_accept_uni(cx)).await
    }

    fn poll_accept_bi(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(SendStream, RecvStream), ConnectionError>> {
        if self.early && !self.inbound_done.load(Ordering::Acquire) {
            let inbound = self.handle.early_data_mut(
                |early: &mut s2n_quic::connection::EarlyData| early.poll_inbound(cx),
            );
            if let Ok(Poll::Ready(Some(bytes))) = inbound {
                self.inbound_done.store(true, Ordering::Release);
                self.early_reply_pending.store(true, Ordering::Release);
                return Poll::Ready(Ok((
                    SendStream::reply(
                        Arc::clone(&self.acceptor),
                        Arc::clone(&self.early_reply_pending),
                        Arc::clone(&self.early_reply),
                    ),
                    RecvStream::buffered(bytes),
                )));
            }
        }
        if self.early_reply_pending.load(Ordering::Acquire) {
            // The response writer accepts this stream. A second `accept_bi`
            // waits until that write has taken it.
            let mut slot = self
                .early_reply
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            slot.loop_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let mut acceptor = self
            .acceptor
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        match acceptor.poll_accept_bidirectional_stream(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(Some(stream))) => {
                let (recv, send) = stream.split();
                Poll::Ready(Ok((SendStream::new(send), RecvStream::new(recv))))
            }
            Poll::Ready(Ok(None)) => {
                Poll::Ready(Err(ConnectionError("QUIC connection is closed".to_string())))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(ConnectionError(error.to_string()))),
        }
    }

    fn poll_accept_uni(&self, cx: &mut Context<'_>) -> Poll<Result<RecvStream, ConnectionError>> {
        let mut acceptor = self
            .acceptor
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        match acceptor.poll_accept_receive_stream(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(Some(recv))) => Poll::Ready(Ok(RecvStream::new(recv))),
            Poll::Ready(Ok(None)) => {
                Poll::Ready(Err(ConnectionError("QUIC connection is closed".to_string())))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(ConnectionError(error.to_string()))),
        }
    }

    /// Completes when the peer closes the connection.
    ///
    /// One poll before that close stays `Pending`. A close started on this
    /// connection does not complete the future.
    pub fn closed(&self) -> impl Future<Output = ()> + Send {
        let handle = self.handle.clone();
        std::future::poll_fn(move |cx| handle.poll_peer_closed(cx))
    }

    pub fn close(&self, code: VarInt, _reason: &[u8]) {
        self.handle.close(code.as_u32().into());
    }

    pub fn close_reason(&self) -> Option<()> {
        None
    }

    pub fn max_datagram_size(&self) -> Option<usize> {
        self.datagrams.then_some(1200)
    }

    pub fn stats(&self) -> ConnectionStats {
        ConnectionStats {
            negotiated_version: self.version,
            peer_initial_max_path_id: self.peer_path,
        }
    }

    /// Queue one RFC 9221 datagram on the provider already in `vendor/s2n-quic`.
    ///
    /// A body longer than 1200 bytes is refused before the provider sees it.
    /// The JSON-RPC document stays on the bidirectional stream.
    pub fn send_datagram(&self, data: Bytes) -> Result<(), SendDatagramError> {
        if !self.datagrams {
            return Err(SendDatagramError::Disabled);
        }
        if data.len() > 1200 {
            return Err(SendDatagramError::TooLarge);
        }
        match self.handle.datagram_mut(
            |sender: &mut s2n_quic::provider::datagram::default::Sender| {
                sender.send_datagram(data)
            },
        ) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(datagram_error(error)),
            Err(_) => Err(SendDatagramError::UnsupportedByPeer),
        }
    }

    /// Next datagram the peer queued. The connection lock is not held across the wait.
    pub async fn read_datagram(&self) -> Result<Bytes, SendDatagramError> {
        if !self.datagrams {
            return Err(SendDatagramError::UnsupportedByPeer);
        }
        std::future::poll_fn(|cx| {
            match self.handle.datagram_mut(
                |receiver: &mut s2n_quic::provider::datagram::default::Receiver| {
                    receiver.poll_recv_datagram(cx)
                },
            ) {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(Ok(bytes))) => Poll::Ready(Ok(bytes)),
                Ok(Poll::Ready(Err(error))) => Poll::Ready(Err(datagram_error(error))),
                Err(_) => Poll::Ready(Err(SendDatagramError::UnsupportedByPeer)),
            }
        })
        .await
    }
}

fn datagram_error(error: s2n_quic::provider::datagram::default::DatagramError) -> SendDatagramError {
    // Variants of this error are private outside `s2n-quic-core`. The text is the public distinction.
    let message = error.to_string();
    if message == "Datagram size is larger than peer's transport parameters." {
        SendDatagramError::UnsupportedByPeer
    } else {
        SendDatagramError::ConnectionLost(message)
    }
}

enum SendKind {
    Live(s2n_quic::stream::SendStream),
    /// Client request. `finish` seals these bytes as one 0-RTT STREAM.
    Buffer {
        handle: s2n_quic::connection::Handle,
        bytes: Vec<u8>,
        queued: bool,
    },
    /// Server response. The real stream is the one the early STREAM opened.
    Reply {
        acceptor: Arc<Mutex<s2n_quic::connection::StreamAcceptor>>,
        pending: Arc<AtomicBool>,
        slot: Arc<Mutex<EarlyReply>>,
        bytes: Vec<u8>,
        live: Option<s2n_quic::stream::SendStream>,
        held: Option<s2n_quic::stream::ReceiveStream>,
    },
}

pub struct SendStream {
    kind: SendKind,
}

impl SendStream {
    fn new(inner: s2n_quic::stream::SendStream) -> Self {
        Self {
            kind: SendKind::Live(inner),
        }
    }

    fn buffer(handle: s2n_quic::connection::Handle) -> Self {
        Self {
            kind: SendKind::Buffer {
                handle,
                bytes: Vec::new(),
                queued: false,
            },
        }
    }

    fn reply(
        acceptor: Arc<Mutex<s2n_quic::connection::StreamAcceptor>>,
        pending: Arc<AtomicBool>,
        slot: Arc<Mutex<EarlyReply>>,
    ) -> Self {
        Self {
            kind: SendKind::Reply {
                acceptor,
                pending,
                slot,
                bytes: Vec::new(),
                live: None,
                held: None,
            },
        }
    }

    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<(), WriteError> {
        match &mut self.kind {
            SendKind::Live(inner) => inner
                .send(Bytes::copy_from_slice(bytes))
                .await
                .map_err(|error| WriteError::Closed(error.to_string())),
            SendKind::Buffer { bytes: buf, .. } => {
                buf.extend_from_slice(bytes);
                Ok(())
            }
            SendKind::Reply { bytes: buf, .. } => {
                buf.extend_from_slice(bytes);
                self.flush_reply().await
            }
        }
    }

    async fn flush_reply(&mut self) -> Result<(), WriteError> {
        let SendKind::Reply {
            acceptor,
            pending,
            slot,
            live,
            ..
        } = &self.kind
        else {
            return Ok(());
        };
        if live.is_none() {
            let acceptor = Arc::clone(acceptor);
            let pending = Arc::clone(pending);
            let slot = Arc::clone(slot);
            let opened = std::future::poll_fn(|cx| {
                let mut guard = acceptor.lock().unwrap_or_else(|poison| poison.into_inner());
                match guard.poll_accept_bidirectional_stream(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Ok(Some(stream))) => {
                        pending.store(false, Ordering::Release);
                        let mut slot = slot.lock().unwrap_or_else(|poison| poison.into_inner());
                        if let Some(waker) = slot.loop_waker.take() {
                            waker.wake();
                        }
                        let (recv, send) = stream.split();
                        Poll::Ready(Ok((send, recv)))
                    }
                    Poll::Ready(Ok(None)) => Poll::Ready(Err(WriteError::Closed(
                        "QUIC connection is closed".to_string(),
                    ))),
                    Poll::Ready(Err(error)) => {
                        Poll::Ready(Err(WriteError::Closed(error.to_string())))
                    }
                }
            })
            .await?;
            if let SendKind::Reply { live, held, .. } = &mut self.kind {
                *live = Some(opened.0);
                *held = Some(opened.1);
            }
        }
        let SendKind::Reply { bytes, live, .. } = &mut self.kind else {
            return Ok(());
        };
        if bytes.is_empty() {
            return Ok(());
        }
        let payload = Bytes::from(std::mem::take(bytes));
        let Some(inner) = live.as_mut() else {
            return Ok(());
        };
        inner
            .send(payload)
            .await
            .map_err(|error| WriteError::Closed(error.to_string()))
    }

    /// `true` while these bytes are still the 0-RTT buffer, not a live stream.
    pub(crate) fn is_early_buffer(&self) -> bool {
        matches!(self.kind, SendKind::Buffer { .. })
    }

    pub fn finish(&mut self) -> Result<(), WriteError> {
        match &mut self.kind {
            SendKind::Live(inner) => inner
                .finish()
                .map_err(|error| WriteError::Closed(error.to_string())),
            SendKind::Buffer {
                handle,
                bytes,
                queued,
            } => {
                if *queued {
                    return Ok(());
                }
                let payload = Bytes::from(std::mem::take(bytes));
                let handle = handle.clone();
                *queued = true;
                let queued_ok = handle
                    .early_data_mut(|early: &mut s2n_quic::connection::EarlyData| {
                        early.queue_outbound(payload)
                    })
                    .unwrap_or(false);
                if queued_ok {
                    Ok(())
                } else {
                    Err(WriteError::ZeroRttRejected)
                }
            }
            SendKind::Reply { live, .. } => match live {
                Some(inner) => inner
                    .finish()
                    .map_err(|error| WriteError::Closed(error.to_string())),
                None => Ok(()),
            },
        }
    }

    pub fn reset(&mut self, code: VarInt) -> Result<(), WriteError> {
        match &mut self.kind {
            SendKind::Live(inner) => inner
                .reset(code.as_u32().into())
                .map_err(|error| WriteError::Closed(error.to_string())),
            SendKind::Buffer { queued, .. } => {
                *queued = true;
                Ok(())
            }
            SendKind::Reply { live, .. } => match live {
                Some(inner) => inner
                    .reset(code.as_u32().into())
                    .map_err(|error| WriteError::Closed(error.to_string())),
                None => Ok(()),
            },
        }
    }

    /// `Ok(None)` when the peer has not stopped the stream.
    ///
    /// `Ok(Some(code))` is the application error from the peer's `STOP_SENDING`.
    /// A reset started on this stream does not fill the code. The future does
    /// not borrow the stream, so a writer can keep using it.
    pub fn stopped(
        &self,
    ) -> impl Future<Output = Result<Option<VarInt>, ConnectionError>> + Send + 'static {
        let code = match &self.kind {
            SendKind::Live(inner) => inner.peer_stop_code().map(VarInt),
            SendKind::Buffer { .. } | SendKind::Reply { .. } => None,
        };
        std::future::ready(Ok(code))
    }

    pub(crate) fn poll_send(
        &mut self,
        chunk: &mut Bytes,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), WriteError>> {
        match &mut self.kind {
            SendKind::Live(inner) => inner
                .poll_send(chunk, cx)
                .map_err(|error| WriteError::Closed(error.to_string())),
            SendKind::Buffer { bytes, .. } | SendKind::Reply { bytes, .. } => {
                bytes.extend_from_slice(chunk);
                *chunk = Bytes::new();
                Poll::Ready(Ok(()))
            }
        }
    }

    pub(crate) fn id(&self) -> u64 {
        match &self.kind {
            SendKind::Live(inner) => inner.id(),
            SendKind::Buffer { .. } | SendKind::Reply { .. } => 0,
        }
    }
}

struct EarlyOpen {
    handle: s2n_quic::connection::Handle,
    held: Option<s2n_quic::stream::SendStream>,
}

pub struct RecvStream {
    inner: Option<s2n_quic::stream::ReceiveStream>,
    pending: Bytes,
    /// This buffer is the 0-RTT STREAM the peer sealed before confirmation.
    early: bool,
    opener: Option<EarlyOpen>,
}

impl RecvStream {
    fn new(inner: s2n_quic::stream::ReceiveStream) -> Self {
        Self {
            inner: Some(inner),
            pending: Bytes::new(),
            early: false,
            opener: None,
        }
    }

    fn buffered(bytes: Bytes) -> Self {
        Self {
            inner: None,
            pending: bytes,
            early: true,
            opener: None,
        }
    }

    fn early_response(handle: s2n_quic::connection::Handle) -> Self {
        Self {
            inner: None,
            pending: Bytes::new(),
            early: false,
            opener: Some(EarlyOpen { handle, held: None }),
        }
    }

    async fn ensure_open(&mut self) -> Result<(), ReadError> {
        if self.inner.is_some() {
            return Ok(());
        }
        let Some(opener) = self.opener.as_mut() else {
            return Ok(());
        };
        if opener.held.is_some() {
            return Ok(());
        }
        let mut handle = opener.handle.clone();
        let stream = handle
            .open_bidirectional_stream()
            .await
            .map_err(|error| ReadError(error.to_string()))?;
        let (recv, send) = stream.split();
        opener.held = Some(send);
        self.inner = Some(recv);
        Ok(())
    }

    pub async fn read(&mut self, buf: &mut [u8]) -> Result<Option<usize>, ReadError> {
        self.ensure_open().await?;
        if self.pending.is_empty() {
            let Some(inner) = self.inner.as_mut() else {
                return Ok(None);
            };
            match inner.receive().await {
                Ok(Some(chunk)) => self.pending = chunk,
                Ok(None) => return Ok(None),
                Err(error) => return Err(ReadError(error.to_string())),
            }
        }
        let count = buf.len().min(self.pending.len());
        buf[..count].copy_from_slice(&self.pending[..count]);
        self.pending = self.pending.split_off(count);
        Ok(Some(count))
    }

    pub async fn read_to_end(&mut self, max: usize) -> Result<Vec<u8>, ReadError> {
        self.ensure_open().await?;
        let mut out = Vec::new();
        if !self.pending.is_empty() {
            if self.pending.len() > max {
                return Err(ReadError(
                    "QUIC frame exceeds MAX_MESSAGE_BYTES".to_string(),
                ));
            }
            out.extend_from_slice(&self.pending);
            self.pending = Bytes::new();
        }
        let Some(inner) = self.inner.as_mut() else {
            return Ok(out);
        };
        loop {
            match inner.receive().await {
                Ok(Some(chunk)) => {
                    if out.len() + chunk.len() > max {
                        return Err(ReadError(
                            "QUIC frame exceeds MAX_MESSAGE_BYTES".to_string(),
                        ));
                    }
                    out.extend_from_slice(&chunk);
                }
                Ok(None) => return Ok(out),
                Err(error) => return Err(ReadError(error.to_string())),
            }
        }
    }

    pub fn stop(&mut self, code: VarInt) -> Result<(), ReadError> {
        let Some(inner) = self.inner.as_mut() else {
            return Ok(());
        };
        inner
            .stop_sending(code.as_u32().into())
            .map_err(|error| ReadError(error.to_string()))
    }

    /// True only for the stream opened from the decrypted 0-RTT buffer.
    pub fn is_0rtt(&self) -> bool {
        self.early
    }

    pub(crate) fn poll_receive(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Bytes>, ReadError>> {
        let Some(inner) = self.inner.as_mut() else {
            if self.opener.is_some() {
                return Poll::Pending;
            }
            return Poll::Ready(Ok(None));
        };
        inner
            .poll_receive(cx)
            .map_err(|error| ReadError(error.to_string()))
    }

    pub(crate) fn id(&self) -> u64 {
        self.inner.as_ref().map(|inner| inner.id()).unwrap_or(0)
    }
}

impl tokio::io::AsyncRead for RecvStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.pending.is_empty() {
            let Some(inner) = this.inner.as_mut() else {
                if this.opener.is_some() {
                    return Poll::Pending;
                }
                return Poll::Ready(Ok(()));
            };
            match inner.poll_receive(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    return Poll::Ready(Err(std::io::Error::other(error.to_string())));
                }
                Poll::Ready(Ok(None)) => return Poll::Ready(Ok(())),
                Poll::Ready(Ok(Some(chunk))) => this.pending = chunk,
            }
        }
        let count = buf.remaining().min(this.pending.len());
        buf.put_slice(&this.pending[..count]);
        this.pending = this.pending.split_off(count);
        Poll::Ready(Ok(()))
    }
}

impl tokio::io::AsyncWrite for SendStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let mut chunk = Bytes::copy_from_slice(buf);
        match this.poll_send(&mut chunk, cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(std::io::Error::other(error.to_string()))),
            Poll::Ready(Ok(())) => Poll::Ready(Ok(buf.len() - chunk.len())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.get_mut()
            .finish()
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        Poll::Ready(Ok(()))
    }
}

fn next_connection_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use bytes::Bytes;

    use super::SendDatagramError;
    use crate::client_trust::QuicClientTrust;
    use crate::identity::{quic_endpoint, quic_identity_from_pem};
    use crate::profile::QuicProfile;
    use crate::QUIC_ALPN;

    #[tokio::test]
    async fn local_addr_from_the_runtime_returns_the_bound_address() {
        let issued = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("cert");
        let identity = quic_identity_from_pem(
            issued.cert.pem().as_bytes(),
            issued.key_pair.serialize_pem().as_bytes(),
        )
        .expect("identity");
        let server =
            quic_endpoint(SocketAddr::from(([127, 0, 0, 1], 0)), identity).expect("server");
        let address = server.local_addr().expect("bound address");
        assert_eq!(address.ip(), std::net::Ipv4Addr::LOCALHOST);
        assert_ne!(address.port(), 0);
        assert_eq!(server.local_addr().expect("bound address"), address);
    }

    #[tokio::test]
    async fn engine_stubs_keep_datagrams_and_early_data_off() {
        let profile = QuicProfile::default();
        assert!(profile.datagrams);
        assert!(profile.zero_rtt);

        let issued = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("cert");
        let identity = quic_identity_from_pem(
            issued.cert.pem().as_bytes(),
            issued.key_pair.serialize_pem().as_bytes(),
        )
        .expect("identity");
        let server =
            quic_endpoint(SocketAddr::from(([127, 0, 0, 1], 0)), identity).expect("server");
        let server_addr = server.clone();
        let address = tokio::task::spawn_blocking(move || server_addr.local_addr())
            .await
            .expect("address join")
            .expect("server address");
        let mut trust = QuicClientTrust::new();
        trust
            .replace_roots(issued.cert.pem().as_bytes())
            .expect("roots");
        let (client, _report) = trust.endpoint(QUIC_ALPN, &profile).expect("client");

        let accepted = tokio::spawn(async move {
            let incoming = tokio::time::timeout(Duration::from_secs(5), server.accept())
                .await
                .expect("accept wait")
                .expect("incoming");
            let connection = incoming
                .accept()
                .expect("server accept")
                .await
                .expect("server handshake");
            let _ = connection.accept_bi().await;
        });

        let connecting = client.connect(address, "localhost").expect("connect");
        let connecting = match connecting.into_0rtt() {
            Ok(_) => panic!("into_0rtt returned Ok"),
            Err(connecting) => connecting,
        };
        let connection = tokio::time::timeout(Duration::from_secs(5), connecting)
            .await
            .expect("handshake wait")
            .expect("handshake");

        connection
            .send_datagram(Bytes::from_static(b"ping"))
            .expect("short datagram");
        connection
            .send_datagram(Bytes::from(vec![0u8; 1200]))
            .expect("1200-byte datagram");
        assert!(matches!(
            connection.send_datagram(Bytes::from(vec![0u8; 1201])),
            Err(SendDatagramError::TooLarge)
        ));

        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(&waker);
        let mut closed = std::pin::pin!(connection.closed());
        assert!(matches!(closed.as_mut().poll(&mut cx), Poll::Pending));

        let (send, _recv) = tokio::time::timeout(Duration::from_secs(5), connection.open_bi())
            .await
            .expect("stream wait")
            .expect("stream");
        let mut stopped = std::pin::pin!(send.stopped());
        assert!(matches!(
            stopped.as_mut().poll(&mut cx),
            Poll::Ready(Ok(None))
        ));

        accepted.abort();
    }

    #[tokio::test]
    async fn peer_close_completes_and_reset_returns_the_stop_code() {
        use super::VarInt;
        use crate::{QUIC_NO_ERROR, QUIC_REQUEST_CANCELLED};

        let (connection, peer) = connected_pair(QuicProfile::default()).await;
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(&waker);
        let mut closed = std::pin::pin!(connection.closed());
        assert!(matches!(closed.as_mut().poll(&mut cx), Poll::Pending));

        let (mut local_send, _local_recv) =
            tokio::time::timeout(Duration::from_secs(5), connection.open_bi())
                .await
                .expect("local open")
                .expect("local stream");
        let (_peer_send, peer_recv) =
            tokio::time::timeout(Duration::from_secs(5), peer.accept_bi())
                .await
                .expect("local accept wait")
                .expect("local accept");
        let mut stopped = std::pin::pin!(local_send.stopped());
        assert!(matches!(
            stopped.as_mut().poll(&mut cx),
            Poll::Ready(Ok(None))
        ));
        local_send
            .reset(VarInt::from_u32(1))
            .expect("local reset");
        let mut stopped = std::pin::pin!(local_send.stopped());
        assert!(matches!(
            stopped.as_mut().poll(&mut cx),
            Poll::Ready(Ok(None))
        ));
        drop(peer_recv);

        let (send, _recv) = tokio::time::timeout(Duration::from_secs(5), connection.open_bi())
            .await
            .expect("open")
            .expect("stream");
        let (_peer_send, mut peer_recv) =
            tokio::time::timeout(Duration::from_secs(5), peer.accept_bi())
                .await
                .expect("accept wait")
                .expect("accept");
        let mut stopped = std::pin::pin!(send.stopped());
        assert!(matches!(
            stopped.as_mut().poll(&mut cx),
            Poll::Ready(Ok(None))
        ));
        peer_recv
            .stop(VarInt::from_u32(QUIC_REQUEST_CANCELLED))
            .expect("peer stop");
        let seen = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let mut stopped = std::pin::pin!(send.stopped());
                let waker = std::task::Waker::noop();
                let mut cx = Context::from_waker(&waker);
                if let Poll::Ready(Ok(Some(code))) = stopped.as_mut().poll(&mut cx) {
                    return code;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("stop wait");
        assert_eq!(seen.into_inner(), u64::from(QUIC_REQUEST_CANCELLED));

        peer.close(VarInt::from_u32(QUIC_NO_ERROR), b"");
        tokio::time::timeout(Duration::from_secs(5), closed)
            .await
            .expect("peer close");
        println!("witness peer close completed closed(); stop code 0x10c");
    }

    struct EngageGuard;

    impl Drop for EngageGuard {
        fn drop(&mut self) {
            s2n_quic::path_witness::engage(false);
        }
    }

    fn engage_for(witness: bool) -> Option<EngageGuard> {
        if witness {
            s2n_quic::path_witness::engage(true);
            Some(EngageGuard)
        } else {
            None
        }
    }

    async fn connected_pair(profile: QuicProfile) -> (super::Connection, super::Connection) {
        connected_ends(&profile, &profile, false).await
    }

    async fn connected_ends(
        client_profile: &QuicProfile,
        server_profile: &QuicProfile,
        witness: bool,
    ) -> (super::Connection, super::Connection) {
        let issued = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("cert");
        let identity = quic_identity_from_pem(
            issued.cert.pem().as_bytes(),
            issued.key_pair.serialize_pem().as_bytes(),
        )
        .expect("identity");
        let server = {
            let _guard = engage_for(witness);
            crate::identity::quic_endpoint_with_profile(
                SocketAddr::from(([127, 0, 0, 1], 0)),
                identity,
                QUIC_ALPN,
                server_profile,
            )
            .expect("server")
        };
        let server_addr = server.clone();
        let address = tokio::task::spawn_blocking(move || server_addr.local_addr())
            .await
            .expect("address join")
            .expect("server address");
        let mut trust = QuicClientTrust::new();
        trust
            .replace_roots(issued.cert.pem().as_bytes())
            .expect("roots");
        let (client, _report) = {
            let _guard = engage_for(witness);
            trust.endpoint(QUIC_ALPN, client_profile).expect("client")
        };
        let accepted = tokio::spawn(async move {
            let incoming = tokio::time::timeout(Duration::from_secs(5), server.accept())
                .await
                .expect("accept wait")
                .expect("incoming");
            incoming
                .accept()
                .expect("server accept")
                .await
                .expect("server handshake")
        });
        let connection = tokio::time::timeout(
            Duration::from_secs(5),
            client.connect(address, "localhost").expect("connect"),
        )
        .await
        .expect("handshake wait")
        .expect("handshake");
        let peer = accepted.await.expect("server task");
        (connection, peer)
    }

    #[tokio::test]
    async fn short_datagram_arrives_at_the_peer() {
        let (connection, peer) = connected_pair(QuicProfile::default()).await;
        assert!(matches!(
            connection.send_datagram(Bytes::from(vec![1u8; 1201])),
            Err(SendDatagramError::TooLarge)
        ));
        let body = Bytes::from_static(b"ping");
        connection
            .send_datagram(body.clone())
            .expect("short datagram");
        let read = tokio::time::timeout(Duration::from_secs(5), peer.read_datagram())
            .await
            .expect("datagram wait")
            .expect("datagram");
        assert_eq!(read, body);

        let disabled = QuicProfile {
            datagrams: false,
            ..QuicProfile::default()
        };
        let (connection, peer) = connected_pair(disabled).await;
        assert!(matches!(
            connection.send_datagram(Bytes::from_static(b"off")),
            Err(SendDatagramError::Disabled)
        ));
        assert!(matches!(
            peer.read_datagram().await,
            Err(SendDatagramError::UnsupportedByPeer)
        ));
    }

    #[tokio::test]
    async fn ack_frequency_true_sends_the_draft_frame() {
        const PARAM: [u8; 8] = [0xc0, 0x00, 0x00, 0x00, 0xff, 0x04, 0xde, 0x1b];
        const FRAME: [u8; 2] = [0x40, 0xaf];

        fn has(bytes: &[u8], needle: &[u8]) -> bool {
            bytes.windows(needle.len()).any(|window| window == needle)
        }

        fn param_before_frame(bytes: &[u8]) -> bool {
            let param = bytes.windows(PARAM.len()).position(|window| window == PARAM);
            let frame = bytes.windows(FRAME.len()).position(|window| window == FRAME);
            matches!((param, frame), (Some(left), Some(right)) if left < right)
        }

        async fn exchange(connection: &super::Connection, peer: &super::Connection) {
            let (mut send, _recv) =
                tokio::time::timeout(Duration::from_secs(5), connection.open_bi())
                    .await
                    .expect("open wait")
                    .expect("open");
            let (_peer_send, mut peer_recv) =
                tokio::time::timeout(Duration::from_secs(5), peer.accept_bi())
                    .await
                    .expect("accept wait")
                    .expect("accept");
            send.write_all(b"af").await.expect("write");
            let mut buf = [0u8; 2];
            let count = tokio::time::timeout(Duration::from_secs(5), peer_recv.read(&mut buf))
                .await
                .expect("read wait")
                .expect("read")
                .expect("bytes");
            assert_eq!(&buf[..count], b"af");
        }

        assert!(!QuicProfile::default().ack_frequency);
        let _isolate = s2n_quic::path_witness::isolate();
        s2n_quic::path_witness::reset();
        s2n_quic::path_witness::record(true);
        s2n_quic::path_witness::clear_sent();

        let on = QuicProfile {
            ack_frequency: true,
            ..QuicProfile::default()
        };
        let (connection, peer) = connected_ends(&on, &on, true).await;
        exchange(&connection, &peer).await;
        let sent = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let bytes = s2n_quic::path_witness::ack_frequency_wire();
                if param_before_frame(&bytes) {
                    return bytes;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("frame after parameter");
        assert!(has(&sent, &PARAM));
        assert!(has(&sent, &FRAME));

        s2n_quic::path_witness::clear_sent();
        let (connection, peer) =
            connected_ends(&QuicProfile::default(), &QuicProfile::default(), true).await;
        exchange(&connection, &peer).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let typical = s2n_quic::path_witness::ack_frequency_wire();
        assert!(!has(&typical, &PARAM));
        assert!(!has(&typical, &FRAME));

        s2n_quic::path_witness::clear_sent();
        let (connection, peer) = connected_ends(&on, &QuicProfile::default(), true).await;
        exchange(&connection, &peer).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let peer_silent = s2n_quic::path_witness::ack_frequency_wire();
        assert!(has(&peer_silent, &PARAM));
        assert!(!has(&peer_silent, &FRAME));

        s2n_quic::path_witness::record(false);
        s2n_quic::path_witness::clear_sent();
        println!("witness ack_frequency true sends 0xaf after 0xff04de1b; false sends neither");
    }
}
