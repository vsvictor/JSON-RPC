//! QUIC endpoint, connection, and streams on the in-tree `s2n-quic` engine.
//!
//! Callers in this crate used to name Quinn types. Those names now sit on this
//! module so the rest of the port keeps one stream and one path id per document.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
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
}

impl Endpoint {
    pub(crate) fn server(
        server: s2n_quic::Server,
        profile: QuicProfile,
    ) -> Self {
        Self {
            side: Arc::new(Side::Server(Arc::new(AsyncMutex::new(server)))),
            profile,
        }
    }

    pub(crate) fn client(client: s2n_quic::Client, profile: QuicProfile) -> Self {
        Self {
            side: Arc::new(Side::Client(client)),
            profile,
        }
    }

    pub fn local_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        match self.side.as_ref() {
            Side::Server(server) => {
                let server = server.blocking_lock();
                server.local_addr()
            }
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
        Ok(Connecting {
            state: ConnectState::Ready(self.connection),
            profile: QuicProfile::default(),
        })
    }
}

enum ConnectState {
    Pending(s2n_quic::client::ConnectionAttempt),
    Ready(Connection),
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
    /// This engine finishes the handshake inside `accept` and `connect`.
    /// Early data is not handed out ahead of that handshake.
    pub fn into_0rtt(self) -> Result<(Connection, ZeroRttAccepted), Self> {
        Err(self)
    }
}

impl Future for Connecting {
    type Output = Result<Connection, ConnectionError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match std::mem::replace(&mut this.state, ConnectState::Taken) {
            ConnectState::Ready(connection) => Poll::Ready(Ok(connection)),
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

/// Present so the early-data match arms type-check. The engine does not
/// resolve this ahead of the handshake.
pub struct ZeroRttAccepted;

impl Future for ZeroRttAccepted {
    type Output = bool;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(false)
    }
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
}

impl Connection {
    fn from_s2n(connection: s2n_quic::Connection, profile: &QuicProfile) -> Self {
        let version = connection.quic_version();
        let (handle, acceptor) = connection.split();
        Self {
            handle,
            acceptor: Arc::new(Mutex::new(acceptor)),
            id: next_connection_id(),
            version,
            datagrams: profile.datagrams,
            peer_path: profile.multipath,
        }
    }

    pub fn stable_id(&self) -> u64 {
        self.id
    }

    pub async fn open_bi(&self) -> Result<(SendStream, RecvStream), ConnectionError> {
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

    /// Peer close is observed by `accept_bi` and `accept_uni`. This future
    /// stays pending so a `select` can also wait on shutdown.
    pub fn closed(&self) -> impl Future<Output = ()> + Send {
        std::future::pending()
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

pub struct SendStream {
    inner: s2n_quic::stream::SendStream,
}

impl SendStream {
    fn new(inner: s2n_quic::stream::SendStream) -> Self {
        Self { inner }
    }

    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<(), WriteError> {
        self.inner
            .send(Bytes::copy_from_slice(bytes))
            .await
            .map_err(|error| WriteError::Closed(error.to_string()))
    }

    pub fn finish(&mut self) -> Result<(), WriteError> {
        self.inner
            .finish()
            .map_err(|error| WriteError::Closed(error.to_string()))
    }

    pub fn reset(&mut self, code: VarInt) -> Result<(), WriteError> {
        self.inner
            .reset(code.as_u32().into())
            .map_err(|error| WriteError::Closed(error.to_string()))
    }

    /// Peer stop codes are not observed. The future does not borrow the stream,
    /// so a writer can keep using it. `Ok(None)` is a normal finish.
    pub fn stopped(
        &self,
    ) -> impl Future<Output = Result<Option<VarInt>, ConnectionError>> + Send + 'static {
        std::future::ready(Ok(None))
    }

    pub(crate) fn poll_send(
        &mut self,
        chunk: &mut Bytes,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), WriteError>> {
        self.inner
            .poll_send(chunk, cx)
            .map_err(|error| WriteError::Closed(error.to_string()))
    }

    pub(crate) fn id(&self) -> u64 {
        self.inner.id()
    }
}

pub struct RecvStream {
    inner: s2n_quic::stream::ReceiveStream,
    pending: Bytes,
}

impl RecvStream {
    fn new(inner: s2n_quic::stream::ReceiveStream) -> Self {
        Self {
            inner,
            pending: Bytes::new(),
        }
    }

    pub async fn read(&mut self, buf: &mut [u8]) -> Result<Option<usize>, ReadError> {
        if self.pending.is_empty() {
            match self.inner.receive().await {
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
        loop {
            match self.inner.receive().await {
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
        self.inner
            .stop_sending(code.as_u32().into())
            .map_err(|error| ReadError(error.to_string()))
    }

    /// Early data is not handed out, so a stream is never a 0-RTT stream.
    pub fn is_0rtt(&self) -> bool {
        false
    }

    pub(crate) fn poll_receive(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Bytes>, ReadError>> {
        self.inner
            .poll_receive(cx)
            .map_err(|error| ReadError(error.to_string()))
    }

    pub(crate) fn id(&self) -> u64 {
        self.inner.id()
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
            match this.inner.poll_receive(cx) {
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
        match this.inner.poll_send(&mut chunk, cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(std::io::Error::other(error.to_string()))),
            Poll::Ready(Ok(())) => Poll::Ready(Ok(buf.len())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.get_mut()
            .inner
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

    async fn connected_pair(profile: QuicProfile) -> (super::Connection, super::Connection) {
        let issued = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("cert");
        let identity = quic_identity_from_pem(
            issued.cert.pem().as_bytes(),
            issued.key_pair.serialize_pem().as_bytes(),
        )
        .expect("identity");
        let server = crate::identity::quic_endpoint_with_profile(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            identity,
            QUIC_ALPN,
            &profile,
        )
        .expect("server");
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
}
