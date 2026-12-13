//! Raw QUIC client. One call uses one bidirectional stream.
//!
//! [`QuicClientTransport::send`] reads one document with `read_to_end`.
//! [`QuicClientTransport::open_exchange`] returns before the read and collects
//! JSON lines. It does not call `read_to_end`: a server may answer a call that
//! carried no `options` with an ack frame and then a terminal document. One
//! bare document without a newline is still a single frame, delivered when the
//! peer finishes. Cancelling the token resets both directions with
//! [`crate::QUIC_REQUEST_CANCELLED`].

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, FrameBoundary,
    InboundFuture, InboundMessage, LineFraming, MessageFlow, RpcClientTransport, SessionObserver,
    StreamFraming, TransportError,
};
use crate::engine::{
    Connection, Endpoint, RecvStream, SendStream, VarInt, WriteError, ZeroRttAccepted,
};
use tokio::sync::{Mutex, mpsc};

use crate::profile::{self, QuicConnectionReport, QuicDatagramError, QuicProfile};
use crate::{CONTROL_PING, CONTROL_PONG, QUIC_NO_ERROR, QUIC_REQUEST_CANCELLED};

/// One QUIC connection. The caller builds the endpoint, including TLS and ALPN.
pub struct QuicClientTransport {
    endpoint: Endpoint,
    connection: Connection,
    pushes: Mutex<mpsc::Receiver<Bytes>>,
    datagrams: Mutex<mpsc::Receiver<Bytes>>,
    profile: QuicProfile,
    early: EarlyGate,
    attempted_early_data: bool,
    observer: std::sync::Arc<std::sync::Mutex<Option<SessionObserver>>>,
    notify_taken: AtomicBool,
}

enum Early {
    Idle,
    Pending(ZeroRttAccepted),
    Rejected,
    Accepted,
}

struct EarlyGate {
    state: Mutex<Early>,
}

impl EarlyGate {
    fn idle() -> Self {
        Self {
            state: Mutex::new(Early::Idle),
        }
    }

    fn pending(accepted: ZeroRttAccepted) -> Self {
        Self {
            state: Mutex::new(Early::Pending(accepted)),
        }
    }

    async fn already_rejected(&self) -> bool {
        matches!(*self.state.lock().await, Early::Rejected)
    }

    /// `true` when early data was attempted and the peer rejected it.
    ///
    /// The decision is remembered. A later call returns the same answer.
    async fn rejected_after_write(&self) -> bool {
        let mut guard = self.state.lock().await;
        match std::mem::replace(&mut *guard, Early::Idle) {
            Early::Pending(accepted) => {
                let rejected = !accepted.await;
                *guard = if rejected {
                    Early::Rejected
                } else {
                    Early::Accepted
                };
                rejected
            }
            Early::Rejected => {
                *guard = Early::Rejected;
                true
            }
            state @ (Early::Accepted | Early::Idle) => {
                *guard = state;
                false
            }
        }
    }
}

impl QuicClientTransport {
    /// Connect with [`QuicProfile::default`] and start reading unidirectional pushes.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the handshake fails.
    pub async fn connect(
        endpoint: Endpoint,
        address: SocketAddr,
        server_name: &str,
    ) -> Result<Self, TransportError> {
        Self::connect_with(endpoint, address, server_name, &QuicProfile::default()).await
    }

    /// Connect with `profile` and start reading unidirectional pushes.
    ///
    /// The typical profile calls `into_0rtt`. When session
    /// resumption has early-data keys, one allowed document may be written
    /// before the handshake finishes. A rejection writes that same document
    /// once more after the handshake. A disallowed buffer waits until the
    /// handshake is confirmed. The first flight has no ticket, so `into_0rtt`
    /// returns the connecting future and early data is not attempted.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the handshake fails.
    pub async fn connect_with(
        endpoint: Endpoint,
        address: SocketAddr,
        server_name: &str,
        profile: &QuicProfile,
    ) -> Result<Self, TransportError> {
        let mut connecting = endpoint.connect(address, server_name).map_err(failed)?;
        let (connection, early, attempted_early_data) = if profile.zero_rtt {
            connecting.await_until_early_known().await;
            match connecting.into_0rtt() {
                Ok((connection, accepted)) => (connection, EarlyGate::pending(accepted), true),
                Err(connecting) => {
                    let connection = connecting.await.map_err(failed)?;
                    (connection, EarlyGate::idle(), false)
                }
            }
        } else {
            let connection = connecting.await.map_err(failed)?;
            (connection, EarlyGate::idle(), false)
        };
        let (tx, rx) = mpsc::channel(32);
        let (datagram_tx, datagram_rx) = mpsc::channel(profile::DATAGRAM_QUEUE);
        spawn_push_reader(connection.clone(), tx);
        profile::spawn_datagram_reader(connection.clone(), datagram_tx);
        Ok(Self {
            endpoint,
            connection,
            pushes: Mutex::new(rx),
            datagrams: Mutex::new(datagram_rx),
            profile: profile.clone(),
            early,
            attempted_early_data,
            observer: std::sync::Arc::new(std::sync::Mutex::new(None)),
            notify_taken: AtomicBool::new(false),
        })
    }

    /// `true` when this connect called early data and received keys for it.
    pub fn attempted_early_data(&self) -> bool {
        self.attempted_early_data
    }

    /// Send one RFC 9221 datagram. The bytes are not a JSON-RPC document and have no `seq`.
    ///
    /// # Errors
    ///
    /// Returns [`QuicDatagramError::Disabled`] when the profile turned datagrams
    /// off, [`QuicDatagramError::UnsupportedByPeer`] when the peer did not
    /// advertise them, [`QuicDatagramError::TooLarge`] when the payload does not
    /// fit, and [`QuicDatagramError::Closed`] when the connection is gone.
    pub fn send_datagram(&self, data: Bytes) -> Result<(), QuicDatagramError> {
        self.connection
            .send_datagram(data)
            .map_err(profile::map_send_datagram)
    }

    /// Next datagram the connection task queued. A full queue has already dropped its datagram.
    ///
    /// # Errors
    ///
    /// Returns [`QuicDatagramError::Closed`] when the datagram reader has stopped.
    pub async fn recv_datagram(&self) -> Result<Bytes, QuicDatagramError> {
        let mut datagrams = self.datagrams.lock().await;
        datagrams.recv().await.ok_or(QuicDatagramError::Closed)
    }

    /// Snapshot of this open connection.
    ///
    /// `datagrams` is true when [`Connection::max_datagram_size`]
    /// returns `Some`. A typical handshake reports version `0x6b3343cf`.
    pub fn connection_report(&self) -> QuicConnectionReport {
        QuicConnectionReport::from_connection(&self.connection, &self.profile)
    }

    /// One server push. Each push is its own unidirectional stream.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the push reader has stopped.
    pub async fn recv_push(&self) -> Result<Bytes, TransportError> {
        let mut pushes = self.pushes.lock().await;
        pushes
            .recv()
            .await
            .ok_or_else(|| TransportError::new("QUIC push reader stopped"))
    }

    /// Close the connection with [`crate::QUIC_NO_ERROR`].
    pub async fn close(&self) {
        self.connection
            .close(VarInt::from_u32(QUIC_NO_ERROR), b"client closed");
        self.endpoint.wait_idle().await;
    }
}

impl RpcClientTransport for QuicClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        let connection = self.connection.clone();
        let early = &self.early;
        Box::pin(async move { unary_exchange(&connection, early, message).await })
    }

    fn message_flow(&self) -> MessageFlow {
        MessageFlow::OrderedDuplex
    }

    fn supports_transport_ping(&self) -> bool {
        true
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        let connection = self.connection.clone();
        let early = &self.early;
        Box::pin(async move {
            let body = unary_exchange(&connection, early, Bytes::from_static(CONTROL_PING)).await?;
            if body.as_deref() == Some(CONTROL_PONG) {
                Ok(())
            } else {
                Err(TransportError::new("QUIC ping body"))
            }
        })
    }

    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        let connection = self.connection.clone();
        let early = &self.early;
        Box::pin(async move {
            let (tx, rx) = mpsc::channel(buffer.max(1));
            let (send, recv) =
                open_documented_stream(&connection, early, &message, Some(&cancel)).await?;
            let write_cancel = cancel.clone();
            tokio::spawn(async move {
                finish_or_cancel(send, write_cancel).await;
            });
            tokio::spawn(async move {
                read_response(recv, tx, cancel).await;
            });
            Ok(rx)
        })
    }

    fn accept_inbound<'a>(&'a self) -> InboundFuture<'a> {
        let connection = self.connection.clone();
        let observer = std::sync::Arc::clone(&self.observer);
        let notify_taken = &self.notify_taken;
        Box::pin(async move {
            loop {
                let (mut send, mut recv) = connection.accept_bi().await.map_err(failed)?;
                match read_first_document(&mut recv).await? {
                    FirstDocument::Ended(body) => return Ok(spawn_inbound(send, body)),
                    FirstDocument::Notify { document, pending } => {
                        if notify_taken.swap(true, Ordering::AcqRel) {
                            let _ = send.reset(VarInt::from_u32(crate::QUIC_REQUEST_CANCELLED));
                            let _ = recv.stop(VarInt::from_u32(crate::QUIC_REQUEST_CANCELLED));
                            continue;
                        }
                        let observer = std::sync::Arc::clone(&observer);
                        tokio::spawn(async move {
                            let _send = send;
                            read_notifications(document, pending, recv, observer).await;
                        });
                    }
                }
            }
        })
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        let mut guard = match self.observer.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        *guard = Some(observer);
    }
}

enum FirstDocument {
    Ended(Vec<u8>),
    Notify { document: Vec<u8>, pending: Vec<u8> },
}

fn spawn_inbound(mut send: SendStream, body: Vec<u8>) -> InboundMessage {
    let (message, reply) = InboundMessage::new(Bytes::from(body));
    tokio::spawn(async move {
        if let Ok(Some(bytes)) = reply.await && send.write_all(&bytes).await.is_err() {
            return;
        }
        let _ = send.finish();
    });
    message
}

async fn read_first_document(recv: &mut RecvStream) -> Result<FirstDocument, TransportError> {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        if buf.len() > MAX_MESSAGE_BYTES {
            return Err(TransportError::new(
                "QUIC message exceeds MAX_MESSAGE_BYTES",
            ));
        }
        let n = recv
            .read(&mut chunk)
            .await
            .map_err(failed)?
            .unwrap_or(0);
        if n == 0 {
            return Ok(FirstDocument::Ended(buf));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(index) = buf.iter().position(|byte| *byte == b'\n') {
            let document = buf[..index].to_vec();
            if json_without_id(&document) {
                let pending = buf[index + 1..].to_vec();
                return Ok(FirstDocument::Notify { document, pending });
            }
        }
    }
}

fn json_without_id(bytes: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes) else {
        return false;
    };
    value
        .as_object()
        .is_some_and(|object| !object.contains_key("id"))
}

async fn read_notifications(
    first: Vec<u8>,
    mut pending: Vec<u8>,
    mut recv: RecvStream,
    observer: std::sync::Arc<std::sync::Mutex<Option<SessionObserver>>>,
) {
    if !first.is_empty() {
        deliver_notification(&observer, first).await;
    }
    let mut chunk = [0_u8; 8192];
    loop {
        while let Some(index) = pending.iter().position(|byte| *byte == b'\n') {
            let document = pending[..index].to_vec();
            pending.drain(..=index);
            if document.is_empty() {
                continue;
            }
            deliver_notification(&observer, document).await;
        }
        if pending.len() > MAX_MESSAGE_BYTES {
            return;
        }
        let n = match recv.read(&mut chunk).await {
            Ok(Some(n)) if n > 0 => n,
            _ => return,
        };
        pending.extend_from_slice(&chunk[..n]);
    }
}

async fn deliver_notification(
    observer: &std::sync::Mutex<Option<SessionObserver>>,
    document: Vec<u8>,
) {
    let call = match observer.lock() {
        Ok(guard) => guard.clone(),
        Err(poison) => poison.into_inner().clone(),
    };
    if let Some(call) = call {
        call.observe(Bytes::from(document)).await;
    }
}

fn spawn_push_reader(connection: Connection, tx: mpsc::Sender<Bytes>) {
    tokio::spawn(async move {
        while let Ok(mut stream) = connection.accept_uni().await {
            if let Ok(message) = stream.read_to_end(MAX_MESSAGE_BYTES).await
                && tx.send(Bytes::from(message)).await.is_err()
            {
                return;
            }
        }
    });
}

async fn unary_exchange(
    connection: &Connection,
    early: &EarlyGate,
    message: Bytes,
) -> Result<Option<Bytes>, TransportError> {
    let (send, mut recv) = open_documented_stream(connection, early, &message, None).await?;
    let body = recv.read_to_end(MAX_MESSAGE_BYTES).await.map_err(failed)?;
    let _ = send.stopped().await;
    Ok((!body.is_empty()).then_some(Bytes::from(body)))
}

enum WriteFail {
    Rejected,
    Cancelled,
    /// Stream 0 was already finished by the 0-RTT flight. The next open is 1-RTT.
    ClosedEarly,
    Other(TransportError),
}

enum Written {
    /// Queued on the 0-RTT buffer. Rejection writes the same bytes once more.
    Early(SendStream, RecvStream),
    /// Written on a 1-RTT stream. A rejected 0-RTT flight does not write again.
    Live(SendStream, RecvStream),
}

async fn open_documented_stream(
    connection: &Connection,
    early: &EarlyGate,
    message: &[u8],
    cancel: Option<&CancellationToken>,
) -> Result<(SendStream, RecvStream), TransportError> {
    if early.already_rejected().await || !crate::profile::early_document_allowed(message) {
        let _ = early.rejected_after_write().await;
        return take_streams(write_bi(connection, message, cancel).await);
    }
    match write_bi(connection, message, cancel).await {
        Ok(Written::Live(send, recv)) => {
            let _ = early.rejected_after_write().await;
            Ok((send, recv))
        }
        Ok(Written::Early(send, recv)) => {
            if early.rejected_after_write().await {
                take_streams(write_bi(connection, message, None).await)
            } else {
                Ok((send, recv))
            }
        }
        Err(WriteFail::Rejected) => {
            let _ = early.rejected_after_write().await;
            take_streams(write_bi(connection, message, None).await)
        }
        Err(error) => Err(fail_into_transport(error)),
    }
}

fn take_streams(
    result: Result<Written, WriteFail>,
) -> Result<(SendStream, RecvStream), TransportError> {
    match result {
        Ok(Written::Early(send, recv) | Written::Live(send, recv)) => Ok((send, recv)),
        Err(error) => Err(fail_into_transport(error)),
    }
}

fn fail_into_transport(error: WriteFail) -> TransportError {
    match error {
        WriteFail::Other(error) => error,
        WriteFail::Rejected => TransportError::new("QUIC early data was rejected"),
        WriteFail::Cancelled => TransportError::new("QUIC request cancelled"),
        WriteFail::ClosedEarly => TransportError::new(
            "A send attempt had been performed on a Stream after it was closed",
        ),
    }
}

async fn write_bi(
    connection: &Connection,
    message: &[u8],
    cancel: Option<&CancellationToken>,
) -> Result<Written, WriteFail> {
    match write_one(connection, message, cancel).await {
        Err(WriteFail::ClosedEarly) => write_one(connection, message, cancel).await,
        other => other,
    }
}

async fn write_one(
    connection: &Connection,
    message: &[u8],
    cancel: Option<&CancellationToken>,
) -> Result<Written, WriteFail> {
    let (mut send, recv) = connection
        .open_bi()
        .await
        .map_err(|error| WriteFail::Other(failed(error)))?;
    let early = send.is_early_buffer();
    let write = async {
        if let Err(error) = send.write_all(message).await {
            return Err(match error {
                WriteError::ZeroRttRejected => WriteFail::Rejected,
                other if !early && send_after_finish(&other) => WriteFail::ClosedEarly,
                other => WriteFail::Other(failed(other)),
            });
        }
        send.finish()
            .map_err(|error| WriteFail::Other(failed(error)))
    };
    let finished = if let Some(cancel) = cancel {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                let _ = send.reset(VarInt::from_u32(QUIC_REQUEST_CANCELLED));
                Err(WriteFail::Cancelled)
            }
            result = write => result,
        }
    } else {
        write.await
    };
    finished.map(|()| {
        if early {
            Written::Early(send, recv)
        } else {
            Written::Live(send, recv)
        }
    })
}

fn send_after_finish(error: &WriteError) -> bool {
    matches!(error, WriteError::Closed(message) if message.contains("after it was closed"))
}

async fn finish_or_cancel(mut send: SendStream, cancel: CancellationToken) {
    let code = VarInt::from_u32(QUIC_REQUEST_CANCELLED);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            let _ = send.reset(code);
        }
        _ = send.stopped() => {}
    }
}

async fn read_response(
    mut recv: RecvStream,
    tx: mpsc::Sender<Result<Bytes, TransportError>>,
    cancel: CancellationToken,
) {
    let code = VarInt::from_u32(QUIC_REQUEST_CANCELLED);
    let read = async {
        if let Err(error) = read_lines(&mut recv, &tx).await {
            let _ = tx.send(Err(error)).await;
        }
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            let _ = recv.stop(code);
        }
        _ = read => {}
    }
}

async fn read_lines(
    recv: &mut RecvStream,
    tx: &mpsc::Sender<Result<Bytes, TransportError>>,
) -> Result<(), TransportError> {
    let framing = LineFraming;
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        match framing.boundary(&buffer).map_err(failed)? {
            FrameBoundary::Frame(size) => {
                let frame: Vec<u8> = buffer.drain(..size).collect();
                if tx.send(Ok(Bytes::from(frame))).await.is_err() {
                    return Err(TransportError::new("session closed"));
                }
            }
            FrameBoundary::Line | FrameBoundary::Need(_) => {
                if buffer.len() >= MAX_MESSAGE_BYTES {
                    return Err(TransportError::new("QUIC frame exceeds MAX_MESSAGE_BYTES"));
                }
                match recv.read(&mut chunk).await.map_err(failed)? {
                    None => {
                        if !buffer.is_empty() && tx.send(Ok(Bytes::from(buffer))).await.is_err() {
                            return Err(TransportError::new("session closed"));
                        }
                        return Ok(());
                    }
                    Some(n) => buffer.extend_from_slice(&chunk[..n]),
                }
            }
        }
    }
}

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}
