//! Raw QUIC server. One bidirectional stream is one exchange.
//!
//! The request is read to FIN. A single response document is written as-is.
//! Once a frame has been sent through [`Egress`], every frame of that response,
//! including a returned terminal document, is one JSON line. The connection
//! closes with [`crate::QUIC_NO_ERROR`].

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    AdmittedSession, Egress, JsonRpcProtocol, RuntimeMetrics, SHUTDOWN_DEADLINE, STREAM_BUFFER,
    SessionProtocol, SessionSet, TransportContext, shutdown_listener, spawn_session,
};
use crate::engine::{Connection, Endpoint, RecvStream, SendStream, VarInt};
use serde_json::Value;
use tokio::{
    sync::{Notify, broadcast, mpsc},
    task::JoinHandle,
};

use crate::profile::{self, QuicDatagramError};
use crate::{CONTROL_PING, CONTROL_PONG, QUIC_NO_ERROR};

struct DatagramIngress {
    slot: Arc<std::sync::Mutex<Option<Connection>>>,
    tx: mpsc::Sender<Bytes>,
}

struct Listener {
    metrics: Arc<RuntimeMetrics>,
    resets: mpsc::Sender<u32>,
    push: broadcast::Sender<Bytes>,
    connections: Arc<AtomicU64>,
    ingress: DatagramIngress,
}

struct Bound {
    metrics: Arc<RuntimeMetrics>,
    resets: mpsc::Sender<u32>,
    id: u64,
    ingress: DatagramIngress,
}

/// A running QUIC listener.
pub struct RunningQuic {
    local_addr: SocketAddr,
    shutdown: json_rpc_transport::CancellationToken,
    task: Option<JoinHandle<()>>,
    sessions: SessionSet,
    deadline: Duration,
    metrics: Arc<RuntimeMetrics>,
    resets: tokio::sync::Mutex<mpsc::Receiver<u32>>,
    push: broadcast::Sender<Bytes>,
    connection: Arc<std::sync::Mutex<Option<Connection>>>,
    datagrams: tokio::sync::Mutex<mpsc::Receiver<Bytes>>,
}

impl RunningQuic {
    /// Address the endpoint is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Counters this listener increments.
    pub fn metrics(&self) -> &RuntimeMetrics {
        &self.metrics
    }

    /// Next peer stop code observed on a response stream.
    pub async fn reset_code(&self) -> Option<u32> {
        self.resets.lock().await.recv().await
    }

    /// Push one document on a new unidirectional stream.
    ///
    /// # Errors
    ///
    /// Returns an error when no connection is subscribed.
    pub fn push(&self, frame: Bytes) -> Result<(), broadcast::error::SendError<Bytes>> {
        self.push.send(frame).map(|_| ())
    }

    /// Send one RFC 9221 datagram on a connection the listener has already accepted.
    ///
    /// The bytes are not a JSON-RPC document and have no `seq`. Before accept
    /// this returns [`QuicDatagramError::Closed`] and does not open a stream.
    ///
    /// # Errors
    ///
    /// Returns [`QuicDatagramError::Closed`] when no connection has been accepted
    /// or the accepted connection is gone, [`QuicDatagramError::Disabled`] when
    /// the profile turned datagrams off, [`QuicDatagramError::UnsupportedByPeer`]
    /// when the peer did not advertise them, and [`QuicDatagramError::TooLarge`]
    /// when the payload does not fit.
    pub fn send_datagram(&self, data: Bytes) -> Result<(), QuicDatagramError> {
        let connection = {
            let guard = self
                .connection
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let Some(connection) = guard.as_ref() else {
                return Err(QuicDatagramError::Closed);
            };
            connection.clone()
        };
        connection
            .send_datagram(data)
            .map_err(profile::map_send_datagram)
    }

    /// Next datagram queued for an accepted connection.
    ///
    /// A full queue drops the datagram inside the connection task. That drop
    /// does not reset a stream or close the connection.
    ///
    /// # Errors
    ///
    /// Returns [`QuicDatagramError::Closed`] when the datagram reader has stopped.
    pub async fn recv_datagram(&self) -> Result<Bytes, QuicDatagramError> {
        let mut datagrams = self.datagrams.lock().await;
        datagrams.recv().await.ok_or(QuicDatagramError::Closed)
    }

    /// How long [`Self::shutdown`] waits before it aborts open connections.
    pub fn set_shutdown_deadline(&mut self, deadline: Duration) {
        self.deadline = deadline;
    }

    /// Stop accepting, close connections with code 0, and wait until the task ends.
    ///
    /// The wait is at most the deadline set on this listener, or five seconds.
    pub async fn shutdown(self) {
        let deadline = self.deadline;
        self.shutdown_within(deadline).await;
    }

    /// [`Self::shutdown`] with `deadline` instead of the stored one.
    pub async fn shutdown_within(mut self, deadline: Duration) {
        let stop = self.shutdown.clone();
        let task = self.task.take();
        let sessions = self.sessions.clone();
        shutdown_listener(stop, task, &sessions, deadline).await;
    }
}

/// Accept connections on `endpoint` until [`RunningQuic::shutdown`].
///
/// `protocol` must already have dialect 4 enabled when a session should be
/// allowed to negotiate `"4.0"`. [`JsonRpcProtocol::session_opened`] runs
/// before the first stream of that connection.
///
/// # Errors
///
/// Returns the socket error when the endpoint has no local address.
pub fn serve<P>(endpoint: Endpoint, protocol: Arc<P>) -> std::io::Result<RunningQuic>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_with(endpoint, protocol, true)
}

/// Accept connections on `endpoint` until [`RunningQuic::shutdown`].
///
/// [`serve`] passes `true`, because the typical profile turned early data on.
/// An endpoint whose TLS `max_early_data_size` is 0 does not deliver early
/// data. An allowed document is handed to the dispatcher once, including
/// before confirmation. A disallowed document waits until the handshake is
/// confirmed, then is handed over once. The server ignores
/// [`ZeroRttAccepted`]'s bool. Confirmation is that future finishing while
/// [`Connection::close_reason`] is empty. Rejected early data never
/// reaches `accept_bi`.
///
/// # Errors
///
/// Returns the socket error when the endpoint has no local address.
pub fn serve_with<P>(
    endpoint: Endpoint,
    protocol: Arc<P>,
    zero_rtt: bool,
) -> std::io::Result<RunningQuic>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let local_addr = endpoint.local_addr()?;
    let shutdown = json_rpc_transport::CancellationToken::new();
    let metrics = Arc::new(RuntimeMetrics::new());
    let (reset_tx, reset_rx) = mpsc::channel(16);
    let (push, _) = broadcast::channel(16);
    let (datagram_tx, datagram_rx) = mpsc::channel(profile::DATAGRAM_QUEUE);
    let connection = Arc::new(std::sync::Mutex::new(None));
    let ingress = DatagramIngress {
        slot: Arc::clone(&connection),
        tx: datagram_tx,
    };
    let task_shutdown = shutdown.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let listener = Listener {
        metrics: Arc::clone(&metrics),
        resets: reset_tx,
        push: push.clone(),
        connections: Arc::new(AtomicU64::new(1)),
        ingress,
    };
    let task = tokio::spawn(async move {
        accept_loop(
            endpoint,
            protocol,
            task_shutdown,
            listener,
            zero_rtt,
            task_sessions,
        )
        .await;
    });
    Ok(RunningQuic {
        local_addr,
        shutdown,
        task: Some(task),
        sessions,
        deadline: SHUTDOWN_DEADLINE,
        metrics,
        resets: tokio::sync::Mutex::new(reset_rx),
        push,
        connection,
        datagrams: tokio::sync::Mutex::new(datagram_rx),
    })
}

async fn accept_loop<P>(
    endpoint: Endpoint,
    protocol: Arc<P>,
    shutdown: json_rpc_transport::CancellationToken,
    listener: Listener,
    zero_rtt: bool,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let Listener {
        metrics,
        resets,
        push,
        connections,
        ingress,
    } = listener;
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let incoming = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            incoming = endpoint.accept() => incoming,
        };
        let Some(incoming) = incoming else {
            break;
        };
        let protocol = Arc::clone(&protocol);
        let shutdown = shutdown.clone();
        let metrics = Arc::clone(&metrics);
        let resets = resets.clone();
        let push = push.subscribe();
        let id = connections.fetch_add(1, Ordering::Relaxed);
        let bound = Bound {
            metrics,
            resets,
            id,
            ingress: DatagramIngress {
                slot: Arc::clone(&ingress.slot),
                tx: ingress.tx.clone(),
            },
        };
        tasks.push(spawn_session(&sessions, async move {
            let Ok(connecting) = incoming.accept() else {
                return;
            };
            let (connection, handshake) = if zero_rtt {
                match connecting.into_0rtt() {
                    Ok((connection, accepted)) => {
                        let handshake = HandshakeGate::pending();
                        let gate = Arc::clone(&handshake);
                        let watched = connection.clone();
                        tokio::spawn(async move {
                            // The bool is not a refusal. Confirmation is this
                            // future finishing while close_reason is empty.
                            let _ = accepted.await;
                            if watched.close_reason().is_none() {
                                gate.confirm();
                            } else {
                                gate.abandon();
                            }
                        });
                        (connection, handshake)
                    }
                    Err(connecting) => match connecting.await {
                        Ok(connection) => (connection, HandshakeGate::confirmed()),
                        Err(_) => return,
                    },
                }
            } else {
                match connecting.await {
                    Ok(connection) => (connection, HandshakeGate::confirmed()),
                    Err(_) => return,
                }
            };
            serve_connection(connection, protocol, shutdown, push, bound, handshake).await;
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    endpoint.close(VarInt::from_u32(QUIC_NO_ERROR), b"server shutdown");
    endpoint.wait_idle().await;
}

async fn serve_connection<P>(
    connection: Connection,
    protocol: Arc<P>,
    shutdown: json_rpc_transport::CancellationToken,
    mut push: broadcast::Receiver<Bytes>,
    bound: Bound,
    handshake: Arc<HandshakeGate>,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let Bound {
        metrics,
        resets,
        id,
        ingress,
    } = bound;
    {
        let mut guard = ingress
            .slot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *guard = Some(connection.clone());
    }
    profile::spawn_datagram_reader(connection.clone(), ingress.tx);
    let context = TransportContext {
        transport: "quic".to_owned(),
        connection_id: format!("quic-{id}"),
    };
    let Some(_admitted) = AdmittedSession::open(Arc::clone(&protocol), context.clone()) else {
        connection.close(VarInt::from_u32(QUIC_NO_ERROR), b"association refused");
        return;
    };
    let notify = open_notify_stream(&connection, protocol.as_ref(), &context).await;
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = connection.closed() => break,
            accepted = connection.accept_bi() => {
                let Ok((send, recv)) = accepted else { break };
                let protocol = Arc::clone(&protocol);
                let context = context.clone();
                let metrics = Arc::clone(&metrics);
                let resets = resets.clone();
                let handshake = Arc::clone(&handshake);
                tokio::spawn(async move {
                    drive_exchange(send, recv, protocol, context, metrics, resets, handshake).await;
                });
            }
            push = push.recv() => {
                match push {
                    Ok(bytes) => {
                        let connection = connection.clone();
                        tokio::spawn(async move {
                            write_push(&connection, &bytes).await;
                        });
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
    drop(_admitted);
    if let Some(notify) = notify {
        let _ = notify.await;
    }
    connection.close(VarInt::from_u32(QUIC_NO_ERROR), b"server shutdown");
}

async fn open_notify_stream<P>(
    connection: &Connection,
    protocol: &P,
    context: &TransportContext,
) -> Option<JoinHandle<()>>
where
    P: JsonRpcProtocol,
{
    let Ok((mut send, recv)) = connection.open_bi().await else {
        return None;
    };
    let (tx, mut rx) = mpsc::channel(STREAM_BUFFER);
    protocol.bind_notify(context, tx);
    Some(tokio::spawn(async move {
        let _recv = recv;
        while let Some(document) = rx.recv().await {
            if send.write_all(&document).await.is_err() {
                break;
            }
            if !document.ends_with(b"\n") && send.write_all(b"\n").await.is_err() {
                break;
            }
        }
        let _ = send.finish();
    }))
}

async fn write_push(connection: &Connection, bytes: &[u8]) {
    let Ok(mut send) = connection.open_uni().await else {
        return;
    };
    if send.write_all(bytes).await.is_err() {
        return;
    }
    let _ = send.finish();
}

async fn drive_exchange<P>(
    mut send: SendStream,
    mut recv: RecvStream,
    protocol: Arc<P>,
    context: TransportContext,
    metrics: Arc<RuntimeMetrics>,
    resets: mpsc::Sender<u32>,
    handshake: Arc<HandshakeGate>,
) where
    P: SessionProtocol + JsonRpcProtocol,
{
    let Ok(request) = recv.read_to_end(MAX_MESSAGE_BYTES).await else {
        return;
    };
    if recv.is_0rtt() && !profile::early_document_allowed(&request) {
        handshake.wait().await;
        // Confirm delivers this document once below. Abandon is a closed
        // connection, not a second discard after a successful handshake.
        if handshake.abandoned() {
            return;
        }
    }
    if request.as_slice() == CONTROL_PING {
        let _ = send.write_all(CONTROL_PONG).await;
        let _ = send.finish();
        let _ = send.stopped().await;
        return;
    }
    metrics.open_stream();
    let (egress, mut frames) = Egress::channel(STREAM_BUFFER);
    let handling = protocol.on_message(&request, &egress, &context);
    tokio::pin!(handling);
    // `stopped` does not borrow `send`. Peer STOP_SENDING completes it while
    // `on_message` is still running. `Ok(None)` means this side already finished
    // and the peer acknowledged the data, which is not a cancel.
    let stopped = send.stopped();
    tokio::pin!(stopped);
    let mut lined = false;
    let mut saw_reset = false;
    let mut frames_open = true;
    let mut peer_stopped = false;
    loop {
        tokio::select! {
            biased;
            stop = &mut stopped, if !peer_stopped => {
                peer_stopped = true;
                match stop {
                    Ok(Some(code)) => {
                        let _ = resets.try_send(varint_u32(code));
                        saw_reset = true;
                        egress.cancel();
                    }
                    Err(_) => {
                        saw_reset = true;
                        egress.cancel();
                    }
                    Ok(None) => {}
                }
            }
            frame = frames.recv(), if frames_open => {
                match frame {
                    Some(frame) => {
                        if !write_response(&mut send, &frame, true).await {
                            saw_reset = note_reset(&mut send, &resets).await;
                            break;
                        }
                        if frame_is_ack(&frame) {
                            metrics.protocol_ack();
                        }
                        lined = true;
                    }
                    None => frames_open = false,
                }
            }
            result = &mut handling => {
                let mut failed = false;
                while let Ok(frame) = frames.try_recv() {
                    if !write_response(&mut send, &frame, true).await {
                        failed = true;
                        break;
                    }
                    if frame_is_ack(&frame) {
                        metrics.protocol_ack();
                    }
                    lined = true;
                }
                if !failed
                    && let Ok(Some(body)) = result
                    && !write_response(&mut send, &body, lined).await
                {
                    failed = true;
                }
                if failed {
                    saw_reset = note_reset(&mut send, &resets).await;
                }
                break;
            }
        }
    }
    if saw_reset {
        metrics.cancel_stream();
        return;
    }
    let finished = send.finish();
    match send.stopped().await {
        Ok(Some(code)) => {
            let _ = resets.try_send(varint_u32(code));
            metrics.cancel_stream();
        }
        _ => {
            if finished.is_ok() {
                metrics.finish_stream();
            } else {
                metrics.cancel_stream();
            }
        }
    }
}

async fn note_reset(send: &mut SendStream, resets: &mpsc::Sender<u32>) -> bool {
    if let Ok(Some(code)) = send.stopped().await {
        let _ = resets.try_send(varint_u32(code));
    }
    true
}

async fn write_response(send: &mut SendStream, frame: &[u8], line: bool) -> bool {
    if send.write_all(frame).await.is_err() {
        return false;
    }
    if line && !frame.ends_with(b"\n") {
        return send.write_all(b"\n").await.is_ok();
    }
    true
}

fn frame_is_ack(frame: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(trim_ascii(frame)) else {
        return false;
    };
    value.get("ack").is_some()
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |index| index + 1);
    &bytes[start..end]
}

fn varint_u32(code: VarInt) -> u32 {
    u32::try_from(code.into_inner()).unwrap_or(u32::MAX)
}

struct HandshakeGate {
    confirmed: AtomicBool,
    abandoned: AtomicBool,
    notify: Notify,
}

impl HandshakeGate {
    fn confirmed() -> Arc<Self> {
        Arc::new(Self {
            confirmed: AtomicBool::new(true),
            abandoned: AtomicBool::new(false),
            notify: Notify::new(),
        })
    }

    fn pending() -> Arc<Self> {
        Arc::new(Self {
            confirmed: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
            notify: Notify::new(),
        })
    }

    fn confirm(&self) {
        self.confirmed.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn abandoned(&self) -> bool {
        self.abandoned.load(Ordering::Acquire)
    }

    async fn wait(&self) {
        let notify = self.notify.notified();
        if self.confirmed.load(Ordering::Acquire) || self.abandoned.load(Ordering::Acquire) {
            return;
        }
        notify.await;
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::{Connection, Endpoint};
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use json_rpc_transport::{
        Egress, JsonRpcProtocol, ProtocolFuture, RpcClientTransport, RuntimeMetrics, SessionFuture,
        SessionProtocol, TransportContext,
    };
    use tokio::sync::mpsc;

    use super::{HandshakeGate, drive_exchange};
    use crate::{
        QUIC_ALPN, QuicClientTransport, QuicClientTrust, QuicProfile, quic_endpoint,
        quic_identity_from_pem,
    };

    const KEYED: &[u8] =
        br#"{"jsonrpc":"4.0","method":"charge","id":1,"options":{"idempotencyKey":"retry-1"}}"#;
    const UNKEYED: &[u8] = br#"{"jsonrpc":"4.0","method":"charge","id":2}"#;

    struct GateWatch {
        gate: Arc<HandshakeGate>,
        ran_while_pending: AtomicBool,
    }

    impl JsonRpcProtocol for GateWatch {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            Box::pin(async { None })
        }
    }

    impl SessionProtocol for GateWatch {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            let pending = !self.gate.confirmed.load(Ordering::Acquire);
            let allowed = crate::profile::early_document_allowed(input);
            self.ran_while_pending
                .store(pending && allowed, Ordering::Release);
            Box::pin(async {
                Ok(Some(Bytes::from_static(
                    br#"{"jsonrpc":"4.0","result":true,"id":1}"#,
                )))
            })
        }
    }

    #[tokio::test]
    async fn keyed_document_leaves_before_finished_and_an_unkeyed_document_does_not() {
        let result = tokio::time::timeout(Duration::from_secs(10), witness()).await;
        assert!(result.is_ok(), "0-RTT witness timed out");
    }

    async fn witness() {
        let issued = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("cert");
        let identity = quic_identity_from_pem(
            issued.cert.pem().as_bytes(),
            issued.key_pair.serialize_pem().as_bytes(),
        )
        .expect("identity");
        let server = quic_endpoint(SocketAddr::from(([127, 0, 0, 1], 0)), identity).expect("server");
        let address = server.local_addr().expect("address");
        let mut trust = QuicClientTrust::new();
        trust
            .replace_roots(issued.cert.pem().as_bytes())
            .expect("roots");
        let (client, report) = trust
            .endpoint(QUIC_ALPN, &QuicProfile::default())
            .expect("client");
        assert!(!report.unsupported().contains(&crate::QuicExtension::ZeroRtt));
        assert!(!report
            .unsupported()
            .contains(&crate::QuicExtension::Multipath));

        let primer = client.clone();
        let primed = tokio::spawn(async move {
            let transport = QuicClientTransport::connect(primer, address, "localhost")
                .await
                .expect("prime connect");
            assert!(!transport.attempted_early_data());
            transport
                .send(Bytes::from_static(
                    br#"{"jsonrpc":"2.0","method":"charge","id":1}"#,
                ))
                .await
                .expect("prime send")
        });
        let prime_connection = reply_after_handshake(&server).await;
        assert!(primed.await.expect("prime join").is_some());
        drop(prime_connection);

        let early_client = client.clone();
        let early = tokio::spawn(async move {
            let transport = QuicClientTransport::connect(early_client, address, "localhost")
                .await
                .expect("keyed connect");
            assert!(transport.attempted_early_data());
            transport
                .send(Bytes::from_static(KEYED))
                .await
                .expect("keyed send")
        });
        let keyed_connection = read_keyed_while_the_gate_is_pending(&server).await;
        assert!(early.await.expect("keyed join").is_some());
        drop(keyed_connection);
        println!("witness keyed: is_0rtt true, handshake gate pending, idempotencyKey present");

        let late_client = client.clone();
        let late = tokio::spawn(async move {
            let transport = QuicClientTransport::connect(late_client, address, "localhost")
                .await
                .expect("unkeyed connect");
            assert!(transport.attempted_early_data());
            transport
                .send(Bytes::from_static(UNKEYED))
                .await
                .expect("unkeyed send")
        });
        let unkeyed_connection = read_unkeyed_after_the_handshake(&server).await;
        assert!(late.await.expect("unkeyed join").is_some());
        drop(unkeyed_connection);
        println!("witness unkeyed: is_0rtt false");
    }

    async fn reply_after_handshake(endpoint: &Endpoint) -> Connection {
        let incoming = endpoint.accept().await.expect("prime incoming");
        let connection = incoming
            .accept()
            .expect("prime accept")
            .await
            .expect("prime handshake");
        let (mut send, mut recv) = connection.accept_bi().await.expect("prime stream");
        let _request = recv
            .read_to_end(json_rpc_core::MAX_MESSAGE_BYTES)
            .await
            .expect("prime read");
        send.write_all(br#"{"jsonrpc":"2.0","result":true,"id":1}"#)
            .await
            .expect("prime write");
        send.finish().expect("prime finish");
        connection
    }

    async fn read_keyed_while_the_gate_is_pending(endpoint: &Endpoint) -> Connection {
        let incoming = endpoint.accept().await.expect("keyed incoming");
        let (connection, accepted) = incoming
            .accept()
            .expect("keyed accept")
            .into_0rtt()
            .expect("server early data");
        let gate = HandshakeGate::pending();
        let (send, recv) = connection.accept_bi().await.expect("keyed stream");
        assert!(recv.is_0rtt());
        assert!(!gate.confirmed.load(Ordering::Acquire));
        let watch = Arc::new(GateWatch {
            gate: Arc::clone(&gate),
            ran_while_pending: AtomicBool::new(false),
        });
        let (resets, _resets_rx) = mpsc::channel(4);
        drive_exchange(
            send,
            recv,
            Arc::clone(&watch),
            TransportContext {
                transport: "quic".to_owned(),
                connection_id: "quic-witness".to_owned(),
            },
            Arc::new(RuntimeMetrics::new()),
            resets,
            Arc::clone(&gate),
        )
        .await;
        assert!(watch.ran_while_pending.load(Ordering::Acquire));
        assert!(!gate.confirmed.load(Ordering::Acquire));
        let _ = accepted.await;
        assert!(connection.close_reason().is_none());
        connection
    }

    async fn read_unkeyed_after_the_handshake(endpoint: &Endpoint) -> Connection {
        let incoming = endpoint.accept().await.expect("unkeyed incoming");
        let (connection, accepted) = incoming
            .accept()
            .expect("unkeyed accept")
            .into_0rtt()
            .expect("server early data");
        let (mut send, mut recv) = connection.accept_bi().await.expect("unkeyed stream");
        assert!(!recv.is_0rtt());
        let request = recv
            .read_to_end(json_rpc_core::MAX_MESSAGE_BYTES)
            .await
            .expect("unkeyed read");
        assert!(!crate::profile::early_document_allowed(&request));
        let _ = accepted.await;
        assert!(connection.close_reason().is_none());
        send.write_all(br#"{"jsonrpc":"4.0","result":true,"id":2}"#)
            .await
            .expect("unkeyed write");
        send.finish().expect("unkeyed finish");
        connection
    }

    #[tokio::test]
    async fn resumed_session_writes_one_allowed_document_before_confirmation() {
        let profile = QuicProfile {
            version_2: false,
            ..QuicProfile::default()
        };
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

        let primer = client.clone();
        let prime_profile = profile.clone();
        let primed = tokio::spawn(async move {
            let transport =
                QuicClientTransport::connect_with(primer, address, "localhost", &prime_profile)
                    .await
                    .expect("prime connect");
            assert!(!transport.attempted_early_data());
            transport
                .send(Bytes::from_static(
                    br#"{"jsonrpc":"2.0","method":"charge","id":1}"#,
                ))
                .await
                .expect("prime send")
        });
        let prime_connection = reply_after_handshake(&server).await;
        assert!(primed.await.expect("prime join").is_some());
        drop(prime_connection);

        let early_client = client.clone();
        let early_profile = profile.clone();
        let early = tokio::spawn(async move {
            let transport = QuicClientTransport::connect_with(
                early_client,
                address,
                "localhost",
                &early_profile,
            )
            .await
            .expect("keyed connect");
            assert!(transport.attempted_early_data());
            transport
                .send(Bytes::from_static(KEYED))
                .await
                .expect("keyed send")
        });
        let keyed_connection = read_keyed_while_the_gate_is_pending(&server).await;
        assert!(early.await.expect("keyed join").is_some());
        drop(keyed_connection);
        println!("witness allowed: one document before confirmation");

        let late_client = client.clone();
        let late_profile = profile.clone();
        let late = tokio::spawn(async move {
            let transport =
                QuicClientTransport::connect_with(late_client, address, "localhost", &late_profile)
                    .await
                    .expect("unkeyed connect");
            assert!(transport.attempted_early_data());
            transport
                .send(Bytes::from_static(UNKEYED))
                .await
                .expect("unkeyed send")
        });
        let unkeyed_connection = read_unkeyed_after_confirmation(&server).await;
        assert!(late.await.expect("unkeyed join").is_some());
        drop(unkeyed_connection);
        println!("witness disallowed: buffer waited for confirmation");
    }

    async fn read_unkeyed_after_confirmation(endpoint: &Endpoint) -> Connection {
        let incoming = endpoint.accept().await.expect("unkeyed incoming");
        let (connection, accepted) = incoming
            .accept()
            .expect("unkeyed accept")
            .into_0rtt()
            .expect("server early data");
        let connection_accept = connection.clone();
        let accept = connection_accept.accept_bi();
        tokio::pin!(accept);
        tokio::pin!(accepted);
        let mut confirmed = false;
        let (mut send, mut recv) = loop {
            tokio::select! {
                biased;
                result = &mut accepted, if !confirmed => {
                    let _ = result;
                    confirmed = true;
                }
                result = &mut accept => {
                    break result.expect("unkeyed stream");
                }
            }
        };
        assert!(confirmed);
        assert!(!recv.is_0rtt());
        let request = recv
            .read_to_end(json_rpc_core::MAX_MESSAGE_BYTES)
            .await
            .expect("unkeyed read");
        assert!(!crate::profile::early_document_allowed(&request));
        assert!(connection.close_reason().is_none());
        send.write_all(br#"{"jsonrpc":"4.0","result":true,"id":2}"#)
            .await
            .expect("unkeyed write");
        send.finish().expect("unkeyed finish");
        connection
    }
}
