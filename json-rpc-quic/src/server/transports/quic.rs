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
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    Egress, JsonRpcProtocol, RuntimeMetrics, STREAM_BUFFER, SessionProtocol, TransportContext,
};
use quinn::{Connection, Endpoint, SendStream, VarInt};
use serde_json::Value;
use tokio::{
    sync::{broadcast, mpsc},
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
    task: JoinHandle<()>,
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

    /// Stop accepting, close connections with code 0, and wait until the task ends.
    pub async fn shutdown(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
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
/// `zero_rtt` follows [`crate::QuicProfile::zero_rtt`]. When it is set, the
/// listener accepts through early data and runs the handler only after the
/// handshake is confirmed. When it is clear, the listener waits for the
/// handshake without that path.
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
    let listener = Listener {
        metrics: Arc::clone(&metrics),
        resets: reset_tx,
        push: push.clone(),
        connections: Arc::new(AtomicU64::new(1)),
        ingress,
    };
    let task = tokio::spawn(async move {
        accept_loop(endpoint, protocol, task_shutdown, listener, zero_rtt).await;
    });
    Ok(RunningQuic {
        local_addr,
        shutdown,
        task,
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
    loop {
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
        tokio::spawn(async move {
            let Ok(connecting) = incoming.accept() else {
                return;
            };
            let connection = if zero_rtt {
                match connecting.into_0rtt() {
                    Ok((connection, accepted)) => {
                        // The server future completes when the handshake is
                        // confirmed. Its bool does not say whether the peer's
                        // early data was kept. Streams opened before this point
                        // stay out of the handler.
                        let _ = accepted.await;
                        connection
                    }
                    Err(connecting) => match connecting.await {
                        Ok(connection) => connection,
                        Err(_) => return,
                    },
                }
            } else {
                match connecting.await {
                    Ok(connection) => connection,
                    Err(_) => return,
                }
            };
            serve_connection(connection, protocol, shutdown, push, bound).await;
        });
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
    protocol.session_opened(&context);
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
                tokio::spawn(async move {
                    drive_exchange(send, recv, protocol, context, metrics, resets).await;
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
    protocol.session_closed(&context);
    connection.close(VarInt::from_u32(QUIC_NO_ERROR), b"server shutdown");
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
    mut recv: quinn::RecvStream,
    protocol: Arc<P>,
    context: TransportContext,
    metrics: Arc<RuntimeMetrics>,
    resets: mpsc::Sender<u32>,
) where
    P: SessionProtocol + JsonRpcProtocol,
{
    let Ok(request) = recv.read_to_end(MAX_MESSAGE_BYTES).await else {
        return;
    };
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
