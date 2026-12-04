//! Shared reader and writer for one ordered connection.
//!
//! `send` waits for the single document with the same id. `open_exchange`
//! returns the frame receiver before that document is read. Cancelling a call
//! stops delivery of that id and leaves the connection open.

use std::{
    collections::HashMap,
    future::Future,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use json_rpc_core::{MAX_MESSAGE_BYTES, RpcId};
use json_rpc_transport::{
    AdmittedSession, AssociationPermit, CancellationToken, ClientTransportFuture, ControlFuture,
    Egress, ExchangeFuture, FrameBoundary, JsonRpcProtocol, LineFraming, MessageFlow,
    RpcClientTransport, SHUTDOWN_DEADLINE, STREAM_BUFFER, SessionObserver, SessionProtocol,
    SessionSet, StreamFraming, TransportContext, TransportError, shutdown_listener, spawn_session,
};
use serde_json::Value;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
};

use crate::profile::{TcpProfile, TcpSocketEnd, apply_tcp_profile};

const CONTROL_PING: &[u8] = b"#json-rpc-control-ping";
const CONTROL_PONG: &[u8] = b"#json-rpc-control-pong";

/// One decoded frame from a connection buffer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decode {
    /// More bytes are required.
    Need,
    /// One JSON document, without its transport delimiter.
    Document(Vec<u8>),
    /// Transport ping. The payload is not a JSON-RPC document.
    Ping(Vec<u8>),
    /// Transport pong.
    Pong(Vec<u8>),
    /// The peer closed the framed session.
    Close,
}

/// Turns JSON documents into connection bytes and back.
pub trait ConnectionFraming: Clone + Send + Sync + 'static {
    /// # Errors
    ///
    /// Returns an error when `document` cannot be carried on this connection.
    fn encode_document(&self, document: &[u8]) -> Result<Vec<u8>, TransportError>;

    /// # Errors
    ///
    /// Returns an error when the ping frame cannot be encoded.
    fn encode_ping(&self) -> Result<Vec<u8>, TransportError>;

    /// # Errors
    ///
    /// Returns an error when `payload` is not a legal pong for this framing.
    fn encode_pong(&self, payload: &[u8]) -> Result<Vec<u8>, TransportError>;

    /// Bytes written when the writer finishes. An empty vector writes nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the close frame cannot be encoded.
    fn encode_close(&self) -> Result<Vec<u8>, TransportError>;

    /// Pulls one frame out of `buffer`, leaving any leftover bytes in place.
    ///
    /// # Errors
    ///
    /// Returns an error when the prefix cannot be a frame, or when it exceeds
    /// [`MAX_MESSAGE_BYTES`].
    fn decode(&self, buffer: &mut Vec<u8>) -> Result<Decode, TransportError>;
}

/// Newline documents. The newline is the delimiter from [`LineFraming`].
#[derive(Clone, Copy, Debug, Default)]
pub struct LineCodec;

impl ConnectionFraming for LineCodec {
    fn encode_document(&self, document: &[u8]) -> Result<Vec<u8>, TransportError> {
        let extra = usize::from(!document.ends_with(b"\n"));
        if document.len().saturating_add(extra) > MAX_MESSAGE_BYTES {
            return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
        }
        let mut encoded = document.to_vec();
        if extra == 1 {
            encoded.push(b'\n');
        }
        Ok(encoded)
    }

    fn encode_ping(&self) -> Result<Vec<u8>, TransportError> {
        let mut encoded = CONTROL_PING.to_vec();
        encoded.push(b'\n');
        Ok(encoded)
    }

    fn encode_pong(&self, _payload: &[u8]) -> Result<Vec<u8>, TransportError> {
        let mut encoded = CONTROL_PONG.to_vec();
        encoded.push(b'\n');
        Ok(encoded)
    }

    fn encode_close(&self) -> Result<Vec<u8>, TransportError> {
        Ok(Vec::new())
    }

    fn decode(&self, buffer: &mut Vec<u8>) -> Result<Decode, TransportError> {
        loop {
            match LineFraming.boundary(buffer).map_err(failed)? {
                FrameBoundary::Frame(size) => {
                    if size > MAX_MESSAGE_BYTES {
                        return Err(TransportError::new("frame exceeds MAX_MESSAGE_BYTES"));
                    }
                    let payload = take_frame(buffer, size);
                    let payload = trim_delimiter(&payload);
                    if payload.is_empty() {
                        continue;
                    }
                    if payload == CONTROL_PING {
                        return Ok(Decode::Ping(payload.to_vec()));
                    }
                    if payload == CONTROL_PONG {
                        return Ok(Decode::Pong(payload.to_vec()));
                    }
                    return Ok(Decode::Document(payload.to_vec()));
                }
                FrameBoundary::Line | FrameBoundary::Need(_) => {
                    if buffer.len() >= MAX_MESSAGE_BYTES {
                        return Err(TransportError::new("frame exceeds MAX_MESSAGE_BYTES"));
                    }
                    return Ok(Decode::Need);
                }
            }
        }
    }
}

/// Accepts a TCP socket and returns the byte stream the pump reads.
pub trait Handshake: Clone + Send + Sync + 'static {
    /// Stream after the handshake. Plain TCP returns the socket itself.
    type Io: AsyncRead + AsyncWrite + Unpin + Send + 'static;

    /// Prepare `stream` for the framed pump.
    fn handshake(
        &self,
        stream: TcpStream,
    ) -> impl Future<Output = std::io::Result<Self::Io>> + Send;
}

/// TCP after [`apply_tcp_profile`]. No extra handshake.
#[derive(Clone, Copy, Debug, Default)]
pub struct PlainTcp;

impl Handshake for PlainTcp {
    type Io = TcpStream;

    async fn handshake(&self, stream: TcpStream) -> std::io::Result<TcpStream> {
        apply_tcp_profile(
            &socket2::SockRef::from(&stream),
            &TcpProfile::default(),
            TcpSocketEnd::Established,
        )?;
        Ok(stream)
    }
}

/// A listener whose connections use `F`.
pub struct RunningTcp {
    local_addr: SocketAddr,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
    sessions: SessionSet,
    deadline: Duration,
}

impl RunningTcp {
    /// Address the listener is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// How long [`Self::shutdown`] waits before it aborts open connections.
    pub fn set_shutdown_deadline(&mut self, deadline: Duration) {
        self.deadline = deadline;
    }

    /// Stop accepting and wait until open connections finish their close.
    ///
    /// The wait is at most the deadline set on this listener, or five seconds.
    pub async fn shutdown(self) {
        let deadline = self.deadline;
        self.shutdown_within(deadline).await;
    }

    /// [`Self::shutdown`] with `deadline` instead of the stored one.
    pub async fn shutdown_within(mut self, deadline: Duration) {
        let stop = self.stop.clone();
        let task = self.task.take();
        let sessions = self.sessions.clone();
        shutdown_listener(stop, task, &sessions, deadline).await;
    }

    /// Hold `permit` on a task that never reads the stop token.
    ///
    /// [`Self::shutdown`] aborts that task. The permit drops with it.
    pub fn spawn_unpolled(&self, permit: AssociationPermit) {
        let handle = tokio::spawn(async move {
            let _permit = permit;
            std::future::pending::<()>().await;
        });
        self.sessions.track(&handle);
    }
}

impl Drop for RunningTcp {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Accept connections until [`RunningTcp::shutdown`].
///
/// `transport` is the name stored on [`TransportContext`], for example `"tcp"`.
/// [`JsonRpcProtocol::session_opened`] runs before the first frame.
///
/// # Errors
///
/// Returns the socket error when the listener has no local address.
pub fn serve_framed<P, F, H>(
    listener: TcpListener,
    protocol: Arc<P>,
    framing: F,
    handshake: H,
    transport: &'static str,
) -> std::io::Result<RunningTcp>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
    F: ConnectionFraming,
    H: Handshake,
{
    let local_addr = listener.local_addr()?;
    apply_tcp_profile(
        &socket2::SockRef::from(&listener),
        &TcpProfile::default(),
        TcpSocketEnd::Listener,
    )?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_loop(
            listener,
            protocol,
            framing,
            handshake,
            transport,
            task_stop,
            task_sessions,
        )
        .await;
    });
    Ok(RunningTcp {
        local_addr,
        stop,
        task: Some(task),
        sessions,
        deadline: SHUTDOWN_DEADLINE,
    })
}

type BatchWaiter = oneshot::Sender<Result<Option<Bytes>, TransportError>>;
type BatchSlot = std::sync::Mutex<Option<BatchWaiter>>;

/// One framed connection. The reader and the writer are separate tasks.
pub struct FramedClient<F> {
    framing: F,
    outgoing: mpsc::Sender<Vec<u8>>,
    pending: Arc<Mutex<HashMap<RpcId, Slot>>>,
    /// One in-flight JSON array that contains a request id.
    batch: Arc<BatchSlot>,
    pong: Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>>,
    observer: Arc<std::sync::Mutex<Option<SessionObserver>>>,
    stop: CancellationToken,
}

impl<F> Drop for FramedClient<F> {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl<F> FramedClient<F>
where
    F: ConnectionFraming,
{
    /// Start the reader and the writer on an already connected stream.
    pub fn spawn<R, W>(read: R, write: W, framing: F) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let stop = CancellationToken::new();
        let (outgoing, incoming) = mpsc::channel(STREAM_BUFFER);
        let pending = Arc::new(Mutex::new(HashMap::new()));
        let batch = Arc::new(BatchSlot::new(None));
        let pong = Arc::new(std::sync::Mutex::new(None));
        let observer = Arc::new(std::sync::Mutex::new(None));
        let reader_stop = stop.clone();
        let reader_pending = Arc::clone(&pending);
        let reader_batch = Arc::clone(&batch);
        let reader_pong = Arc::clone(&pong);
        let reader_observer = Arc::clone(&observer);
        let reader_outgoing = outgoing.clone();
        let reader_framing = framing.clone();
        tokio::spawn(async move {
            client_read_loop(
                read,
                reader_framing,
                reader_pending,
                reader_batch,
                reader_pong,
                reader_observer,
                reader_outgoing,
                reader_stop,
            )
            .await;
        });
        let writer_stop = stop.clone();
        let writer_framing = framing.clone();
        let (_notify, notify) = mpsc::channel(1);
        tokio::spawn(async move {
            write_loop(write, incoming, notify, writer_framing, writer_stop).await;
        });
        Self {
            framing,
            outgoing,
            pending,
            batch,
            pong,
            observer,
            stop,
        }
    }

    /// Objects without `id` are delivered here and nowhere else.
    ///
    /// A JSON array is a batch response. It is not delivered here.
    pub fn set_session_observer(&self, observer: SessionObserver) {
        let mut guard = match self.observer.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        *guard = Some(observer);
    }
}

impl<F> RpcClientTransport for FramedClient<F>
where
    F: ConnectionFraming,
{
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        let framing = self.framing.clone();
        let outgoing = self.outgoing.clone();
        let pending = Arc::clone(&self.pending);
        let batch = Arc::clone(&self.batch);
        Box::pin(async move {
            match classify_outbound(&message) {
                Outbound::Notify => {
                    enqueue(&framing, &outgoing, &message).await?;
                    Ok(None)
                }
                Outbound::Batch => {
                    let (tx, rx) = oneshot::channel();
                    {
                        let mut slot = lock_batch(&batch);
                        if slot.is_some() {
                            return Err(TransportError::new("a batch is already in flight"));
                        }
                        *slot = Some(tx);
                    }
                    let mut hold = BatchHold::arm(Arc::clone(&batch));
                    if let Err(error) = enqueue(&framing, &outgoing, &message).await {
                        return Err(error);
                    }
                    match rx.await {
                        Ok(result) => {
                            hold.disarm();
                            result
                        }
                        Err(_) => {
                            hold.disarm();
                            Err(TransportError::new("connection closed"))
                        }
                    }
                }
                Outbound::Call(id) => {
                    let (tx, rx) = oneshot::channel();
                    {
                        let mut slots = pending.lock().await;
                        if slots.contains_key(&id) {
                            return Err(TransportError::new("duplicate id"));
                        }
                        slots.insert(id.clone(), Slot::Unary(Some(tx)));
                    }
                    if let Err(error) = enqueue(&framing, &outgoing, &message).await {
                        pending.lock().await.remove(&id);
                        return Err(error);
                    }
                    match rx.await {
                        Ok(result) => result,
                        Err(_) => Err(TransportError::new("connection closed")),
                    }
                }
            }
        })
    }

    fn message_flow(&self) -> MessageFlow {
        MessageFlow::OrderedDuplex
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        FramedClient::set_session_observer(self, observer);
    }

    fn supports_transport_ping(&self) -> bool {
        true
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        let framing = self.framing.clone();
        let outgoing = self.outgoing.clone();
        let pong = Arc::clone(&self.pong);
        Box::pin(async move {
            let frame = framing.encode_ping()?;
            let (tx, rx) = oneshot::channel();
            {
                let mut guard = match pong.lock() {
                    Ok(guard) => guard,
                    Err(poison) => poison.into_inner(),
                };
                if guard.is_some() {
                    return Err(TransportError::new("transport ping is already waiting"));
                }
                *guard = Some(tx);
            }
            let _installed = PongGuard::arm(Arc::clone(&pong));
            if outgoing.send(frame).await.is_err() {
                return Err(TransportError::new("connection closed"));
            }
            match rx.await {
                Ok(()) => Ok(()),
                Err(_) => Err(TransportError::new("connection closed")),
            }
        })
    }

    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        let framing = self.framing.clone();
        let outgoing = self.outgoing.clone();
        let pending = Arc::clone(&self.pending);
        Box::pin(async move {
            let Some(id) = document_id(&message) else {
                return Err(TransportError::new("exchange has no id"));
            };
            let (tx, rx) = mpsc::channel(buffer.max(1));
            let watch_stop = CancellationToken::new();
            {
                let mut slots = pending.lock().await;
                if slots.contains_key(&id) {
                    return Err(TransportError::new("duplicate id"));
                }
                slots.insert(
                    id.clone(),
                    Slot::Frames {
                        tx,
                        cancel: cancel.clone(),
                        _watch: Watch {
                            token: watch_stop.clone(),
                        },
                    },
                );
            }
            let watch_pending = Arc::clone(&pending);
            let watch_id = id.clone();
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    _ = watch_stop.cancelled() => {}
                    _ = cancel.cancelled() => {
                        watch_pending.lock().await.remove(&watch_id);
                    }
                }
            });
            if let Err(error) = enqueue(&framing, &outgoing, &message).await {
                pending.lock().await.remove(&id);
                return Err(error);
            }
            Ok(rx)
        })
    }
}

enum Slot {
    Unary(Option<oneshot::Sender<Result<Option<Bytes>, TransportError>>>),
    Frames {
        tx: mpsc::Sender<Result<Bytes, TransportError>>,
        cancel: CancellationToken,
        /// Dropping the slot cancels the task that waits on the call token.
        _watch: Watch,
    },
}

struct Watch {
    token: CancellationToken,
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.token.cancel();
    }
}

enum Taken {
    Missing,
    Drop,
    Unary(Option<oneshot::Sender<Result<Option<Bytes>, TransportError>>>),
    Frames(mpsc::Sender<Result<Bytes, TransportError>>),
}

async fn accept_loop<P, F, H>(
    listener: TcpListener,
    protocol: Arc<P>,
    framing: F,
    handshake: H,
    transport: &'static str,
    stop: CancellationToken,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
    F: ConnectionFraming,
    H: Handshake,
{
    let connections = AtomicU64::new(1);
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let accepted = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let Ok((stream, _)) = accepted else {
            break;
        };
        let protocol = Arc::clone(&protocol);
        let framing = framing.clone();
        let handshake = handshake.clone();
        let stop = stop.clone();
        let id = connections.fetch_add(1, Ordering::Relaxed);
        tasks.push(spawn_session(&sessions, async move {
            let Ok(io) = handshake.handshake(stream).await else {
                return;
            };
            let (read, write) = tokio::io::split(io);
            let context = TransportContext {
                transport: transport.to_owned(),
                connection_id: format!("{transport}-{id}"),
            };
            drive_connection(read, write, framing, protocol, context, stop).await;
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}

/// Run the framed pump on a stream that is already open.
///
/// [`serve_framed`] accepts the TCP socket itself. An RFC 6455 carrier calls
/// this after `axum` or `tokio-tungstenite` has finished the handshake, so
/// the same reader and writer demux the JSON documents.
pub async fn drive_framed<R, W, F, P>(
    read: R,
    write: W,
    framing: F,
    protocol: Arc<P>,
    context: TransportContext,
    parent: CancellationToken,
) where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
    F: ConnectionFraming,
    P: SessionProtocol + JsonRpcProtocol,
{
    drive_connection(read, write, framing, protocol, context, parent).await;
}

async fn drive_connection<R, W, F, P>(
    read: R,
    write: W,
    framing: F,
    protocol: Arc<P>,
    context: TransportContext,
    parent: CancellationToken,
) where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
    F: ConnectionFraming,
    P: SessionProtocol + JsonRpcProtocol,
{
    let Some(_admitted) = AdmittedSession::open(Arc::clone(&protocol), context.clone()) else {
        return;
    };
    let (notify_tx, notify_rx) = mpsc::channel(STREAM_BUFFER);
    protocol.bind_notify(&context, notify_tx);
    let local = CancellationToken::new();
    let (outgoing, incoming) = mpsc::channel(STREAM_BUFFER);
    let writer_framing = framing.clone();
    let writer_stop = local.clone();
    let writer = tokio::spawn(async move {
        write_loop(write, incoming, notify_rx, writer_framing, writer_stop).await;
    });
    let mut writer = AbortOnDrop(writer);
    server_read_loop(
        read,
        framing,
        Arc::clone(&protocol),
        context,
        outgoing,
        local.clone(),
        parent,
    )
    .await;
    local.cancel();
    let _ = (&mut writer.0).await;
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn server_read_loop<R, F, P>(
    mut read: R,
    framing: F,
    protocol: Arc<P>,
    context: TransportContext,
    outgoing: mpsc::Sender<Vec<u8>>,
    local: CancellationToken,
    parent: CancellationToken,
) where
    R: AsyncRead + Unpin,
    F: ConnectionFraming,
    P: SessionProtocol + 'static,
{
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let proceed = async {
            loop {
                match framing.decode(&mut buffer) {
                    Ok(Decode::Need) => return true,
                    Ok(decoded) => {
                        if !dispatch_server(decoded, &framing, &protocol, &context, &outgoing).await
                        {
                            return false;
                        }
                    }
                    Err(_) => return false,
                }
            }
        };
        if !proceed.await {
            break;
        }
        let read = tokio::select! {
            biased;
            _ = parent.cancelled() => None,
            _ = local.cancelled() => None,
            n = read.read(&mut chunk) => n.ok(),
        };
        match read {
            Some(0) | None => break,
            Some(n) => buffer.extend_from_slice(&chunk[..n]),
        }
    }
}

async fn dispatch_server<F, P>(
    decoded: Decode,
    framing: &F,
    protocol: &Arc<P>,
    context: &TransportContext,
    outgoing: &mpsc::Sender<Vec<u8>>,
) -> bool
where
    F: ConnectionFraming,
    P: SessionProtocol + 'static,
{
    match decoded {
        Decode::Need | Decode::Pong(_) => true,
        Decode::Close => false,
        Decode::Ping(payload) => match framing.encode_pong(&payload) {
            Ok(frame) => outgoing.send(frame).await.is_ok(),
            Err(_) => false,
        },
        Decode::Document(document) => {
            let protocol = Arc::clone(protocol);
            let context = context.clone();
            let outgoing = outgoing.clone();
            let framing = framing.clone();
            tokio::spawn(async move {
                drive_request(protocol, document, context, outgoing, framing).await;
            });
            true
        }
    }
}

async fn drive_request<P, F>(
    protocol: Arc<P>,
    request: Vec<u8>,
    context: TransportContext,
    outgoing: mpsc::Sender<Vec<u8>>,
    framing: F,
) where
    P: SessionProtocol,
    F: ConnectionFraming,
{
    let (egress, mut frames) = Egress::channel(STREAM_BUFFER);
    let handling = protocol.on_message(&request, &egress, &context);
    tokio::pin!(handling);
    // `handling` borrows `egress`. A failed write cancels that token and still
    // drains frames until `on_message` returns, so the stream permit drops.
    let mut frames_open = true;
    let mut peer_gone = false;
    loop {
        tokio::select! {
            biased;
            frame = frames.recv(), if frames_open => {
                match frame {
                    Some(frame) => {
                        if !peer_gone && !forward_frame(&framing, &outgoing, &frame).await {
                            peer_gone = true;
                            egress.cancel();
                        }
                    }
                    None => frames_open = false,
                }
            }
            result = &mut handling => {
                while let Ok(frame) = frames.try_recv() {
                    if peer_gone {
                        continue;
                    }
                    if !forward_frame(&framing, &outgoing, &frame).await {
                        peer_gone = true;
                        egress.cancel();
                    }
                }
                if !peer_gone && let Ok(Some(body)) = result
                    && !forward_frame(&framing, &outgoing, &body).await
                {
                    egress.cancel();
                }
                break;
            }
        }
    }
}

async fn forward_frame<F>(framing: &F, outgoing: &mpsc::Sender<Vec<u8>>, frame: &[u8]) -> bool
where
    F: ConnectionFraming,
{
    match framing.encode_document(frame) {
        Ok(encoded) => outgoing.send(encoded).await.is_ok(),
        Err(_) => false,
    }
}

async fn client_read_loop<R, F>(
    mut read: R,
    framing: F,
    pending: Arc<Mutex<HashMap<RpcId, Slot>>>,
    batch: Arc<BatchSlot>,
    pong: Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>>,
    observer: Arc<std::sync::Mutex<Option<SessionObserver>>>,
    outgoing: mpsc::Sender<Vec<u8>>,
    stop: CancellationToken,
) where
    R: AsyncRead + Unpin,
    F: ConnectionFraming,
{
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let proceed = async {
            loop {
                match framing.decode(&mut buffer) {
                    Ok(Decode::Need) => return true,
                    Ok(decoded) => {
                        if !dispatch_client(
                            decoded,
                            &framing,
                            &pending,
                            &batch,
                            &pong,
                            &observer,
                            &outgoing,
                        )
                        .await
                        {
                            return false;
                        }
                    }
                    Err(_) => return false,
                }
            }
        };
        if !proceed.await {
            break;
        }
        let read = tokio::select! {
            biased;
            _ = stop.cancelled() => None,
            n = read.read(&mut chunk) => n.ok(),
        };
        match read {
            Some(0) | None => break,
            Some(n) => buffer.extend_from_slice(&chunk[..n]),
        }
    }
    fail_all(&pending, &batch).await;
    clear_pong(&pong);
    stop.cancel();
}

async fn dispatch_client<F>(
    decoded: Decode,
    framing: &F,
    pending: &Mutex<HashMap<RpcId, Slot>>,
    batch: &BatchSlot,
    pong: &std::sync::Mutex<Option<oneshot::Sender<()>>>,
    observer: &std::sync::Mutex<Option<SessionObserver>>,
    outgoing: &mpsc::Sender<Vec<u8>>,
) -> bool
where
    F: ConnectionFraming,
{
    match decoded {
        Decode::Need => true,
        Decode::Pong(_) => {
            if let Some(sender) = clear_pong(pong) {
                let _ = sender.send(());
            }
            true
        }
        Decode::Close => false,
        Decode::Ping(payload) => match framing.encode_pong(&payload) {
            Ok(frame) => outgoing.send(frame).await.is_ok(),
            Err(_) => false,
        },
        Decode::Document(document) => {
            route_document(document, pending, batch, observer).await;
            true
        }
    }
}

async fn route_document(
    document: Vec<u8>,
    pending: &Mutex<HashMap<RpcId, Slot>>,
    batch: &BatchSlot,
    observer: &std::sync::Mutex<Option<SessionObserver>>,
) {
    match classify_incoming(&document) {
        Incoming::BatchDocument => {
            if let Some(tx) = take_batch(batch) {
                let _ = tx.send(Ok(Some(Bytes::from(document))));
            }
            return;
        }
        Incoming::Notify => {
            let call = match observer.lock() {
                Ok(guard) => guard.clone(),
                Err(poison) => poison.into_inner().clone(),
            };
            if let Some(call) = call {
                call.observe(Bytes::from(document)).await;
            }
            return;
        }
        Incoming::Call(id) => {
            deliver_call(document, id, pending).await;
        }
    }
}

async fn deliver_call(document: Vec<u8>, id: RpcId, pending: &Mutex<HashMap<RpcId, Slot>>) {
    let terminal = is_terminal(&document);
    let mut slots = pending.lock().await;
    let taken = match slots.get_mut(&id) {
        None => Taken::Missing,
        Some(Slot::Unary(tx)) => Taken::Unary(tx.take()),
        Some(Slot::Frames { cancel, .. }) if cancel.is_cancelled() => Taken::Drop,
        Some(Slot::Frames { tx, .. }) => Taken::Frames(tx.clone()),
    };
    if matches!(taken, Taken::Drop | Taken::Unary(_)) {
        slots.remove(&id);
    }
    drop(slots);
    match taken {
        Taken::Unary(Some(tx)) => {
            let _ = tx.send(Ok(Some(Bytes::from(document))));
        }
        Taken::Frames(tx) => {
            let failed = tx.send(Ok(Bytes::from(document))).await.is_err();
            if failed || terminal {
                pending.lock().await.remove(&id);
            }
        }
        Taken::Missing | Taken::Drop | Taken::Unary(None) => {}
    }
}

async fn fail_all(pending: &Mutex<HashMap<RpcId, Slot>>, batch: &BatchSlot) {
    let mut slots = pending.lock().await;
    let error = TransportError::new("connection closed");
    for (_, slot) in slots.drain() {
        match slot {
            Slot::Unary(Some(tx)) => {
                let _ = tx.send(Err(error.clone()));
            }
            Slot::Frames { tx, .. } => {
                let _ = tx.try_send(Err(error.clone()));
            }
            Slot::Unary(None) => {}
        }
    }
    drop(slots);
    if let Some(tx) = take_batch(batch) {
        let _ = tx.send(Err(error));
    }
}

async fn write_loop<W, F>(
    mut write: W,
    mut incoming: mpsc::Receiver<Vec<u8>>,
    mut notify: mpsc::Receiver<Vec<u8>>,
    framing: F,
    stop: CancellationToken,
) where
    W: AsyncWrite + Unpin,
    F: ConnectionFraming,
{
    let mut notify_open = true;
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            frame = incoming.recv() => {
                let Some(frame) = frame else {
                    break;
                };
                if write.write_all(&frame).await.is_err() {
                    break;
                }
            }
            document = notify.recv(), if notify_open => {
                let Some(document) = document else {
                    notify_open = false;
                    continue;
                };
                let Ok(frame) = framing.encode_document(&document) else {
                    break;
                };
                if write.write_all(&frame).await.is_err() {
                    break;
                }
            }
        }
    }
    stop.cancel();
    if let Ok(frame) = framing.encode_close()
        && !frame.is_empty()
    {
        let _ = write.write_all(&frame).await;
    }
    let _ = write.shutdown().await;
}

async fn enqueue<F>(
    framing: &F,
    outgoing: &mpsc::Sender<Vec<u8>>,
    document: &[u8],
) -> Result<(), TransportError>
where
    F: ConnectionFraming,
{
    let encoded = framing.encode_document(document)?;
    outgoing
        .send(encoded)
        .await
        .map_err(|_| TransportError::new("connection closed"))
}

enum Incoming {
    BatchDocument,
    Call(RpcId),
    Notify,
}

enum Outbound {
    Batch,
    Call(RpcId),
    Notify,
}

fn classify_incoming(bytes: &[u8]) -> Incoming {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Incoming::Notify;
    };
    if value.is_array() {
        return Incoming::BatchDocument;
    }
    if let Some(id) = value.get("id") {
        if id.is_null() {
            return Incoming::BatchDocument;
        }
        if let Ok(id) = serde_json::from_value(id.clone()) {
            return Incoming::Call(id);
        }
        return Incoming::Notify;
    }
    if let Some(id) = value.pointer("/stream/id")
        && !id.is_null()
        && let Ok(id) = serde_json::from_value(id.clone())
    {
        return Incoming::Call(id);
    }
    Incoming::Notify
}

fn classify_outbound(bytes: &[u8]) -> Outbound {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Outbound::Notify;
    };
    if let Some(items) = value.as_array() {
        if items.iter().any(|item| item.get("id").is_some()) {
            return Outbound::Batch;
        }
        return Outbound::Notify;
    }
    match classify_incoming(bytes) {
        Incoming::Call(id) => Outbound::Call(id),
        Incoming::BatchDocument | Incoming::Notify => Outbound::Notify,
    }
}

fn lock_batch(slot: &BatchSlot) -> std::sync::MutexGuard<'_, Option<BatchWaiter>> {
    match slot.lock() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    }
}

fn take_batch(slot: &BatchSlot) -> Option<BatchWaiter> {
    lock_batch(slot).take()
}

struct BatchHold {
    slot: Arc<BatchSlot>,
    armed: bool,
}

impl BatchHold {
    fn arm(slot: Arc<BatchSlot>) -> Self {
        Self { slot, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for BatchHold {
    fn drop(&mut self) {
        if self.armed {
            take_batch(&self.slot);
        }
    }
}

fn document_id(bytes: &[u8]) -> Option<RpcId> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let id = value.get("id").or_else(|| value.get("stream")?.get("id"))?;
    serde_json::from_value(id.clone()).ok()
}

fn is_terminal(bytes: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    value.get("result").is_some() || value.get("error").is_some()
}

fn take_frame(buffer: &mut Vec<u8>, size: usize) -> Vec<u8> {
    let rest = buffer.split_off(size);
    std::mem::replace(buffer, rest)
}

fn trim_delimiter(frame: &[u8]) -> &[u8] {
    let mut end = frame.len();
    if frame.last() == Some(&b'\n') {
        end -= 1;
    }
    if end > 0 && frame[end - 1] == b'\r' {
        end -= 1;
    }
    &frame[..end]
}

fn clear_pong(pong: &std::sync::Mutex<Option<oneshot::Sender<()>>>) -> Option<oneshot::Sender<()>> {
    match pong.lock() {
        Ok(mut guard) => guard.take(),
        Err(poison) => poison.into_inner().take(),
    }
}

/// Drops a ping waiter when `transport_ping` ends before a pong arrives.
struct PongGuard {
    slot: Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>>,
}

impl PongGuard {
    fn arm(slot: Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>>) -> Self {
        Self { slot }
    }
}

impl Drop for PongGuard {
    fn drop(&mut self) {
        clear_pong(&self.slot);
    }
}

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_codec_splits_documents_and_skips_empty_lines() {
        let codec = LineCodec;
        let mut buffer = b"\n{\"a\":1}\r\n#json-rpc-control-ping\n".to_vec();
        assert_eq!(
            codec.decode(&mut buffer).unwrap(),
            Decode::Document(br#"{"a":1}"#.to_vec())
        );
        assert_eq!(
            codec.decode(&mut buffer).unwrap(),
            Decode::Ping(b"#json-rpc-control-ping".to_vec())
        );
        assert_eq!(codec.decode(&mut buffer).unwrap(), Decode::Need);
        assert_eq!(
            codec.encode_document(br#"{"a":1}"#).unwrap(),
            b"{\"a\":1}\n"
        );
        assert_eq!(
            codec.encode_document(b"{\"a\":1}\n").unwrap(),
            b"{\"a\":1}\n"
        );
        assert_eq!(codec.encode_pong(b"").unwrap(), b"#json-rpc-control-pong\n");
        assert_eq!(codec.encode_ping().unwrap(), b"#json-rpc-control-ping\n");
        assert!(codec.encode_close().unwrap().is_empty());
    }

    #[test]
    fn ids_follow_the_top_level_or_the_stream_object() {
        let chunk = br#"{"jsonrpc":"4.0","stream":{"id":1,"seq":0,"data":"a"}}"#;
        assert_eq!(document_id(chunk), Some(RpcId::number(1)));
        assert!(!is_terminal(chunk));
        let end = br#"{"jsonrpc":"4.0","stream":{"id":1,"seq":1},"result":"z"}"#;
        assert_eq!(document_id(end), Some(RpcId::number(1)));
        assert!(is_terminal(end));
        let success = br#"{"jsonrpc":"2.0","result":1,"id":7}"#;
        assert_eq!(document_id(success), Some(RpcId::number(7)));
        assert!(is_terminal(success));
    }

    #[tokio::test]
    async fn an_oversized_notification_stops_the_writer() {
        use tokio::io::AsyncReadExt;

        let fit = br#"{"jsonrpc":"2.0","method":"tick","params":{"n":1}}"#.to_vec();
        let later = br#"{"jsonrpc":"2.0","method":"tick","params":{"n":2}}"#.to_vec();
        let huge = vec![b'{'; MAX_MESSAGE_BYTES];
        assert!(LineCodec.encode_document(&fit).is_ok());
        assert!(LineCodec.encode_document(&later).is_ok());
        assert!(LineCodec.encode_document(&huge).is_err());
        let (incoming_tx, incoming_rx) = mpsc::channel(1);
        let (notify_tx, notify_rx) = mpsc::channel(4);
        notify_tx.send(fit.clone()).await.unwrap();
        notify_tx.send(huge).await.unwrap();
        notify_tx.send(later).await.unwrap();
        let (client, mut server) = tokio::io::duplex(8 * 1024);
        let task = tokio::spawn(write_loop(
            client,
            incoming_rx,
            notify_rx,
            LineCodec,
            CancellationToken::new(),
        ));
        let mut buf = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(2), server.read_to_end(&mut buf))
            .await
            .expect("writer stayed open")
            .expect("read");
        task.await.expect("writer");
        let mut expected = fit;
        expected.push(b'\n');
        assert_eq!(read, expected.len());
        assert_eq!(buf, expected);
        drop(incoming_tx);
        drop(notify_tx);
    }

    fn observer_log() -> (
        std::sync::Mutex<Option<SessionObserver>>,
        Arc<std::sync::Mutex<Vec<Bytes>>>,
    ) {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let observer = std::sync::Mutex::new(Some(SessionObserver::new(move |bytes| {
            let log = Arc::clone(&log);
            async move {
                log.lock().expect("log").push(bytes);
            }
        })));
        (observer, seen)
    }

    #[tokio::test]
    async fn an_array_fills_the_batch_slot_and_skips_the_observer() {
        let pending = Mutex::new(HashMap::new());
        let batch = BatchSlot::new(None);
        let (tx, rx) = oneshot::channel();
        *lock_batch(&batch) = Some(tx);
        let (observer, seen) = observer_log();
        let array = br#"[{"jsonrpc":"2.0","result":"a","id":1}]"#.to_vec();
        route_document(array.clone(), &pending, &batch, &observer).await;
        let got = rx.await.unwrap().unwrap().unwrap();
        assert_eq!(got.as_ref(), array.as_slice());
        assert!(seen.lock().expect("log").is_empty());
    }

    #[tokio::test]
    async fn an_array_without_a_slot_is_not_observed() {
        let pending = Mutex::new(HashMap::new());
        let batch = BatchSlot::new(None);
        let (observer, seen) = observer_log();
        route_document(
            br#"[{"jsonrpc":"2.0","result":"a","id":1}]"#.to_vec(),
            &pending,
            &batch,
            &observer,
        )
        .await;
        assert!(seen.lock().expect("log").is_empty());
    }

    #[tokio::test]
    async fn null_id_goes_to_the_batch_slot_and_not_the_unary_slot() {
        let pending = Mutex::new(HashMap::new());
        let (unary_tx, mut unary_rx) = oneshot::channel();
        pending
            .lock()
            .await
            .insert(RpcId::Null, Slot::Unary(Some(unary_tx)));
        let batch = BatchSlot::new(None);
        let (tx, rx) = oneshot::channel();
        *lock_batch(&batch) = Some(tx);
        let (observer, seen) = observer_log();
        let document = br#"{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid Request"},"id":null}"#.to_vec();
        route_document(document.clone(), &pending, &batch, &observer).await;
        let got = rx.await.unwrap().unwrap().unwrap();
        assert_eq!(got.as_ref(), document.as_slice());
        assert!(unary_rx.try_recv().is_err());
        assert!(pending.lock().await.contains_key(&RpcId::Null));
        assert!(seen.lock().expect("log").is_empty());
    }

    #[tokio::test]
    async fn an_object_without_id_still_reaches_the_observer() {
        let pending = Mutex::new(HashMap::new());
        let batch = BatchSlot::new(None);
        let (observer, seen) = observer_log();
        let document = br#"{"jsonrpc":"2.0","method":"note"}"#.to_vec();
        route_document(document.clone(), &pending, &batch, &observer).await;
        let logged = seen.lock().expect("log").clone();
        assert_eq!(logged.len(), 1);
        assert_eq!(logged[0].as_ref(), document.as_slice());
    }

    #[tokio::test]
    async fn an_object_with_an_id_still_completes_its_unary_slot() {
        let pending = Mutex::new(HashMap::new());
        let (tx, rx) = oneshot::channel();
        pending
            .lock()
            .await
            .insert(RpcId::number(4), Slot::Unary(Some(tx)));
        let batch = BatchSlot::new(None);
        let (observer, seen) = observer_log();
        let document = br#"{"jsonrpc":"2.0","result":"one","id":4}"#.to_vec();
        route_document(document.clone(), &pending, &batch, &observer).await;
        let got = rx.await.unwrap().unwrap().unwrap();
        assert_eq!(got.as_ref(), document.as_slice());
        assert!(seen.lock().expect("log").is_empty());
    }

    #[tokio::test]
    async fn a_second_array_does_not_reach_the_socket() {
        let (client, mut server) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(client);
        let framed = FramedClient::spawn(read, write, LineCodec);
        let first = br#"[{"jsonrpc":"2.0","method":"a","id":1}]"#;
        let second = br#"[{"jsonrpc":"2.0","method":"b","id":2}]"#;
        let note = br#"[{"jsonrpc":"2.0","method":"note"}]"#;
        let sending = framed.send(Bytes::copy_from_slice(first));
        tokio::pin!(sending);
        let mut buf = vec![0_u8; 512];
        let n = tokio::select! {
            result = &mut sending => panic!("first batch finished: {result:?}"),
            n = server.read(&mut buf) => n.expect("read"),
        };
        assert!(buf[..n].windows(first.len()).any(|window| window == first));
        let error = framed
            .send(Bytes::copy_from_slice(second))
            .await
            .expect_err("second batch");
        assert_eq!(error.to_string(), "a batch is already in flight");
        let noted = framed
            .send(Bytes::copy_from_slice(note))
            .await
            .expect("notification array");
        assert!(noted.is_none());
        let mut more = vec![0_u8; 512];
        let n = tokio::time::timeout(Duration::from_secs(2), server.read(&mut more))
            .await
            .expect("note")
            .expect("read");
        let written = &more[..n];
        assert!(written.windows(note.len()).any(|window| window == note));
        assert!(!written.windows(second.len()).any(|window| window == second));
    }
}
