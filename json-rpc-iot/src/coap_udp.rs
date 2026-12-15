//! CoAP over UDP.
//!
//! Observe, Uri-Path, Content-Format, Block1, Block2, Echo, and Request-Tag
//! sit on the CoAP header. Echo is one value for the whole socket: the first
//! frame of a Content response carries it while it is set, and a later Block2
//! frame of that response does not. An OSCORE socket also generates one inner
//! Echo and places those bytes in the first plaintext. A plaintext Echo is
//! accepted only when it is that value. A second unprotected request from
//! the same peer that reuses a token is dropped. Chunks of one Block1, and a live observation's
//! register or cancel, keep the token. Request-Tag stays inside one token's
//! Block1 assembly and is not a second key. A unary call is one confirmable
//! POST and one piggybacked Content (or an empty acknowledgement). A body that
//! does not fit in 1152 bytes is split into Block1 or Block2 and joined before
//! the dispatcher sees it. A stream keeps that POST's token. The first frame
//! may ride the POST acknowledgement. Each later frame is a confirmable
//! message with the same token and a larger message id. Observe is option 6.
//! A confirmable POST with value 0 registers that non-empty token for the
//! peer. The Content acknowledgement carries Observe, and each later frame of
//! that registration carries the same value. Later notifications of
//! an active token reuse it, one Observe value across every Block2 frame.
//! Value 1 removes that token. An OSCORE registration is accepted only when
//! inner and outer Observe are both 0, and a cancellation only when both are
//! 1. That request uses outer code 0.05. Its Observe response uses outer code
//! 2.05. A response without Observe stays 2.04. Any other Observe combination
//! is dropped before the handler. An OSCORE notice leaves inner Observe empty,
//! spends a new Partial IV, and puts that number in outer Observe. After the
//! last registration is gone, the next document is not sent. A peer that never registered still gets a new token
//! and no Observe option. The client keeps one 24-bit reorder buffer per
//! token. A notice at most `2^23 - 1` ahead waits for the missing number.
//! A notice older than that window is dropped. A loss past the window releases
//! the stored notices and does not wait forever. One body is one JSON document.
//! A confirmable packet follows RFC 7252 §4.8: the first timeout is drawn from
//! 2 s to 3 s and then
//! doubles, and
//! the fourth retransmission is the last. The listener answers a repeated
//! message id from the same peer out of an exchange-lifetime cache (247 s
//! on those constants) and does not call the dispatcher again. Another peer
//! with that message id is a new exchange. An empty ping accepts an empty
//! acknowledgement or an empty Reset. The listener does not send Reset.
//! Proxy-Uri is option 35 and Proxy-Scheme is option 39. A value of length 0
//! stays `CoAP option truncated` and is not code 5.05. Without one
//! `127.0.0.1` upstream, a confirmable packet that carries either option is
//! an acknowledgement `0xA5` with the same message id and token and an empty
//! body. The handler is not called. One upstream is one POST that carries
//! neither option. `ws-coap` removes one `WSU2` document before that POST
//! and puts one frame around the upstream body. Code 5.05 stays an empty
//! body. A packet without those options stays on the local handler. The
//! OSCORE listener does not read
//! `JSON_RPC_COAP_PROXY_UPSTREAM` and does not forward. One NON POST sent to
//! an IPv4 group reaches every socket that joined that group on the same
//! port. Each handler runs once. The socket does not answer, so the request
//! is not retransmitted and no confirmable packet is sent into the group. A
//! socket that did not join still drops NON.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU16, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    AssociationPermit, CancellationToken, ClientTransportFuture, ControlFuture, Egress,
    ExchangeFuture, JsonRpcProtocol, MessageFlow, RpcClientTransport, SHUTDOWN_DEADLINE,
    STREAM_BUFFER, SessionObserver, SessionProtocol, SessionSet, TransportContext, TransportError,
    shutdown_listener,
};
use tokio::{
    net::UdpSocket,
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};

use crate::coap::{
    AssemblyKey, Block, BlockAssembly, CODE_CHANGED, CODE_CONTENT, CODE_EMPTY, CODE_POST,
    ECHO_MAX_LEN, ECHO_MIN_LEN, MAX_PACKET, OscoreOption, OscoreRequest, Packet, TYPE_ACK, TYPE_CON,
    TYPE_NON, TYPE_RST, WireOptions, assembly_key, class_e_plaintext, decode, decode_plaintext,
    encode, encode_with, set_response_size, size1_matches, split_body,
};
pub use crate::oscore::OscoreContext;
use crate::wsu2::{self, Frame};

const ACK_TIMEOUT: Duration = Duration::from_secs(2);
/// RFC 7252 5.05 Proxying Not Supported.
const CODE_PROXYING_NOT_SUPPORTED: u8 = 0xA5;
const MAX_RETRANSMIT: u32 = 4;
const MAX_LATENCY: Duration = Duration::from_secs(100);
const DRAW_SCALE: u16 = 1000;
const CACHE_CAP: usize = 4096;
const INBOX_CAP: usize = 64;
const OBSERVE_REGISTER: u32 = 0;
const OBSERVE_CANCEL: u32 = 1;
/// Outer code of an OSCORE Observe request. RFC 8613 §4.1.3.5: 0.05 FETCH.
const CODE_FETCH: u8 = 5;
/// RFC 7641 sequence numbers are 24 bits.
const OBSERVE_MASK: u32 = 0x00FF_FFFF;
/// Forward window of RFC 1982 with `SERIAL_BITS = 24`: `2^23 - 1`.
const OBSERVE_WINDOW: u32 = 0x007F_FFFF;

struct Inner {
    socket: Arc<UdpSocket>,
    state: Arc<Mutex<DemuxState>>,
    demux: JoinHandle<()>,
    next_id: AtomicU16,
    wsu2: bool,
}

/// CoAP client. A stream keeps one token across its frames.
pub struct CoapClientTransport {
    inner: Inner,
}

/// A running CoAP listener.
pub struct RunningCoap {
    local_addr: SocketAddr,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
    sessions: SessionSet,
    deadline: Duration,
    echo: Arc<Mutex<EchoSlot>>,
}

/// One Echo value for the whole socket, plus the freshness of the last POST.
///
/// `fresh` stays empty until the first decoded POST. The issued bytes are not
/// written to a log.
#[derive(Default)]
pub(crate) struct EchoSlot {
    issued: Option<Vec<u8>>,
    fresh: Option<bool>,
    /// Bytes this OSCORE socket generated. `serve_coap` leaves this empty.
    inner: Option<Vec<u8>>,
}

impl RunningCoap {
    /// Address the socket is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// How long [`Self::shutdown`] waits before it aborts the read loop.
    pub fn set_shutdown_deadline(&mut self, deadline: Duration) {
        self.deadline = deadline;
    }

    /// Stop the read loop and wait until it finishes.
    ///
    /// The wait is at most the deadline set on this listener, or five seconds.
    pub async fn shutdown(self) {
        let deadline = self.deadline;
        self.shutdown_within(deadline).await;
    }

    /// Install the Echo bytes for this socket.
    ///
    /// The length must be 1 to 40. Any other length leaves the current bytes
    /// in place and returns an error. A later call replaces the previous
    /// bytes. The value is not written to a log.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when `bytes` is shorter than 1 or longer
    /// than 40.
    pub fn issue_echo(&self, bytes: &[u8]) -> Result<(), TransportError> {
        if !(ECHO_MIN_LEN..=ECHO_MAX_LEN).contains(&bytes.len()) {
            return Err(TransportError::new("CoAP Echo must be 1 to 40 bytes"));
        }
        let mut slot = self.echo.lock().unwrap_or_else(|error| error.into_inner());
        slot.issued = Some(bytes.to_vec());
        Ok(())
    }

    /// Freshness of the last decoded POST on this socket.
    ///
    /// `None` before that POST. `Some(true)` when its Echo bytes were the
    /// ones this socket had issued. Any other POST is `Some(false)`.
    pub fn echo_matched(&self) -> Option<bool> {
        let slot = self.echo.lock().unwrap_or_else(|error| error.into_inner());
        slot.fresh
    }

    pub(crate) fn from_parts(
        local_addr: SocketAddr,
        stop: CancellationToken,
        task: JoinHandle<()>,
        echo: Arc<Mutex<EchoSlot>>,
    ) -> Self {
        Self {
            local_addr,
            stop,
            task: Some(task),
            sessions: SessionSet::new(),
            deadline: SHUTDOWN_DEADLINE,
            echo,
        }
    }

    /// [`Self::shutdown`] with `deadline` instead of the stored one.
    pub async fn shutdown_within(mut self, deadline: Duration) {
        let stop = self.stop.clone();
        let task = self.task.take();
        let sessions = self.sessions.clone();
        shutdown_listener(stop, task, &sessions, deadline).await;
    }
}

impl Drop for RunningCoap {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.demux.abort();
    }
}

impl CoapClientTransport {
    /// Bind an ephemeral UDP socket and connect it to `address`.
    ///
    /// # Errors
    ///
    /// Returns the bind or connect error.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        Ok(Self {
            inner: Inner::connect(address, false).await?,
        })
    }

    /// Bind an ephemeral UDP socket whose CoAP payload is one `WSU2` frame.
    ///
    /// This is the client of the name `ws-coap`. It does not open a WebSocket.
    ///
    /// # Errors
    ///
    /// Returns the bind or connect error.
    pub async fn connect_wsu2(address: SocketAddr) -> Result<Self, TransportError> {
        Ok(Self {
            inner: Inner::connect(address, true).await?,
        })
    }

    /// Empty confirmable ping. The dispatcher does not see it.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the reply is not an empty acknowledgement
    /// or an empty Reset.
    pub async fn ping(&self) -> Result<(), TransportError> {
        self.inner.ping().await
    }
}

impl RpcClientTransport for CoapClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        Box::pin(async move { self.inner.send(message).await })
    }

    fn message_flow(&self) -> MessageFlow {
        MessageFlow::OrderedDuplex
    }

    fn supports_transport_ping(&self) -> bool {
        true
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        Box::pin(async move { self.ping().await })
    }

    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        self.inner.open_exchange(message, cancel, buffer)
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        self.inner.set_observer(observer);
    }
}

impl Inner {
    async fn connect(address: SocketAddr, wsu2: bool) -> Result<Self, TransportError> {
        let bind = if address.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        };
        let socket = UdpSocket::bind(bind).await.map_err(failed)?;
        socket.connect(address).await.map_err(failed)?;
        let socket = Arc::new(socket);
        let state = Arc::new(Mutex::new(DemuxState::default()));
        let demux = spawn_demux(Arc::clone(&socket), Arc::clone(&state), wsu2);
        Ok(Self {
            socket,
            state,
            demux,
            next_id: AtomicU16::new(1),
            wsu2,
        })
    }

    fn set_observer(&self, observer: SessionObserver) {
        let guard = lock(&self.state);
        let mut slot = match guard.observer.lock() {
            Ok(slot) => slot,
            Err(poison) => poison.into_inner(),
        };
        *slot = Some(observer);
    }

    fn alloc_id(&self) -> u16 {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    async fn ping(&self) -> Result<(), TransportError> {
        let response = self
            .deliver(CODE_EMPTY, &[], false, WireOptions::default())
            .await?;
        if !empty_ping_reply(&response) {
            return Err(TransportError::new("CoAP ping body"));
        }
        Ok(())
    }

    async fn send(&self, message: Bytes) -> Result<Option<Bytes>, TransportError> {
        let payload = self.prepare(&message)?;
        let response = self
            .deliver(CODE_POST, &payload, true, document_options(&message))
            .await?;
        if response.ty == TYPE_RST {
            return Err(TransportError::new("CoAP reset"));
        }
        if response.code == CODE_EMPTY {
            return Ok(None);
        }
        if response.code != CODE_CONTENT {
            return Err(TransportError::new(format!(
                "CoAP response code {}",
                response.code
            )));
        }
        decode_payload(&response.payload, self.wsu2).map(Some)
    }

    fn open_exchange(
        &self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'_> {
        let _ = cancel;
        Box::pin(async move {
            if message.len() > MAX_MESSAGE_BYTES {
                return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
            }
            let (tx, rx) = mpsc::channel(buffer.max(1));
            if request_is_stream(&message) {
                self.begin_stream(message, tx).await?;
            } else {
                match self.send(message).await {
                    Ok(Some(body)) => {
                        let _ = tx.send(Ok(body)).await;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                    }
                }
            }
            Ok(rx)
        })
    }

    async fn begin_stream(
        &self,
        message: Bytes,
        frames: mpsc::Sender<Result<Bytes, TransportError>>,
    ) -> Result<(), TransportError> {
        let payload = self.prepare(&message)?;
        let options = document_options(&message);
        let first_id = self.alloc_id();
        let token = first_id.to_be_bytes().to_vec();
        let pieces = split_body(token.len(), options, &payload, true)?;
        let mut ids = Vec::with_capacity(pieces.len());
        ids.push(first_id);
        for _ in 1..pieces.len() {
            ids.push(self.alloc_id());
        }
        let Some(&request_id) = ids.last() else {
            return Err(TransportError::new("CoAP response timed out"));
        };
        {
            let mut state = lock(&self.state);
            state.streams.insert(
                token.clone(),
                StreamOut {
                    tx: frames,
                    next_id: request_id,
                    held: Vec::new(),
                },
            );
        }
        let last = pieces.len().saturating_sub(1);
        for (index, (opts, chunk)) in pieces.iter().enumerate() {
            let Some(id) = ids.get(index).copied() else {
                self.remove_stream(&token);
                return Err(TransportError::new("CoAP response timed out"));
            };
            let bytes = match encode_with(TYPE_CON, CODE_POST, id, &token, opts, chunk) {
                Ok(bytes) if bytes.len() <= MAX_PACKET => bytes,
                Ok(_) => {
                    self.remove_stream(&token);
                    return Err(TransportError::new(format!(
                        "CoAP packet exceeds {MAX_PACKET} bytes"
                    )));
                }
                Err(error) => {
                    self.remove_stream(&token);
                    return Err(error);
                }
            };
            if index != last {
                if let Err(error) = self.exchange_packet(id, &token, &bytes).await {
                    self.remove_stream(&token);
                    return Err(error);
                }
                continue;
            }
            let draw = production_draw();
            let mut retransmits_sent = 0_u32;
            loop {
                let (done_tx, done_rx) = oneshot::channel();
                {
                    let mut state = lock(&self.state);
                    state.pending.insert(
                        id,
                        Waiter {
                            token: token.clone(),
                            kind: WaitKind::Stream(done_tx),
                        },
                    );
                }
                if let Err(error) = self.socket.send(&bytes).await {
                    self.remove_stream(&token);
                    lock(&self.state).pending.remove(&id);
                    return Err(failed(error));
                }
                let Some(wait) = retransmit_delay(ACK_TIMEOUT, draw, retransmits_sent) else {
                    self.remove_stream(&token);
                    lock(&self.state).pending.remove(&id);
                    return Err(TransportError::new("CoAP response timed out"));
                };
                match timeout(wait, done_rx).await {
                    Ok(Ok(Ok(()))) => return Ok(()),
                    Ok(Ok(Err(error))) => {
                        self.remove_stream(&token);
                        return Err(error);
                    }
                    Ok(Err(_)) => {
                        self.remove_stream(&token);
                        return Err(TransportError::new("CoAP response timed out"));
                    }
                    Err(_) => {
                        let mut state = lock(&self.state);
                        state.pending.remove(&id);
                    }
                }
                let next = retransmits_sent.saturating_add(1);
                if retransmit_delay(ACK_TIMEOUT, draw, next).is_none() {
                    self.remove_stream(&token);
                    return Err(TransportError::new("CoAP response timed out"));
                }
                retransmits_sent = next;
            }
        }
        self.remove_stream(&token);
        Err(TransportError::new("CoAP response timed out"))
    }

    fn remove_stream(&self, token: &[u8]) {
        let mut state = lock(&self.state);
        state.streams.remove(token);
        state.gathers.remove(token);
    }

    async fn deliver(
        &self,
        code: u8,
        payload: &[u8],
        with_token: bool,
        options: WireOptions,
    ) -> Result<Packet, TransportError> {
        let message_id = self.alloc_id();
        let token = if with_token {
            message_id.to_be_bytes().to_vec()
        } else {
            Vec::new()
        };
        let pieces = split_body(token.len(), options, payload, code == CODE_POST)?;
        let mut response = None;
        for (index, (opts, chunk)) in pieces.iter().enumerate() {
            let id = if index == 0 {
                message_id
            } else {
                self.alloc_id()
            };
            let bytes = encode_with(TYPE_CON, code, id, &token, opts, chunk)?;
            if bytes.len() > MAX_PACKET {
                return Err(TransportError::new(format!(
                    "CoAP packet exceeds {MAX_PACKET} bytes"
                )));
            }
            response = Some(self.exchange_packet(id, &token, &bytes).await?);
        }
        response.ok_or_else(|| TransportError::new("CoAP response timed out"))
    }

    async fn exchange_packet(
        &self,
        message_id: u16,
        token: &[u8],
        bytes: &[u8],
    ) -> Result<Packet, TransportError> {
        let draw = production_draw();
        let mut retransmits_sent = 0_u32;
        loop {
            let (tx, rx) = oneshot::channel();
            {
                let mut state = lock(&self.state);
                state.pending.insert(
                    message_id,
                    Waiter {
                        token: token.to_vec(),
                        kind: WaitKind::Packet(tx),
                    },
                );
            }
            if let Err(error) = self.socket.send(bytes).await {
                lock(&self.state).pending.remove(&message_id);
                return Err(failed(error));
            }
            let Some(wait) = retransmit_delay(ACK_TIMEOUT, draw, retransmits_sent) else {
                lock(&self.state).pending.remove(&message_id);
                return Err(TransportError::new("CoAP response timed out"));
            };
            match timeout(wait, rx).await {
                Ok(Ok(response)) => return Ok(response),
                Ok(Err(_)) => return Err(TransportError::new("CoAP response timed out")),
                Err(_) => {
                    let mut state = lock(&self.state);
                    state.pending.remove(&message_id);
                }
            }
            let next = retransmits_sent.saturating_add(1);
            if retransmit_delay(ACK_TIMEOUT, draw, next).is_none() {
                return Err(TransportError::new("CoAP response timed out"));
            }
            retransmits_sent = next;
        }
    }

    fn prepare(&self, message: &[u8]) -> Result<Vec<u8>, TransportError> {
        if message.len() > MAX_MESSAGE_BYTES {
            return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
        }
        if self.wsu2 {
            wsu2::encode_document(message)
        } else {
            Ok(message.to_vec())
        }
    }
}

fn spawn_demux(
    socket: Arc<UdpSocket>,
    state: Arc<Mutex<DemuxState>>,
    wsu2: bool,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buffer = vec![0_u8; MAX_PACKET];
        loop {
            let size = match socket.recv(&mut buffer).await {
                Ok(size) => size,
                Err(_) => break,
            };
            if size == 0 || size > MAX_PACKET {
                continue;
            }
            let Ok(packet) = decode(&buffer[..size]) else {
                continue;
            };
            route(&socket, &state, wsu2, packet).await;
        }
    })
}

async fn route(socket: &UdpSocket, state: &Mutex<DemuxState>, wsu2: bool, packet: Packet) {
    if packet.ty == TYPE_ACK || packet.ty == TYPE_RST {
        deliver_ack(state, wsu2, packet).await;
        return;
    }
    if packet.ty == TYPE_NON {
        let assembled = {
            let mut guard = lock(state);
            take_non(&mut guard, packet)
        };
        if let Some(packet) = assembled {
            deliver_non(state, wsu2, packet).await;
        }
        return;
    }
    if packet.ty != TYPE_CON {
        return;
    }
    if packet.block2.is_some() {
        let message_id = packet.message_id;
        let token = packet.token.clone();
        let full = {
            let mut guard = lock(state);
            absorb(&mut guard, packet)
        };
        if let Ok(ack) = encode(TYPE_ACK, CODE_EMPTY, message_id, &token, b"") {
            let _ = socket.send(&ack).await;
        }
        if let Some(packet) = full {
            deliver_ack(state, wsu2, packet).await;
        }
        return;
    }
    let plan = {
        let mut guard = lock(state);
        let Some(stream) = guard.streams.get_mut(&packet.token) else {
            return;
        };
        let frames = if packet.code == CODE_CONTENT {
            stream.accept_con(packet.message_id, packet.end_id, packet.payload.clone())
        } else {
            Vec::new()
        };
        (packet.message_id, packet.token.clone(), frames)
    };
    let (message_id, token, frames) = plan;
    if let Ok(ack) = encode(TYPE_ACK, CODE_EMPTY, message_id, &token, b"") {
        let _ = socket.send(&ack).await;
    }
    push_frames(state, &token, wsu2, frames).await;
}

async fn deliver_non(state: &Mutex<DemuxState>, wsu2: bool, packet: Packet) {
    if packet.code != CODE_CONTENT {
        return;
    }
    let Ok(document) = decode_payload(&packet.payload, wsu2) else {
        return;
    };
    if !json_lacks_id(&document) {
        return;
    }
    let (ready, call) = {
        let mut guard = lock(state);
        let ready = match packet.observe {
            Some(observe) => {
                reorder_observe(&mut guard.observe_inbox, &packet.token, observe, document)
            }
            None => vec![document],
        };
        let call = match guard.observer.lock() {
            Ok(slot) => slot.clone(),
            Err(poison) => poison.into_inner().clone(),
        };
        (ready, call)
    };
    if let Some(call) = call {
        for document in ready {
            call.observe(document).await;
        }
    }
}

/// One token. `last` is the newest number already given to the observer.
/// `pending` holds numbers strictly ahead of `last` by `2..=OBSERVE_WINDOW`.
#[derive(Default)]
pub(crate) struct ObserveReorder {
    last: Option<u32>,
    pending: HashMap<u32, Bytes>,
}

fn ahead(last: u32, next: u32) -> u32 {
    next.wrapping_sub(last) & OBSERVE_MASK
}

pub(crate) fn reorder_observe(
    inbox: &mut HashMap<Vec<u8>, ObserveReorder>,
    token: &[u8],
    observe: u32,
    document: Bytes,
) -> Vec<Bytes> {
    let number = observe & OBSERVE_MASK;
    let slot = inbox.entry(token.to_vec()).or_default();
    let Some(last) = slot.last else {
        slot.last = Some(number);
        return vec![document];
    };
    let distance = ahead(last, number);
    if distance == 0 {
        return Vec::new();
    }
    if distance == 1 {
        let mut ready = vec![document];
        slot.last = Some(number);
        ready.extend(release_contiguous(slot));
        return ready;
    }
    if distance <= OBSERVE_WINDOW {
        slot.pending.entry(number).or_insert(document);
        return Vec::new();
    }
    if slot.pending.is_empty() {
        return Vec::new();
    }
    let newest = slot
        .pending
        .keys()
        .copied()
        .max_by_key(|value| ahead(last, *value))
        .expect("pending observe");
    if ahead(newest, number) == 0 || ahead(newest, number) > OBSERVE_WINDOW {
        return Vec::new();
    }
    let mut ready = release_stored(slot, last);
    ready.push(document);
    slot.last = Some(number);
    slot.pending.clear();
    ready
}

fn release_contiguous(slot: &mut ObserveReorder) -> Vec<Bytes> {
    let mut ready = Vec::new();
    loop {
        let last = slot.last.expect("observe last");
        let next = last.wrapping_add(1) & OBSERVE_MASK;
        let Some(document) = slot.pending.remove(&next) else {
            break;
        };
        ready.push(document);
        slot.last = Some(next);
    }
    ready
}

fn release_stored(slot: &mut ObserveReorder, last: u32) -> Vec<Bytes> {
    let mut numbers: Vec<u32> = slot.pending.keys().copied().collect();
    numbers.sort_by_key(|value| ahead(last, *value));
    let mut ready = Vec::with_capacity(numbers.len());
    for number in numbers {
        if let Some(document) = slot.pending.remove(&number) {
            ready.push(document);
        }
    }
    ready
}

/// Block2 of a NON notification. A new token at [`INBOX_CAP`] is ignored.
/// An assembly that already holds a piece stays. This map is not `gathers`.
fn take_non(guard: &mut DemuxState, mut packet: Packet) -> Option<Packet> {
    let Some(block) = packet.block2.clone() else {
        return Some(packet);
    };
    let token = packet.token.clone();
    if !guard.non_blocks.contains_key(&token) && guard.non_blocks.len() >= INBOX_CAP {
        return None;
    }
    let joined = {
        let assembly = guard.non_blocks.entry(token.clone()).or_default();
        assembly.push(&block, packet.payload.clone())
    }?;
    guard.non_blocks.remove(&token);
    packet.payload = joined;
    packet.block2 = None;
    Some(packet)
}

fn json_lacks_id(document: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(document) else {
        return false;
    };
    value
        .as_object()
        .is_some_and(|object| !object.contains_key("id"))
}

async fn deliver_ack(state: &Mutex<DemuxState>, wsu2: bool, packet: Packet) {
    let packet = if packet.block2.is_some() {
        let mut guard = lock(state);
        match absorb(&mut guard, packet) {
            Some(full) => full,
            None => return,
        }
    } else {
        packet
    };
    let plan = {
        let mut guard = lock(state);
        let waiter = match guard.pending.get(&packet.message_id) {
            Some(waiter) if waiter.token == packet.token => {
                guard.pending.remove(&packet.message_id)
            }
            _ => None,
        };
        match waiter {
            Some(Waiter {
                kind: WaitKind::Packet(tx),
                ..
            }) => AckPlan::Unary(tx),
            Some(Waiter {
                kind: WaitKind::Stream(done),
                token,
            }) => stream_ack(&mut guard, token, &packet, Some(done)),
            None => {
                let token = packet.token.clone();
                if guard.streams.contains_key(&token) {
                    stream_ack(&mut guard, token, &packet, None)
                } else {
                    AckPlan::Ignore
                }
            }
        }
    };
    match plan {
        AckPlan::Ignore => {}
        AckPlan::Unary(tx) => {
            let _ = tx.send(packet);
        }
        AckPlan::Stream { done, frames, fail } => {
            if let Some(error) = fail {
                if let Some(done) = done {
                    let _ = done.send(Err(error));
                }
                return;
            }
            let token = packet.token.clone();
            push_frames(state, &token, wsu2, frames).await;
            if let Some(done) = done {
                let _ = done.send(Ok(()));
            }
        }
    }
}

fn stream_ack(
    guard: &mut DemuxState,
    token: Vec<u8>,
    packet: &Packet,
    done: Option<oneshot::Sender<Result<(), TransportError>>>,
) -> AckPlan {
    let Some(stream) = guard.streams.get_mut(&token) else {
        return AckPlan::Stream {
            done,
            frames: Vec::new(),
            fail: None,
        };
    };
    if packet.message_id < stream.next_id {
        return AckPlan::Stream {
            done,
            frames: Vec::new(),
            fail: None,
        };
    }
    if packet.code == CODE_EMPTY {
        return AckPlan::Stream {
            done,
            frames: stream.accept_empty(packet.message_id),
            fail: None,
        };
    }
    if packet.code != CODE_CONTENT {
        return AckPlan::Stream {
            done,
            frames: Vec::new(),
            fail: Some(TransportError::new(format!(
                "CoAP response code {}",
                packet.code
            ))),
        };
    }
    AckPlan::Stream {
        done,
        frames: stream.accept_ack(packet.message_id, packet.end_id, packet.payload.clone()),
        fail: None,
    }
}

async fn push_frames(state: &Mutex<DemuxState>, token: &[u8], wsu2: bool, frames: Vec<Vec<u8>>) {
    for payload in frames {
        let tx = {
            let guard = lock(state);
            guard.streams.get(token).map(|stream| stream.tx.clone())
        };
        let Some(tx) = tx else {
            return;
        };
        let delivered = match decode_payload(&payload, wsu2) {
            Ok(bytes) => tx.send(Ok(bytes)).await,
            Err(error) => tx.send(Err(error)).await,
        };
        if delivered.is_err() {
            lock(state).streams.remove(token);
            return;
        }
    }
}

#[derive(Default)]
struct DemuxState {
    pending: HashMap<u16, Waiter>,
    streams: HashMap<Vec<u8>, StreamOut>,
    gathers: HashMap<Vec<u8>, Gather>,
    non_blocks: HashMap<Vec<u8>, BlockAssembly>,
    observe_inbox: HashMap<Vec<u8>, ObserveReorder>,
    observer: std::sync::Mutex<Option<SessionObserver>>,
}

#[derive(Default)]
struct Gather {
    body: BlockAssembly,
    request_id: Option<u16>,
    first_id: Option<u16>,
    first_num: Option<u32>,
    last_id: Option<u16>,
    last_num: Option<u32>,
}

fn absorb(guard: &mut DemuxState, packet: Packet) -> Option<Packet> {
    let Some(block) = packet.block2.clone() else {
        return Some(packet);
    };
    let token = packet.token.clone();
    let outcome = {
        let gather = guard.gathers.entry(token.clone()).or_default();
        if packet.ty == TYPE_ACK {
            gather.request_id = Some(packet.message_id);
        }
        if gather.first_num.is_none_or(|num| block.num < num) {
            gather.first_num = Some(block.num);
            gather.first_id = Some(packet.message_id);
        }
        if packet.ty == TYPE_CON && gather.last_num.is_none_or(|num| block.num >= num) {
            gather.last_num = Some(block.num);
            gather.last_id = Some(packet.message_id);
        }
        let payload = gather.body.push(&block, packet.payload);
        (payload, gather.request_id, gather.first_id, gather.last_id)
    };
    let (payload, request_id, first_id, last_id) = outcome;
    let payload = payload?;
    guard.gathers.remove(&token);
    let message_id = request_id.or(first_id).unwrap_or(packet.message_id);
    let end_id = last_id.unwrap_or(message_id);
    Some(Packet {
        ty: TYPE_ACK,
        code: packet.code,
        message_id,
        end_id,
        token,
        payload,
        observe: packet.observe,
        uri_path: packet.uri_path,
        content_format: packet.content_format,
        max_age: packet.max_age,
        block1: None,
        block2: None,
        size1: packet.size1,
        size2: packet.size2,
        proxy_uri: packet.proxy_uri,
        proxy_scheme: packet.proxy_scheme,
        echo: None,
        request_tag: None,
        oscore: None,
        oscore_request: None,
    })
}

struct Waiter {
    token: Vec<u8>,
    kind: WaitKind,
}

enum WaitKind {
    Packet(oneshot::Sender<Packet>),
    Stream(oneshot::Sender<Result<(), TransportError>>),
}

enum AckPlan {
    Ignore,
    Unary(oneshot::Sender<Packet>),
    Stream {
        done: Option<oneshot::Sender<Result<(), TransportError>>>,
        frames: Vec<Vec<u8>>,
        fail: Option<TransportError>,
    },
}

struct StreamOut {
    tx: mpsc::Sender<Result<Bytes, TransportError>>,
    next_id: u16,
    held: Vec<(u16, u16, Vec<u8>)>,
}

impl StreamOut {
    fn accept_ack(&mut self, message_id: u16, end_id: u16, payload: Vec<u8>) -> Vec<Vec<u8>> {
        self.accept_frame(message_id, end_id, payload)
    }

    fn accept_empty(&mut self, message_id: u16) -> Vec<Vec<u8>> {
        if message_id != self.next_id {
            return Vec::new();
        }
        self.next_id = next_message_id(self.next_id);
        self.drain_ready()
    }

    fn accept_con(&mut self, message_id: u16, end_id: u16, payload: Vec<u8>) -> Vec<Vec<u8>> {
        self.accept_frame(message_id, end_id, payload)
    }

    fn accept_frame(&mut self, message_id: u16, end_id: u16, payload: Vec<u8>) -> Vec<Vec<u8>> {
        if message_id < self.next_id || self.held.iter().any(|(id, _, _)| *id == message_id) {
            return Vec::new();
        }
        if message_id != self.next_id {
            self.held.push((message_id, end_id, payload));
            return Vec::new();
        }
        self.next_id = next_message_id(end_id);
        let mut ready = vec![payload];
        ready.extend(self.drain_ready());
        ready
    }

    fn drain_ready(&mut self) -> Vec<Vec<u8>> {
        let mut ready = Vec::new();
        loop {
            let Some(position) = self.held.iter().position(|(id, _, _)| *id == self.next_id) else {
                break;
            };
            let (_, end_id, payload) = self.held.remove(position);
            self.next_id = next_message_id(end_id);
            ready.push(payload);
        }
        ready
    }
}

fn next_message_id(id: u16) -> u16 {
    match id.wrapping_add(1) {
        0 => 1,
        next => next,
    }
}

pub(crate) fn document_options(document: &[u8]) -> WireOptions {
    WireOptions {
        observe: None,
        uri_path: method_bytes(document),
        content_format_json: !document.is_empty()
            && serde_json::from_slice::<serde_json::Value>(document).is_ok(),
        ..WireOptions::default()
    }
}

fn method_bytes(document: &[u8]) -> Option<Vec<u8>> {
    let value = serde_json::from_slice::<serde_json::Value>(document).ok()?;
    let method = value.get("method")?.as_str()?;
    Some(method.as_bytes().to_vec())
}

fn empty_ping_reply(packet: &Packet) -> bool {
    (packet.ty == TYPE_ACK || packet.ty == TYPE_RST)
        && packet.code == CODE_EMPTY
        && packet.token.is_empty()
        && packet.payload.is_empty()
        && packet.observe.is_none()
        && packet.uri_path.is_none()
        && packet.content_format.is_none()
        && packet.max_age.is_none()
        && packet.block1.is_none()
        && packet.block2.is_none()
        && packet.size1.is_none()
        && packet.size2.is_none()
        && packet.proxy_uri.is_none()
        && packet.proxy_scheme.is_none()
        && packet.echo.is_none()
        && packet.request_tag.is_none()
        && packet.oscore.is_none()
}

pub(crate) fn request_is_stream(body: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return false;
    };
    let Some(stream) = value
        .get("options")
        .and_then(|options| options.get("stream"))
    else {
        return false;
    };
    !matches!(
        stream,
        serde_json::Value::Bool(false) | serde_json::Value::Null
    )
}

fn decode_payload(payload: &[u8], wsu2: bool) -> Result<Bytes, TransportError> {
    if payload.len() > MAX_MESSAGE_BYTES {
        return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
    }
    if !wsu2 {
        return Ok(Bytes::copy_from_slice(payload));
    }
    match wsu2::decode_frame(payload)? {
        Frame::Document(document) => Ok(Bytes::from(document)),
        Frame::Close | Frame::Control => Err(TransportError::new("CoAP response code 0")),
    }
}

fn lock(mutex: &Mutex<DemuxState>) -> std::sync::MutexGuard<'_, DemuxState> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

/// Accept CoAP until [`RunningCoap::shutdown`].
///
/// One peer address is one JSON-RPC session. A unary POST is one Content
/// acknowledgement. A stream keeps the POST token: the first frame may be
/// that acknowledgement, and each later frame is a confirmable packet with
/// a larger message id.
///
/// # Errors
///
/// Returns the bind error.
pub async fn serve_coap<P>(
    address: SocketAddr,
    protocol: Arc<P>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    listen(address, protocol, false, None, proxy_upstream_from_env()).await
}

/// Accept `ws-coap` on UDP until [`RunningCoap::shutdown`].
///
/// The POST payload is one `WSU2` frame. A payload without that magic does
/// not reach the handler and is not a successful body. `serve_coap` stays
/// raw JSON and does not add the frame.
///
/// # Errors
///
/// Returns the bind error.
pub async fn serve_ws_coap_udp<P>(
    address: SocketAddr,
    protocol: Arc<P>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    listen(address, protocol, true, None, proxy_upstream_from_env()).await
}

/// Accept OSCORE CoAP until [`RunningCoap::shutdown`].
///
/// The context is the only one for this socket. A datagram without option 9
/// does not reach the handler. `serve_coap` is unchanged.
///
/// # Errors
///
/// Returns the bind error. An empty Master Secret is refused by
/// [`OscoreContext::new`] before this function binds.
pub async fn serve_coap_oscore<P>(
    address: SocketAddr,
    protocol: Arc<P>,
    context: OscoreContext,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    listen(address, protocol, false, Some(context), None).await
}

/// One `127.0.0.1:port`. Any other text, including empty, is not an upstream.
fn proxy_upstream(text: &str) -> Option<SocketAddr> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let Ok(addr) = text.parse::<SocketAddr>() else {
        return None;
    };
    match addr.ip() {
        std::net::IpAddr::V4(ip) if ip == std::net::Ipv4Addr::LOCALHOST => Some(addr),
        _ => None,
    }
}

fn proxy_upstream_from_env() -> Option<SocketAddr> {
    let Ok(text) = std::env::var("JSON_RPC_COAP_PROXY_UPSTREAM") else {
        return None;
    };
    proxy_upstream(&text)
}

/// One confirmable packet that carries option 35 or 39.
///
/// No upstream is an empty ACK `0xA5`. One upstream is one POST without
/// those options. `ws-coap` unwraps one document frame first and wraps the
/// upstream body on the way back. The client reply is cached. An empty slot
/// is cached when the upstream does not answer, so a repeat does not POST again.
async fn answer_proxy(
    socket: &UdpSocket,
    peer: SocketAddr,
    cache: &mut Cache,
    packet: &Packet,
    upstream: Option<SocketAddr>,
    wsu2: bool,
) {
    let reply = match upstream {
        Some(addr) => match forward_framed(addr, &packet.payload, wsu2).await {
            Some((code, body)) => proxy_ack(code, packet.message_id, &packet.token, &body),
            None => None,
        },
        None => proxy_ack(
            CODE_PROXYING_NOT_SUPPORTED,
            packet.message_id,
            &packet.token,
            b"",
        ),
    };
    match reply {
        Some(bytes) => {
            cache.store(peer, packet.message_id, bytes.clone());
            let _ = socket.send_to(&bytes, peer).await;
        }
        None => cache.store_all(peer, packet.message_id, Vec::new()),
    }
}

async fn forward_framed(
    upstream: SocketAddr,
    payload: &[u8],
    wsu2: bool,
) -> Option<(u8, Vec<u8>)> {
    let document = document_of(payload, wsu2)?;
    let (code, body) = forward_one(upstream, &document).await?;
    let framed = frame_payload(&body, wsu2)?;
    Some((code, framed))
}

async fn forward_one(upstream: SocketAddr, payload: &[u8]) -> Option<(u8, Vec<u8>)> {
    let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .ok()?;
    let token = [0xD1_u8, 0x01];
    let bytes = encode(TYPE_CON, CODE_POST, 1, &token, payload).ok()?;
    socket.send_to(&bytes, upstream).await.ok()?;
    let mut buffer = vec![0_u8; MAX_PACKET];
    let (size, _) = timeout(ACK_TIMEOUT, socket.recv_from(&mut buffer))
        .await
        .ok()?
        .ok()?;
    let packet = decode(&buffer[..size]).ok()?;
    if packet.token.as_slice() != token {
        return None;
    }
    Some((packet.code, packet.payload))
}

fn proxy_ack(code: u8, message_id: u16, token: &[u8], body: &[u8]) -> Option<Vec<u8>> {
    let mut options = WireOptions::default();
    set_response_size(&mut options, body);
    encode_with(TYPE_ACK, code, message_id, token, &options, body).ok()
}

fn carries_proxy(packet: &Packet) -> bool {
    packet.proxy_uri.is_some() || packet.proxy_scheme.is_some()
}

/// One NON POST on a joined group. The handler runs once and nothing is sent.
async fn accept_group_non<P>(
    peer: SocketAddr,
    packet: &Packet,
    peers: &mut PeerGuard<P>,
    inbox: &mut HashMap<AssemblyKey, BlockAssembly>,
) where
    P: JsonRpcProtocol + SessionProtocol,
{
    if packet.ty != TYPE_NON || packet.code != CODE_POST {
        return;
    }
    if packet.oscore.is_some() || carries_proxy(packet) {
        return;
    }
    let body = match take_request(inbox, packet) {
        RequestBody::Ready(body) => body,
        RequestBody::Incomplete | RequestBody::Drop => return,
    };
    if body.len() > MAX_MESSAGE_BYTES || request_is_stream(&body) {
        return;
    }
    let Some(document) = document_of(&body, false) else {
        return;
    };
    let Some(context) = peers.open(peer, false) else {
        return;
    };
    let _ = peers
        .protocol
        .handle_message_with_context(&document, &context)
        .await;
}

async fn listen<P>(
    address: SocketAddr,
    protocol: Arc<P>,
    wsu2: bool,
    oscore: Option<OscoreContext>,
    proxy: Option<SocketAddr>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let socket = UdpSocket::bind(address).await.map_err(failed)?;
    start_listener(socket, protocol, wsu2, oscore, proxy, false)
}

/// Join `group` on `port` and accept one NON POST. `port` 0 lets the OS pick.
///
/// A join the OS rejects is an error. The handler runs once and the socket
/// sends nothing.
#[cfg_attr(not(unix), allow(dead_code))]
async fn listen_group<P>(
    port: u16,
    group: std::net::Ipv4Addr,
    protocol: Arc<P>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let std_socket = join_ipv4(port, group).map_err(failed)?;
    let socket = UdpSocket::from_std(std_socket).map_err(failed)?;
    start_listener(socket, protocol, false, None, None, true)
}

fn start_listener<P>(
    socket: UdpSocket,
    protocol: Arc<P>,
    wsu2: bool,
    oscore: Option<OscoreContext>,
    proxy: Option<SocketAddr>,
    group: bool,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let local_addr = socket.local_addr().map_err(failed)?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let mut echo_slot = EchoSlot::default();
    if oscore.is_some() {
        echo_slot.inner = Some(fresh_inner_echo()?);
    }
    let echo = Arc::new(Mutex::new(echo_slot));
    let task_echo = Arc::clone(&echo);
    let task_oscore = oscore.map(|context| Arc::new(Mutex::new(context)));
    let task = tokio::spawn(async move {
        run(
            socket,
            protocol,
            task_stop,
            wsu2,
            task_echo,
            task_oscore,
            proxy,
            group,
        )
        .await;
    });
    Ok(RunningCoap {
        local_addr,
        stop,
        task: Some(task),
        sessions,
        deadline: SHUTDOWN_DEADLINE,
        echo,
    })
}

#[cfg(unix)]
fn join_ipv4(port: u16, group: std::net::Ipv4Addr) -> std::io::Result<std::net::UdpSocket> {
    group_socket::join(port, group)
}

#[cfg(not(unix))]
fn join_ipv4(_port: u16, _group: std::net::Ipv4Addr) -> std::io::Result<std::net::UdpSocket> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "multicast join rejected",
    ))
}

#[cfg(unix)]
mod group_socket {
    use std::io;
    use std::net::Ipv4Addr;
    use std::os::fd::FromRawFd;

    const AF_INET: i32 = 2;
    const SOCK_DGRAM: i32 = 2;
    const IPPROTO_IP: i32 = 0;

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    const SOL_SOCKET: i32 = 0xffff;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const SOL_SOCKET: i32 = 1;

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    const SO_REUSEADDR: i32 = 0x0004;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const SO_REUSEADDR: i32 = 2;

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    const SO_REUSEPORT: i32 = 0x0200;

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    const IP_ADD_MEMBERSHIP: i32 = 12;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const IP_ADD_MEMBERSHIP: i32 = 35;

    unsafe extern "C" {
        fn socket(domain: i32, ty: i32, protocol: i32) -> i32;
        fn bind(fd: i32, addr: *const u8, len: u32) -> i32;
        fn setsockopt(fd: i32, level: i32, name: i32, value: *const u8, len: u32) -> i32;
        fn close(fd: i32) -> i32;
    }

    struct OwnedFd(i32);

    impl Drop for OwnedFd {
        fn drop(&mut self) {
            if self.0 >= 0 {
                unsafe {
                    close(self.0);
                }
            }
        }
    }

    impl OwnedFd {
        fn into_raw(mut self) -> i32 {
            let fd = self.0;
            self.0 = -1;
            fd
        }
    }

    fn set_bytes(fd: i32, level: i32, name: i32, bytes: &[u8]) -> io::Result<()> {
        let rc = unsafe { setsockopt(fd, level, name, bytes.as_ptr(), bytes.len() as u32) };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    #[repr(C)]
    struct SockAddrV4 {
        len: u8,
        family: u8,
        port: u16,
        addr: [u8; 4],
        zero: [u8; 8],
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[repr(C)]
    struct SockAddrV4 {
        family: u16,
        port: u16,
        addr: [u8; 4],
        zero: [u8; 8],
    }

    #[repr(C)]
    struct IpMreq {
        multiaddr: [u8; 4],
        interface: [u8; 4],
    }

    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "linux",
        target_os = "android"
    ))]
    fn address(port: u16, ip: [u8; 4]) -> SockAddrV4 {
        SockAddrV4 {
            #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
            len: std::mem::size_of::<SockAddrV4>() as u8,
            #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
            family: AF_INET as u8,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            family: AF_INET as u16,
            port: port.to_be(),
            addr: ip,
            zero: [0; 8],
        }
    }

    pub(super) fn join(port: u16, group: Ipv4Addr) -> io::Result<std::net::UdpSocket> {
        #[cfg(not(any(
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "linux",
            target_os = "android"
        )))]
        {
            let _ = (port, group);
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "multicast join rejected",
            ));
        }
        #[cfg(any(
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "linux",
            target_os = "android"
        ))]
        {
            let fd = unsafe { socket(AF_INET, SOCK_DGRAM, 0) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            let owned = OwnedFd(fd);
            set_bytes(fd, SOL_SOCKET, SO_REUSEADDR, &1i32.to_ne_bytes())?;
            #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
            set_bytes(fd, SOL_SOCKET, SO_REUSEPORT, &1i32.to_ne_bytes())?;
            let addr = address(port, Ipv4Addr::UNSPECIFIED.octets());
            let rc = unsafe {
                bind(
                    fd,
                    (&raw const addr).cast(),
                    std::mem::size_of::<SockAddrV4>() as u32,
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
            let membership = IpMreq {
                multiaddr: group.octets(),
                interface: [0, 0, 0, 0],
            };
            let rc = unsafe {
                setsockopt(
                    fd,
                    IPPROTO_IP,
                    IP_ADD_MEMBERSHIP,
                    (&raw const membership).cast(),
                    std::mem::size_of::<IpMreq>() as u32,
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
            let raw = owned.into_raw();
            let socket = unsafe { std::net::UdpSocket::from_raw_fd(raw) };
            socket.set_nonblocking(true)?;
            Ok(socket)
        }
    }
}

async fn run<P>(
    socket: UdpSocket,
    protocol: Arc<P>,
    stop: CancellationToken,
    wsu2: bool,
    echo: Arc<Mutex<EchoSlot>>,
    oscore: Option<Arc<Mutex<OscoreContext>>>,
    proxy: Option<SocketAddr>,
    group: bool,
)
where
    P: JsonRpcProtocol + SessionProtocol,
{
    let socket = Arc::new(socket);
    let mut buffer = vec![0_u8; 65_535];
    let mut cache = Cache::default();
    let mut inbox: HashMap<AssemblyKey, BlockAssembly> = HashMap::new();
    let mut used_tokens: HashMap<SocketAddr, HashSet<Vec<u8>>> = HashMap::new();
    let mut outer: HashMap<(AssemblyKey, Vec<u8>), BlockAssembly> = HashMap::new();
    let mut peers = PeerGuard {
        protocol,
        peers: HashMap::new(),
    };
    loop {
        let received = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            received = socket.recv_from(&mut buffer) => received,
        };
        let Ok((size, peer)) = received else {
            break;
        };
        if size == 0 || size > MAX_PACKET {
            continue;
        }
        let Ok(mut packet) = decode(&buffer[..size]) else {
            continue;
        };
        if packet.ty != TYPE_CON {
            // A joined group takes one NON POST and does not answer it.
            // Every other socket still drops a packet that is not confirmable.
            if group && !wsu2 && oscore.is_none() {
                accept_group_non(peer, &packet, &mut peers, &mut inbox).await;
            }
            continue;
        }
        if let Some(saved) = cache.fresh(peer, packet.message_id) {
            for datagram in saved {
                let _ = socket.send_to(&datagram, peer).await;
            }
            continue;
        }
        if carries_proxy(&packet) {
            if oscore.is_none() {
                answer_proxy(socket.as_ref(), peer, &mut cache, &packet, proxy, wsu2).await;
            }
            continue;
        }
        if packet.code == CODE_EMPTY && packet.payload.is_empty() && packet.oscore.is_none() {
            if let Ok(reply) = encode(TYPE_ACK, CODE_EMPTY, packet.message_id, &packet.token, b"") {
                cache.store(peer, packet.message_id, reply.clone());
                let _ = socket.send_to(&reply, peer).await;
            }
            continue;
        }
        let inner = issued_inner(&echo);
        if let Some(ctx) = &oscore {
            // Outer Block1 with szx 6 is one ciphertext. Join it before AEAD.
            // Another szx and Block2 fall through and are dropped.
            let opened = if packet.oscore.is_some()
                && packet.block2.is_none()
                && packet.block1.as_ref().is_some_and(|block| block.szx == 6)
            {
                join_outer_ciphertext(&mut outer, ctx, &packet, &inner)
            } else {
                open_oscore(ctx, &packet, &inner)
            };
            let Some(opened) = opened else {
                continue;
            };
            packet = opened;
        } else if packet.oscore.is_some() {
            continue;
        }
        if oscore.is_some() && carries_proxy(&packet) {
            continue;
        }
        if packet.code != CODE_POST {
            continue;
        }
        // A live observation's register or cancel is that token's exchange.
        // The lock is dropped before the handler and before any await.
        let live_observe = packet.observe.is_some_and(|value| {
            (value == OBSERVE_REGISTER || value == OBSERVE_CANCEL)
                && peers
                    .observe_of(peer)
                    .is_some_and(|state| token_is_observed(&state, &packet.token))
        });
        if oscore.is_none()
            && reject_unprotected_token(&inbox, &packet, peer, &mut used_tokens, live_observe)
        {
            continue;
        }
        // Counted before Block1 assembly. A repeated message id already
        // returned on the cache path and is not counted again. A decode
        // failure never reaches this point.
        note_post_echo(&echo, &packet.echo);
        let document = match take_request(&mut inbox, &packet) {
            RequestBody::Incomplete => {
                if let Ok(reply) =
                    encode(TYPE_ACK, CODE_EMPTY, packet.message_id, &packet.token, b"")
                {
                    cache.store(peer, packet.message_id, reply.clone());
                    let _ = socket.send_to(&reply, peer).await;
                }
                continue;
            }
            RequestBody::Drop => continue,
            RequestBody::Ready(body) => {
                let Some(document) = document_of(&body, wsu2) else {
                    continue;
                };
                if document.len() > MAX_MESSAGE_BYTES {
                    continue;
                }
                document
            }
        };
        let Some(context) = peers.open(peer, wsu2) else {
            continue;
        };
        let Some(book) = peers.observe_of(peer) else {
            continue;
        };
        // Register before the notify task can send. Later posts update `book`.
        let ack_observe = registration_value(&book, &packet);
        if let Some(incoming) = peers.take_notify(peer) {
            spawn_notify(
                Arc::clone(&socket),
                peer,
                wsu2,
                incoming,
                Arc::clone(&book),
                Arc::clone(&echo),
                oscore.clone(),
            );
        }
        if request_is_stream(&document) {
            drive_stream(
                &socket,
                peer,
                peers.protocol.as_ref(),
                &context,
                packet.message_id,
                packet.token.clone(),
                document,
                &mut cache,
                wsu2,
                &stop,
                &mut buffer,
                ack_observe,
                &echo,
                packet.oscore_request.clone(),
                oscore.as_deref(),
            )
            .await;
            continue;
        }
        let Some(replies) = reply_unary(
            &packet,
            peers.protocol.as_ref(),
            &context,
            wsu2,
            &document,
            ack_observe,
            &echo,
            oscore.as_deref(),
        )
        .await
        else {
            continue;
        };
        cache.store_all(peer, packet.message_id, replies.clone());
        for datagram in replies {
            let _ = socket.send_to(&datagram, peer).await;
        }
    }
}

pub(crate) enum RequestBody {
    Ready(Vec<u8>),
    Incomplete,
    Drop,
}

pub(crate) fn note_post_echo(slot: &Mutex<EchoSlot>, request_echo: &Option<Vec<u8>>) {
    let mut guard = slot.lock().unwrap_or_else(|error| error.into_inner());
    let matched = guard
        .issued
        .as_ref()
        .is_some_and(|issued| request_echo.as_ref() == Some(issued));
    if matched {
        guard.issued = None;
    }
    guard.fresh = Some(matched);
}

pub(crate) fn issued_echo(slot: &Mutex<EchoSlot>) -> Option<Vec<u8>> {
    let guard = slot.lock().unwrap_or_else(|error| error.into_inner());
    guard.issued.clone()
}

pub(crate) fn issued_inner(slot: &Mutex<EchoSlot>) -> Option<Vec<u8>> {
    let guard = slot.lock().unwrap_or_else(|error| error.into_inner());
    guard.inner.clone()
}

fn fresh_inner_echo() -> Result<Vec<u8>, TransportError> {
    let mut bytes = vec![0_u8; 8];
    getrandom::getrandom(&mut bytes).map_err(|_| TransportError::new("CoAP Echo source failed"))?;
    Ok(bytes)
}

/// A second independent request from the same peer reuses a token.
///
/// Chunks of one Block1, including those that carry a Request-Tag, are one
/// exchange and stay. A live observation's register or cancel stays too.
/// Another peer keeps its own set. The protected path does not call this.
fn reject_unprotected_token(
    inbox: &HashMap<AssemblyKey, BlockAssembly>,
    packet: &Packet,
    peer: SocketAddr,
    used: &mut HashMap<SocketAddr, HashSet<Vec<u8>>>,
    live_observe: bool,
) -> bool {
    let key = assembly_key(&packet.token, &packet.request_tag);
    let continuation = packet
        .block1
        .as_ref()
        .is_some_and(|block| block.num > 0 && inbox.contains_key(&key));
    if continuation || live_observe {
        return false;
    }
    let seen = used.entry(peer).or_default();
    if seen.contains(&packet.token) {
        return true;
    }
    let starts = packet.block1.as_ref().is_none_or(|block| block.num == 0);
    if starts {
        seen.insert(packet.token.clone());
    }
    false
}

fn token_is_observed(state: &Mutex<ObserveState>, token: &[u8]) -> bool {
    let guard = state.lock().unwrap_or_else(|error| error.into_inner());
    guard.slots.iter().any(|slot| slot.token == token)
}

/// Echo is not repeatable. [`split_body`](crate::coap::split_body) copies the
/// option onto every piece so the first frame's size includes it. Later
/// pieces of that same response drop it.
pub(crate) fn echo_on_first_frame_only(pieces: &mut [(WireOptions, Vec<u8>)]) {
    for (options, _) in pieces.iter_mut().skip(1) {
        options.echo = None;
    }
}

/// Joins outer Block1 ciphertext for one token and one option 9 value.
///
/// Slots hold ciphertext. A hole stays in the map and does not call AEAD.
/// A finished row is removed, then opened once. An incomplete row is silence.
fn join_outer_ciphertext(
    inbox: &mut HashMap<(AssemblyKey, Vec<u8>), BlockAssembly>,
    ctx: &Mutex<OscoreContext>,
    packet: &Packet,
    inner: &Option<Vec<u8>>,
) -> Option<Packet> {
    let option = packet.oscore.as_ref()?;
    let block = packet.block1.as_ref()?;
    let key = (
        assembly_key(&packet.token, &packet.request_tag),
        option.encode(),
    );
    if !inbox.contains_key(&key) && inbox.len() >= INBOX_CAP {
        if let Some(old) = inbox.keys().next().cloned() {
            inbox.remove(&old);
        }
    }
    let joined = {
        let assembly = inbox.entry(key.clone()).or_default();
        assembly.push(block, packet.payload.clone())
    };
    let Some(joined) = joined else {
        return None;
    };
    inbox.remove(&key);
    let mut assembled = packet.clone();
    assembled.payload = joined;
    assembled.block1 = None;
    open_oscore(ctx, &assembled, inner)
}

/// Decrypts one OSCORE request. Outer Block and a missing option 9 are dropped.
/// Inner Echo is accepted only when it is the value this socket issued. Any
/// other inner Echo drops the request. A plaintext without Echo stays. Outer
/// Echo stays on the packet. Observe is a pair: both absent, both 0, or both
/// 1. A pair is accepted only with outer code 0.05 and inner code POST. Any
/// other combination drops the request and does not register it. The window
/// lock is not held past this function, and never across `.await`.
fn open_oscore(
    ctx: &Mutex<OscoreContext>,
    packet: &Packet,
    inner: &Option<Vec<u8>>,
) -> Option<Packet> {
    if packet.block1.is_some() || packet.block2.is_some() {
        return None;
    }
    let option = packet.oscore.as_ref()?;
    let opened = {
        let mut guard = ctx.lock().unwrap_or_else(|error| error.into_inner());
        guard.open_request(option, &packet.payload).ok()?
    };
    if let Some(got) = plaintext_echo(&opened.plaintext) {
        let matches = inner.as_ref().is_some_and(|issued| issued == &got);
        if !matches {
            return None;
        }
    }
    let outer_observe = packet.observe;
    let opened = decode_plaintext(
        &opened.plaintext,
        packet.ty,
        packet.message_id,
        &packet.token,
        packet.echo.clone(),
        packet.request_tag.clone(),
        Some(opened.request),
    )
    .ok()?;
    if !observe_request_matches(outer_observe, opened.observe) {
        return None;
    }
    if matches!(opened.observe, Some(OBSERVE_REGISTER | OBSERVE_CANCEL))
        && (packet.code != CODE_FETCH || opened.code != CODE_POST)
    {
        return None;
    }
    Some(opened)
}

/// RFC 8613 §4.1.3.5.1. A request carries the original Observe on both sides,
/// and only as registration 0 or cancellation 1. Absence on both sides is an
/// ordinary POST.
fn observe_request_matches(outer: Option<u32>, inner: Option<u32>) -> bool {
    match (outer, inner) {
        (None, None) => true,
        (Some(OBSERVE_REGISTER), Some(OBSERVE_REGISTER)) => true,
        (Some(OBSERVE_CANCEL), Some(OBSERVE_CANCEL)) => true,
        _ => false,
    }
}

/// Three least significant bytes of a Partial IV. That is the notification
/// number RFC 8613 §7.4.1 puts in outer Observe.
fn partial_iv_number(piv: &[u8]) -> Option<u32> {
    if piv.is_empty() || piv.len() > 5 {
        return None;
    }
    let mut n = 0_u64;
    for byte in piv {
        n = (n << 8) | u64::from(*byte);
    }
    u32::try_from(n & u64::from(OBSERVE_MASK)).ok()
}

/// Echo carried in an OSCORE plaintext. The outer frame is not consulted.
pub(crate) fn plaintext_echo(plaintext: &[u8]) -> Option<Vec<u8>> {
    if plaintext.is_empty() {
        return None;
    }
    let mut synthetic = Vec::with_capacity(4 + plaintext.len());
    synthetic.push(0x40);
    synthetic.push(plaintext[0]);
    synthetic.extend_from_slice(&0_u16.to_be_bytes());
    synthetic.extend_from_slice(&plaintext[1..]);
    decode(&synthetic).ok().and_then(|packet| packet.echo)
}

fn plaintext_carries_echo(plaintext: &[u8]) -> bool {
    plaintext_echo(plaintext).is_some()
}

/// Splits a protected body so each outer datagram stays within 1152 bytes.
///
/// Class E options sit in the plaintext. Outer Echo is only on the first
/// datagram. Inner Echo is on the first plaintext. `first_reuses` sizes the
/// first option 9 as empty; every other piece budgets a 5-byte Partial IV.
/// A notice leaves inner Observe empty and budgets a 24-bit outer Observe.
fn plan_oscore_pieces(
    token_len: usize,
    base: &WireOptions,
    payload: &[u8],
    echo: &Option<Vec<u8>>,
    first_reuses: bool,
    inner: &Option<Vec<u8>>,
    notice: bool,
) -> Option<Vec<(WireOptions, Vec<u8>)>> {
    let single = WireOptions {
        observe: if notice { None } else { base.observe },
        uri_path: base.uri_path.clone(),
        content_format_json: base.content_format_json,
        echo: inner.clone(),
        ..WireOptions::default()
    };
    if payload.is_empty()
        || oscore_frame_fits(
            token_len,
            &single,
            payload,
            true,
            first_reuses,
            echo,
            notice,
        )
    {
        return Some(vec![(single, payload.to_vec())]);
    }
    for szx in (0..=6).rev() {
        let size = 1_usize << (szx + 4);
        let chunks: Vec<&[u8]> = payload.chunks(size).collect();
        if chunks.is_empty() {
            continue;
        }
        let mut pieces = Vec::with_capacity(chunks.len());
        let mut fits = true;
        for (index, chunk) in chunks.iter().enumerate() {
            let Some(num) = u32::try_from(index).ok() else {
                fits = false;
                break;
            };
            let mut options = single.clone();
            if index != 0 {
                options.echo = None;
            }
            options.block2 = Some(Block {
                num,
                more: index + 1 != chunks.len(),
                szx,
            });
            if !oscore_frame_fits(
                token_len,
                &options,
                chunk,
                index == 0,
                first_reuses,
                echo,
                notice,
            ) {
                fits = false;
                break;
            }
            pieces.push((options, chunk.to_vec()));
        }
        if fits {
            return Some(pieces);
        }
    }
    None
}

fn oscore_frame_fits(
    token_len: usize,
    options: &WireOptions,
    chunk: &[u8],
    first: bool,
    first_reuses: bool,
    echo: &Option<Vec<u8>>,
    notice: bool,
) -> bool {
    let header = if first && first_reuses {
        OscoreOption {
            piv: None,
            kid: None,
            kid_context: None,
        }
    } else {
        OscoreOption {
            piv: Some(vec![0; 5]),
            kid: None,
            kid_context: None,
        }
    };
    let mut outer = WireOptions {
        oscore: Some(header),
        ..WireOptions::default()
    };
    if first {
        outer.echo = echo.clone();
    }
    if notice {
        outer.observe = Some(OBSERVE_MASK);
    } else if first && matches!(options.observe, Some(OBSERVE_REGISTER | OBSERVE_CANCEL)) {
        outer.observe = options.observe;
    }
    let Ok(plain) = class_e_plaintext(CODE_CONTENT, options, chunk) else {
        return false;
    };
    let token = vec![0_u8; token_len];
    let cipher = vec![0_u8; plain.len() + 8];
    encode_with(TYPE_CON, CODE_CHANGED, 1, &token, &outer, &cipher)
        .is_ok_and(|bytes| bytes.len() <= MAX_PACKET)
}

fn seal_oscore_frames(
    ctx: &Mutex<OscoreContext>,
    token: &[u8],
    outer_code: u8,
    ids: &[(u8, u16)],
    pieces: &[(WireOptions, Vec<u8>)],
    echo: &Option<Vec<u8>>,
    binding: &OscoreRequest,
    first_reuses: bool,
    notice: bool,
) -> Option<Vec<Vec<u8>>> {
    if ids.len() != pieces.len() {
        return None;
    }
    let mut guard = ctx.lock().unwrap_or_else(|error| error.into_inner());
    let mut out = Vec::with_capacity(pieces.len());
    for (index, (opts, chunk)) in pieces.iter().enumerate() {
        let fresh = !(first_reuses && index == 0);
        let sealed = guard
            .seal_response(CODE_CONTENT, opts, chunk, binding, fresh)
            .ok()?;
        let (ty, id) = ids[index];
        let outer_observe = if notice {
            let piv = sealed.header.piv.as_deref()?;
            Some(partial_iv_number(piv)?)
        } else if index == 0 && matches!(opts.observe, Some(OBSERVE_REGISTER | OBSERVE_CANCEL)) {
            opts.observe
        } else {
            None
        };
        let mut outer = WireOptions {
            oscore: Some(sealed.header),
            observe: outer_observe,
            ..WireOptions::default()
        };
        if index == 0 {
            outer.echo = echo.clone();
        }
        let bytes = encode_with(ty, outer_code, id, token, &outer, &sealed.ciphertext).ok()?;
        if bytes.len() > MAX_PACKET {
            return None;
        }
        out.push(bytes);
    }
    Some(out)
}

pub(crate) fn take_request(
    inbox: &mut HashMap<AssemblyKey, BlockAssembly>,
    packet: &Packet,
) -> RequestBody {
    let Some(block) = packet.block1.clone() else {
        if packet.payload.len() > MAX_MESSAGE_BYTES {
            return RequestBody::Drop;
        }
        if !size1_matches(packet.size1, packet.payload.len()) {
            return RequestBody::Drop;
        }
        return RequestBody::Ready(packet.payload.clone());
    };
    let key = assembly_key(&packet.token, &packet.request_tag);
    if let Some(assembly) = inbox.get(&key) {
        if !assembly.same_tag(&packet.request_tag) {
            return RequestBody::Incomplete;
        }
    } else if inbox.len() >= INBOX_CAP {
        if let Some(old) = inbox.keys().next().cloned() {
            inbox.remove(&old);
        }
    }
    let step = {
        let assembly = inbox.entry(key.clone()).or_default();
        assembly.remember_tag(&packet.request_tag);
        assembly.note_size1(packet.size1);
        if assembly.size1_conflicts() {
            Assembled::Conflict
        } else {
            match assembly.push(&block, packet.payload.clone()) {
                Some(body) if assembly.size1_accepts(body.len()) => Assembled::Ready(body),
                Some(_) => Assembled::Conflict,
                None => Assembled::Wait,
            }
        }
    };
    match step {
        Assembled::Wait => RequestBody::Incomplete,
        Assembled::Conflict => {
            inbox.remove(&key);
            RequestBody::Drop
        }
        Assembled::Ready(body) => {
            inbox.remove(&key);
            if body.len() > MAX_MESSAGE_BYTES {
                RequestBody::Drop
            } else {
                RequestBody::Ready(body)
            }
        }
    }
}

enum Assembled {
    Wait,
    Conflict,
    Ready(Vec<u8>),
}

struct HeldPeer {
    context: TransportContext,
    _permit: AssociationPermit,
    notify: Option<mpsc::Receiver<Vec<u8>>>,
    observe: Arc<Mutex<ObserveState>>,
}

/// One Observe registration. `next` is the 24-bit value of the next notice.
struct ObserveSlot {
    token: Vec<u8>,
    next: u32,
    /// Request kid and Partial IV when this registration arrived through OSCORE.
    oscore: Option<OscoreRequest>,
}

/// Registrations of one peer. The notify task reads this at send time.
///
/// `engaged` stays set after the last token is removed, so the next document
/// is not sent on a fresh token.
#[derive(Default)]
struct ObserveState {
    engaged: bool,
    slots: Vec<ObserveSlot>,
}

struct PeerGuard<P: JsonRpcProtocol> {
    protocol: Arc<P>,
    peers: HashMap<SocketAddr, HeldPeer>,
}

impl<P: JsonRpcProtocol> PeerGuard<P> {
    fn open(&mut self, peer: SocketAddr, wsu2: bool) -> Option<TransportContext> {
        if let Some(held) = self.peers.get(&peer) {
            return Some(held.context.clone());
        }
        let context = TransportContext {
            transport: if wsu2 { "ws-coap" } else { "coap" }.to_owned(),
            connection_id: peer.to_string(),
        };
        let permit = self.protocol.try_admit()?;
        self.protocol.session_opened(&context);
        let (tx, rx) = mpsc::channel(STREAM_BUFFER);
        self.protocol.bind_notify(&context, tx);
        self.peers.insert(
            peer,
            HeldPeer {
                context: context.clone(),
                _permit: permit,
                notify: Some(rx),
                observe: Arc::new(Mutex::new(ObserveState::default())),
            },
        );
        Some(context)
    }

    fn take_notify(&mut self, peer: SocketAddr) -> Option<mpsc::Receiver<Vec<u8>>> {
        self.peers.get_mut(&peer)?.notify.take()
    }

    fn observe_of(&self, peer: SocketAddr) -> Option<Arc<Mutex<ObserveState>>> {
        self.peers.get(&peer).map(|held| Arc::clone(&held.observe))
    }
}

/// Observe 0 registers a non-empty token. Observe 1 removes it.
///
/// Any other value does neither. The returned value is what the Content
/// acknowledgement carries. It does not advance the counter: the next
/// notification sends this value and then advances it.
fn registration_value(state: &Mutex<ObserveState>, packet: &Packet) -> Option<u32> {
    if packet.token.is_empty() {
        return None;
    }
    let mut state = state.lock().unwrap_or_else(|error| error.into_inner());
    match packet.observe {
        Some(OBSERVE_REGISTER) => {
            state.engaged = true;
            if let Some(slot) = state.slots.iter_mut().find(|slot| slot.token == packet.token) {
                if packet.oscore_request.is_some() {
                    slot.oscore = packet.oscore_request.clone();
                }
                return Some(slot.next & OBSERVE_MASK);
            }
            state.slots.push(ObserveSlot {
                token: packet.token.clone(),
                next: 0,
                oscore: packet.oscore_request.clone(),
            });
            Some(0)
        }
        Some(OBSERVE_CANCEL) => {
            state.slots.retain(|slot| slot.token != packet.token);
            None
        }
        _ => None,
    }
}

/// Active tokens, or one fresh token when this peer never registered.
///
/// An engaged peer with no tokens left yields nothing: the document is not
/// sent on a new token. Counters advance here, before any await.
fn notify_targets(
    state: &Mutex<ObserveState>,
    ids: &AtomicU16,
) -> Vec<(Vec<u8>, Option<u32>, Option<OscoreRequest>)> {
    let mut state = state.lock().unwrap_or_else(|error| error.into_inner());
    if state.slots.is_empty() {
        if state.engaged {
            return Vec::new();
        }
        let token = alloc_non_id(ids).to_be_bytes().to_vec();
        return vec![(token, None, None)];
    }
    state
        .slots
        .iter_mut()
        .map(|slot| {
            let value = slot.next & OBSERVE_MASK;
            slot.next = value.wrapping_add(1) & OBSERVE_MASK;
            (slot.token.clone(), Some(value), slot.oscore.clone())
        })
        .collect()
}

fn spawn_notify(
    socket: Arc<UdpSocket>,
    peer: SocketAddr,
    wsu2: bool,
    mut incoming: mpsc::Receiver<Vec<u8>>,
    observe: Arc<Mutex<ObserveState>>,
    echo: Arc<Mutex<EchoSlot>>,
    oscore: Option<Arc<Mutex<OscoreContext>>>,
) {
    tokio::spawn(async move {
        let ids = AtomicU16::new(1);
        while let Some(document) = incoming.recv().await {
            if send_notify(
                &socket,
                peer,
                wsu2,
                &ids,
                &document,
                &observe,
                &echo,
                oscore.as_deref(),
            )
            .await
                == NotifyStep::Stop
            {
                break;
            }
        }
    });
}

#[derive(PartialEq, Eq)]
enum NotifyStep {
    Next,
    Stop,
}

/// One document on the registrations that exist at send time.
///
/// A peer that never registered gets one new 2-byte token, `NON` / Content,
/// and no Observe option. Each active registration gets one full copy, the
/// same token, and one Observe value on every Block2 frame. An engaged peer
/// with no tokens left sends nothing. `frame_payload`, `split_body`, or
/// `encode_with` failing stops the task. A `send_to` error drops the rest of
/// this document and allows the next one. While the socket Echo slot is set,
/// the first frame of each copy carries those bytes. Later Block2 frames of
/// that copy do not. The copy does not consume the slot or change freshness.
/// A registration that arrived through OSCORE is itself an OSCORE message:
/// option 9, a new Partial IV, and a protected body. Its outer code stays
/// Content. Inner Observe is empty. Outer Observe is that Partial IV's
/// number. Echo on that copy stays outside and only on the first frame.
async fn send_notify(
    socket: &UdpSocket,
    peer: SocketAddr,
    wsu2: bool,
    ids: &AtomicU16,
    document: &[u8],
    observe: &Mutex<ObserveState>,
    echo: &Mutex<EchoSlot>,
    oscore: Option<&Mutex<OscoreContext>>,
) -> NotifyStep {
    let Some(payload) = frame_payload(document, wsu2) else {
        return NotifyStep::Stop;
    };
    let targets = notify_targets(observe, ids);
    if targets.is_empty() {
        return NotifyStep::Next;
    }
    // Copied out of the lock before any send. A notification is not a POST.
    let echo_bytes = issued_echo(echo);
    let inner_echo = issued_inner(echo);
    let mut frames = Vec::new();
    for (token, observe_value, binding) in &targets {
        if let Some(binding) = binding {
            let Some(ctx) = oscore else {
                return NotifyStep::Stop;
            };
            let options = document_options(document);
            let Some(pieces) = plan_oscore_pieces(
                token.len(),
                &options,
                &payload,
                &echo_bytes,
                false,
                &inner_echo,
                true,
            )
            else {
                return NotifyStep::Stop;
            };
            let frame_ids = (0..pieces.len())
                .map(|_| (TYPE_NON, alloc_non_id(ids)))
                .collect::<Vec<_>>();
            let Some(sealed) = seal_oscore_frames(
                ctx,
                token,
                CODE_CONTENT,
                &frame_ids,
                &pieces,
                &echo_bytes,
                binding,
                false,
                true,
            ) else {
                return NotifyStep::Stop;
            };
            frames.extend(sealed);
            continue;
        }
        let mut options = document_options(document);
        options.observe = *observe_value;
        options.echo = echo_bytes.clone();
        set_response_size(&mut options, &payload);
        let Ok(mut pieces) = split_body(token.len(), options, &payload, false) else {
            return NotifyStep::Stop;
        };
        echo_on_first_frame_only(&mut pieces);
        for (opts, chunk) in &pieces {
            let id = alloc_non_id(ids);
            let Ok(bytes) = encode_with(TYPE_NON, CODE_CONTENT, id, token, opts, chunk) else {
                return NotifyStep::Stop;
            };
            if bytes.len() > MAX_PACKET {
                return NotifyStep::Stop;
            }
            frames.push(bytes);
        }
    }
    for bytes in &frames {
        if socket.send_to(bytes, peer).await.is_err() {
            return NotifyStep::Next;
        }
    }
    NotifyStep::Next
}

fn alloc_non_id(ids: &AtomicU16) -> u16 {
    loop {
        let id = ids.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

impl<P: JsonRpcProtocol> Drop for PeerGuard<P> {
    fn drop(&mut self) {
        for held in self.peers.values() {
            self.protocol.session_closed(&held.context);
        }
    }
}

async fn drive_stream<P>(
    socket: &UdpSocket,
    peer: SocketAddr,
    protocol: &P,
    context: &TransportContext,
    request_id: u16,
    token: Vec<u8>,
    document: Vec<u8>,
    cache: &mut Cache,
    wsu2: bool,
    stop: &CancellationToken,
    buffer: &mut [u8],
    ack_observe: Option<u32>,
    echo: &Mutex<EchoSlot>,
    binding: Option<OscoreRequest>,
    oscore: Option<&Mutex<OscoreContext>>,
) where
    P: SessionProtocol,
{
    let (egress, mut frames) = Egress::channel(STREAM_BUFFER);
    let handling = protocol.on_message(&document, &egress, context);
    tokio::pin!(handling);
    let mut ready: VecDeque<Bytes> = VecDeque::new();
    let mut handler_done = false;
    let mut tail: Option<Bytes> = None;
    let mut pending: Option<PendingPush> = None;
    let mut last_id = request_id;
    let mut first = true;
    let mut sent_any = false;
    loop {
        if pending.is_none()
            && let Some(frame) = ready.pop_front()
        {
            if !send_frame(
                socket,
                peer,
                cache,
                wsu2,
                request_id,
                &token,
                &mut last_id,
                &mut first,
                &mut pending,
                &mut sent_any,
                &frame,
                ack_observe,
                echo,
                binding.as_ref(),
                oscore,
            )
            .await
            {
                egress.cancel();
                break;
            }
            continue;
        }
        if handler_done && pending.is_none() && ready.is_empty() {
            if let Some(document) = tail.take() {
                if !send_frame(
                    socket,
                    peer,
                    cache,
                    wsu2,
                    request_id,
                    &token,
                    &mut last_id,
                    &mut first,
                    &mut pending,
                    &mut sent_any,
                    &document,
                    ack_observe,
                    echo,
                    binding.as_ref(),
                    oscore,
                )
                .await
                {
                    egress.cancel();
                }
                continue;
            }
            if !sent_any {
                let _ = send_empty(socket, peer, cache, request_id, &token).await;
            }
            break;
        }
        let wait = pending
            .as_ref()
            .map(|item| item.deadline.saturating_duration_since(Instant::now()))
            .unwrap_or(Duration::ZERO);
        tokio::select! {
            biased;
            _ = stop.cancelled() => {
                egress.cancel();
                break;
            }
            received = socket.recv_from(buffer) => {
                let Ok((size, from)) = received else {
                    egress.cancel();
                    break;
                };
                if from != peer || size == 0 || size > MAX_PACKET {
                    continue;
                }
                let Ok(incoming) = decode(&buffer[..size]) else {
                    continue;
                };
                if incoming.ty == TYPE_ACK
                    && incoming.token == token
                    && pending.as_ref().is_some_and(|item| item.id == incoming.message_id)
                {
                    pending = None;
                    continue;
                }
                if incoming.ty == TYPE_CON && incoming.message_id == request_id {
                    if let Some(saved) = cache.fresh(peer, request_id) {
                        for datagram in saved {
                            let _ = socket.send_to(&datagram, peer).await;
                        }
                    }
                }
            }
            _ = tokio::time::sleep(wait), if pending.is_some() => {
                let Some(item) = pending.as_mut() else {
                    continue;
                };
                let next = item.retransmits_sent.saturating_add(1);
                let Some(pause) = retransmit_delay(ACK_TIMEOUT, item.draw, next) else {
                    egress.cancel();
                    break;
                };
                item.retransmits_sent = next;
                item.deadline = Instant::now() + pause;
                let bytes = item.bytes.clone();
                if socket.send_to(&bytes, peer).await.is_err() {
                    egress.cancel();
                    break;
                }
            }
            frame = frames.recv(), if !handler_done => {
                if let Some(frame) = frame {
                    ready.push_back(frame);
                }
            }
            result = &mut handling, if !handler_done => {
                handler_done = true;
                while let Ok(frame) = frames.try_recv() {
                    ready.push_back(frame);
                }
                if let Ok(Some(document)) = result {
                    tail = Some(document);
                }
            }
        }
    }
}

struct PendingPush {
    id: u16,
    bytes: Vec<u8>,
    retransmits_sent: u32,
    draw: u16,
    deadline: Instant,
}

async fn send_frame(
    socket: &UdpSocket,
    peer: SocketAddr,
    cache: &mut Cache,
    wsu2: bool,
    request_id: u16,
    token: &[u8],
    last_id: &mut u16,
    first: &mut bool,
    pending: &mut Option<PendingPush>,
    sent_any: &mut bool,
    frame: &[u8],
    ack_observe: Option<u32>,
    echo: &Mutex<EchoSlot>,
    binding: Option<&OscoreRequest>,
    oscore: Option<&Mutex<OscoreContext>>,
) -> bool {
    let Some(payload) = frame_payload(frame, wsu2) else {
        return false;
    };
    // The value is the one `registration_value` already returned. Every frame
    // of this registration carries it. A cancel and a request without Observe
    // pass `None`, so those frames stay without the option. `split_body`
    // copies these options onto every Block2 piece of this frame. Echo is
    // included in that size, then removed from every piece after the first.
    let mut options = document_options(frame);
    options.observe = ack_observe;
    options.echo = issued_echo(echo);
    if let Some(binding) = binding {
        let Some(ctx) = oscore else {
            return false;
        };
        let echo_bytes = options.echo.clone();
        let inner_echo = issued_inner(echo);
        let Some(pieces) = plan_oscore_pieces(
            token.len(),
            &options,
            &payload,
            &echo_bytes,
            *first,
            &inner_echo,
            false,
        )
        else {
            return false;
        };
        let mut cursor = *last_id;
        let mut ids = Vec::with_capacity(pieces.len());
        for index in 0..pieces.len() {
            if index == 0 && *first {
                ids.push((TYPE_ACK, request_id));
            } else {
                cursor = next_message_id(cursor);
                ids.push((TYPE_CON, cursor));
            }
        }
        let Some(sealed) = seal_oscore_frames(
            ctx,
            token,
            CODE_CONTENT,
            &ids,
            &pieces,
            &echo_bytes,
            binding,
            *first,
            false,
        ) else {
            return false;
        };
        for bytes in &sealed {
            if socket.send_to(bytes, peer).await.is_err() {
                return false;
            }
        }
        if *first {
            cache.store_all(peer, request_id, sealed.clone());
            *first = false;
        }
        *last_id = cursor;
        *sent_any = true;
        if let Some((id, bytes)) = ids.iter().zip(sealed.iter()).rev().find_map(
            |(&(ty, id), bytes)| (ty == TYPE_CON).then(|| (id, bytes.clone())),
        ) {
            let draw = production_draw();
            let pause = retransmit_delay(ACK_TIMEOUT, draw, 0).unwrap_or(ACK_TIMEOUT);
            *pending = Some(PendingPush {
                id,
                bytes,
                retransmits_sent: 0,
                draw,
                deadline: Instant::now() + pause,
            });
        }
        return true;
    }
    set_response_size(&mut options, &payload);
    let Ok(mut pieces) = split_body(token.len(), options.clone(), &payload, false) else {
        return false;
    };
    echo_on_first_frame_only(&mut pieces);
    let mut cursor = *last_id;
    let mut encoded = Vec::with_capacity(pieces.len());
    for (index, (opts, chunk)) in pieces.iter().enumerate() {
        let (ty, id) = if index == 0 && *first {
            (TYPE_ACK, request_id)
        } else {
            cursor = next_message_id(cursor);
            (TYPE_CON, cursor)
        };
        let Ok(bytes) = encode_with(ty, CODE_CONTENT, id, token, opts, chunk) else {
            return false;
        };
        if bytes.len() > MAX_PACKET {
            return false;
        }
        encoded.push((ty, id, bytes));
    }
    if encoded.is_empty() {
        return false;
    }
    for (_, _, bytes) in &encoded {
        if socket.send_to(bytes, peer).await.is_err() {
            return false;
        }
    }
    if *first {
        let series = encoded
            .iter()
            .map(|(_, _, bytes)| bytes.clone())
            .collect::<Vec<_>>();
        cache.store_all(peer, request_id, series);
        *first = false;
    }
    *last_id = cursor;
    *sent_any = true;
    if let Some((id, bytes)) = encoded
        .iter()
        .rev()
        .find_map(|(ty, id, bytes)| (*ty == TYPE_CON).then_some((*id, bytes.clone())))
    {
        let draw = production_draw();
        let pause = retransmit_delay(ACK_TIMEOUT, draw, 0).unwrap_or(ACK_TIMEOUT);
        *pending = Some(PendingPush {
            id,
            bytes,
            retransmits_sent: 0,
            draw,
            deadline: Instant::now() + pause,
        });
    }
    true
}

async fn send_empty(
    socket: &UdpSocket,
    peer: SocketAddr,
    cache: &mut Cache,
    request_id: u16,
    token: &[u8],
) -> bool {
    let Ok(bytes) = encode(TYPE_ACK, CODE_EMPTY, request_id, token, b"") else {
        return false;
    };
    cache.store(peer, request_id, bytes.clone());
    socket.send_to(&bytes, peer).await.is_ok()
}

fn frame_payload(frame: &[u8], wsu2: bool) -> Option<Vec<u8>> {
    if frame.len() > MAX_MESSAGE_BYTES {
        return None;
    }
    if wsu2 {
        wsu2::encode_document(frame).ok()
    } else {
        Some(frame.to_vec())
    }
}

fn document_of(payload: &[u8], wsu2: bool) -> Option<Vec<u8>> {
    if !wsu2 {
        return Some(payload.to_vec());
    }
    match wsu2::decode_frame(payload).ok()? {
        Frame::Document(document) => Some(document),
        Frame::Close | Frame::Control => None,
    }
}

async fn reply_unary<P>(
    packet: &Packet,
    protocol: &P,
    context: &TransportContext,
    wsu2: bool,
    document: &[u8],
    observe: Option<u32>,
    echo: &Mutex<EchoSlot>,
    oscore: Option<&Mutex<OscoreContext>>,
) -> Option<Vec<Vec<u8>>>
where
    P: JsonRpcProtocol,
{
    let (payload, mut options) = match protocol
        .handle_message_with_context(document, context)
        .await
    {
        Some(body) => {
            let payload = frame_payload(&body, wsu2)?;
            let mut options = document_options(&body);
            options.observe = observe;
            (payload, options)
        }
        None => {
            let bytes = encode(TYPE_ACK, CODE_EMPTY, packet.message_id, &packet.token, b"").ok()?;
            return Some(vec![bytes]);
        }
    };
    options.echo = issued_echo(echo);
    if let Some(binding) = &packet.oscore_request {
        let ctx = oscore?;
        let echo_bytes = options.echo.clone();
        let inner_echo = issued_inner(echo);
        let pieces = plan_oscore_pieces(
            packet.token.len(),
            &options,
            &payload,
            &echo_bytes,
            true,
            &inner_echo,
            false,
        )?;
        let mut last_id = packet.message_id;
        let mut ids = Vec::with_capacity(pieces.len());
        for index in 0..pieces.len() {
            if index == 0 {
                ids.push((TYPE_ACK, packet.message_id));
            } else {
                last_id = next_message_id(last_id);
                ids.push((TYPE_CON, last_id));
            }
        }
        let outer_code = if matches!(options.observe, Some(OBSERVE_REGISTER | OBSERVE_CANCEL)) {
            CODE_CONTENT
        } else {
            CODE_CHANGED
        };
        return seal_oscore_frames(
            ctx,
            &packet.token,
            outer_code,
            &ids,
            &pieces,
            &echo_bytes,
            binding,
            true,
            false,
        );
    }
    set_response_size(&mut options, &payload);
    let mut pieces = split_body(packet.token.len(), options, &payload, false).ok()?;
    echo_on_first_frame_only(&mut pieces);
    let mut out = Vec::with_capacity(pieces.len());
    let mut last_id = packet.message_id;
    for (index, (opts, chunk)) in pieces.iter().enumerate() {
        let (ty, id) = if index == 0 {
            (TYPE_ACK, packet.message_id)
        } else {
            last_id = next_message_id(last_id);
            (TYPE_CON, last_id)
        };
        let bytes = encode_with(ty, CODE_CONTENT, id, &packet.token, opts, chunk).ok()?;
        if bytes.len() > MAX_PACKET {
            return None;
        }
        out.push(bytes);
    }
    if out.is_empty() {
        return None;
    }
    Some(out)
}

struct Slot {
    expires: Instant,
    packets: Vec<Vec<u8>>,
}

#[derive(Default)]
struct Cache {
    slots: HashMap<(SocketAddr, u16), Slot>,
    order: VecDeque<(SocketAddr, u16)>,
}

impl Cache {
    fn fresh(&mut self, peer: SocketAddr, message_id: u16) -> Option<Vec<Vec<u8>>> {
        let key = (peer, message_id);
        let expired = self
            .slots
            .get(&key)
            .is_some_and(|slot| slot.expires <= Instant::now());
        if expired {
            self.slots.remove(&key);
            self.order.retain(|id| *id != key);
            return None;
        }
        self.slots.get(&key).map(|slot| slot.packets.clone())
    }

    fn store(&mut self, peer: SocketAddr, message_id: u16, packet: Vec<u8>) {
        self.store_all(peer, message_id, vec![packet]);
    }

    fn store_all(&mut self, peer: SocketAddr, message_id: u16, packets: Vec<Vec<u8>>) {
        let key = (peer, message_id);
        if let Some(slot) = self.slots.get_mut(&key) {
            slot.expires = Instant::now() + exchange_lifetime();
            slot.packets = packets;
            return;
        }
        while self.slots.len() >= CACHE_CAP {
            let Some(old) = self.order.pop_front() else {
                break;
            };
            self.slots.remove(&old);
        }
        self.order.push_back(key);
        self.slots.insert(
            key,
            Slot {
                expires: Instant::now() + exchange_lifetime(),
                packets,
            },
        );
    }
}

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}

/// Wait after a transmission.
///
/// `draw` is `0..=1000`. `0` is `ack_timeout`. `1000` is `ack_timeout * 3/2`.
/// `retransmits_sent` is how many retransmissions have already gone out, so
/// `0` is the wait after the initial send and `4` is the wait after the
/// fourth retransmission. A fifth retransmission is not scheduled.
fn retransmit_delay(ack_timeout: Duration, draw: u16, retransmits_sent: u32) -> Option<Duration> {
    if retransmits_sent > MAX_RETRANSMIT {
        return None;
    }
    let draw = u32::from(draw.min(DRAW_SCALE));
    let extra = ack_timeout / 2u32;
    let initial = ack_timeout.saturating_add(extra.saturating_mul(draw) / u32::from(DRAW_SCALE));
    Some(initial.saturating_mul(1_u32 << retransmits_sent))
}

fn production_draw() -> u16 {
    let mut bytes = [0_u8; 2];
    if getrandom::getrandom(&mut bytes).is_err() {
        return 0;
    }
    u16::from_le_bytes(bytes) % (DRAW_SCALE + 1)
}

/// `MAX_TRANSMIT_SPAN + 2 * MAX_LATENCY + PROCESSING_DELAY` at the production constants.
fn exchange_lifetime() -> Duration {
    let span = ACK_TIMEOUT.saturating_mul(15).saturating_mul(3) / 2u32;
    span.saturating_add(MAX_LATENCY.saturating_mul(2))
        .saturating_add(ACK_TIMEOUT)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use json_rpc_transport::{
        Egress, JsonRpcProtocol, ProtocolFuture, RpcClientTransport, SessionFuture,
        SessionProtocol, TransportContext,
    };
    use tokio::{net::{TcpStream, UdpSocket}, sync::mpsc, time::timeout};
    use tokio_tungstenite::{
        client_async_with_config,
        tungstenite::{client::ClientRequestBuilder, Message},
    };

    use super::{
        ACK_TIMEOUT, CoapClientTransport, DRAW_SCALE, MAX_LATENCY, MAX_RETRANSMIT, OscoreContext,
        exchange_lifetime, retransmit_delay, serve_coap, serve_coap_oscore, serve_ws_coap_udp,
    };
    use crate::coap_ws::{decode_message, encode_message, read_frame, write_frame, ws_config};
    use crate::serve_ws_coap;
    use crate::coap::{
        AssemblyKey, Block, CODE_CHANGED, CODE_CONTENT, CODE_EMPTY, CODE_POST, MAX_PACKET,
        OscoreOption, OscoreRequest, Packet, TYPE_ACK, TYPE_CON, TYPE_NON, TYPE_RST, WireOptions,
        assembly_key, decode, decode_plaintext, encode, encode_with,
    };
    use crate::wsu2;

    struct Counted {
        hits: Arc<AtomicUsize>,
    }

    impl JsonRpcProtocol for Counted {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            self.hits.fetch_add(1, Ordering::Relaxed);
            let echo = input.to_vec();
            Box::pin(async move { Some(Bytes::from(echo)) })
        }
    }

    impl SessionProtocol for Counted {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            let echoed = Bytes::from(input.to_vec());
            Box::pin(async move { Ok(Some(echoed)) })
        }
    }

    struct GroupBody {
        hits: Arc<AtomicUsize>,
        body: Arc<Mutex<Vec<u8>>>,
    }

    impl JsonRpcProtocol for GroupBody {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            self.hits.fetch_add(1, Ordering::Relaxed);
            {
                let mut slot = self.body.lock().unwrap_or_else(|error| error.into_inner());
                *slot = input.to_vec();
            }
            let echo = input.to_vec();
            Box::pin(async move { Some(Bytes::from(echo)) })
        }
    }

    impl SessionProtocol for GroupBody {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            let echoed = Bytes::from(input.to_vec());
            Box::pin(async move { Ok(Some(echoed)) })
        }
    }

    /// Each entry returns its own body. The request document is not copied out.
    struct DistinctBodies {
        hits: Arc<AtomicUsize>,
    }

    impl JsonRpcProtocol for DistinctBodies {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            let n = self.hits.fetch_add(1, Ordering::Relaxed);
            let body: &'static [u8] = match n {
                0 => b"first-body",
                1 => b"second-body",
                _ => b"plain-body",
            };
            Box::pin(async move { Some(Bytes::from_static(body)) })
        }
    }

    impl SessionProtocol for DistinctBodies {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            let echoed = Bytes::from(input.to_vec());
            Box::pin(async move { Ok(Some(echoed)) })
        }
    }

    struct ObserveProbe {
        tx: std::sync::Mutex<Option<mpsc::Sender<Vec<u8>>>>,
    }

    impl ObserveProbe {
        fn new() -> Self {
            Self {
                tx: std::sync::Mutex::new(None),
            }
        }

        fn sender(&self) -> mpsc::Sender<Vec<u8>> {
            self.tx
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
                .expect("bind_notify")
        }
    }

    impl JsonRpcProtocol for ObserveProbe {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            let echo = input.to_vec();
            Box::pin(async move { Some(Bytes::from(echo)) })
        }

        fn bind_notify(&self, _context: &TransportContext, sender: mpsc::Sender<Vec<u8>>) {
            *self.tx.lock().unwrap_or_else(|error| error.into_inner()) = Some(sender);
        }
    }

    impl SessionProtocol for ObserveProbe {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            let echoed = Bytes::from(input.to_vec());
            Box::pin(async move { Ok(Some(echoed)) })
        }
    }

    /// Counts handler calls and keeps the notify sender.
    struct CountedObserve {
        hits: Arc<AtomicUsize>,
        tx: std::sync::Mutex<Option<mpsc::Sender<Vec<u8>>>>,
    }

    impl CountedObserve {
        fn new(hits: Arc<AtomicUsize>) -> Self {
            Self {
                hits,
                tx: std::sync::Mutex::new(None),
            }
        }

        fn sender(&self) -> mpsc::Sender<Vec<u8>> {
            self.tx
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
                .expect("bind_notify")
        }
    }

    impl JsonRpcProtocol for CountedObserve {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            self.hits.fetch_add(1, Ordering::Relaxed);
            let echo = input.to_vec();
            Box::pin(async move { Some(Bytes::from(echo)) })
        }

        fn bind_notify(&self, _context: &TransportContext, sender: mpsc::Sender<Vec<u8>>) {
            *self.tx.lock().unwrap_or_else(|error| error.into_inner()) = Some(sender);
        }
    }

    impl SessionProtocol for CountedObserve {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            let echoed = Bytes::from(input.to_vec());
            Box::pin(async move { Ok(Some(echoed)) })
        }
    }

    struct TwoFrames;

    impl JsonRpcProtocol for TwoFrames {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            Box::pin(async move { Some(Bytes::from_static(b"unary")) })
        }
    }

    impl SessionProtocol for TwoFrames {
        fn on_message<'a>(
            &'a self,
            _input: &'a [u8],
            egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            Box::pin(async move {
                let _ = egress.send(Bytes::from_static(br#"{"n":1}"#)).await;
                let _ = egress.send(Bytes::from_static(br#"{"n":2}"#)).await;
                Ok(None)
            })
        }
    }

    /// Two stream frames plus the notify sender the listener binds.
    struct StreamObserve {
        tx: std::sync::Mutex<Option<mpsc::Sender<Vec<u8>>>>,
    }

    impl StreamObserve {
        fn new() -> Self {
            Self {
                tx: std::sync::Mutex::new(None),
            }
        }

        fn sender(&self) -> mpsc::Sender<Vec<u8>> {
            self.tx
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
                .expect("bind_notify")
        }
    }

    impl JsonRpcProtocol for StreamObserve {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            let echo = input.to_vec();
            Box::pin(async move { Some(Bytes::from(echo)) })
        }

        fn bind_notify(&self, _context: &TransportContext, sender: mpsc::Sender<Vec<u8>>) {
            *self.tx.lock().unwrap_or_else(|error| error.into_inner()) = Some(sender);
        }
    }

    impl SessionProtocol for StreamObserve {
        fn on_message<'a>(
            &'a self,
            _input: &'a [u8],
            egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            Box::pin(async move {
                let _ = egress.send(Bytes::from_static(br#"{"n":1}"#)).await;
                let _ = egress.send(Bytes::from_static(br#"{"n":2}"#)).await;
                Ok(None)
            })
        }
    }

    #[tokio::test]
    async fn repeated_message_id_reuses_the_body() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let packet = encode(TYPE_CON, CODE_POST, 7, &[0xaa, 0xbb], b"{}").unwrap();
        socket.send_to(&packet, server.local_addr()).await.unwrap();
        let mut buffer = [0_u8; MAX_PACKET];
        let (first, _) = timeout(Duration::from_secs(1), socket.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        let first = buffer[..first].to_vec();
        socket.send_to(&packet, server.local_addr()).await.unwrap();
        let (second, _) = timeout(Duration::from_secs(1), socket.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first, buffer[..second]);
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        server.shutdown().await;
    }

    fn max_age_post(
        message_id: u16,
        token: &[u8],
        document: &[u8],
        max_age: Option<u32>,
        wsu2: bool,
    ) -> Vec<u8> {
        let payload = if wsu2 {
            wsu2::encode_document(document).unwrap()
        } else {
            document.to_vec()
        };
        encode_with(
            TYPE_CON,
            CODE_POST,
            message_id,
            token,
            &WireOptions {
                max_age,
                ..WireOptions::default()
            },
            &payload,
        )
        .unwrap()
    }

    fn truncated_max_age(message_id: u16, token: &[u8], document: &[u8], wsu2: bool) -> Vec<u8> {
        let payload = if wsu2 {
            wsu2::encode_document(document).unwrap()
        } else {
            document.to_vec()
        };
        let mut bytes = vec![0x40 | u8::try_from(token.len()).unwrap(), CODE_POST];
        bytes.extend_from_slice(&message_id.to_be_bytes());
        bytes.extend_from_slice(token);
        bytes.extend_from_slice(&[0xd5, 0x01, 1, 2, 3, 4, 5]);
        bytes.push(0xff);
        bytes.extend_from_slice(&payload);
        bytes
    }

    fn own_body(packet: &Packet, expected: &[u8], wsu2: bool) {
        assert_eq!(packet.ty, TYPE_ACK);
        assert_eq!(packet.code, CODE_CONTENT);
        assert!(packet.max_age.is_none());
        assert_eq!(
            packet.size2,
            Some(u32::try_from(packet.payload.len()).unwrap())
        );
        if wsu2 {
            assert!(packet.payload.starts_with(b"WSU2"));
            assert_eq!(packet.payload[4], 1);
            match wsu2::decode_frame(&packet.payload).unwrap() {
                wsu2::Frame::Document(document) => assert_eq!(document, expected),
                other => panic!("ws-coap document {other:?}"),
            }
        } else {
            assert_eq!(packet.payload, expected);
        }
    }

    async fn max_age_on(wsu2: bool) {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = super::listen(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(DistinctBodies {
                hits: Arc::clone(&hits),
            }),
            wsu2,
            None,
            None,
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let document = br#"{"jsonrpc":"2.0","id":1,"method":"echo","params":["payload"]}"#;
        let token = if wsu2 { [0x21_u8, 0x01] } else { [0x11, 0x01] };
        let base = if wsu2 { 21 } else { 11 };

        let first = max_age_post(base, &token, document, Some(0), wsu2);
        let opened = decode(&first).unwrap();
        assert_eq!(opened.max_age, Some(0));
        socket.send_to(&first, server.local_addr()).await.unwrap();
        let first_ack = recv_bytes(&socket).await;
        let first_packet = decode(&first_ack).unwrap();
        assert_eq!(first_packet.message_id, base);
        assert_eq!(first_packet.token, token);
        own_body(&first_packet, b"first-body", wsu2);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        socket.send_to(&first, server.local_addr()).await.unwrap();
        let replay = recv_bytes(&socket).await;
        assert_eq!(replay, first_ack);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let reused = max_age_post(base + 1, &token, document, Some(0), wsu2);
        socket.send_to(&reused, server.local_addr()).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let second_token = [token[0], 0x02];
        let second = max_age_post(base + 2, &second_token, document, Some(60), wsu2);
        let opened = decode(&second).unwrap();
        assert_eq!(opened.max_age, Some(60));
        if wsu2 {
            match wsu2::decode_frame(&opened.payload).unwrap() {
                wsu2::Frame::Document(body) => assert_eq!(body, document),
                other => panic!("ws-coap request {other:?}"),
            }
        } else {
            assert_eq!(opened.payload, document);
        }
        socket.send_to(&second, server.local_addr()).await.unwrap();
        let second_packet = decode(&recv_bytes(&socket).await).unwrap();
        assert_eq!(second_packet.message_id, base + 2);
        assert_eq!(second_packet.token, second_token);
        own_body(&second_packet, b"second-body", wsu2);
        assert_ne!(second_packet.payload, first_packet.payload);
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let long_token = [token[0], 0x03];
        let long = truncated_max_age(base + 3, &long_token, document, wsu2);
        assert_eq!(
            decode(&long).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        socket.send_to(&long, server.local_addr()).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let plain_token = [token[0], 0x04];
        let plain = max_age_post(base + 4, &plain_token, document, None, wsu2);
        assert!(decode(&plain).unwrap().max_age.is_none());
        socket.send_to(&plain, server.local_addr()).await.unwrap();
        let plain_packet = decode(&recv_bytes(&socket).await).unwrap();
        assert_eq!(plain_packet.message_id, base + 4);
        assert_eq!(plain_packet.token, plain_token);
        own_body(&plain_packet, b"plain-body", wsu2);
        assert_eq!(hits.load(Ordering::Relaxed), 3);
        assert_eq!(exchange_lifetime(), Duration::from_secs(247));
        server.shutdown().await;
    }

    #[tokio::test]
    async fn max_age_does_not_reuse_the_first_post_body() {
        max_age_on(false).await;
        max_age_on(true).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn one_multicast_non_reaches_two_listeners() {
        let group = std::net::Ipv4Addr::new(239, 192, 0, 1);
        let document = b"{\"method\":\"echo\",\"id\":\"mcast\"}";
        let hits_a = Arc::new(AtomicUsize::new(0));
        let hits_b = Arc::new(AtomicUsize::new(0));
        let body_a = Arc::new(Mutex::new(Vec::new()));
        let body_b = Arc::new(Mutex::new(Vec::new()));
        let first = super::listen_group(
            0,
            group,
            Arc::new(GroupBody {
                hits: Arc::clone(&hits_a),
                body: Arc::clone(&body_a),
            }),
        )
        .await
        .unwrap();
        let port = first.local_addr().port();
        assert_ne!(port, 0);
        let second = super::listen_group(
            port,
            group,
            Arc::new(GroupBody {
                hits: Arc::clone(&hits_b),
                body: Arc::clone(&body_b),
            }),
        )
        .await
        .unwrap();
        assert_eq!(second.local_addr().port(), port);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let sender = UdpSocket::bind("0.0.0.0:0").await.unwrap();
        let packet = encode(TYPE_NON, CODE_POST, 0x0A11, &[0x4d, 0x10], document).unwrap();
        sender
            .send_to(&packet, std::net::SocketAddr::from((group, port)))
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline
            && (hits_a.load(Ordering::Relaxed) == 0 || hits_b.load(Ordering::Relaxed) == 0)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(hits_a.load(Ordering::Relaxed), 1);
        assert_eq!(hits_b.load(Ordering::Relaxed), 1);
        assert_eq!(
            body_a.lock().unwrap_or_else(|error| error.into_inner()).as_slice(),
            document
        );
        assert_eq!(
            body_b.lock().unwrap_or_else(|error| error.into_inner()).as_slice(),
            document
        );
        let mut buffer = [0_u8; 1500];
        let silence = timeout(
            ACK_TIMEOUT + ACK_TIMEOUT / 2 + Duration::from_millis(300),
            sender.recv_from(&mut buffer),
        )
        .await;
        assert!(silence.is_err(), "group NON must not produce a datagram");
        assert_eq!(hits_a.load(Ordering::Relaxed), 1);
        assert_eq!(hits_b.load(Ordering::Relaxed), 1);

        let plain_hits = Arc::new(AtomicUsize::new(0));
        let plain = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&plain_hits),
            }),
        )
        .await
        .unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let non = encode(TYPE_NON, CODE_POST, 7, &[0x71], b"no-group").unwrap();
        client.send_to(&non, plain.local_addr()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(plain_hits.load(Ordering::Relaxed), 0);
        let echo_body = b"echo-body";
        let con = encode(TYPE_CON, CODE_POST, 8, &[0x81], echo_body).unwrap();
        client.send_to(&con, plain.local_addr()).await.unwrap();
        let (size, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        let reply = decode(&buffer[..size]).unwrap();
        assert_eq!(reply.ty, TYPE_ACK);
        assert_eq!(reply.message_id, 8);
        assert_eq!(reply.payload, echo_body);
        assert_eq!(plain_hits.load(Ordering::Relaxed), 1);
        first.shutdown().await;
        second.shutdown().await;
        plain.shutdown().await;
    }

    #[tokio::test]
    async fn second_peer_with_the_same_message_id_gets_its_own_payload() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let second = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let token = 1_u16.to_be_bytes();
        let alpha = encode(TYPE_CON, CODE_POST, 1, &token, b"alpha").unwrap();
        first.send_to(&alpha, server.local_addr()).await.unwrap();
        let own = recv_packet(&first).await;
        assert_eq!(own.payload, b"alpha");
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let beta = encode(TYPE_CON, CODE_POST, 1, &token, b"beta").unwrap();
        second.send_to(&beta, server.local_addr()).await.unwrap();
        let other = recv_packet(&second).await;
        assert_eq!(other.payload, b"beta");
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        first.send_to(&alpha, server.local_addr()).await.unwrap();
        let repeated = recv_packet(&first).await;
        assert_eq!(repeated.payload, b"alpha");
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let next_token = 2_u16.to_be_bytes();
        let gamma = encode(TYPE_CON, CODE_POST, 2, &next_token, b"gamma").unwrap();
        first.send_to(&gamma, server.local_addr()).await.unwrap();
        let third = recv_packet(&first).await;
        assert_eq!(third.payload, b"gamma");
        assert_eq!(hits.load(Ordering::Relaxed), 3);

        let spent = encode(TYPE_CON, CODE_POST, 3, &token, b"spent").unwrap();
        first.send_to(&spent, server.local_addr()).await.unwrap();
        let mut buffer = [0_u8; MAX_PACKET];
        let silent = timeout(Duration::from_millis(400), first.recv_from(&mut buffer)).await;
        assert!(silent.is_err());
        assert_eq!(hits.load(Ordering::Relaxed), 3);
        assert_eq!(exchange_lifetime(), Duration::from_secs(247));
        server.shutdown().await;
    }

    #[tokio::test]
    async fn later_peers_keep_their_own_body() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let token = 1_u16.to_be_bytes();
        let bodies: [&[u8]; 3] = [b"lap-1", b"mac-1", b"tab-1"];
        let mut sockets = Vec::new();
        for _ in 0..3 {
            sockets.push(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        }
        let mut ports = Vec::new();
        for socket in &sockets {
            ports.push(socket.local_addr().unwrap().port());
        }
        assert_eq!(ports.len(), 3);
        assert_ne!(ports[0], ports[1]);
        assert_ne!(ports[0], ports[2]);
        assert_ne!(ports[1], ports[2]);
        for (socket, body) in sockets.iter().zip(bodies) {
            let packet = encode(TYPE_CON, CODE_POST, 1, &token, body).unwrap();
            socket.send_to(&packet, server.local_addr()).await.unwrap();
            let reply = recv_packet(socket).await;
            assert_eq!(reply.payload, body);
        }
        assert_eq!(hits.load(Ordering::Relaxed), 3);

        let fourth = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let negotiate = br#"{"jsonrpc":"2.0","id":1,"method":"rpc.negotiate","params":{"dialects":["2.0","4.0"]}}"#;
        let packet = encode(TYPE_CON, CODE_POST, 1, &token, negotiate).unwrap();
        fourth.send_to(&packet, server.local_addr()).await.unwrap();
        let reply = recv_packet(&fourth).await;
        assert_eq!(reply.payload, negotiate);
        assert_eq!(hits.load(Ordering::Relaxed), 4);
        assert_eq!(exchange_lifetime(), Duration::from_secs(247));
        server.shutdown().await;
    }

    #[tokio::test]
    async fn size1_matches_the_assembled_body_and_size2_is_the_response() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"echo","params":["payload"]}"#;
        let length = u32::try_from(body.len()).unwrap();
        let matched = encode_with(
            TYPE_CON,
            CODE_POST,
            1,
            &[0x01, 0x01],
            &WireOptions {
                size1: Some(length),
                ..WireOptions::default()
            },
            body,
        )
        .unwrap();
        let sent = decode(&matched).unwrap();
        assert_eq!(sent.size1, Some(length));
        assert!(sent.size2.is_none());
        socket.send_to(&matched, server.local_addr()).await.unwrap();
        let reply = recv_packet(&socket).await;
        assert_eq!(reply.code, CODE_CONTENT);
        assert_eq!(reply.payload, body);
        assert_eq!(reply.size2, Some(length));
        assert!(reply.size1.is_none());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let mismatched = encode_with(
            TYPE_CON,
            CODE_POST,
            2,
            &[0x02, 0x02],
            &WireOptions {
                size1: Some(length + 1),
                ..WireOptions::default()
            },
            body,
        )
        .unwrap();
        assert!(decode(&mismatched).is_ok());
        socket
            .send_to(&mismatched, server.local_addr())
            .await
            .unwrap();
        let mut buffer = [0_u8; MAX_PACKET];
        let silent = timeout(Duration::from_millis(400), socket.recv_from(&mut buffer)).await;
        assert!(silent.is_err());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let echo = encode(TYPE_CON, CODE_POST, 3, &[0x03, 0x03], body).unwrap();
        let plain = decode(&echo).unwrap();
        assert!(plain.size1.is_none());
        assert!(plain.size2.is_none());
        socket.send_to(&echo, server.local_addr()).await.unwrap();
        let echoed = recv_packet(&socket).await;
        assert_eq!(echoed.code, CODE_CONTENT);
        assert_eq!(echoed.payload, body);
        assert_eq!(echoed.size2, Some(u32::try_from(echoed.payload.len()).unwrap()));
        assert!(echoed.size1.is_none());
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        server.shutdown().await;
    }

    fn proxy_request(message_id: u16, token: &[u8], body: &[u8], uri: bool, scheme: bool) -> Vec<u8> {
        encode_with(
            TYPE_CON,
            CODE_POST,
            message_id,
            token,
            &WireOptions {
                proxy_uri: uri.then(|| b"coap://127.0.0.1/echo".to_vec()),
                proxy_scheme: scheme.then(|| b"coap".to_vec()),
                ..WireOptions::default()
            },
            body,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn proxy_uri_without_upstream_is_5_05_and_one_post_returns() {
        assert!(super::proxy_upstream("").is_none());
        assert!(super::proxy_upstream("   ").is_none());
        assert!(super::proxy_upstream("10.0.0.1:9").is_none());
        assert!(super::proxy_upstream("[::1]:9").is_none());
        assert_eq!(
            super::proxy_upstream("127.0.0.1:9").unwrap(),
            "127.0.0.1:9".parse::<std::net::SocketAddr>().unwrap()
        );

        let body = br#"{"jsonrpc":"2.0","id":1,"method":"echo","params":["payload"]}"#;
        let proxy_hits = Arc::new(AtomicUsize::new(0));
        let proxy = super::listen(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&proxy_hits),
            }),
            false,
            None,
            None,
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        let uri = proxy_request(1, &[0x11, 0x11], body, true, false);
        socket.send_to(&uri, proxy.local_addr()).await.unwrap();
        let reply = recv_packet(&socket).await;
        assert_eq!(reply.ty, TYPE_ACK);
        assert_eq!(reply.code, 0xA5);
        assert_eq!(reply.message_id, 1);
        assert_eq!(reply.token, [0x11, 0x11]);
        assert!(reply.payload.is_empty());
        assert!(reply.size2.is_none());
        assert!(reply.proxy_uri.is_none());
        assert!(reply.proxy_scheme.is_none());
        assert_eq!(proxy_hits.load(Ordering::Relaxed), 0);

        let scheme = proxy_request(2, &[0x22, 0x22], body, false, true);
        socket.send_to(&scheme, proxy.local_addr()).await.unwrap();
        let reply = recv_packet(&socket).await;
        assert_eq!(reply.code, 0xA5);
        assert_eq!(reply.message_id, 2);
        assert_eq!(reply.token, [0x22, 0x22]);
        assert!(reply.payload.is_empty());
        assert!(reply.size2.is_none());
        assert_eq!(proxy_hits.load(Ordering::Relaxed), 0);

        let truncated = [0x42, 0x02, 0x00, 0x21, 0xaa, 0xbb, 0xd0, 0x16, 0xff, b'{', b'}'];
        assert_eq!(
            decode(&truncated).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        socket.send_to(&truncated, proxy.local_addr()).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(proxy_hits.load(Ordering::Relaxed), 0);

        let critical = [0x42, 0x02, 0x00, 0x31, 0x31, 0x31, 0x10];
        assert_eq!(
            decode(&critical).unwrap_err().to_string(),
            "CoAP critical option 1"
        );
        socket.send_to(&critical, proxy.local_addr()).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(proxy_hits.load(Ordering::Relaxed), 0);

        let echo = encode(TYPE_CON, CODE_POST, 3, &[0x33, 0x33], body).unwrap();
        socket.send_to(&echo, proxy.local_addr()).await.unwrap();
        let echoed = recv_packet(&socket).await;
        assert_eq!(echoed.code, CODE_CONTENT);
        assert_eq!(echoed.payload, body);
        assert_eq!(proxy_hits.load(Ordering::Relaxed), 1);

        let upstream_hits = Arc::new(AtomicUsize::new(0));
        let upstream = super::listen(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&upstream_hits),
            }),
            false,
            None,
            None,
        )
        .await
        .unwrap();
        let forward_hits = Arc::new(AtomicUsize::new(0));
        let forward = super::listen(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&forward_hits),
            }),
            false,
            None,
            Some(upstream.local_addr()),
        )
        .await
        .unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let once = proxy_request(4, &[0x44, 0x44], body, true, false);
        client.send_to(&once, forward.local_addr()).await.unwrap();
        let returned = recv_packet(&client).await;
        assert_eq!(returned.ty, TYPE_ACK);
        assert_eq!(returned.code, CODE_CONTENT);
        assert_eq!(returned.message_id, 4);
        assert_eq!(returned.token, [0x44, 0x44]);
        assert_eq!(returned.payload, body);
        assert_eq!(returned.size2, Some(u32::try_from(body.len()).unwrap()));
        assert!(returned.proxy_uri.is_none());
        assert!(returned.proxy_scheme.is_none());
        assert_eq!(upstream_hits.load(Ordering::Relaxed), 1);
        assert_eq!(forward_hits.load(Ordering::Relaxed), 0);

        let both = proxy_request(5, &[0x55, 0x55], body, true, true);
        client.send_to(&both, forward.local_addr()).await.unwrap();
        let returned = recv_packet(&client).await;
        assert_eq!(returned.code, CODE_CONTENT);
        assert_eq!(returned.payload, body);
        assert_eq!(returned.message_id, 5);
        assert_eq!(returned.token, [0x55, 0x55]);
        assert_eq!(upstream_hits.load(Ordering::Relaxed), 2);
        assert_eq!(forward_hits.load(Ordering::Relaxed), 0);

        client.send_to(&once, forward.local_addr()).await.unwrap();
        let replay = recv_packet(&client).await;
        assert_eq!(replay.message_id, 4);
        assert_eq!(replay.payload, body);
        assert_eq!(upstream_hits.load(Ordering::Relaxed), 2);
        assert_eq!(forward_hits.load(Ordering::Relaxed), 0);

        let plain = encode(TYPE_CON, CODE_POST, 6, &[0x66, 0x66], body).unwrap();
        client.send_to(&plain, forward.local_addr()).await.unwrap();
        let local = recv_packet(&client).await;
        assert_eq!(local.code, CODE_CONTENT);
        assert_eq!(local.payload, body);
        assert_eq!(forward_hits.load(Ordering::Relaxed), 1);
        assert_eq!(upstream_hits.load(Ordering::Relaxed), 2);

        let framed = wsu2::encode_document(body).unwrap();
        assert!(framed.starts_with(b"WSU2"));
        assert_eq!(framed[4], 1);
        assert_eq!(framed[5], 1);
        let ws_hits = Arc::new(AtomicUsize::new(0));
        let ws_bare = super::listen(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&ws_hits),
            }),
            true,
            None,
            None,
        )
        .await
        .unwrap();
        let ws_denied = encode_with(
            TYPE_CON,
            CODE_POST,
            7,
            &[0x77, 0x77],
            &WireOptions {
                proxy_uri: Some(b"coap://127.0.0.1/echo".to_vec()),
                ..WireOptions::default()
            },
            &framed,
        )
        .unwrap();
        let ws_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        ws_socket
            .send_to(&ws_denied, ws_bare.local_addr())
            .await
            .unwrap();
        let denied = recv_packet(&ws_socket).await;
        assert_eq!(denied.code, 0xA5);
        assert_eq!(denied.message_id, 7);
        assert_eq!(denied.token, [0x77, 0x77]);
        assert!(denied.payload.is_empty());
        assert!(denied.size2.is_none());
        assert!(!denied.payload.starts_with(b"WSU2"));
        assert_eq!(ws_hits.load(Ordering::Relaxed), 0);

        let ws_forward_hits = Arc::new(AtomicUsize::new(0));
        let ws_forward = super::listen(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&ws_forward_hits),
            }),
            true,
            None,
            Some(upstream.local_addr()),
        )
        .await
        .unwrap();
        let ws_once = encode_with(
            TYPE_CON,
            CODE_POST,
            8,
            &[0x88, 0x88],
            &WireOptions {
                proxy_uri: Some(b"coap://127.0.0.1/echo".to_vec()),
                ..WireOptions::default()
            },
            &framed,
        )
        .unwrap();
        ws_socket
            .send_to(&ws_once, ws_forward.local_addr())
            .await
            .unwrap();
        let wrapped = recv_packet(&ws_socket).await;
        assert_eq!(wrapped.code, CODE_CONTENT);
        assert_eq!(wrapped.message_id, 8);
        assert_eq!(wrapped.token, [0x88, 0x88]);
        assert!(wrapped.proxy_uri.is_none());
        assert!(wrapped.proxy_scheme.is_none());
        assert_eq!(
            wrapped.size2,
            Some(u32::try_from(wrapped.payload.len()).unwrap())
        );
        match wsu2::decode_frame(&wrapped.payload).unwrap() {
            wsu2::Frame::Document(document) => assert_eq!(document, body),
            other => panic!("ws-coap proxy document {other:?}"),
        }
        assert_eq!(upstream_hits.load(Ordering::Relaxed), 3);
        assert_eq!(ws_forward_hits.load(Ordering::Relaxed), 0);

        ws_socket
            .send_to(&ws_once, ws_forward.local_addr())
            .await
            .unwrap();
        let ws_replay = recv_packet(&ws_socket).await;
        assert_eq!(ws_replay.payload, wrapped.payload);
        assert_eq!(upstream_hits.load(Ordering::Relaxed), 3);
        assert_eq!(ws_forward_hits.load(Ordering::Relaxed), 0);

        let ws_again = encode_with(
            TYPE_CON,
            CODE_POST,
            9,
            &[0x99, 0x99],
            &WireOptions {
                proxy_uri: Some(b"coap://127.0.0.1/echo".to_vec()),
                ..WireOptions::default()
            },
            &framed,
        )
        .unwrap();
        ws_socket
            .send_to(&ws_again, ws_forward.local_addr())
            .await
            .unwrap();
        let wrapped_again = recv_packet(&ws_socket).await;
        assert_eq!(wrapped_again.message_id, 9);
        match wsu2::decode_frame(&wrapped_again.payload).unwrap() {
            wsu2::Frame::Document(document) => assert_eq!(document, body),
            other => panic!("ws-coap proxy document {other:?}"),
        }
        assert_eq!(upstream_hits.load(Ordering::Relaxed), 4);
        assert_eq!(ws_forward_hits.load(Ordering::Relaxed), 0);

        let ws_plain = encode(TYPE_CON, CODE_POST, 10, &[0xaa, 0xaa], &framed).unwrap();
        ws_socket
            .send_to(&ws_plain, ws_forward.local_addr())
            .await
            .unwrap();
        let ws_local = recv_packet(&ws_socket).await;
        match wsu2::decode_frame(&ws_local.payload).unwrap() {
            wsu2::Frame::Document(document) => assert_eq!(document, body),
            other => panic!("ws-coap local document {other:?}"),
        }
        assert_eq!(ws_forward_hits.load(Ordering::Relaxed), 1);
        assert_eq!(upstream_hits.load(Ordering::Relaxed), 4);

        proxy.shutdown().await;
        upstream.shutdown().await;
        forward.shutdown().await;
        ws_bare.shutdown().await;
        ws_forward.shutdown().await;
    }

    #[tokio::test]
    async fn ws_coap_payload_is_one_wsu2_frame() {
        let json = br#"{"jsonrpc":"2.0","id":1,"method":"echo","params":["own"]}"#;
        let ws = serve_ws_coap_udp(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::new(AtomicUsize::new(0)),
            }),
        )
        .await
        .unwrap();
        let plain = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::new(AtomicUsize::new(0)),
            }),
        )
        .await
        .unwrap();
        let client = crate::coap_ws::WebSocketCoapClientTransport::connect(ws.local_addr())
            .await
            .unwrap();
        let echoed = client
            .send(Bytes::from_static(json))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(echoed.as_ref(), json);

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let framed = wsu2::encode_document(json).unwrap();
        assert!(framed.starts_with(b"WSU2"));
        assert_eq!(framed[4], 1);
        let packet = encode(TYPE_CON, CODE_POST, 1, &[0x11], &framed).unwrap();
        socket.send_to(&packet, ws.local_addr()).await.unwrap();
        let reply = recv_packet(&socket).await;
        assert_eq!(reply.code, CODE_CONTENT);
        assert!(reply.payload.starts_with(b"WSU2"));
        match wsu2::decode_frame(&reply.payload).unwrap() {
            wsu2::Frame::Document(document) => assert_eq!(document, json),
            other => panic!("ws-coap document {other:?}"),
        }

        let bare = encode(TYPE_CON, CODE_POST, 2, &[0x22], json).unwrap();
        socket.send_to(&bare, ws.local_addr()).await.unwrap();
        let silent = silence(&socket).await;
        assert!(silent.iter().all(|packet| packet.payload != json));

        let other = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let raw = encode(TYPE_CON, CODE_POST, 1, &[0x33], json).unwrap();
        other.send_to(&raw, plain.local_addr()).await.unwrap();
        let plain_reply = recv_packet(&other).await;
        assert_eq!(plain_reply.payload, json);
        assert!(!plain_reply.payload.starts_with(b"WSU2"));

        assert!(TcpStream::connect(ws.local_addr()).await.is_err());
        assert_eq!(exchange_lifetime(), Duration::from_secs(247));
        ws.shutdown().await;
        plain.shutdown().await;
    }

    #[tokio::test]
    async fn stream_keeps_one_token_and_raises_the_message_id() {
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::new(TwoFrames))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let token = [0x00, 0x09];
        let body = br#"{"jsonrpc":"3.0","method":"once","id":1,"options":{"stream":true}}"#;
        let packet = encode(TYPE_CON, CODE_POST, 9, &token, body).unwrap();
        socket.send_to(&packet, server.local_addr()).await.unwrap();
        let first = recv_packet(&socket).await;
        assert_eq!(first.ty, TYPE_ACK);
        assert_eq!(first.code, CODE_CONTENT);
        assert_eq!(first.message_id, 9);
        assert_eq!(first.token, token);
        assert_eq!(first.payload, br#"{"n":1}"#);
        assert_eq!(first.observe, None);
        assert_eq!(first.content_format, Some(50));
        assert!(first.uri_path.is_none());
        assert!(first.block2.is_none());
        let second = recv_packet(&socket).await;
        assert_eq!(second.ty, TYPE_CON);
        assert_eq!(second.code, CODE_CONTENT);
        assert_eq!(second.token, token);
        assert!(second.message_id > first.message_id);
        assert_eq!(second.payload, br#"{"n":2}"#);
        assert_eq!(second.observe, None);
        assert_eq!(second.content_format, Some(50));
        assert!(second.uri_path.is_none());
        assert!(second.block2.is_none());
        let ack = encode(TYPE_ACK, CODE_EMPTY, second.message_id, &token, b"").unwrap();
        socket.send_to(&ack, server.local_addr()).await.unwrap();
        server.shutdown().await;
    }

    const STREAM_BODY: &[u8] =
        br#"{"jsonrpc":"3.0","method":"once","id":1,"options":{"stream":true}}"#;

    #[tokio::test]
    async fn stream_observe_register_ack_and_the_next_frame_carry_zero() {
        let probe = Arc::new(StreamObserve::new());
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let token = [0x21_u8, 0x22];
        let request = observe_packet(&token, 11, 0, STREAM_BODY, false);
        let (first, second) = take_stream(&socket, server.local_addr(), &request).await;
        assert_eq!(first.ty, TYPE_ACK);
        assert_eq!(first.code, CODE_CONTENT);
        assert_eq!(first.message_id, 11);
        assert_eq!(first.token, token);
        assert_eq!(first.observe, Some(0));
        assert_eq!(first.payload, br#"{"n":1}"#);
        assert_eq!(second.ty, TYPE_CON);
        assert_eq!(second.code, CODE_CONTENT);
        assert_eq!(second.token, token);
        assert_eq!(second.observe, Some(0));
        assert_eq!(second.payload, br#"{"n":2}"#);
        let note = br#"{"jsonrpc":"2.0","method":"note","params":{"k":1}}"#;
        probe.sender().send(note.to_vec()).await.unwrap();
        let packets = collect_notify(&socket).await;
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].ty, TYPE_NON);
        assert_eq!(packets[0].code, CODE_CONTENT);
        assert_eq!(packets[0].token, token);
        assert_eq!(packets[0].observe, Some(0));
        assert_eq!(packets[0].payload, note);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn stream_observe_repeat_ack_keeps_the_counter() {
        let probe = Arc::new(StreamObserve::new());
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let token = [0x31_u8, 0x32];
        let first_request = observe_packet(&token, 12, 0, STREAM_BODY, false);
        let (first, second) = take_stream(&socket, server.local_addr(), &first_request).await;
        assert_eq!(first.ty, TYPE_ACK);
        assert_eq!(first.code, CODE_CONTENT);
        assert_eq!(first.token, token);
        assert_eq!(first.observe, Some(0));
        assert_eq!(second.observe, Some(0));
        let note = br#"{"jsonrpc":"2.0","method":"note","params":{"k":1}}"#;
        probe.sender().send(note.to_vec()).await.unwrap();
        let packets = collect_notify(&socket).await;
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].token, token);
        assert_eq!(packets[0].observe, Some(0));
        let again = observe_packet(&token, 13, 0, STREAM_BODY, false);
        let (ack, next) = take_stream(&socket, server.local_addr(), &again).await;
        assert_eq!(ack.ty, TYPE_ACK);
        assert_eq!(ack.code, CODE_CONTENT);
        assert_eq!(ack.message_id, 13);
        assert_eq!(ack.token, token);
        assert_eq!(ack.observe, Some(1));
        assert_eq!(ack.payload, br#"{"n":1}"#);
        assert_eq!(next.ty, TYPE_CON);
        assert_eq!(next.code, CODE_CONTENT);
        assert_eq!(next.token, token);
        assert_eq!(next.observe, Some(1));
        assert_eq!(next.payload, br#"{"n":2}"#);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn stream_observe_cancel_ack_has_no_observe() {
        let probe = Arc::new(StreamObserve::new());
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let token = [0x41_u8, 0x42];
        let register = observe_packet(&token, 14, 0, STREAM_BODY, false);
        let (ack, next) = take_stream(&socket, server.local_addr(), &register).await;
        assert_eq!(ack.ty, TYPE_ACK);
        assert_eq!(ack.code, CODE_CONTENT);
        assert_eq!(ack.token, token);
        assert_eq!(ack.observe, Some(0));
        assert_eq!(next.observe, Some(0));
        let cancel = observe_packet(&token, 15, 1, STREAM_BODY, false);
        let (ack, next) = take_stream(&socket, server.local_addr(), &cancel).await;
        assert_eq!(ack.ty, TYPE_ACK);
        assert_eq!(ack.code, CODE_CONTENT);
        assert_eq!(ack.message_id, 15);
        assert_eq!(ack.token, token);
        assert_eq!(ack.observe, None);
        assert_eq!(ack.payload, br#"{"n":1}"#);
        assert_eq!(next.observe, None);
        assert_eq!(next.payload, br#"{"n":2}"#);
        let note = br#"{"jsonrpc":"2.0","method":"note","params":{"k":1}}"#;
        probe.sender().send(note.to_vec()).await.unwrap();
        let later = silence(&socket).await;
        assert!(
            later
                .iter()
                .all(|packet| packet.ty != TYPE_NON || packet.token != token)
        );
        assert!(later.is_empty());
        server.shutdown().await;
    }

    #[tokio::test]
    async fn stream_observe_empty_token_and_other_value_do_not_register() {
        assert_unregistered_stream(&[], 0, 16).await;
        assert_unregistered_stream(&[0x7a, 0x7b], 2, 17).await;
    }

    async fn assert_unregistered_stream(token: &[u8], observe: u32, message_id: u16) {
        let probe = Arc::new(StreamObserve::new());
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let request = observe_packet(token, message_id, observe, STREAM_BODY, false);
        let (first, second) = take_stream(&socket, server.local_addr(), &request).await;
        assert_eq!(first.ty, TYPE_ACK);
        assert_eq!(first.code, CODE_CONTENT);
        assert_eq!(first.message_id, message_id);
        assert_eq!(first.token, token);
        assert_eq!(first.observe, None);
        assert_eq!(first.payload, br#"{"n":1}"#);
        assert_eq!(second.ty, TYPE_CON);
        assert_eq!(second.code, CODE_CONTENT);
        assert_eq!(second.token, token);
        assert_eq!(second.observe, None);
        assert_eq!(second.payload, br#"{"n":2}"#);
        let note = br#"{"jsonrpc":"2.0","method":"note","params":{"k":1}}"#;
        probe.sender().send(note.to_vec()).await.unwrap();
        let packets = collect_notify(&socket).await;
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].ty, TYPE_NON);
        assert_eq!(packets[0].code, CODE_CONTENT);
        assert_eq!(packets[0].token.len(), 2);
        assert_ne!(packets[0].token.as_slice(), token);
        assert_eq!(packets[0].observe, None);
        assert_eq!(packets[0].payload, note);
        server.shutdown().await;
    }

    async fn take_stream(socket: &UdpSocket, dest: std::net::SocketAddr, request: &[u8]) -> (Packet, Packet) {
        socket.send_to(request, dest).await.unwrap();
        let first = recv_packet(socket).await;
        let second = recv_packet(socket).await;
        let ack = encode(TYPE_ACK, CODE_EMPTY, second.message_id, &second.token, b"").unwrap();
        socket.send_to(&ack, dest).await.unwrap();
        (first, second)
    }

    #[tokio::test]
    async fn critical_option_does_not_call_the_dispatcher() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let critical = [0x42, 0x02, 0x00, 0x07, 0xaa, 0xbb, 0x10];
        socket
            .send_to(&critical, server.local_addr())
            .await
            .unwrap();
        let packet = encode(TYPE_CON, CODE_POST, 8, &[0xaa, 0xbb], b"{}").unwrap();
        socket.send_to(&packet, server.local_addr()).await.unwrap();
        let _ = recv_packet(&socket).await;
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn ping_accepts_an_empty_reset() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = CoapClientTransport::connect(peer.local_addr().unwrap())
            .await
            .unwrap();
        let pending = tokio::spawn(async move { client.ping().await });
        let mut buffer = [0_u8; MAX_PACKET];
        let (size, from) = timeout(Duration::from_secs(1), peer.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        let request = decode(&buffer[..size]).unwrap();
        assert_eq!(request.ty, TYPE_CON);
        assert_eq!(request.code, CODE_EMPTY);
        assert!(request.token.is_empty());
        let reset = encode(TYPE_RST, CODE_EMPTY, request.message_id, &[], b"").unwrap();
        assert_eq!(reset[0], 0x70);
        assert_eq!(reset[1], 0x00);
        assert_eq!(&reset[2..4], &request.message_id.to_be_bytes());
        peer.send_to(&reset, from).await.unwrap();
        pending.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn blockwise_echo_is_one_dispatcher_call() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let client = CoapClientTransport::connect(server.local_addr())
            .await
            .unwrap();
        let body = vec![b'a'; 5000];
        let response = timeout(
            Duration::from_secs(10),
            client.send(Bytes::from(body.clone())),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(response.as_ref(), body.as_slice());
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        server.shutdown().await;
    }

    struct Bodies {
        hits: Arc<AtomicUsize>,
        seen: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    }

    impl JsonRpcProtocol for Bodies {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            self.hits.fetch_add(1, Ordering::Relaxed);
            self.seen
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(input.to_vec());
            let echo = input.to_vec();
            Box::pin(async move { Some(Bytes::from(echo)) })
        }
    }

    impl SessionProtocol for Bodies {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            let echoed = Bytes::from(input.to_vec());
            Box::pin(async move { Ok(Some(echoed)) })
        }
    }

    fn block1(token: &[u8], message_id: u16, num: u32, more: bool, payload: &[u8]) -> Vec<u8> {
        let options = WireOptions {
            block1: Some(crate::coap::Block { num, more, szx: 6 }),
            ..WireOptions::default()
        };
        encode_with(TYPE_CON, CODE_POST, message_id, token, &options, payload).unwrap()
    }

    #[tokio::test]
    async fn two_block1_tokens_on_one_server_stay_apart() {
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Bodies {
                hits: Arc::clone(&hits),
                seen: Arc::clone(&seen),
            }),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();
        let token_a = [0xA1_u8, 0x01];
        let token_b = [0xB2_u8, 0x02];
        let alpha = br#"{"jsonrpc":"2.0","method":"alpha"}"#;
        let beta = br#"{"jsonrpc":"2.0","method":"beta"}"#;
        let (alpha_head, alpha_tail) = alpha.split_at(alpha.len() / 2);
        let (beta_head, beta_tail) = beta.split_at(beta.len() / 2);

        socket
            .send_to(&block1(&token_a, 10, 0, true, alpha_head), dest)
            .await
            .unwrap();
        let ack = recv_packet(&socket).await;
        assert_eq!(ack.ty, TYPE_ACK);
        assert_eq!(ack.code, CODE_EMPTY);
        assert_eq!(ack.token, token_a);
        assert_eq!(hits.load(Ordering::Relaxed), 0);

        socket
            .send_to(&block1(&token_b, 11, 0, true, beta_head), dest)
            .await
            .unwrap();
        let ack = recv_packet(&socket).await;
        assert_eq!(ack.code, CODE_EMPTY);
        assert_eq!(ack.token, token_b);
        assert_eq!(hits.load(Ordering::Relaxed), 0);

        socket
            .send_to(&block1(&token_b, 12, 1, false, beta_tail), dest)
            .await
            .unwrap();
        let ack = recv_packet(&socket).await;
        assert_eq!(ack.code, CODE_CONTENT);
        assert_eq!(ack.token, token_b);
        assert_eq!(ack.payload, beta);
        assert!(!ack.payload.windows(alpha.len()).any(|part| part == alpha));
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        socket
            .send_to(&block1(&token_a, 13, 1, false, alpha_tail), dest)
            .await
            .unwrap();
        let ack = recv_packet(&socket).await;
        assert_eq!(ack.code, CODE_CONTENT);
        assert_eq!(ack.token, token_a);
        assert_eq!(ack.payload, alpha);
        assert!(!ack.payload.windows(beta.len()).any(|part| part == beta));
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        let bodies = seen.lock().unwrap_or_else(|error| error.into_inner());
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0], beta);
        assert_eq!(bodies[1], alpha);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn two_block2_tokens_on_one_client_stay_apart() {
        let (state, rx, socket) = open_watch().await;
        let token_a = [0xC1_u8, 0x01];
        let token_b = [0xC2_u8, 0x02];
        let alpha = br#"{"jsonrpc":"2.0","method":"alpha"}"#;
        let beta = br#"{"jsonrpc":"2.0","method":"beta"}"#;
        let (alpha_head, alpha_tail) = alpha.split_at(alpha.len() / 2);
        let (beta_head, beta_tail) = beta.split_at(beta.len() / 2);
        super::route(
            &socket,
            &state,
            false,
            non_piece(&token_a, 0, true, alpha_head),
        )
        .await;
        assert!(drain(&rx).is_empty());
        super::route(
            &socket,
            &state,
            false,
            non_piece(&token_b, 0, true, beta_head),
        )
        .await;
        super::route(
            &socket,
            &state,
            false,
            non_piece(&token_b, 1, false, beta_tail),
        )
        .await;
        assert_eq!(drain(&rx), vec![Bytes::from(beta.to_vec())]);
        super::route(
            &socket,
            &state,
            false,
            non_piece(&token_a, 1, false, alpha_tail),
        )
        .await;
        assert_eq!(drain(&rx), vec![Bytes::from(alpha.to_vec())]);
    }

    #[tokio::test]
    async fn client_post_keeps_a_slash_inside_one_uri_path() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = CoapClientTransport::connect(peer.local_addr().unwrap())
            .await
            .unwrap();
        let body = Bytes::from_static(br#"{"method":"a/b"}"#);
        let pending = tokio::spawn(async move { client.send(body).await });
        let mut buffer = [0_u8; MAX_PACKET];
        let (size, from) = timeout(Duration::from_secs(1), peer.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        let request = decode(&buffer[..size]).unwrap();
        assert_eq!(request.uri_path.as_deref(), Some(b"a/b".as_slice()));
        assert_eq!(request.content_format, Some(50));
        assert!(request.observe.is_none());
        assert!(request.block1.is_none());
        assert_eq!(request.payload, br#"{"method":"a/b"}"#);
        let reply = encode(
            TYPE_ACK,
            CODE_CONTENT,
            request.message_id,
            &request.token,
            br#"{"ok":true}"#,
        )
        .unwrap();
        peer.send_to(&reply, from).await.unwrap();
        let response = pending.await.unwrap().unwrap().unwrap();
        assert_eq!(response.as_ref(), br#"{"ok":true}"#);
    }

    #[test]
    fn production_constants_match_section_4_8() {
        assert_eq!(ACK_TIMEOUT, Duration::from_secs(2));
        assert_eq!(MAX_RETRANSMIT, 4);
        assert_eq!(MAX_LATENCY, Duration::from_secs(100));
        assert_eq!(
            retransmit_delay(ACK_TIMEOUT, 0, 0),
            Some(Duration::from_secs(2))
        );
        assert_eq!(
            retransmit_delay(ACK_TIMEOUT, DRAW_SCALE, 0),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            retransmit_delay(ACK_TIMEOUT, 0, 1),
            Some(Duration::from_secs(4))
        );
        assert_eq!(
            retransmit_delay(ACK_TIMEOUT, 0, 2),
            Some(Duration::from_secs(8))
        );
        assert_eq!(
            retransmit_delay(ACK_TIMEOUT, 0, 3),
            Some(Duration::from_secs(16))
        );
        assert_eq!(
            retransmit_delay(ACK_TIMEOUT, 0, 4),
            Some(Duration::from_secs(32))
        );
        assert_eq!(retransmit_delay(ACK_TIMEOUT, 0, 5), None);
        assert_eq!(exchange_lifetime(), Duration::from_secs(247));
    }

    #[test]
    fn schedule_doubles_and_stops_after_the_fourth_retransmit() {
        let ack = Duration::from_millis(5);
        assert_eq!(retransmit_delay(ack, 0, 0), Some(ack));
        assert_eq!(retransmit_delay(ack, 0, 1), Some(ack.saturating_mul(2)));
        assert_eq!(retransmit_delay(ack, 0, 2), Some(ack.saturating_mul(4)));
        assert_eq!(retransmit_delay(ack, 0, 3), Some(ack.saturating_mul(8)));
        assert_eq!(retransmit_delay(ack, 0, 4), Some(ack.saturating_mul(16)));
        assert!(retransmit_delay(ack, 0, 5).is_none());

        let wide = Duration::from_millis(10);
        let full = retransmit_delay(wide, DRAW_SCALE, 0).unwrap();
        assert_eq!(full, wide + wide / 2u32);
        assert_eq!(
            retransmit_delay(wide, DRAW_SCALE, 1).unwrap(),
            full.saturating_mul(2)
        );
        assert_eq!(exchange_lifetime(), Duration::from_secs(247));
    }

    async fn recv_packet(socket: &UdpSocket) -> Packet {
        let mut buffer = [0_u8; MAX_PACKET];
        let (size, _) = timeout(Duration::from_secs(2), socket.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        decode(&buffer[..size]).unwrap()
    }

    #[tokio::test]
    async fn a_coap_notification_over_1152_reassembles_and_a_short_one_has_no_block() {
        let small = serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": "tick",
            "params": {"n": 1}
        }))
        .unwrap();
        let large = serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": "note",
            "params": {"k": "x".repeat(4_000)}
        }))
        .unwrap();
        assert!(large.len() > MAX_PACKET);
        let packets = drive_notify(false, vec![small.clone(), large.clone()]).await;
        let (plain, parts) = split_notify(&packets);
        assert_eq!(plain.len(), 1);
        assert!(plain[0].block2.is_none());
        assert_eq!(plain[0].payload, small);
        assert_eq!(plain[0].ty, crate::coap::TYPE_NON);
        assert_eq!(plain[0].token.len(), 2);
        assert!(parts.len() > 1);
        assert_ne!(parts[0].token, plain[0].token);
        let mut joined = Vec::new();
        for (index, part) in parts.iter().enumerate() {
            let block = part.block2.as_ref().unwrap();
            assert_eq!(part.ty, crate::coap::TYPE_NON);
            assert_eq!(part.code, CODE_CONTENT);
            assert_eq!(part.token, parts[0].token);
            assert_eq!(part.token.len(), 2);
            assert!(part.observe.is_none());
            assert!(part.block1.is_none());
            assert_eq!(block.num, index as u32);
            assert_eq!(block.more, index + 1 != parts.len());
            joined.extend_from_slice(&part.payload);
        }
        assert_eq!(joined, large);
        let seen = deliver_notify(false, &packets).await;
        assert_eq!(seen.len(), 2);
        let mut values = seen
            .iter()
            .map(|bytes| serde_json::from_slice::<serde_json::Value>(bytes).unwrap())
            .collect::<Vec<_>>();
        values.sort_by(|left, right| {
            left["method"]
                .as_str()
                .unwrap()
                .cmp(right["method"].as_str().unwrap())
        });
        assert!(values.iter().all(|value| value.get("id").is_none()));
        assert_eq!(values[0]["method"], "note");
        assert_eq!(values[0]["params"]["k"], "x".repeat(4_000));
        assert_eq!(values[1]["method"], "tick");
        assert_eq!(values[1]["params"]["n"], 1);
    }

    #[tokio::test]
    async fn a_notify_encode_failure_does_not_send_the_next_document() {
        let first = serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": "tick",
            "params": {"n": 1}
        }))
        .unwrap();
        let later = serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": "later",
            "params": {"n": 2}
        }))
        .unwrap();
        let huge = vec![b'a'; json_rpc_core::MAX_MESSAGE_BYTES + 1];
        let packets = drive_notify(false, vec![first.clone(), huge, later]).await;
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].payload, first);
        assert!(packets[0].block2.is_none());
        assert_eq!(packets[0].ty, crate::coap::TYPE_NON);
    }

    #[tokio::test]
    async fn a_new_non_token_at_the_inbox_cap_does_not_evict() {
        let state = std::sync::Mutex::new(super::DemuxState::default());
        let (tx, rx) = std::sync::mpsc::channel();
        {
            let guard = super::lock(&state);
            let mut slot = guard
                .observer
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            *slot = Some(json_rpc_transport::SessionObserver::new(move |bytes| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(bytes);
                }
            }));
        }
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let document = br#"{"jsonrpc":"2.0","method":"note","params":{"k":"v"}}"#;
        let mid = document.len() / 2;
        for index in 0..super::INBOX_CAP {
            let token = (index as u16).to_be_bytes();
            let payload: &[u8] = if index == 0 { &document[..mid] } else { b"x" };
            super::route(&socket, &state, false, non_piece(&token, 0, true, payload)).await;
        }
        assert!(rx.try_recv().is_err());
        assert_eq!(super::lock(&state).non_blocks.len(), super::INBOX_CAP);
        let fresh = u16::MAX.to_be_bytes();
        super::route(&socket, &state, false, non_piece(&fresh, 0, true, b"no")).await;
        assert_eq!(super::lock(&state).non_blocks.len(), super::INBOX_CAP);
        assert!(
            !super::lock(&state)
                .non_blocks
                .contains_key(fresh.as_slice())
        );
        let token0 = 0_u16.to_be_bytes();
        super::route(
            &socket,
            &state,
            false,
            non_piece(&token0, 1, false, &document[mid..]),
        )
        .await;
        assert_eq!(rx.try_recv().unwrap().as_ref(), document);
        let guard = super::lock(&state);
        assert!(!guard.non_blocks.contains_key(token0.as_slice()));
        assert!(
            guard
                .non_blocks
                .contains_key(1_u16.to_be_bytes().as_slice())
        );
        assert!(!guard.non_blocks.contains_key(fresh.as_slice()));
        assert_eq!(guard.non_blocks.len(), super::INBOX_CAP - 1);
    }

    async fn drive_notify(wsu2: bool, documents: Vec<Vec<u8>>) -> Vec<Packet> {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = client.local_addr().unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        super::spawn_notify(
            Arc::new(server),
            peer,
            wsu2,
            rx,
            Arc::new(std::sync::Mutex::new(super::ObserveState::default())),
            Arc::new(std::sync::Mutex::new(super::EchoSlot::default())),
            None,
        );
        for document in documents {
            tx.send(document).await.unwrap();
        }
        let packets = collect_notify(&client).await;
        drop(tx);
        packets
    }

    async fn collect_notify(socket: &UdpSocket) -> Vec<Packet> {
        let mut buffer = vec![0_u8; MAX_PACKET];
        let mut packets = Vec::new();
        let first = timeout(Duration::from_secs(1), socket.recv_from(&mut buffer)).await;
        let Ok(Ok((size, _))) = first else {
            return packets;
        };
        packets.push(decode(&buffer[..size]).unwrap());
        loop {
            match timeout(Duration::from_millis(300), socket.recv_from(&mut buffer)).await {
                Ok(Ok((size, _))) => packets.push(decode(&buffer[..size]).unwrap()),
                _ => break,
            }
        }
        packets
    }

    fn split_notify(packets: &[Packet]) -> (Vec<Packet>, Vec<Packet>) {
        let mut ids = std::collections::HashSet::new();
        let mut plain = Vec::new();
        let mut parts = Vec::new();
        for packet in packets {
            assert_eq!(packet.ty, crate::coap::TYPE_NON);
            assert_eq!(packet.code, CODE_CONTENT);
            assert_eq!(packet.token.len(), 2);
            assert_ne!(packet.message_id, 0);
            assert!(ids.insert(packet.message_id));
            assert!(packet.observe.is_none());
            if packet.block2.is_none() {
                plain.push(packet.clone());
            } else {
                parts.push(packet.clone());
            }
        }
        parts.sort_by_key(|packet| packet.block2.as_ref().unwrap().num);
        assert_eq!(
            parts
                .iter()
                .map(|packet| packet.token.clone())
                .collect::<std::collections::HashSet<_>>()
                .len(),
            usize::from(!parts.is_empty())
        );
        (plain, parts)
    }

    async fn deliver_notify(wsu2: bool, packets: &[Packet]) -> Vec<Bytes> {
        let state = std::sync::Mutex::new(super::DemuxState::default());
        let (tx, rx) = std::sync::mpsc::channel();
        {
            let guard = super::lock(&state);
            let mut slot = guard
                .observer
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            *slot = Some(json_rpc_transport::SessionObserver::new(move |bytes| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(bytes);
                }
            }));
        }
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for packet in packets {
            super::route(&socket, &state, wsu2, packet.clone()).await;
        }
        let mut seen = Vec::new();
        while let Ok(bytes) = rx.try_recv() {
            seen.push(bytes);
        }
        seen
    }

    fn non_piece(token: &[u8], num: u32, more: bool, payload: &[u8]) -> Packet {
        let options = crate::coap::WireOptions {
            block2: Some(crate::coap::Block { num, more, szx: 6 }),
            ..crate::coap::WireOptions::default()
        };
        let bytes = crate::coap::encode_with(
            crate::coap::TYPE_NON,
            CODE_CONTENT,
            9,
            token,
            &options,
            payload,
        )
        .unwrap();
        decode(&bytes).unwrap()
    }

    fn notify_document(method: &str, fill: usize) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": {"k": "x".repeat(fill)}
        }))
        .unwrap()
    }

    fn observe_packet(
        token: &[u8],
        message_id: u16,
        observe: u32,
        body: &[u8],
        wsu2: bool,
    ) -> Vec<u8> {
        let payload = if wsu2 {
            wsu2::encode_document(body).unwrap()
        } else {
            body.to_vec()
        };
        let options = WireOptions {
            observe: Some(observe),
            ..WireOptions::default()
        };
        encode_with(TYPE_CON, CODE_POST, message_id, token, &options, &payload).unwrap()
    }

    async fn exchange(socket: &UdpSocket, dest: std::net::SocketAddr, bytes: &[u8]) -> Packet {
        socket.send_to(bytes, dest).await.unwrap();
        recv_packet(socket).await
    }

    async fn next_ws_binary(ws: &mut tokio_tungstenite::WebSocketStream<TcpStream>) -> Vec<u8> {
        loop {
            match read_frame(ws).await {
                Some(Ok(Message::Binary(bytes))) => return bytes.to_vec(),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                other => panic!("expected a binary frame, got {other:?}"),
            }
        }
    }

    async fn silence(socket: &UdpSocket) -> Vec<Packet> {
        let mut buffer = vec![0_u8; MAX_PACKET];
        let mut packets = Vec::new();
        let first = timeout(Duration::from_millis(400), socket.recv_from(&mut buffer)).await;
        let Ok(Ok((size, _))) = first else {
            return packets;
        };
        packets.push(decode(&buffer[..size]).unwrap());
        while let Ok(Ok((size, _))) =
            timeout(Duration::from_millis(50), socket.recv_from(&mut buffer)).await
        {
            packets.push(decode(&buffer[..size]).unwrap());
        }
        packets
    }

    fn by_observe(packets: &[Packet]) -> Vec<(u32, Vec<Packet>)> {
        let mut order = Vec::new();
        for packet in packets {
            let value = packet.observe.expect("observe");
            if !order.contains(&value) {
                order.push(value);
            }
        }
        order
            .into_iter()
            .map(|value| {
                let group = packets
                    .iter()
                    .filter(|packet| packet.observe == Some(value))
                    .cloned()
                    .collect();
                (value, group)
            })
            .collect()
    }

    fn join_blocks(packets: &[Packet]) -> Vec<u8> {
        let mut ordered = packets.to_vec();
        ordered.sort_by_key(|packet| packet.block2.as_ref().map(|block| block.num).unwrap_or(0));
        let mut out = Vec::new();
        for (index, packet) in ordered.iter().enumerate() {
            let block = packet.block2.as_ref().expect("block2");
            assert_eq!(block.num, u32::try_from(index).unwrap());
            assert_eq!(block.more, index + 1 != ordered.len());
            out.extend_from_slice(&packet.payload);
        }
        out
    }

    #[tokio::test]
    async fn observe_second_notice_uses_the_same_token() {
        let probe = Arc::new(ObserveProbe::new());
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let token = [0x11_u8, 0x22];
        let register = observe_packet(
            &token,
            40,
            0,
            br#"{"jsonrpc":"2.0","method":"watch","id":1}"#,
            false,
        );
        let ack = exchange(&socket, server.local_addr(), &register).await;
        assert_eq!(ack.ty, TYPE_ACK);
        assert_eq!(ack.code, CODE_CONTENT);
        assert_eq!(ack.token, token);
        let ack_observe = ack.observe.expect("registration ack");
        assert!(ack_observe <= 0x00FF_FFFF);

        let first = notify_document("one", 2_000);
        let second = notify_document("two", 3_000);
        assert!(first.len() > MAX_PACKET);
        assert!(second.len() > MAX_PACKET);
        assert!(first.len() < json_rpc_core::MAX_MESSAGE_BYTES);
        assert!(second.len() < json_rpc_core::MAX_MESSAGE_BYTES);
        let tx = probe.sender();
        tx.send(first.clone()).await.unwrap();
        tx.send(second.clone()).await.unwrap();
        let packets = collect_notify(&socket).await;
        assert!(packets.len() > 2);
        let mut ids = std::collections::HashSet::new();
        for packet in &packets {
            assert_eq!(packet.ty, TYPE_NON);
            assert_eq!(packet.code, CODE_CONTENT);
            assert_eq!(packet.token, token);
            assert!(packet.observe.is_some());
            assert_ne!(packet.message_id, 0);
            assert!(ids.insert(packet.message_id));
            assert!(packet.block2.is_some());
            assert!(packet.block1.is_none());
        }
        let groups = by_observe(&packets);
        assert_eq!(groups.len(), 2);
        assert!(groups[0].0 <= 0x00FF_FFFF);
        assert!(groups[1].0 <= 0x00FF_FFFF);
        assert!(groups[1].0 > groups[0].0);
        for (value, group) in &groups {
            assert!(group.len() > 1);
            assert!(group.iter().all(|packet| packet.observe == Some(*value)));
            assert!(group.iter().all(|packet| packet.token == token));
        }
        let body_one = join_blocks(&groups[0].1);
        let body_two = join_blocks(&groups[1].1);
        assert_eq!(body_one, first);
        assert_eq!(body_two, second);
        assert_ne!(body_one.len(), first.len() + second.len());
        let seen = deliver_notify(false, &packets).await;
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].as_ref(), first.as_slice());
        assert_eq!(seen[1].as_ref(), second.as_slice());
        server.shutdown().await;
    }

    #[tokio::test]
    async fn observe_cancel_stops_the_next_notice() {
        let probe = Arc::new(ObserveProbe::new());
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let token = [0x33_u8, 0x44];
        let register = observe_packet(
            &token,
            41,
            0,
            br#"{"jsonrpc":"2.0","method":"watch","id":1}"#,
            false,
        );
        let ack = exchange(&socket, server.local_addr(), &register).await;
        assert_eq!(ack.ty, TYPE_ACK);
        assert_eq!(ack.code, CODE_CONTENT);
        assert_eq!(ack.token, token);
        assert!(ack.observe.is_some());

        let one = notify_document("one", 1);
        let two = notify_document("two", 1);
        let three = notify_document("three", 1);
        let tx = probe.sender();
        tx.send(one.clone()).await.unwrap();
        tx.send(two.clone()).await.unwrap();
        let packets = collect_notify(&socket).await;
        assert_eq!(packets.len(), 2);
        for packet in &packets {
            assert_eq!(packet.ty, TYPE_NON);
            assert_eq!(packet.code, CODE_CONTENT);
            assert_eq!(packet.token, token);
            assert!(packet.observe.is_some());
            assert!(packet.block2.is_none());
        }
        let seen = deliver_notify(false, &packets).await;
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].as_ref(), one.as_slice());
        assert_eq!(seen[1].as_ref(), two.as_slice());

        let cancel = observe_packet(
            &token,
            42,
            1,
            br#"{"jsonrpc":"2.0","method":"watch","id":2}"#,
            false,
        );
        let ack = exchange(&socket, server.local_addr(), &cancel).await;
        assert_eq!(ack.ty, TYPE_ACK);
        assert_eq!(ack.token, token);

        tx.send(three).await.unwrap();
        let later = silence(&socket).await;
        assert!(
            later
                .iter()
                .all(|packet| packet.ty != TYPE_NON || packet.token != token)
        );
        assert!(later.is_empty());
        let seen = deliver_notify(false, &later).await;
        assert!(seen.is_empty());
        server.shutdown().await;
    }

    #[tokio::test]
    async fn observe_second_token_is_not_mixed() {
        let probe = Arc::new(ObserveProbe::new());
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let token_a = [0x01_u8, 0x0a];
        let token_b = [0x02_u8, 0x0b];
        let request = br#"{"jsonrpc":"2.0","method":"watch","id":1}"#;
        let ack_a = exchange(
            &socket,
            server.local_addr(),
            &observe_packet(&token_a, 50, 0, request, false),
        )
        .await;
        assert_eq!(ack_a.token, token_a);
        assert!(ack_a.observe.is_some());
        let ack_b = exchange(
            &socket,
            server.local_addr(),
            &observe_packet(&token_b, 51, 0, request, false),
        )
        .await;
        assert_eq!(ack_b.token, token_b);
        assert!(ack_b.observe.is_some());

        let document = notify_document("copy", 8);
        probe.sender().send(document.clone()).await.unwrap();
        let packets = collect_notify(&socket).await;
        assert_eq!(packets.len(), 2);
        let mut ids = std::collections::HashSet::new();
        let mut both = token_a.to_vec();
        both.extend_from_slice(&token_b);
        for packet in &packets {
            assert_eq!(packet.ty, TYPE_NON);
            assert_eq!(packet.code, CODE_CONTENT);
            assert!(packet.observe.is_some());
            assert_ne!(packet.message_id, 0);
            assert!(ids.insert(packet.message_id));
            assert!(packet.token == token_a || packet.token == token_b);
            assert_ne!(packet.token, both);
            assert!(packet.block2.is_none());
        }
        let body_a = packets
            .iter()
            .find(|packet| packet.token == token_a)
            .unwrap()
            .payload
            .clone();
        let body_b = packets
            .iter()
            .find(|packet| packet.token == token_b)
            .unwrap()
            .payload
            .clone();
        assert_eq!(body_a, document);
        assert_eq!(body_b, document);
        assert_ne!(body_a.len(), document.len() * 2);
        assert_ne!(body_b.len(), document.len() * 2);
        let seen = deliver_notify(false, &packets).await;
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].as_ref(), document.as_slice());
        assert_eq!(seen[1].as_ref(), document.as_slice());
        server.shutdown().await;
    }

    fn notice(method: &str) -> Vec<u8> {
        format!(r#"{{"jsonrpc":"2.0","method":"{method}"}}"#).into_bytes()
    }

    fn non_observe(token: &[u8], message_id: u16, observe: u32, body: &[u8]) -> Packet {
        let options = WireOptions {
            observe: Some(observe),
            ..WireOptions::default()
        };
        let bytes = encode_with(TYPE_NON, CODE_CONTENT, message_id, token, &options, body).unwrap();
        decode(&bytes).unwrap()
    }

    async fn open_watch() -> (
        std::sync::Mutex<super::DemuxState>,
        std::sync::mpsc::Receiver<Bytes>,
        UdpSocket,
    ) {
        let state = std::sync::Mutex::new(super::DemuxState::default());
        let (tx, rx) = std::sync::mpsc::channel();
        {
            let guard = super::lock(&state);
            let mut slot = guard
                .observer
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            *slot = Some(json_rpc_transport::SessionObserver::new(move |bytes| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(bytes);
                }
            }));
        }
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        (state, rx, socket)
    }

    fn drain(rx: &std::sync::mpsc::Receiver<Bytes>) -> Vec<Bytes> {
        let mut seen = Vec::new();
        while let Ok(bytes) = rx.try_recv() {
            seen.push(bytes);
        }
        seen
    }

    #[tokio::test]
    async fn observe_gap_waits_until_the_missing_number() {
        let (state, rx, socket) = open_watch().await;
        let token = [0x61_u8, 0x01];
        let first = notice("n0");
        let early = notice("n2");
        let early_repeat = notice("n2-replaced");
        let missing = notice("n1");
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 1, 0, &first),
        )
        .await;
        assert_eq!(drain(&rx), vec![Bytes::from(first)]);
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 2, 2, &early),
        )
        .await;
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 3, 2, &early_repeat),
        )
        .await;
        assert!(drain(&rx).is_empty());
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 4, 1, &missing),
        )
        .await;
        assert_eq!(
            drain(&rx),
            vec![Bytes::from(missing), Bytes::from(early)]
        );
    }

    #[tokio::test]
    async fn observe_number_behind_the_window_is_discarded() {
        let (state, rx, socket) = open_watch().await;
        let token = [0x62_u8, 0x02];
        let first = notice("kept");
        let behind = notice("behind");
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 1, 0, &first),
        )
        .await;
        assert_eq!(drain(&rx), vec![Bytes::from(first)]);
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 2, 0x00FF_FFFF, &behind),
        )
        .await;
        assert!(drain(&rx).is_empty());
    }

    #[tokio::test]
    async fn observe_loss_past_the_window_releases_the_queue() {
        let (state, rx, socket) = open_watch().await;
        let token = [0x63_u8, 0x03];
        let first = notice("n0");
        let stored = notice("n2");
        let jumped = notice("jump");
        let skipped = notice("n1");
        super::route(&socket, &state, false, non_observe(&token, 1, 0, &first)).await;
        assert_eq!(drain(&rx), vec![Bytes::from(first)]);
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 2, 2, &stored),
        )
        .await;
        assert!(drain(&rx).is_empty());
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 3, 0x0080_0000, &jumped),
        )
        .await;
        assert_eq!(
            drain(&rx),
            vec![Bytes::from(stored), Bytes::from(jumped)]
        );
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token, 4, 1, &skipped),
        )
        .await;
        assert!(drain(&rx).is_empty());
        let guard = super::lock(&state);
        let slot = guard.observe_inbox.get(token.as_slice()).expect("token");
        assert_eq!(slot.last, Some(0x0080_0000));
        assert!(slot.pending.is_empty());
    }

    #[tokio::test]
    async fn observe_early_number_on_another_token_stays_put() {
        let (state, rx, socket) = open_watch().await;
        let token_a = [0x64_u8, 0x0a];
        let token_b = [0x65_u8, 0x0b];
        let first = notice("a0");
        let stored = notice("a2");
        let other = notice("b2");
        let missing = notice("a1");
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token_a, 1, 0, &first),
        )
        .await;
        assert_eq!(drain(&rx), vec![Bytes::from(first)]);
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token_a, 2, 2, &stored),
        )
        .await;
        assert!(drain(&rx).is_empty());
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token_b, 3, 2, &other),
        )
        .await;
        assert_eq!(drain(&rx), vec![Bytes::from(other)]);
        {
            let guard = super::lock(&state);
            let slot = guard.observe_inbox.get(token_a.as_slice()).expect("token a");
            assert_eq!(slot.last, Some(0));
            assert!(slot.pending.contains_key(&2));
        }
        super::route(
            &socket,
            &state,
            false,
            non_observe(&token_a, 4, 1, &missing),
        )
        .await;
        assert_eq!(
            drain(&rx),
            vec![Bytes::from(missing), Bytes::from(stored)]
        );
    }

    fn tagged_block(
        token: &[u8],
        num: u32,
        more: bool,
        payload: &[u8],
        tag: Option<Vec<u8>>,
    ) -> Packet {
        let options = WireOptions {
            block1: Some(crate::coap::Block { num, more, szx: 4 }),
            request_tag: tag,
            ..WireOptions::default()
        };
        let bytes = encode_with(TYPE_CON, CODE_POST, 1, token, &options, payload).unwrap();
        decode(&bytes).unwrap()
    }

    fn ready(
        inbox: &mut std::collections::HashMap<AssemblyKey, crate::coap::BlockAssembly>,
        packet: &Packet,
    ) -> Vec<u8> {
        match super::take_request(inbox, packet) {
            super::RequestBody::Ready(body) => body,
            super::RequestBody::Incomplete => panic!("block stayed incomplete"),
            super::RequestBody::Drop => panic!("block was dropped"),
        }
    }

    fn stalled(
        inbox: &mut std::collections::HashMap<AssemblyKey, crate::coap::BlockAssembly>,
        packet: &Packet,
    ) {
        match super::take_request(inbox, packet) {
            super::RequestBody::Incomplete => {}
            super::RequestBody::Ready(_) => panic!("tag entered the body"),
            super::RequestBody::Drop => panic!("tag was dropped"),
        }
    }

    #[test]
    fn two_tokens_with_the_same_request_tag_stay_separate() {
        let mut inbox = std::collections::HashMap::new();
        let tag = Some(vec![7, 7]);
        let token_a = b"aa".to_vec();
        let token_b = b"bb".to_vec();
        stalled(
            &mut inbox,
            &tagged_block(&token_a, 0, true, b"AAA", tag.clone()),
        );
        stalled(
            &mut inbox,
            &tagged_block(&token_b, 0, true, b"BBB", tag.clone()),
        );
        assert_eq!(inbox.len(), 2);
        let key_a = assembly_key(&token_a, &tag);
        let key_b = assembly_key(&token_b, &tag);
        let keys = inbox.keys().cloned().collect::<std::collections::HashSet<_>>();
        assert!(keys.contains(&key_a));
        assert!(keys.contains(&key_b));
        let body_a = ready(
            &mut inbox,
            &tagged_block(&token_a, 1, false, b"aaa", tag.clone()),
        );
        assert_eq!(body_a, b"AAAaaa");
        assert_eq!(inbox.len(), 1);
        assert!(inbox.contains_key(&key_b));
        assert!(!inbox.contains_key(&key_a));
        let body_b = ready(&mut inbox, &tagged_block(&token_b, 1, false, b"bbb", tag));
        assert_eq!(body_b, b"BBBbbb");
        assert!(inbox.is_empty());
    }

    #[test]
    fn different_request_tag_does_not_enter_the_token_assembly() {
        let mut inbox = std::collections::HashMap::new();
        let unary = {
            let options = WireOptions {
                request_tag: Some(vec![1]),
                ..WireOptions::default()
            };
            let bytes = encode_with(TYPE_CON, CODE_POST, 1, b"u", &options, b"{}").unwrap();
            decode(&bytes).unwrap()
        };
        assert_eq!(ready(&mut inbox, &unary), b"{}");
        assert!(inbox.is_empty());

        let bare = {
            let bytes =
                encode_with(TYPE_CON, CODE_POST, 1, b"tok", &WireOptions::default(), b"{}")
                    .unwrap();
            decode(&bytes).unwrap()
        };
        assert_eq!(ready(&mut inbox, &bare), b"{}");
        assert_eq!(ready(&mut inbox, &bare), b"{}");
        assert!(inbox.is_empty());

        let token = b"tok".to_vec();
        let tag9 = Some(vec![9]);
        let tag8 = Some(vec![8]);
        stalled(
            &mut inbox,
            &tagged_block(&token, 0, true, b"AAA", tag9.clone()),
        );
        stalled(
            &mut inbox,
            &tagged_block(&token, 0, true, b"ZZZ", tag8.clone()),
        );
        assert_eq!(inbox.len(), 2);
        assert!(inbox.contains_key(&assembly_key(b"tok", &tag9)));
        assert!(inbox.contains_key(&assembly_key(b"tok", &tag8)));
        let joined = ready(
            &mut inbox,
            &tagged_block(&token, 1, false, b"BBB", tag9),
        );
        assert_eq!(joined, b"AAABBB");
        assert!(!joined.windows(3).any(|part| part == b"ZZZ"));
        let other = ready(
            &mut inbox,
            &tagged_block(&token, 1, false, b"YYY", tag8),
        );
        assert_eq!(other, b"ZZZYYY");
        assert!(!other.windows(3).any(|part| part == b"AAA"));

        let absent = b"abs".to_vec();
        stalled(&mut inbox, &tagged_block(&absent, 0, true, b"aa", None));
        assert!(inbox.contains_key(&AssemblyKey::Token(b"abs".to_vec())));
        assert_eq!(
            ready(&mut inbox, &tagged_block(&absent, 1, false, b"bb", None)),
            b"aabb"
        );

        let mixed = b"mix".to_vec();
        stalled(
            &mut inbox,
            &tagged_block(&mixed, 0, true, b"aa", Some(Vec::new())),
        );
        stalled(&mut inbox, &tagged_block(&mixed, 0, true, b"ZZ", None));
        assert_eq!(inbox.len(), 2);
        assert!(inbox.contains_key(&assembly_key(&mixed, &Some(Vec::new()))));
        assert!(inbox.contains_key(&AssemblyKey::Token(mixed.clone())));
        let empty_body = ready(
            &mut inbox,
            &tagged_block(&mixed, 1, false, b"bb", Some(Vec::new())),
        );
        assert_eq!(empty_body, b"aabb");
        assert!(!empty_body.windows(2).any(|part| part == b"ZZ"));

        let repeated = b"re".to_vec();
        stalled(
            &mut inbox,
            &tagged_block(&repeated, 0, true, b"first", Some(vec![1])),
        );
        stalled(
            &mut inbox,
            &tagged_block(&repeated, 0, true, b"SECOND", Some(vec![1])),
        );
        assert_eq!(
            ready(
                &mut inbox,
                &tagged_block(&repeated, 1, false, b"-end", Some(vec![1]))
            ),
            b"first-end"
        );

        let mut full = std::collections::HashMap::new();
        for index in 0..super::INBOX_CAP {
            let other = vec![0x80, u8::try_from(index).unwrap()];
            stalled(
                &mut full,
                &tagged_block(&other, 0, true, b"xx", Some(vec![1])),
            );
        }
        assert_eq!(full.len(), super::INBOX_CAP);
        let before = full.keys().cloned().collect::<std::collections::HashSet<_>>();
        let fresh = b"new".to_vec();
        let fresh_tag = Some(vec![3]);
        stalled(
            &mut full,
            &tagged_block(&fresh, 0, true, b"QQ", fresh_tag.clone()),
        );
        assert_eq!(full.len(), super::INBOX_CAP);
        assert!(full.contains_key(&assembly_key(&fresh, &fresh_tag)));
        let gone = before.iter().filter(|key| !full.contains_key(*key)).count();
        assert_eq!(gone, 1);
    }

    fn con_post(message_id: u16, token: &[u8], echo: Option<Vec<u8>>, body: &[u8]) -> Vec<u8> {
        let options = WireOptions {
            echo,
            ..WireOptions::default()
        };
        encode_with(TYPE_CON, CODE_POST, message_id, token, &options, body).unwrap()
    }

    async fn recv_burst(socket: &UdpSocket) -> Vec<Packet> {
        let mut buffer = vec![0_u8; MAX_PACKET];
        let mut packets = Vec::new();
        let (size, _) = timeout(Duration::from_secs(2), socket.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        packets.push(decode(&buffer[..size]).unwrap());
        while let Ok(Ok((size, _))) =
            timeout(Duration::from_millis(50), socket.recv_from(&mut buffer)).await
        {
            packets.push(decode(&buffer[..size]).unwrap());
        }
        packets
    }

    #[tokio::test]
    async fn echo_matches_only_the_issued_bytes() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();
        assert!(server.echo_matched().is_none());

        let first = exchange(&socket, dest, &con_post(1, &[0x01], None, b"{}")).await;
        assert_eq!(first.code, CODE_CONTENT);
        assert!(first.echo.is_none());
        assert!(first.request_tag.is_none());
        assert_eq!(first.payload, b"{}");
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        assert_eq!(server.echo_matched(), Some(false));

        assert_eq!(
            server.issue_echo(&[]).unwrap_err().to_string(),
            "CoAP Echo must be 1 to 40 bytes"
        );
        let rejected = vec![0xA5; 41];
        let refusal = server.issue_echo(&rejected).unwrap_err().to_string();
        assert_eq!(refusal, "CoAP Echo must be 1 to 40 bytes");
        assert!(!refusal.contains("A5"));
        let still = exchange(&socket, dest, &con_post(2, &[0x02], None, b"{}")).await;
        assert!(still.echo.is_none());
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let wide = vec![0x5A; 40];
        server.issue_echo(&wide).unwrap();
        let carried = exchange(&socket, dest, &con_post(3, &[0x03], None, b"{}")).await;
        assert_eq!(carried.code, CODE_CONTENT);
        assert_eq!(carried.echo.as_deref(), Some(wide.as_slice()));
        assert!(carried.request_tag.is_none());
        assert_eq!(server.echo_matched(), Some(false));
        assert!(server.issue_echo(&[]).is_err());
        assert!(server.issue_echo(&rejected).is_err());
        let kept = exchange(&socket, dest, &con_post(4, &[0x04], None, b"{}")).await;
        assert_eq!(kept.echo.as_deref(), Some(wide.as_slice()));

        let issued = b"issued-echo".to_vec();
        server.issue_echo(&issued).unwrap();
        let replaced = exchange(&socket, dest, &con_post(5, &[0x05], None, b"{}")).await;
        assert_eq!(replaced.echo.as_deref(), Some(issued.as_slice()));
        assert_ne!(replaced.echo.as_deref(), Some(wide.as_slice()));
        assert_eq!(server.echo_matched(), Some(false));

        let chunk = vec![b'x'; 1000];
        let block_token = [0x09_u8];
        let opened = exchange(
            &socket,
            dest,
            &block1(&block_token, 6, 0, true, &chunk),
        )
        .await;
        assert_eq!(opened.code, CODE_EMPTY);
        assert!(opened.echo.is_none());
        assert!(opened.request_tag.is_none());
        socket
            .send_to(
                &block1(&block_token, 7, 1, false, &chunk),
                dest,
            )
            .await
            .unwrap();
        let mut frames = recv_burst(&socket).await;
        frames.retain(|packet| packet.code == CODE_CONTENT);
        frames.sort_by_key(|packet| packet.block2.as_ref().map(|block| block.num).unwrap_or(0));
        assert!(frames.len() > 1);
        assert_eq!(frames[0].echo.as_deref(), Some(issued.as_slice()));
        assert!(frames[0].block2.as_ref().is_some_and(|block| block.num == 0));
        assert!(frames[1..].iter().all(|packet| packet.echo.is_none()));
        assert!(frames.iter().all(|packet| packet.request_tag.is_none()));
        let mut joined = Vec::new();
        for frame in &frames {
            joined.extend_from_slice(&frame.payload);
        }
        let mut expect = chunk.clone();
        expect.extend_from_slice(&chunk);
        assert_eq!(joined, expect);
        assert_eq!(server.echo_matched(), Some(false));

        let confirm = exchange(
            &socket,
            dest,
            &con_post(8, &[0x0A], Some(issued.clone()), b"{}"),
        )
        .await;
        assert_eq!(confirm.code, CODE_CONTENT);
        assert!(confirm.echo.is_none());
        assert_eq!(confirm.payload, b"{}");
        assert_eq!(server.echo_matched(), Some(true));

        let hits_after_confirm = hits.load(Ordering::Relaxed);
        socket
            .send_to(
                &con_post(9, &[0x0A], Some(issued.clone()), b"{}"),
                dest,
            )
            .await
            .unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), hits_after_confirm);
        assert_eq!(server.echo_matched(), Some(true));

        let again = exchange(
            &socket,
            dest,
            &con_post(15, &[0x11], Some(issued.clone()), b"{}"),
        )
        .await;
        assert_eq!(again.code, CODE_CONTENT);
        assert!(again.echo.is_none());
        assert_eq!(again.payload, b"{}");
        assert_eq!(server.echo_matched(), Some(false));

        server.issue_echo(&issued).unwrap();
        let other = b"other-echo!".to_vec();
        let mismatch = exchange(
            &socket,
            dest,
            &con_post(10, &[0x0B], Some(other.clone()), b"{}"),
        )
        .await;
        assert_eq!(mismatch.code, CODE_CONTENT);
        assert_eq!(mismatch.payload, b"{}");
        assert_eq!(mismatch.echo.as_deref(), Some(issued.as_slice()));
        assert_ne!(mismatch.echo.as_deref(), Some(other.as_slice()));
        assert_eq!(server.echo_matched(), Some(false));
        let still_issued = exchange(&socket, dest, &con_post(11, &[0x0C], None, b"{}")).await;
        assert_eq!(still_issued.echo.as_deref(), Some(issued.as_slice()));

        socket.send_to(&[0x42, 0x02], dest).await.unwrap();
        let after_garbage = exchange(&socket, dest, &con_post(12, &[0x0D], None, b"{}")).await;
        assert_eq!(after_garbage.echo.as_deref(), Some(issued.as_slice()));
        assert_eq!(after_garbage.payload, b"{}");
        assert_eq!(server.echo_matched(), Some(false));

        let left = b"left";
        let right = b"right";
        let partial = exchange(
            &socket,
            dest,
            &con_post_block(13, &[0x0E], 0, true, Some(issued.clone()), left),
        )
        .await;
        assert_eq!(partial.code, CODE_EMPTY);
        assert!(partial.echo.is_none());
        assert_eq!(server.echo_matched(), Some(true));
        let hits_before_tail = hits.load(Ordering::Relaxed);
        let tail = exchange(
            &socket,
            dest,
            &con_post_block(14, &[0x0E], 1, false, None, right),
        )
        .await;
        assert_eq!(tail.code, CODE_CONTENT);
        assert!(tail.echo.is_none());
        assert_eq!(tail.payload, b"leftright");
        assert_eq!(hits.load(Ordering::Relaxed), hits_before_tail + 1);
        assert_eq!(server.echo_matched(), Some(false));
        server.shutdown().await;
    }

    fn con_post_block(
        message_id: u16,
        token: &[u8],
        num: u32,
        more: bool,
        echo: Option<Vec<u8>>,
        body: &[u8],
    ) -> Vec<u8> {
        let options = WireOptions {
            block1: Some(crate::coap::Block { num, more, szx: 4 }),
            echo,
            ..WireOptions::default()
        };
        encode_with(TYPE_CON, CODE_POST, message_id, token, &options, body).unwrap()
    }

    fn request_plaintext(echo: Option<Vec<u8>>, body: &[u8]) -> Vec<u8> {
        let options = WireOptions {
            echo,
            ..WireOptions::default()
        };
        let inner = encode_with(TYPE_CON, CODE_POST, 0, &[], &options, body).unwrap();
        let mut plaintext = Vec::with_capacity(inner.len().saturating_sub(3));
        plaintext.push(inner[1]);
        plaintext.extend_from_slice(&inner[4..]);
        plaintext
    }

    fn tagged_block1(
        message_id: u16,
        token: &[u8],
        num: u32,
        more: bool,
        tag: &[u8],
        body: &[u8],
    ) -> Vec<u8> {
        let options = WireOptions {
            block1: Some(Block { num, more, szx: 4 }),
            request_tag: Some(tag.to_vec()),
            ..WireOptions::default()
        };
        encode_with(TYPE_CON, CODE_POST, message_id, token, &options, body).unwrap()
    }

    #[tokio::test]
    async fn rfc9175_unprotected_second_token_is_silent_and_one_block_stays_one_body() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();

        let first = exchange(&socket, dest, &con_post(1, &[0x21], None, b"{}")).await;
        assert_eq!(first.code, CODE_CONTENT);
        assert!(first.echo.is_none());
        assert_eq!(first.payload, b"{}");
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        socket
            .send_to(&con_post(2, &[0x21], None, b"{}"), dest)
            .await
            .unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let head = exchange(
            &socket,
            dest,
            &tagged_block1(3, &[0x22], 0, true, b"tg", b"left"),
        )
        .await;
        assert_eq!(head.code, CODE_EMPTY);
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        let tail = exchange(
            &socket,
            dest,
            &tagged_block1(4, &[0x22], 1, false, b"tg", b"right"),
        )
        .await;
        assert_eq!(tail.code, CODE_CONTENT);
        assert!(tail.echo.is_none());
        assert_eq!(tail.payload, b"leftright");
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let other = exchange(&socket, dest, &con_post(5, &[0x23], None, b"{}")).await;
        assert_eq!(other.code, CODE_CONTENT);
        assert!(other.echo.is_none());
        assert_eq!(other.payload, b"{}");
        assert_eq!(hits.load(Ordering::Relaxed), 3);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn rfc9175_oscore_inner_echo_matches_only_the_issued_bytes() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap_oscore(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
            server_c1(),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();
        let mut client = client_c1();

        let first = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let request = request_of(&first);
        let frame = oscore_con(
            0x3010,
            &[0xc1],
            &first.header,
            &first.ciphertext,
            None,
            None,
            None,
        );
        let reply = exchange(&socket, dest, &frame).await;
        assert_reused_nonce(&reply, &[0xc1], 0x3010);
        assert!(reply.echo.is_none());
        let (plain, inner) = opened_plaintext(&client, &request, &reply);
        assert_eq!(inner.payload, PING_DOC);
        let issued = super::plaintext_echo(&plain).expect("inner echo");
        assert!((1..=40).contains(&issued.len()));
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let matched = client
            .seal_request_plaintext(&request_plaintext(Some(issued.clone()), PING_DOC))
            .unwrap();
        let matched_request = request_of(&matched);
        let matched_frame = oscore_con(
            0x3011,
            &[0xc2],
            &matched.header,
            &matched.ciphertext,
            None,
            None,
            None,
        );
        let matched_reply = exchange(&socket, dest, &matched_frame).await;
        assert_reused_nonce(&matched_reply, &[0xc2], 0x3011);
        assert!(matched_reply.echo.is_none());
        let (matched_plain, matched_inner) =
            opened_plaintext(&client, &matched_request, &matched_reply);
        assert_eq!(matched_inner.payload, PING_DOC);
        assert_eq!(
            super::plaintext_echo(&matched_plain).as_deref(),
            Some(issued.as_slice())
        );
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let mut other = vec![0x11_u8];
        if other == issued {
            other = vec![0x12];
        }
        let foreign = client
            .seal_request_plaintext(&request_plaintext(Some(other), PING_DOC))
            .unwrap();
        let foreign_frame = oscore_con(
            0x3012,
            &[0xc3],
            &foreign.header,
            &foreign.ciphertext,
            None,
            None,
            None,
        );
        socket.send_to(&foreign_frame, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let bare = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let bare_request = request_of(&bare);
        let bare_frame = oscore_con(
            0x3013,
            &[0xc4],
            &bare.header,
            &bare.ciphertext,
            None,
            None,
            None,
        );
        let bare_reply = exchange(&socket, dest, &bare_frame).await;
        assert_reused_nonce(&bare_reply, &[0xc4], 0x3013);
        assert!(bare_reply.echo.is_none());
        let (bare_plain, bare_inner) = opened_plaintext(&client, &bare_request, &bare_reply);
        assert_eq!(bare_inner.payload, PING_DOC);
        assert_eq!(
            super::plaintext_echo(&bare_plain).as_deref(),
            Some(issued.as_slice())
        );
        assert_eq!(hits.load(Ordering::Relaxed), 3);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn rfc8613_observe_pair_and_notification_partial_iv() {
        let plain_hits = Arc::new(AtomicUsize::new(0));
        let plain = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&plain_hits),
            }),
        )
        .await
        .unwrap();
        let plain_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let plain_reply = exchange(
            &plain_socket,
            plain.local_addr(),
            &encode(TYPE_CON, CODE_POST, 1, &[0xee], b"{}").unwrap(),
        )
        .await;
        assert_eq!(plain_reply.code, CODE_CONTENT);
        assert!(plain_reply.oscore.is_none());
        assert_eq!(plain_reply.payload, b"{}");
        assert_eq!(plain_hits.load(Ordering::Relaxed), 1);
        plain.shutdown().await;

        let hits = Arc::new(AtomicUsize::new(0));
        let probe = Arc::new(CountedObserve::new(Arc::clone(&hits)));
        let server = serve_coap_oscore(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&probe),
            server_c1(),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();
        let mut client = client_c1();

        let ordinary = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let ordinary_request = request_of(&ordinary);
        let ordinary_frame = oscore_con(
            0x4100,
            &[0xd0],
            &ordinary.header,
            &ordinary.ciphertext,
            None,
            None,
            None,
        );
        let ordinary_reply = exchange(&socket, dest, &ordinary_frame).await;
        assert_reused_nonce(&ordinary_reply, &[0xd0], 0x4100);
        assert_eq!(
            opened_plaintext(&client, &ordinary_request, &ordinary_reply)
                .1
                .payload,
            PING_DOC
        );
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let inner_only = client
            .seal_request(
                CODE_POST,
                &WireOptions {
                    observe: Some(0),
                    ..WireOptions::default()
                },
                PING_DOC,
            )
            .unwrap();
        let inner_only_frame = oscore_con(
            0x4101,
            &[0xd1],
            &inner_only.header,
            &inner_only.ciphertext,
            None,
            None,
            None,
        );
        socket.send_to(&inner_only_frame, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let outer_only = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let outer_only_frame = oscore_con_observe(
            0x4102,
            &[0xd2],
            &outer_only.header,
            &outer_only.ciphertext,
            0,
        );
        socket.send_to(&outer_only_frame, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let mismatched = client
            .seal_request(
                CODE_POST,
                &WireOptions {
                    observe: Some(0),
                    ..WireOptions::default()
                },
                PING_DOC,
            )
            .unwrap();
        let mismatched_frame = oscore_con_observe(
            0x4103,
            &[0xd3],
            &mismatched.header,
            &mismatched.ciphertext,
            1,
        );
        socket.send_to(&mismatched_frame, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let posted = client
            .seal_request(
                CODE_POST,
                &WireOptions {
                    observe: Some(0),
                    ..WireOptions::default()
                },
                PING_DOC,
            )
            .unwrap();
        let posted_frame = encode_with(
            TYPE_CON,
            CODE_POST,
            0x4107,
            &[0xd7],
            &WireOptions {
                observe: Some(0),
                oscore: Some(posted.header.clone()),
                ..WireOptions::default()
            },
            &posted.ciphertext,
        )
        .unwrap();
        socket.send_to(&posted_frame, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let token = [0xd4_u8, 0xd5];
        let watch = br#"{"jsonrpc":"2.0","method":"watch","id":1}"#;
        let sealed_reg = client
            .seal_request(
                CODE_POST,
                &WireOptions {
                    observe: Some(0),
                    ..WireOptions::default()
                },
                watch,
            )
            .unwrap();
        let request_reg = request_of(&sealed_reg);
        let register = oscore_con_observe(0x4104, &token, &sealed_reg.header, &sealed_reg.ciphertext, 0);
        assert_eq!(decode(&register).unwrap().code, super::CODE_FETCH);
        let mut checker = server_c1();
        let checked = checker
            .open_request(&sealed_reg.header, &sealed_reg.ciphertext)
            .unwrap();
        assert_eq!(checked.plaintext[0], CODE_POST);
        let reg_reply = exchange(&socket, dest, &register).await;
        assert_reused_nonce_observe(&reg_reply, &token, 0x4104, 0);
        let (_, reg_inner) = opened_plaintext(&client, &request_reg, &reg_reply);
        assert_eq!(reg_inner.observe, Some(0));
        assert_eq!(reg_inner.payload, watch);
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let tick = br#"{"jsonrpc":"2.0","method":"tick"}"#.to_vec();
        probe.sender().send(tick.clone()).await.unwrap();
        let first_notes = collect_notify(&socket).await;
        assert_eq!(first_notes.len(), 1);
        let first = &first_notes[0];
        assert_eq!(first.ty, TYPE_NON);
        assert_eq!(first.code, CODE_CONTENT);
        assert_eq!(first.token, token);
        let first_piv = first
            .oscore
            .as_ref()
            .expect("option 9")
            .piv
            .clone()
            .expect("new partial iv");
        assert!(!first_piv.is_empty());
        assert_ne!(first_piv, request_reg.piv);
        let first_number = super::partial_iv_number(&first_piv).expect("notification number");
        assert_eq!(first.observe, Some(first_number));
        let (_, first_inner) = opened_plaintext(&client, &request_reg, first);
        assert!(first_inner.observe.is_none());
        assert_eq!(first_inner.payload, tick);

        probe.sender().send(tick.clone()).await.unwrap();
        let second_notes = collect_notify(&socket).await;
        assert_eq!(second_notes.len(), 1);
        let second = &second_notes[0];
        assert_eq!(second.token, token);
        let second_piv = second
            .oscore
            .as_ref()
            .expect("option 9")
            .piv
            .clone()
            .expect("new partial iv");
        assert_ne!(second_piv, first_piv);
        let second_number = super::partial_iv_number(&second_piv).expect("notification number");
        assert!(second_number > first_number);
        assert_eq!(second.observe, Some(second_number));
        let (_, second_inner) = opened_plaintext(&client, &request_reg, second);
        assert!(second_inner.observe.is_none());
        assert_eq!(second_inner.payload, tick);
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let sealed_cancel = client
            .seal_request(
                CODE_POST,
                &WireOptions {
                    observe: Some(1),
                    ..WireOptions::default()
                },
                PING_DOC,
            )
            .unwrap();
        let cancel_request = request_of(&sealed_cancel);
        let cancel = oscore_con_observe(
            0x4105,
            &token,
            &sealed_cancel.header,
            &sealed_cancel.ciphertext,
            1,
        );
        let cancel_reply = exchange(&socket, dest, &cancel).await;
        assert_reused_nonce(&cancel_reply, &token, 0x4105);
        assert_eq!(
            opened_plaintext(&client, &cancel_request, &cancel_reply)
                .1
                .payload,
            PING_DOC
        );
        assert_eq!(hits.load(Ordering::Relaxed), 3);
        probe.sender().send(tick.clone()).await.unwrap();
        assert!(silence(&socket).await.is_empty());

        let after = client
            .seal_request(
                CODE_POST,
                &WireOptions {
                    observe: Some(0),
                    ..WireOptions::default()
                },
                PING_DOC,
            )
            .unwrap();
        let after_frame = oscore_con(
            0x4106,
            &[0xd6],
            &after.header,
            &after.ciphertext,
            None,
            None,
            None,
        );
        socket.send_to(&after_frame, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 3);
        probe.sender().send(tick).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        server.shutdown().await;
    }

    #[tokio::test]
    async fn observe_notification_carries_the_issued_echo_on_its_first_frame() {
        let probe = Arc::new(ObserveProbe::new());
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();
        let token = [0x51_u8, 0x52];
        let register = observe_packet(
            &token,
            70,
            0,
            br#"{"jsonrpc":"2.0","method":"watch","id":1}"#,
            false,
        );
        let ack = exchange(&socket, dest, &register).await;
        assert_eq!(ack.code, CODE_CONTENT);
        assert!(ack.echo.is_none());
        assert!(ack.request_tag.is_none());
        let matched = server.echo_matched();
        assert_eq!(matched, Some(false));

        let tx = probe.sender();
        let small = br#"{"jsonrpc":"2.0","method":"tick"}"#.to_vec();
        tx.send(small.clone()).await.unwrap();
        let plain = collect_notify(&socket).await;
        assert_eq!(plain.len(), 1);
        assert_eq!(plain[0].ty, TYPE_NON);
        assert_eq!(plain[0].code, CODE_CONTENT);
        assert_eq!(plain[0].token, token);
        assert!(plain[0].observe.is_some());
        assert!(plain[0].block2.is_none());
        assert!(plain[0].echo.is_none());
        assert!(plain[0].request_tag.is_none());
        assert_eq!(plain[0].payload, small);
        assert_eq!(server.echo_matched(), matched);

        let issued = b"issued-echo".to_vec();
        server.issue_echo(&issued).unwrap();
        let rejected = vec![0xA5; 41];
        let refusal = server.issue_echo(&rejected).unwrap_err().to_string();
        assert_eq!(refusal, "CoAP Echo must be 1 to 40 bytes");
        assert!(!refusal.contains("issued-echo"));
        assert!(!refusal.contains("A5"));
        assert_eq!(server.echo_matched(), matched);

        tx.send(small.clone()).await.unwrap();
        let armed = collect_notify(&socket).await;
        assert_eq!(armed.len(), 1);
        assert_eq!(armed[0].ty, TYPE_NON);
        assert_eq!(armed[0].code, CODE_CONTENT);
        assert_eq!(armed[0].token, token);
        assert!(armed[0].observe.is_some());
        assert!(armed[0].block2.is_none());
        assert_eq!(armed[0].echo.as_deref(), Some(issued.as_slice()));
        assert!(armed[0].request_tag.is_none());
        assert_eq!(armed[0].payload, small);
        assert_eq!(server.echo_matched(), matched);

        let large = notify_document("note", 4_000);
        assert!(large.len() > MAX_PACKET);
        tx.send(large.clone()).await.unwrap();
        let mut parts = collect_notify(&socket).await;
        parts.sort_by_key(|packet| packet.block2.as_ref().map(|block| block.num).unwrap_or(0));
        assert!(parts.len() > 1);
        assert_eq!(parts[0].echo.as_deref(), Some(issued.as_slice()));
        assert!(parts[0].block2.as_ref().is_some_and(|block| block.num == 0));
        assert!(parts[1..].iter().all(|packet| packet.echo.is_none()));
        assert!(parts.iter().all(|packet| {
            packet.ty == TYPE_NON
                && packet.code == CODE_CONTENT
                && packet.token == token
                && packet.observe.is_some()
                && packet.request_tag.is_none()
        }));
        assert_eq!(join_blocks(&parts), large);
        assert_eq!(server.echo_matched(), matched);

        let reply = exchange(&socket, dest, &con_post(71, &[0x53], None, b"{}")).await;
        assert_eq!(reply.code, CODE_CONTENT);
        assert_eq!(reply.payload, b"{}");
        assert_eq!(reply.echo.as_deref(), Some(issued.as_slice()));
        assert!(reply.request_tag.is_none());
        assert_eq!(server.echo_matched(), Some(false));
        server.shutdown().await;
    }

    const OSCORE_SECRET: &[u8] = &[
        0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
        0x10,
    ];
    const OSCORE_SALT: &[u8] = &[0x9e, 0x7c, 0xa9, 0x22, 0x23, 0x78, 0x63, 0x40];
    const OSCORE_SECRET_HEX: &str = "0102030405060708090a0b0c0d0e0f10";
    const OSCORE_SENDER_KEY_HEX: &str = "f0910ed7295e6ad4b54fc793154302ff";
    const PING_DOC: &[u8] = br#"{"jsonrpc":"2.0","method":"ping","id":1}"#;

    fn server_c1() -> OscoreContext {
        OscoreContext::new(OSCORE_SECRET, OSCORE_SALT, &[0x01], &[]).unwrap()
    }

    fn client_c1() -> OscoreContext {
        OscoreContext::new(OSCORE_SECRET, OSCORE_SALT, &[], &[0x01]).unwrap()
    }

    fn request_of(sealed: &crate::oscore::Sealed) -> OscoreRequest {
        OscoreRequest {
            kid: sealed.header.kid.clone().expect("kid"),
            piv: sealed.header.piv.clone().expect("piv"),
        }
    }

    fn oscore_con(
        message_id: u16,
        token: &[u8],
        header: &OscoreOption,
        ciphertext: &[u8],
        echo: Option<Vec<u8>>,
        request_tag: Option<Vec<u8>>,
        block1: Option<Block>,
    ) -> Vec<u8> {
        let options = WireOptions {
            oscore: Some(header.clone()),
            echo,
            request_tag,
            block1,
            ..WireOptions::default()
        };
        encode_with(
            TYPE_CON,
            CODE_POST,
            message_id,
            token,
            &options,
            ciphertext,
        )
        .unwrap()
    }

    fn oscore_con_observe(
        message_id: u16,
        token: &[u8],
        header: &OscoreOption,
        ciphertext: &[u8],
        observe: u32,
    ) -> Vec<u8> {
        let options = WireOptions {
            observe: Some(observe),
            oscore: Some(header.clone()),
            ..WireOptions::default()
        };
        encode_with(
            TYPE_CON,
            super::CODE_FETCH,
            message_id,
            token,
            &options,
            ciphertext,
        )
        .unwrap()
    }

    fn with_message_id(packet: &[u8], message_id: u16) -> Vec<u8> {
        let mut out = packet.to_vec();
        let id = message_id.to_be_bytes();
        out[2] = id[0];
        out[3] = id[1];
        out
    }

    fn kid_context_packet(message_id: u16, token: &[u8]) -> Vec<u8> {
        let mut out = vec![0x40 | (token.len() as u8), CODE_POST];
        out.extend_from_slice(&message_id.to_be_bytes());
        out.extend_from_slice(token);
        out.push(0x91);
        out.push(0x10);
        out.push(0xff);
        out.extend_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88]);
        out
    }

    fn opened_plaintext(
        client: &OscoreContext,
        request: &OscoreRequest,
        packet: &Packet,
    ) -> (Vec<u8>, Packet) {
        let option = packet.oscore.clone().expect("option 9");
        let plain = client
            .open_response(&option, &packet.payload, request)
            .unwrap();
        let inner = decode_plaintext(
            &plain,
            packet.ty,
            packet.message_id,
            &packet.token,
            None,
            None,
            None,
        )
        .unwrap();
        (plain, inner)
    }

    async fn recv_bytes(socket: &UdpSocket) -> Vec<u8> {
        let mut buffer = [0_u8; MAX_PACKET];
        let (size, _) = timeout(Duration::from_secs(2), socket.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        buffer[..size].to_vec()
    }

    fn assert_reused_nonce(packet: &Packet, token: &[u8], message_id: u16) {
        assert_eq!(packet.ty, TYPE_ACK);
        assert_eq!(packet.code, CODE_CHANGED);
        assert_eq!(packet.token, token);
        assert_eq!(packet.message_id, message_id);
        let option = packet.oscore.as_ref().expect("option 9");
        assert!(option.piv.is_none());
        assert!(option.kid.is_none());
        assert!(packet.observe.is_none());
        assert!(packet.block1.is_none());
        assert!(packet.block2.is_none());
        assert!(packet.request_tag.is_none());
    }

    fn assert_reused_nonce_observe(packet: &Packet, token: &[u8], message_id: u16, observe: u32) {
        assert_eq!(packet.ty, TYPE_ACK);
        assert_eq!(packet.code, CODE_CONTENT);
        assert_eq!(packet.token, token);
        assert_eq!(packet.message_id, message_id);
        let option = packet.oscore.as_ref().expect("option 9");
        assert!(option.piv.is_none());
        assert!(option.kid.is_none());
        assert_eq!(packet.observe, Some(observe));
        assert!(packet.block1.is_none());
        assert!(packet.block2.is_none());
        assert!(packet.request_tag.is_none());
    }

    #[tokio::test]
    async fn id_context_serve_drops_foreign_context_and_inner_echo() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap_oscore(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
            OscoreContext::new(OSCORE_SECRET, OSCORE_SALT, &[0x01], &[]).unwrap(),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();
        let c6_text = "44022f8eef9bbf7a396c6f63616c686f73746b19140837cbf3210017a2d3ff72cd7273fd331ac45cffbe55c3";
        let c6: Vec<u8> = (0..c6_text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&c6_text[index..index + 2], 16).unwrap())
            .collect();
        socket.send_to(&c6, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 0);

        let inner = encode_with(
            TYPE_CON,
            CODE_POST,
            0,
            &[],
            &WireOptions {
                echo: Some(vec![0x11]),
                ..WireOptions::default()
            },
            PING_DOC,
        )
        .unwrap();
        let mut plaintext = Vec::with_capacity(inner.len() - 3);
        plaintext.push(inner[1]);
        plaintext.extend_from_slice(&inner[4..]);
        assert_eq!(plaintext[0], CODE_POST);
        assert!(super::plaintext_carries_echo(&plaintext));
        let mut client = OscoreContext::new(OSCORE_SECRET, OSCORE_SALT, &[], &[0x01]).unwrap();
        let sealed = client.seal_request_plaintext(&plaintext).unwrap();
        assert!(sealed.header.kid_context.is_none());
        let mut checker = OscoreContext::new(OSCORE_SECRET, OSCORE_SALT, &[0x01], &[]).unwrap();
        let opened = checker
            .open_request(&sealed.header, &sealed.ciphertext)
            .unwrap();
        assert_eq!(opened.plaintext, plaintext);
        assert!(super::plaintext_carries_echo(&opened.plaintext));
        let frame = oscore_con(
            0x2201,
            &[0xb2],
            &sealed.header,
            &sealed.ciphertext,
            None,
            None,
            None,
        );
        socket.send_to(&frame, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 0);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn oscore_protected_post_rejects_replay_and_keeps_echo_outer() {
        let plain_hits = Arc::new(AtomicUsize::new(0));
        let plain = serve_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&plain_hits),
            }),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let today = encode(TYPE_CON, CODE_POST, 0x0010, &[0xab], b"{}").unwrap();
        socket.send_to(&today, plain.local_addr()).await.unwrap();
        let raw = recv_bytes(&socket).await;
        assert_eq!(
            raw,
            [0x61, 0x45, 0x00, 0x10, 0xab, 0xc1, 0x32, 0xd1, 0x03, 0x02, 0xff, b'{', b'}']
        );
        let today_packet = decode(&raw).unwrap();
        assert!(today_packet.oscore.is_none());
        assert_eq!(today_packet.payload, b"{}");
        assert_eq!(today_packet.size2, Some(2));
        assert!(today_packet.size1.is_none());
        assert_eq!(plain_hits.load(Ordering::Relaxed), 1);

        let option9 = oscore_con(
            0x0011,
            &[0xab],
            &OscoreOption {
                piv: Some(vec![0x01]),
                kid: Some(vec![]),
                kid_context: None,
            },
            &[0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88],
            None,
            None,
            None,
        );
        socket.send_to(&option9, plain.local_addr()).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(plain_hits.load(Ordering::Relaxed), 1);

        let unprotected = encode(TYPE_CON, CODE_POST, 0x0012, &[0xac], PING_DOC).unwrap();
        let unprotected_reply = exchange(&socket, plain.local_addr(), &unprotected).await;
        assert_eq!(unprotected_reply.code, CODE_CONTENT);
        assert!(unprotected_reply.oscore.is_none());
        assert_eq!(unprotected_reply.payload, PING_DOC);
        assert_eq!(plain_hits.load(Ordering::Relaxed), 2);
        plain.shutdown().await;

        let ws_hits = Arc::new(AtomicUsize::new(0));
        let ws = serve_ws_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&ws_hits),
            }),
        )
        .await
        .unwrap();
        let stream = TcpStream::connect(ws.local_addr()).await.unwrap();
        let uri = format!("ws://{}/.well-known/coap", ws.local_addr())
            .parse()
            .unwrap();
        let request = ClientRequestBuilder::new(uri).with_sub_protocol("coap");
        let (mut ws_client, _) =
            client_async_with_config(request, stream, Some(ws_config()))
                .await
                .unwrap();
        let server_csm = next_ws_binary(&mut ws_client).await;
        assert_eq!(server_csm, [0x00, 0xE1]);
        write_frame(&mut ws_client, Message::binary(vec![0x00, 0xE1]))
            .await
            .unwrap();
        let ws_option9 = encode_message(
            CODE_POST,
            &[0x71],
            &WireOptions {
                oscore: Some(OscoreOption {
                    piv: Some(vec![0x01]),
                    kid: Some(vec![]),
                    kid_context: None,
                }),
                ..WireOptions::default()
            },
            &[0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88],
        )
        .unwrap();
        write_frame(&mut ws_client, Message::binary(ws_option9))
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_millis(400), next_ws_binary(&mut ws_client))
                .await
                .is_err()
        );
        assert_eq!(ws_hits.load(Ordering::Relaxed), 0);
        let ws_ok = encode_message(CODE_POST, &[0x72], &WireOptions::default(), b"{}").unwrap();
        assert!(!ws_ok.starts_with(b"WSU2"));
        write_frame(&mut ws_client, Message::binary(ws_ok)).await.unwrap();
        let ws_raw = next_ws_binary(&mut ws_client).await;
        let ws_reply = decode_message(&ws_raw).unwrap();
        assert_eq!(ws_reply.code, CODE_CONTENT);
        assert!(ws_reply.oscore.is_none());
        assert_eq!(ws_reply.payload, b"{}");
        assert_eq!(ws_reply.size2, Some(2));
        assert!(ws_reply.size1.is_none());
        assert!(!ws_reply.payload.starts_with(b"WSU2"));
        assert_eq!(ws_raw[0] >> 4, 0);
        assert_eq!(ws_hits.load(Ordering::Relaxed), 1);
        ws.shutdown().await;

        let hits = Arc::new(AtomicUsize::new(0));
        let probe = Arc::new(CountedObserve::new(Arc::clone(&hits)));
        let server = serve_coap_oscore(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&probe),
            server_c1(),
        )
        .await
        .unwrap();
        let armed = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();
        let mut client = client_c1();

        let bare = encode(TYPE_CON, CODE_POST, 0x0100, &[0xa0], PING_DOC).unwrap();
        armed.send_to(&bare, dest).await.unwrap();
        assert!(silence(&armed).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 0);

        let foreign = oscore_con(
            0x0101,
            &[0xa0],
            &OscoreOption {
                piv: Some(vec![0x05]),
                kid: Some(vec![0x02]),
                kid_context: None,
            },
            &[0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88],
            None,
            None,
            None,
        );
        let naked = oscore_con(
            0x0102,
            &[0xa0],
            &OscoreOption {
                piv: Some(vec![0x05]),
                kid: None,
                kid_context: None,
            },
            &[0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88],
            None,
            None,
            None,
        );
        for packet in [kid_context_packet(0x0103, &[0xa0]), foreign, naked] {
            armed.send_to(&packet, dest).await.unwrap();
            assert!(silence(&armed).await.is_empty());
            assert_eq!(hits.load(Ordering::Relaxed), 0);
        }

        client.set_sender_sequence(5);
        let sealed5 = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let request5 = request_of(&sealed5);
        assert_eq!(request5.piv, vec![0x05]);
        let blocked = oscore_con(
            0x0104,
            &[0xa1],
            &sealed5.header,
            &sealed5.ciphertext,
            None,
            None,
            Some(Block {
                num: 0,
                more: false,
                szx: 4,
            }),
        );
        armed.send_to(&blocked, dest).await.unwrap();
        assert!(silence(&armed).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 0);

        let good5 = oscore_con(
            0x0105,
            &[0xa1],
            &sealed5.header,
            &sealed5.ciphertext,
            None,
            None,
            None,
        );
        let reply5 = exchange(&armed, dest, &good5).await;
        assert_reused_nonce(&reply5, &[0xa1], 0x0105);
        assert!(reply5.echo.is_none());
        assert!(reply5.size1.is_none());
        assert!(reply5.size2.is_none());
        let (plain5, inner5) = opened_plaintext(&client, &request5, &reply5);
        assert_eq!(inner5.payload, PING_DOC);
        assert_eq!(inner5.payload, unprotected_reply.payload);
        assert!(inner5.oscore.is_none());
        assert!(inner5.echo.is_none());
        assert!(inner5.size1.is_none());
        assert!(inner5.size2.is_none());
        assert!(!plain5.windows(OSCORE_SECRET.len()).any(|window| window == OSCORE_SECRET));
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let sealed6 = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let request6 = request_of(&sealed6);
        let mut damaged = sealed6.ciphertext.clone();
        damaged[0] ^= 0xff;
        let bad6 = oscore_con(
            0x0106,
            &[0xa1],
            &sealed6.header,
            &damaged,
            None,
            None,
            None,
        );
        armed.send_to(&bad6, dest).await.unwrap();
        assert!(silence(&armed).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        let good6 = oscore_con(
            0x0106,
            &[0xa1],
            &sealed6.header,
            &sealed6.ciphertext,
            None,
            None,
            None,
        );
        let reply6 = exchange(&armed, dest, &good6).await;
        assert_reused_nonce(&reply6, &[0xa1], 0x0106);
        assert_eq!(
            opened_plaintext(&client, &request6, &reply6).1.payload,
            PING_DOC
        );
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        let replay6 = with_message_id(&good6, 0x0107);
        armed.send_to(&replay6, dest).await.unwrap();
        assert!(silence(&armed).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let sealed7 = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let request7 = request_of(&sealed7);
        let good7 = oscore_con(
            0x0108,
            &[0xa1],
            &sealed7.header,
            &sealed7.ciphertext,
            None,
            None,
            None,
        );
        let reply7 = exchange(&armed, dest, &good7).await;
        assert_reused_nonce(&reply7, &[0xa1], 0x0108);
        assert_eq!(
            opened_plaintext(&client, &request7, &reply7).1.payload,
            PING_DOC
        );
        assert_eq!(hits.load(Ordering::Relaxed), 3);

        let issued = b"echo-slot-9".to_vec();
        server.issue_echo(&issued).unwrap();
        let refusal = server.issue_echo(&[0x5a; 41]).unwrap_err().to_string();
        assert_eq!(refusal, "CoAP Echo must be 1 to 40 bytes");
        assert!(!refusal.contains("echo-slot-9"));
        assert!(!refusal.contains("5A"));
        assert!(!refusal.contains("5a"));
        assert!(!refusal.contains(OSCORE_SECRET_HEX));
        assert!(!refusal.contains(OSCORE_SENDER_KEY_HEX));

        let sealed_echo = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let request_echo = request_of(&sealed_echo);
        let echo_post = oscore_con(
            0x0109,
            &[0xa2],
            &sealed_echo.header,
            &sealed_echo.ciphertext,
            None,
            None,
            None,
        );
        let echo_reply = exchange(&armed, dest, &echo_post).await;
        assert_reused_nonce(&echo_reply, &[0xa2], 0x0109);
        assert_eq!(echo_reply.echo.as_deref(), Some(issued.as_slice()));
        let (echo_plain, echo_inner) = opened_plaintext(&client, &request_echo, &echo_reply);
        assert_eq!(echo_inner.payload, PING_DOC);
        assert!(echo_inner.echo.is_none());
        assert!(!echo_plain.windows(issued.len()).any(|window| window == issued));
        assert_eq!(server.echo_matched(), Some(false));
        assert_eq!(hits.load(Ordering::Relaxed), 4);

        let watch = br#"{"jsonrpc":"2.0","method":"watch","id":1}"#;
        let watch_options = WireOptions {
            observe: Some(0),
            ..WireOptions::default()
        };
        let sealed_reg = client.seal_request(CODE_POST, &watch_options, watch).unwrap();
        let request_reg = request_of(&sealed_reg);
        let register = oscore_con_observe(
            0x010a,
            &[0xa3, 0xa4],
            &sealed_reg.header,
            &sealed_reg.ciphertext,
            0,
        );
        let reg_reply = exchange(&armed, dest, &register).await;
        assert_reused_nonce_observe(&reg_reply, &[0xa3, 0xa4], 0x010a, 0);
        assert_eq!(reg_reply.echo.as_deref(), Some(issued.as_slice()));
        let (reg_plain, reg_inner) = opened_plaintext(&client, &request_reg, &reg_reply);
        assert_eq!(reg_inner.payload, watch);
        assert_eq!(reg_inner.observe, Some(0));
        assert!(reg_inner.echo.is_none());
        assert!(!reg_plain.windows(issued.len()).any(|window| window == issued));
        assert_eq!(server.echo_matched(), Some(false));
        let matched_before_note = server.echo_matched();

        let large = notify_document("note", 4_000);
        assert!(large.len() > MAX_PACKET);
        probe.sender().send(large.clone()).await.unwrap();
        let notes = collect_notify(&armed).await;
        assert!(notes.len() > 1);
        let mut rows = Vec::new();
        let mut numbers = Vec::new();
        for packet in &notes {
            assert_eq!(packet.ty, TYPE_NON);
            assert_eq!(packet.code, CODE_CONTENT);
            assert_eq!(packet.token, [0xa3, 0xa4]);
            assert!(packet.block1.is_none());
            assert!(packet.block2.is_none());
            assert!(packet.request_tag.is_none());
            let option = packet.oscore.as_ref().expect("option 9");
            assert!(option.kid.is_none());
            let piv = option.piv.as_ref().expect("new partial iv");
            assert!(!piv.is_empty());
            let number = super::partial_iv_number(piv).expect("notification number");
            assert_eq!(packet.observe, Some(number));
            let (plain, inner) = opened_plaintext(&client, &request_reg, packet);
            assert!(!plain.windows(issued.len()).any(|window| window == issued));
            assert!(inner.echo.is_none());
            assert!(inner.observe.is_none());
            numbers.push((inner.block2.as_ref().map(|block| block.num), number));
            rows.push((packet.echo.clone(), inner));
        }
        numbers.sort_by_key(|(num, _)| *num);
        for pair in numbers.windows(2) {
            assert!(pair[1].1 > pair[0].1);
        }
        assert_eq!(
            rows.iter().filter(|(echo, _)| echo.is_some()).count(),
            1
        );
        rows.sort_by_key(|(_, inner)| inner.block2.as_ref().expect("inner block2").num);
        assert_eq!(rows[0].0.as_deref(), Some(issued.as_slice()));
        assert!(rows[1..].iter().all(|(echo, _)| echo.is_none()));
        let mut joined = Vec::new();
        for (index, (_, inner)) in rows.iter().enumerate() {
            let block = inner.block2.as_ref().expect("inner block2");
            assert_eq!(block.num, u32::try_from(index).unwrap());
            assert_eq!(block.more, index + 1 != rows.len());
            joined.extend_from_slice(&inner.payload);
        }
        assert_eq!(joined, large);
        assert_eq!(hits.load(Ordering::Relaxed), 5);
        assert_eq!(server.echo_matched(), matched_before_note);

        let sealed_stay = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let request_stay = request_of(&sealed_stay);
        let stay = oscore_con(
            0x010b,
            &[0xa5],
            &sealed_stay.header,
            &sealed_stay.ciphertext,
            None,
            None,
            None,
        );
        let stay_reply = exchange(&armed, dest, &stay).await;
        assert_reused_nonce(&stay_reply, &[0xa5], 0x010b);
        assert_eq!(stay_reply.echo.as_deref(), Some(issued.as_slice()));
        let (stay_plain, stay_inner) = opened_plaintext(&client, &request_stay, &stay_reply);
        assert_eq!(stay_inner.payload, PING_DOC);
        assert!(!stay_plain.windows(issued.len()).any(|window| window == issued));
        assert_eq!(server.echo_matched(), Some(false));

        let left = b"left-";
        let right = b"right";
        let tag = b"tg".to_vec();
        let block_token = [0xb1_u8];
        let first_block = WireOptions {
            block1: Some(Block {
                num: 0,
                more: true,
                szx: 4,
            }),
            ..WireOptions::default()
        };
        let second_block = WireOptions {
            block1: Some(Block {
                num: 1,
                more: false,
                szx: 4,
            }),
            ..WireOptions::default()
        };
        let sealed_left = client.seal_request(CODE_POST, &first_block, left).unwrap();
        let left_bytes = oscore_con(
            0x010c,
            &block_token,
            &sealed_left.header,
            &sealed_left.ciphertext,
            None,
            Some(tag.clone()),
            None,
        );
        let left_reply = exchange(&armed, dest, &left_bytes).await;
        assert_eq!(left_reply.ty, TYPE_ACK);
        assert_eq!(left_reply.code, CODE_EMPTY);
        assert!(left_reply.oscore.is_none());
        assert!(left_reply.payload.is_empty());
        assert_eq!(left_reply.token, block_token);
        let hits_before_tail = hits.load(Ordering::Relaxed);
        let sealed_right = client
            .seal_request(CODE_POST, &second_block, right)
            .unwrap();
        let request_right = request_of(&sealed_right);
        let right_bytes = oscore_con(
            0x010d,
            &block_token,
            &sealed_right.header,
            &sealed_right.ciphertext,
            None,
            Some(tag),
            None,
        );
        let right_reply = exchange(&armed, dest, &right_bytes).await;
        assert_reused_nonce(&right_reply, &block_token, 0x010d);
        assert_eq!(
            opened_plaintext(&client, &request_right, &right_reply)
                .1
                .payload,
            b"left-right"
        );
        assert_eq!(hits.load(Ordering::Relaxed), hits_before_tail + 1);

        let sealed_outer = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let outer_block = oscore_con(
            0x010e,
            &[0xb2],
            &sealed_outer.header,
            &sealed_outer.ciphertext,
            None,
            None,
            Some(Block {
                num: 0,
                more: true,
                szx: 6,
            }),
        );
        let hits_before_outer = hits.load(Ordering::Relaxed);
        armed.send_to(&outer_block, dest).await.unwrap();
        assert!(silence(&armed).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), hits_before_outer);

        let sealed_match = client
            .seal_request(CODE_POST, &WireOptions::default(), PING_DOC)
            .unwrap();
        let request_match = request_of(&sealed_match);
        let matched = oscore_con(
            0x010f,
            &[0xa6],
            &sealed_match.header,
            &sealed_match.ciphertext,
            Some(issued.clone()),
            None,
            None,
        );
        let matched_reply = exchange(&armed, dest, &matched).await;
        assert_reused_nonce(&matched_reply, &[0xa6], 0x010f);
        assert!(matched_reply.echo.is_none());
        assert_eq!(
            opened_plaintext(&client, &request_match, &matched_reply)
                .1
                .payload,
            PING_DOC
        );
        assert_eq!(server.echo_matched(), Some(true));

        let mut thrown = server_c1();
        let truncated = thrown
            .open_request(
                &OscoreOption::parse(&[0x09, 0x14]).unwrap(),
                &[0x61, 0x2f, 0x10, 0x92],
            )
            .unwrap_err()
            .to_string();
        assert_eq!(truncated, "OSCORE decryption failed");
        assert!(!truncated.contains(OSCORE_SECRET_HEX));
        assert!(!truncated.contains(OSCORE_SENDER_KEY_HEX));
        assert!(!truncated.contains("echo-slot-9"));
        server.shutdown().await;
    }

    fn outer_cipher_block(
        message_id: u16,
        token: &[u8],
        header: &OscoreOption,
        chunk: &[u8],
        num: u32,
        more: bool,
    ) -> Vec<u8> {
        oscore_con(
            message_id,
            token,
            header,
            chunk,
            None,
            None,
            Some(Block {
                num,
                more,
                szx: 6,
            }),
        )
    }

    #[tokio::test]
    async fn outer_block_joins_one_ciphertext() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap_oscore(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
            OscoreContext::new(OSCORE_SECRET, OSCORE_SALT, &[0x01], &[]).unwrap(),
        )
        .await
        .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dest = server.local_addr();
        let mut client = OscoreContext::new(OSCORE_SECRET, OSCORE_SALT, &[], &[0x01]).unwrap();

        let whole = client
            .seal_request(CODE_POST, &WireOptions::default(), b"AB")
            .unwrap();
        assert!(whole.ciphertext.len() > 4);
        let whole_request = request_of(&whole);
        let whole_frame = outer_cipher_block(
            0x2300,
            &[0x6e],
            &whole.header,
            &whole.ciphertext,
            0,
            false,
        );
        let whole_reply = exchange(&socket, dest, &whole_frame).await;
        assert_reused_nonce(&whole_reply, &[0x6e], 0x2300);
        assert_eq!(
            opened_plaintext(&client, &whole_request, &whole_reply)
                .1
                .payload,
            b"AB"
        );
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let split = client
            .seal_request(CODE_POST, &WireOptions::default(), b"AB")
            .unwrap();
        assert!(split.ciphertext.len() > 4);
        let split_request = request_of(&split);
        let head = &split.ciphertext[..4];
        let tail = &split.ciphertext[4..];
        let first = outer_cipher_block(0x2301, &[0x6f], &split.header, head, 0, true);
        socket.send_to(&first, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        let second = outer_cipher_block(0x2302, &[0x6f], &split.header, tail, 1, false);
        let split_reply = exchange(&socket, dest, &second).await;
        assert_reused_nonce(&split_reply, &[0x6f], 0x2302);
        assert_eq!(
            opened_plaintext(&client, &split_request, &split_reply)
                .1
                .payload,
            b"AB"
        );
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let reversed = client
            .seal_request(CODE_POST, &WireOptions::default(), b"AB")
            .unwrap();
        assert!(reversed.ciphertext.len() > 4);
        let reversed_request = request_of(&reversed);
        let rev_head = &reversed.ciphertext[..4];
        let rev_tail = &reversed.ciphertext[4..];
        let late = outer_cipher_block(0x2311, &[0x71], &reversed.header, rev_tail, 1, false);
        socket.send_to(&late, dest).await.unwrap();
        assert!(silence(&socket).await.is_empty());
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        let early = outer_cipher_block(0x2312, &[0x71], &reversed.header, rev_head, 0, true);
        let reversed_reply = exchange(&socket, dest, &early).await;
        assert_reused_nonce(&reversed_reply, &[0x71], 0x2312);
        assert_eq!(
            opened_plaintext(&client, &reversed_request, &reversed_reply)
                .1
                .payload,
            b"AB"
        );
        assert_eq!(hits.load(Ordering::Relaxed), 3);

        let swapped = client
            .seal_request(CODE_POST, &WireOptions::default(), b"AB")
            .unwrap();
        assert!(swapped.ciphertext.len() > 4);
        let swapped_request = request_of(&swapped);
        let bad_head = &swapped.ciphertext[4..];
        let bad_tail = &swapped.ciphertext[..4];
        let good_head = &swapped.ciphertext[..4];
        let good_tail = &swapped.ciphertext[4..];
        for frame in [
            outer_cipher_block(0x2321, &[0x72], &swapped.header, bad_head, 0, true),
            outer_cipher_block(0x2322, &[0x72], &swapped.header, bad_tail, 1, false),
            outer_cipher_block(0x2323, &[0x72], &swapped.header, good_head, 0, true),
        ] {
            socket.send_to(&frame, dest).await.unwrap();
            assert!(silence(&socket).await.is_empty());
            assert_eq!(hits.load(Ordering::Relaxed), 3);
        }
        let fixed = outer_cipher_block(0x2324, &[0x72], &swapped.header, good_tail, 1, false);
        let fixed_reply = exchange(&socket, dest, &fixed).await;
        assert_reused_nonce(&fixed_reply, &[0x72], 0x2324);
        assert_eq!(
            opened_plaintext(&client, &swapped_request, &fixed_reply)
                .1
                .payload,
            b"AB"
        );
        assert_eq!(hits.load(Ordering::Relaxed), 4);

        let hole = client
            .seal_request(CODE_POST, &WireOptions::default(), b"AB")
            .unwrap();
        assert!(hole.ciphertext.len() > 4);
        for frame in [
            outer_cipher_block(0x2331, &[0x73], &hole.header, &hole.ciphertext[..4], 0, true),
            outer_cipher_block(0x2332, &[0x73], &hole.header, &hole.ciphertext[4..], 2, false),
        ] {
            socket.send_to(&frame, dest).await.unwrap();
            assert!(silence(&socket).await.is_empty());
            assert_eq!(hits.load(Ordering::Relaxed), 4);
        }

        let left = client
            .seal_request(CODE_POST, &WireOptions::default(), b"AB")
            .unwrap();
        let right = client
            .seal_request(CODE_POST, &WireOptions::default(), b"CD")
            .unwrap();
        assert!(left.ciphertext.len() > 4);
        assert!(right.ciphertext.len() > 4);
        let right_request = request_of(&right);
        for frame in [
            outer_cipher_block(0x2341, &[0x74], &left.header, &left.ciphertext[..4], 0, true),
            outer_cipher_block(0x2342, &[0x74], &right.header, &right.ciphertext[4..], 1, false),
        ] {
            socket.send_to(&frame, dest).await.unwrap();
            assert!(silence(&socket).await.is_empty());
            assert_eq!(hits.load(Ordering::Relaxed), 4);
        }
        let right_head =
            outer_cipher_block(0x2343, &[0x74], &right.header, &right.ciphertext[..4], 0, true);
        let right_reply = exchange(&socket, dest, &right_head).await;
        assert_reused_nonce(&right_reply, &[0x74], 0x2343);
        assert_eq!(
            opened_plaintext(&client, &right_request, &right_reply)
                .1
                .payload,
            b"CD"
        );
        assert_eq!(hits.load(Ordering::Relaxed), 5);
        server.shutdown().await;
    }
}
