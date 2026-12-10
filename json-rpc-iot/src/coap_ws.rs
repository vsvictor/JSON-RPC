//! CoAP over WebSocket (RFC 8323) for `ws-coap`.
//!
//! One TCP connection is one JSON-RPC session. The handshake offers
//! subprotocol `coap` on `/.well-known/coap`. Each side then sends CSM
//! `00 e1` before any document. A binary frame is one CoAP message with
//! Len = 0: no version, type, or message id. The JSON document is the CoAP
//! payload. `WSU2` is rejected. Option 9 has no context on this socket.
//! `coaps+ws` is this listener on TLS. The first CSM stays `00 e1`.

use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU16, Ordering},
    },
};

use bytes::Bytes;
use futures_core::Stream;
use futures_sink::Sink;
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    AssociationPermit, CancellationToken, ClientTransportFuture, ControlFuture, Egress,
    ExchangeFuture, JsonRpcProtocol, MessageFlow, RpcClientTransport, STREAM_BUFFER,
    SessionObserver, SessionProtocol, TransportContext, TransportError,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config, client_async_with_config,
    tungstenite::{
        self,
        client::ClientRequestBuilder,
        handshake::server::{ErrorResponse, Request, Response},
        http::{StatusCode, header},
        protocol::WebSocketConfig,
        Message,
    },
};
use crate::coap::{
    Block, BlockAssembly, CODE_CONTENT, CODE_EMPTY, CODE_POST, MAX_PACKET, Packet, WireOptions,
    decode as decode_udp, encode_with, split_body, TYPE_CON,
};
use crate::coap_udp::{
    EchoSlot, ObserveReorder, RequestBody, RunningCoap, document_options, echo_on_first_frame_only,
    issued_echo, note_post_echo, reorder_observe, request_is_stream, take_request,
};

const CSM: &[u8] = &[0x00, 0xE1];
const EMPTY_PING: &[u8] = &[0x00, 0x00];
const CODE_CSM: u8 = 0xE1;
const CODE_PING_SIGNAL: u8 = 0xE2;
const CODE_PONG_SIGNAL: u8 = 0xE3;
const CODE_RELEASE: u8 = 0xE4;
const CODE_ABORT: u8 = 0xE5;
const OBSERVE_REGISTER: u32 = 0;
const OBSERVE_CANCEL: u32 = 1;
const OBSERVE_MASK: u32 = 0x00FF_FFFF;

type Ws = WebSocketStream<TcpStream>;

pub(crate) trait SocketIo: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T> SocketIo for T where T: AsyncRead + AsyncWrite + Unpin + Send {}

pub(crate) async fn read_frame<S>(
    ws: &mut WebSocketStream<S>,
) -> Option<Result<Message, tungstenite::Error>>
where
    S: SocketIo,
{
    std::future::poll_fn(|cx| Pin::new(&mut *ws).poll_next(cx)).await
}

pub(crate) async fn write_frame<S>(
    ws: &mut WebSocketStream<S>,
    message: Message,
) -> Result<(), tungstenite::Error>
where
    S: SocketIo,
{
    std::future::poll_fn(|cx| Pin::new(&mut *ws).poll_ready(cx)).await?;
    Pin::new(&mut *ws).start_send(message)?;
    std::future::poll_fn(|cx| Pin::new(&mut *ws).poll_flush(cx)).await
}

pub(crate) fn ws_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_PACKET))
        .max_frame_size(Some(MAX_PACKET))
        .write_buffer_size(0)
}

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}

fn offers_coap(request: &Request) -> bool {
    request
        .headers()
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .any(|value| {
            value.to_str().is_ok_and(|text| {
                text.split(',').any(|part| part.trim() == "coap")
            })
        })
}

fn accept_coap(request: &Request, mut response: Response) -> Result<Response, ErrorResponse> {
    if request.uri().path() != "/.well-known/coap" || !offers_coap(request) {
        let mut rejected = ErrorResponse::new(Some(String::new()));
        *rejected.status_mut() = StatusCode::BAD_REQUEST;
        return Err(rejected);
    }
    response.headers_mut().insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        header::HeaderValue::from_static("coap"),
    );
    Ok(response)
}

fn selected_coap(response: &tungstenite::http::Response<Option<Vec<u8>>>) -> bool {
    response
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|text| text.trim() == "coap")
}

/// Len = 0 CoAP message. The UDP encoder writes the options; the 4-byte
/// header is then dropped, so version, type, and message id stay off the wire.
pub(crate) fn encode_message(
    code: u8,
    token: &[u8],
    options: &WireOptions,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    if token.len() > 8 {
        return Err(TransportError::new("CoAP token must be at most 8 bytes"));
    }
    let udp = encode_with(TYPE_CON, code, 0, token, options, payload)?;
    let mut out = Vec::with_capacity(udp.len().saturating_sub(2));
    out.push(u8::try_from(token.len()).unwrap_or(0));
    out.push(code);
    out.extend_from_slice(&udp[4..]);
    if out.len() > MAX_PACKET {
        return Err(TransportError::new(format!(
            "CoAP packet exceeds {MAX_PACKET} bytes"
        )));
    }
    Ok(out)
}

pub(crate) fn decode_message(bytes: &[u8]) -> Result<Packet, TransportError> {
    if bytes.is_empty() {
        return Err(TransportError::new("CoAP packet too short"));
    }
    if bytes.len() > MAX_PACKET {
        return Err(TransportError::new(format!(
            "CoAP packet exceeds {MAX_PACKET} bytes"
        )));
    }
    if bytes[0] >> 4 != 0 {
        return Err(TransportError::new("CoAP Len is not zero"));
    }
    let tkl = usize::from(bytes[0] & 0x0f);
    if tkl > 8 {
        return Err(TransportError::new("CoAP token must be at most 8 bytes"));
    }
    if bytes.len() < 2 + tkl {
        return Err(TransportError::new("CoAP packet truncated before token"));
    }
    let mut udp = Vec::with_capacity(bytes.len() + 2);
    udp.push(0x40 | (tkl as u8));
    udp.push(bytes[1]);
    udp.extend_from_slice(&[0, 0]);
    udp.extend_from_slice(&bytes[2..]);
    let mut packet = decode_udp(&udp)?;
    packet.ty = 0;
    packet.message_id = 0;
    packet.end_id = 0;
    if bert_rejected(packet.block1.as_ref(), packet.payload.len())
        || bert_rejected(packet.block2.as_ref(), packet.payload.len())
    {
        return Err(TransportError::new(
            "CoAP BERT non-final block is not a multiple of 1024",
        ));
    }
    Ok(packet)
}

/// SZX 7 is BERT on this Len=0 frame. A non-final payload is a multiple of 1024.
fn bert_rejected(block: Option<&Block>, payload_len: usize) -> bool {
    block.is_some_and(|block| block.szx == 7 && block.more && payload_len % 1024 != 0)
}

fn len_rejected(bytes: &[u8]) -> bool {
    bytes.first().is_some_and(|byte| byte >> 4 != 0)
}

fn signal_closes(code: u8) -> bool {
    matches!(code, CODE_CSM | CODE_RELEASE | CODE_ABORT)
}

/// Token of a CoAP Ping, including a frame that also carries options.
fn coap_ping_token(bytes: &[u8]) -> Option<Vec<u8>> {
    if bytes.len() < 2 || bytes[0] >> 4 != 0 || bytes[1] != CODE_PING_SIGNAL {
        return None;
    }
    let tkl = usize::from(bytes[0] & 0x0f);
    if tkl > 8 || bytes.len() < 2 + tkl {
        return None;
    }
    Some(bytes[2..2 + tkl].to_vec())
}

fn csm_message() -> Message {
    Message::binary(Bytes::from_static(CSM))
}

/// CSM with one Max-Message-Size option. The uint is 1152, RFC 7252 §3.2,
/// without a leading zero. This frame does not replace [`CSM`].
fn encode_csm_max_message_size() -> Vec<u8> {
    vec![0x00, 0xE1, 0x22, 0x04, 0x80]
}

/// Reads one Max-Message-Size option. Length is 0..=4 with no leading zero.
/// The base stays 1152, and this frame does not replace [`CSM`].
fn decode_csm_max_message_size(bytes: &[u8]) -> Result<u32, TransportError> {
    let rejected = || TransportError::new("CoAP CSM option is rejected");
    let (token, options) = framed_options(bytes, CODE_CSM).map_err(|_| rejected())?;
    if !token.is_empty() || options.len() != 1 || options[0].0 != 2 {
        return Err(rejected());
    }
    uint_option(&options[0].1, 4).map_err(|_| rejected())
}

fn csm_nibble<'a>(bytes: &'a [u8], nibble: u8) -> Result<(u16, &'a [u8]), TransportError> {
    let rejected = || TransportError::new("CoAP CSM option is rejected");
    match nibble {
        0..=12 => Ok((u16::from(nibble), bytes)),
        13 => {
            let (byte, rest) = bytes.split_first().ok_or_else(rejected)?;
            Ok((u16::from(*byte) + 13, rest))
        }
        14 => {
            if bytes.len() < 2 {
                return Err(rejected());
            }
            let extra = u16::from_be_bytes([bytes[0], bytes[1]]);
            Ok((extra.checked_add(269).ok_or_else(rejected)?, &bytes[2..]))
        }
        _ => Err(rejected()),
    }
}

fn option_rejected() -> TransportError {
    TransportError::new("CoAP signal option is rejected")
}

fn minimal_uint(value: u32) -> Vec<u8> {
    if value == 0 {
        return Vec::new();
    }
    let bytes = value.to_be_bytes();
    let start = bytes.iter().position(|byte| *byte != 0).unwrap_or(0);
    bytes[start..].to_vec()
}

fn uint_option(value: &[u8], max_len: usize) -> Result<u32, TransportError> {
    if value.len() > max_len || value.first() == Some(&0) {
        return Err(option_rejected());
    }
    let mut out = 0_u32;
    for byte in value {
        out = (out << 8) | u32::from(*byte);
    }
    Ok(out)
}

fn option_nibble(value: u16) -> Result<(u8, Vec<u8>), TransportError> {
    if value < 13 {
        Ok((value as u8, Vec::new()))
    } else if value < 269 {
        Ok((13, vec![(value - 13) as u8]))
    } else {
        Ok((14, (value - 269).to_be_bytes().to_vec()))
    }
}

fn push_option(out: &mut Vec<u8>, delta: u16, value: &[u8]) -> Result<(), TransportError> {
    let length = u16::try_from(value.len()).map_err(|_| option_rejected())?;
    let (delta_nibble, delta_ext) = option_nibble(delta)?;
    let (len_nibble, len_ext) = option_nibble(length)?;
    out.push((delta_nibble << 4) | len_nibble);
    out.extend_from_slice(&delta_ext);
    out.extend_from_slice(&len_ext);
    out.extend_from_slice(value);
    Ok(())
}

/// Signaling options use their own numbers. They do not go through the UDP parser.
fn encode_signal_options(
    code: u8,
    token: &[u8],
    options: &[(u16, &[u8])],
) -> Result<Vec<u8>, TransportError> {
    if !matches!(
        code,
        CODE_CSM | CODE_PING_SIGNAL | CODE_PONG_SIGNAL | CODE_RELEASE | CODE_ABORT
    ) {
        return Err(option_rejected());
    }
    if token.len() > 8 {
        return Err(option_rejected());
    }
    let mut out = Vec::with_capacity(2 + token.len());
    out.push(u8::try_from(token.len()).expect("a token of at most 8 bytes fits in u8"));
    out.push(code);
    out.extend_from_slice(token);
    let mut prev = 0_u16;
    for (number, value) in options {
        if *number < prev {
            return Err(option_rejected());
        }
        let delta = number - prev;
        prev = *number;
        push_option(&mut out, delta, value)?;
    }
    if out.len() > MAX_PACKET {
        return Err(TransportError::new(format!(
            "CoAP packet exceeds {MAX_PACKET} bytes"
        )));
    }
    Ok(out)
}

fn framed_options(bytes: &[u8], code: u8) -> Result<(Vec<u8>, Vec<(u16, Vec<u8>)>), TransportError> {
    if bytes.len() < 2 || bytes[0] >> 4 != 0 || bytes[1] != code {
        return Err(option_rejected());
    }
    let tkl = usize::from(bytes[0] & 0x0f);
    if tkl > 8 || bytes.len() < 2 + tkl {
        return Err(option_rejected());
    }
    let token = bytes[2..2 + tkl].to_vec();
    let mut rest = &bytes[2 + tkl..];
    let mut prev = 0_u16;
    let mut options = Vec::new();
    while !rest.is_empty() {
        if rest[0] == 0xff {
            return Err(option_rejected());
        }
        let header = rest[0];
        rest = &rest[1..];
        let (delta, next) = csm_nibble(rest, header >> 4).map_err(|_| option_rejected())?;
        let (length, next) = csm_nibble(next, header & 0x0f).map_err(|_| option_rejected())?;
        let length = usize::from(length);
        if next.len() < length {
            return Err(option_rejected());
        }
        let number = prev.checked_add(delta).ok_or_else(option_rejected)?;
        prev = number;
        options.push((number, next[..length].to_vec()));
        rest = &next[length..];
    }
    Ok((token, options))
}

fn one_option<'a>(
    options: &'a [(u16, Vec<u8>)],
    number: u16,
) -> Result<&'a [u8], TransportError> {
    if options.len() != 1 || options[0].0 != number {
        return Err(option_rejected());
    }
    Ok(&options[0].1)
}

fn encode_csm_max_message_size_value(size: u32) -> Result<Vec<u8>, TransportError> {
    let bytes = minimal_uint(size);
    encode_signal_options(CODE_CSM, &[], &[(2, bytes.as_slice())])
}

fn encode_block_wise_transfer() -> Result<Vec<u8>, TransportError> {
    encode_signal_options(CODE_CSM, &[], &[(4, &[])])
}

fn decode_block_wise_transfer(bytes: &[u8]) -> Result<(), TransportError> {
    let (_token, options) = framed_options(bytes, CODE_CSM)?;
    if !one_option(&options, 4)?.is_empty() {
        return Err(option_rejected());
    }
    Ok(())
}

fn encode_custody(code: u8, token: &[u8]) -> Result<Vec<u8>, TransportError> {
    if !matches!(code, CODE_PING_SIGNAL | CODE_PONG_SIGNAL) {
        return Err(option_rejected());
    }
    encode_signal_options(code, token, &[(2, &[])])
}

fn decode_custody(bytes: &[u8]) -> Result<(u8, Vec<u8>), TransportError> {
    if bytes.len() < 2 {
        return Err(option_rejected());
    }
    let code = bytes[1];
    if !matches!(code, CODE_PING_SIGNAL | CODE_PONG_SIGNAL) {
        return Err(option_rejected());
    }
    let (token, options) = framed_options(bytes, code)?;
    if !one_option(&options, 2)?.is_empty() {
        return Err(option_rejected());
    }
    Ok((code, token))
}

fn encode_alternative_address(token: &[u8], authority: &[u8]) -> Result<Vec<u8>, TransportError> {
    if authority.is_empty() || authority.len() > 255 {
        return Err(option_rejected());
    }
    encode_signal_options(CODE_RELEASE, token, &[(2, authority)])
}

fn decode_alternative_address(bytes: &[u8]) -> Result<Vec<u8>, TransportError> {
    let (_token, options) = framed_options(bytes, CODE_RELEASE)?;
    let value = one_option(&options, 2)?;
    if value.is_empty() || value.len() > 255 {
        return Err(option_rejected());
    }
    Ok(value.to_vec())
}

fn encode_hold_off(token: &[u8], seconds: u32) -> Result<Vec<u8>, TransportError> {
    let bytes = minimal_uint(seconds);
    if bytes.len() > 3 {
        return Err(option_rejected());
    }
    encode_signal_options(CODE_RELEASE, token, &[(4, bytes.as_slice())])
}

fn decode_hold_off(bytes: &[u8]) -> Result<u32, TransportError> {
    let (_token, options) = framed_options(bytes, CODE_RELEASE)?;
    uint_option(one_option(&options, 4)?, 3)
}

fn encode_bad_csm_option(token: &[u8], option: u32) -> Result<Vec<u8>, TransportError> {
    let bytes = minimal_uint(option);
    if bytes.len() > 2 {
        return Err(option_rejected());
    }
    encode_signal_options(CODE_ABORT, token, &[(2, bytes.as_slice())])
}

fn decode_bad_csm_option(bytes: &[u8]) -> Result<u32, TransportError> {
    let (_token, options) = framed_options(bytes, CODE_ABORT)?;
    uint_option(one_option(&options, 2)?, 2)
}

fn signal_code(code: u8) -> bool {
    matches!(
        code,
        CODE_PING_SIGNAL | CODE_PONG_SIGNAL | CODE_RELEASE | CODE_ABORT
    )
}

/// Ping, Pong, Release, or Abort. The frame is the token length, the code,
/// and the token. Options and a body are not written.
fn encode_signal(code: u8, token: &[u8]) -> Result<Vec<u8>, TransportError> {
    if !signal_code(code) {
        return Err(TransportError::new("CoAP signal code is rejected"));
    }
    if token.len() > 8 {
        return Err(TransportError::new("CoAP signal token is rejected"));
    }
    let mut out = Vec::with_capacity(2 + token.len());
    out.push(u8::try_from(token.len()).expect("a token of at most 8 bytes fits in u8"));
    out.push(code);
    out.extend_from_slice(token);
    Ok(out)
}

/// Reads a signal frame. A non-zero Len nibble, a token length above 8,
/// a length other than `2 + TKL`, or a code outside 7.02..=7.05 is rejected.
fn decode_signal(bytes: &[u8]) -> Result<(u8, Vec<u8>), TransportError> {
    if bytes.len() < 2 || bytes[0] >> 4 != 0 {
        return Err(TransportError::new("CoAP signal frame is rejected"));
    }
    let tkl = usize::from(bytes[0] & 0x0f);
    if tkl > 8 || bytes.len() != 2 + tkl {
        return Err(TransportError::new("CoAP signal frame is rejected"));
    }
    let code = bytes[1];
    if !signal_code(code) {
        return Err(TransportError::new("CoAP signal code is rejected"));
    }
    Ok((code, bytes[2..].to_vec()))
}

fn json_lacks_id(document: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(document) else {
        return false;
    };
    value
        .as_object()
        .is_some_and(|object| !object.contains_key("id"))
}

fn alloc_token(ids: &AtomicU16) -> Vec<u8> {
    loop {
        let id = ids.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id.to_be_bytes().to_vec();
        }
    }
}

/// CoAP client on one WebSocket. A stream keeps one token.
pub struct WebSocketCoapClientTransport {
    cmds: mpsc::Sender<Cmd>,
    task: JoinHandle<()>,
    observer: Arc<Mutex<Option<SessionObserver>>>,
}

enum Cmd {
    Unary {
        message: Bytes,
        done: oneshot::Sender<Result<Option<Bytes>, TransportError>>,
    },
    Stream {
        message: Bytes,
        frames: mpsc::Sender<Result<Bytes, TransportError>>,
        wrote: oneshot::Sender<Result<(), TransportError>>,
    },
    Ping {
        done: oneshot::Sender<Result<(), TransportError>>,
    },
}

impl Drop for WebSocketCoapClientTransport {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl WebSocketCoapClientTransport {
    /// Open `ws://{address}/.well-known/coap` and exchange CSM `00 e1`.
    ///
    /// The client writes its CSM before it reads the server CSM.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the TCP connection, the handshake,
    /// the subprotocol, or the CSM exchange fails.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        let stream = TcpStream::connect(address).await.map_err(failed)?;
        let uri = format!("ws://{address}/.well-known/coap")
            .parse()
            .map_err(failed)?;
        let request = ClientRequestBuilder::new(uri).with_sub_protocol("coap");
        let (mut ws, response) =
            client_async_with_config(request, stream, Some(ws_config()))
                .await
                .map_err(failed)?;
        if !selected_coap(&response) {
            return Err(TransportError::new("ws-coap subprotocol"));
        }
        write_frame(&mut ws, csm_message()).await.map_err(failed)?;
        loop {
            match read_frame(&mut ws).await {
                Some(Ok(Message::Binary(bytes))) if bytes.as_ref() == CSM => break,
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                _ => return Err(TransportError::new("ws-coap CSM missing")),
            }
        }
        let observer = Arc::new(Mutex::new(None));
        let (tx, rx) = mpsc::channel(8);
        let task_observer = Arc::clone(&observer);
        let task = tokio::spawn(async move {
            client_loop(ws, rx, task_observer).await;
        });
        Ok(Self {
            cmds: tx,
            task,
            observer,
        })
    }

    /// One binary frame with code 0.00. The handler is not called.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the write is not accepted.
    pub async fn ping(&self) -> Result<(), TransportError> {
        let (done, rx) = oneshot::channel();
        self.cmds
            .send(Cmd::Ping { done })
            .await
            .map_err(|_| TransportError::new("ws-coap closed"))?;
        rx.await
            .map_err(|_| TransportError::new("ws-coap closed"))?
    }

    fn set_observer(&self, observer: SessionObserver) {
        let mut slot = self
            .observer
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        *slot = Some(observer);
    }
}

impl RpcClientTransport for WebSocketCoapClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        Box::pin(async move {
            let (done, rx) = oneshot::channel();
            self.cmds
                .send(Cmd::Unary { message, done })
                .await
                .map_err(|_| TransportError::new("ws-coap closed"))?;
            rx.await
                .map_err(|_| TransportError::new("ws-coap closed"))?
        })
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
        let _ = cancel;
        Box::pin(async move {
            if message.len() > MAX_MESSAGE_BYTES {
                return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
            }
            let (tx, rx) = mpsc::channel(buffer.max(1));
            if request_is_stream(&message) {
                let (wrote, wrote_rx) = oneshot::channel();
                self.cmds
                    .send(Cmd::Stream {
                        message,
                        frames: tx,
                        wrote,
                    })
                    .await
                    .map_err(|_| TransportError::new("ws-coap closed"))?;
                wrote_rx
                    .await
                    .map_err(|_| TransportError::new("ws-coap closed"))??;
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

    fn set_session_observer(&self, observer: SessionObserver) {
        self.set_observer(observer);
    }
}

struct ClientState {
    ids: AtomicU16,
    unary: HashMap<Vec<u8>, oneshot::Sender<Result<Option<Bytes>, TransportError>>>,
    streams: HashMap<Vec<u8>, mpsc::Sender<Result<Bytes, TransportError>>>,
    blocks: HashMap<Vec<u8>, BlockAssembly>,
    observe: HashMap<Vec<u8>, ObserveReorder>,
}

impl ClientState {
    fn fail_all(&mut self) {
        for (_, done) in self.unary.drain() {
            let _ = done.send(Err(TransportError::new("ws-coap closed")));
        }
        self.streams.clear();
    }
}

async fn client_loop(
    mut ws: Ws,
    mut cmds: mpsc::Receiver<Cmd>,
    observer: Arc<Mutex<Option<SessionObserver>>>,
) {
    let mut state = ClientState {
        ids: AtomicU16::new(1),
        unary: HashMap::new(),
        streams: HashMap::new(),
        blocks: HashMap::new(),
        observe: HashMap::new(),
    };
    loop {
        enum Tick {
            Socket(Option<Result<Message, tungstenite::Error>>),
            Command(Option<Cmd>),
        }
        let tick = tokio::select! {
            biased;
            msg = read_frame(&mut ws) => Tick::Socket(msg),
            cmd = cmds.recv() => Tick::Command(cmd),
        };
        match tick {
            Tick::Command(None) | Tick::Socket(None) | Tick::Socket(Some(Err(_))) => {
                state.fail_all();
                break;
            }
            Tick::Command(Some(cmd)) => {
                if handle_cmd(&mut ws, &mut state, cmd).await.is_err() {
                    state.fail_all();
                    break;
                }
            }
            Tick::Socket(Some(Ok(message))) => match handle_client_message(&mut state, &observer, message).await
            {
                ClientAction::Close => {
                    state.fail_all();
                    break;
                }
                ClientAction::Stay => {}
                ClientAction::Pong(token) => {
                    let Ok(pong) = encode_signal(CODE_PONG_SIGNAL, &token) else {
                        state.fail_all();
                        break;
                    };
                    if write_frame(&mut ws, Message::binary(pong)).await.is_err() {
                        state.fail_all();
                        break;
                    }
                }
            },
        }
    }
}

async fn handle_cmd(
    ws: &mut Ws,
    state: &mut ClientState,
    cmd: Cmd,
) -> Result<(), TransportError> {
    match cmd {
        Cmd::Ping { done } => {
            let result = write_frame(ws, Message::binary(Bytes::from_static(EMPTY_PING)))
                .await
                .map_err(failed);
            let _ = done.send(result);
            Ok(())
        }
        Cmd::Unary { message, done } => match write_request(ws, state, &message, false).await {
            Ok(token) => {
                state.unary.insert(token, done);
                Ok(())
            }
            Err(error) => {
                let _ = done.send(Err(error));
                Ok(())
            }
        },
        Cmd::Stream {
            message,
            frames,
            wrote,
        } => match write_request(ws, state, &message, true).await {
            Ok(token) => {
                state.streams.insert(token, frames);
                let _ = wrote.send(Ok(()));
                Ok(())
            }
            Err(error) => {
                let _ = wrote.send(Err(error));
                Ok(())
            }
        },
    }
}

async fn write_request(
    ws: &mut Ws,
    state: &mut ClientState,
    message: &[u8],
    _stream: bool,
) -> Result<Vec<u8>, TransportError> {
    if message.len() > MAX_MESSAGE_BYTES {
        return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
    }
    let token = alloc_token(&state.ids);
    let options = document_options(message);
    let pieces = split_body(token.len(), options, message, true)?;
    for (opts, chunk) in &pieces {
        let bytes = encode_message(CODE_POST, &token, opts, chunk)?;
        write_frame(ws, Message::binary(bytes)).await.map_err(failed)?;
    }
    Ok(token)
}

enum ClientAction {
    Stay,
    Close,
    Pong(Vec<u8>),
}

/// `Close` ends the socket. A CoAP Ping asks the caller to write a Pong.
async fn handle_client_message(
    state: &mut ClientState,
    observer: &Mutex<Option<SessionObserver>>,
    message: Message,
) -> ClientAction {
    let bytes = match message {
        Message::Ping(_) | Message::Pong(_) => return ClientAction::Stay,
        Message::Binary(bytes) => bytes,
        Message::Text(_) | Message::Close(_) | Message::Frame(_) => return ClientAction::Close,
    };
    if len_rejected(&bytes) {
        return ClientAction::Close;
    }
    if let Some(token) = coap_ping_token(&bytes) {
        return ClientAction::Pong(token);
    }
    let Ok(mut packet) = decode_message(&bytes) else {
        return ClientAction::Stay;
    };
    if signal_closes(packet.code) {
        return ClientAction::Close;
    }
    if packet.code == CODE_EMPTY {
        if let Some(done) = state.unary.remove(&packet.token) {
            let _ = done.send(Ok(None));
        }
        return ClientAction::Stay;
    }
    if let Some(block) = packet.block2.clone() {
        let token = packet.token.clone();
        let joined = {
            let assembly = state.blocks.entry(token.clone()).or_default();
            assembly.push(&block, packet.payload.clone())
        };
        let Some(joined) = joined else {
            return ClientAction::Stay;
        };
        state.blocks.remove(&token);
        packet.payload = joined;
        packet.block2 = None;
    }
    if packet.payload.starts_with(b"WSU2") {
        return ClientAction::Stay;
    }
    if let Some(done) = state.unary.remove(&packet.token) {
        if packet.code != CODE_CONTENT {
            let _ = done.send(Err(TransportError::new(format!(
                "CoAP response code {}",
                packet.code
            ))));
        } else if packet.payload.len() > MAX_MESSAGE_BYTES {
            let _ = done.send(Err(TransportError::new(
                "document exceeds MAX_MESSAGE_BYTES",
            )));
        } else {
            let _ = done.send(Ok(Some(Bytes::from(packet.payload))));
        }
        return ClientAction::Stay;
    }
    if packet.code == CODE_CONTENT
        && let Some(tx) = state.streams.get(&packet.token).cloned()
    {
        if tx.send(Ok(Bytes::from(packet.payload))).await.is_err() {
            state.streams.remove(&packet.token);
        }
        return ClientAction::Stay;
    }
    if packet.code == CODE_CONTENT && json_lacks_id(&packet.payload) {
        let document = Bytes::from(packet.payload);
        let ready = match packet.observe {
            Some(number) => {
                reorder_observe(&mut state.observe, &packet.token, number, document)
            }
            None => vec![document],
        };
        let call = observer
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if let Some(call) = call {
            for document in ready {
                call.observe(document).await;
            }
        }
    }
    ClientAction::Stay
}

/// Accept `ws-coap` until [`RunningCoap::shutdown`].
///
/// # Errors
///
/// Returns the bind error.
pub async fn serve_ws_coap<P>(
    address: SocketAddr,
    protocol: Arc<P>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let listener = TcpListener::bind(address).await.map_err(failed)?;
    let local_addr = listener.local_addr().map_err(failed)?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let echo = Arc::new(Mutex::new(EchoSlot::default()));
    let task_echo = Arc::clone(&echo);
    let task = tokio::spawn(async move {
        let mut children = Vec::new();
        loop {
            let accepted = tokio::select! {
                biased;
                _ = task_stop.cancelled() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((stream, peer)) = accepted else {
                break;
            };
            let protocol = Arc::clone(&protocol);
            let stop = task_stop.clone();
            let echo = Arc::clone(&task_echo);
            children.push(tokio::spawn(async move {
                let Ok(ws) =
                    accept_hdr_async_with_config(stream, accept_coap, Some(ws_config())).await
                else {
                    return;
                };
                session(ws, peer, protocol, stop, echo).await;
            }));
        }
        for child in children {
            child.abort();
        }
    });
    Ok(RunningCoap::from_parts(local_addr, stop, task, echo))
}

/// Accept `coaps+ws` until [`RunningCoap::shutdown`].
///
/// TLS carries the same WebSocket handshake. ALPN `coap` is not used here.
///
/// # Errors
///
/// Returns the bind error or a certificate error.
pub async fn serve_coaps_ws<P>(
    address: SocketAddr,
    protocol: Arc<P>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let server_config = crate::coap_tcp::server_config(false)?;
    let listener = TcpListener::bind(address).await.map_err(failed)?;
    let local_addr = listener.local_addr().map_err(failed)?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let echo = Arc::new(Mutex::new(EchoSlot::default()));
    let task_echo = Arc::clone(&echo);
    let task = tokio::spawn(async move {
        let mut children = Vec::new();
        loop {
            let accepted = tokio::select! {
                biased;
                _ = task_stop.cancelled() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((tcp, peer)) = accepted else {
                break;
            };
            let protocol = Arc::clone(&protocol);
            let stop = task_stop.clone();
            let echo = Arc::clone(&task_echo);
            let server_config = Arc::clone(&server_config);
            children.push(tokio::spawn(async move {
                let Ok(tls) = crate::coap_tcp::TlsStream::server(tcp, server_config) else {
                    return;
                };
                let Ok(ws) =
                    accept_hdr_async_with_config(tls, accept_coap, Some(ws_config())).await
                else {
                    return;
                };
                session(ws, peer, protocol, stop, echo).await;
            }));
        }
        for child in children {
            child.abort();
        }
    });
    Ok(RunningCoap::from_parts(local_addr, stop, task, echo))
}

struct ObserveSlot {
    token: Vec<u8>,
    next: u32,
}

#[derive(Default)]
struct ObserveBook {
    engaged: bool,
    slots: Vec<ObserveSlot>,
}

fn registration_value(book: &mut ObserveBook, token: &[u8], observe: Option<u32>) -> Option<u32> {
    if token.is_empty() {
        return None;
    }
    match observe {
        Some(OBSERVE_REGISTER) => {
            book.engaged = true;
            if let Some(slot) = book.slots.iter().find(|slot| slot.token == token) {
                return Some(slot.next & OBSERVE_MASK);
            }
            book.slots.push(ObserveSlot {
                token: token.to_vec(),
                next: 0,
            });
            Some(0)
        }
        Some(OBSERVE_CANCEL) => {
            book.slots.retain(|slot| slot.token != token);
            None
        }
        _ => None,
    }
}

fn notify_targets(book: &mut ObserveBook, ids: &AtomicU16) -> Vec<(Vec<u8>, Option<u32>)> {
    if book.slots.is_empty() {
        if book.engaged {
            return Vec::new();
        }
        return vec![(alloc_token(ids), None)];
    }
    book.slots
        .iter_mut()
        .map(|slot| {
            let value = slot.next & OBSERVE_MASK;
            slot.next = value.wrapping_add(1) & OBSERVE_MASK;
            (slot.token.clone(), Some(value))
        })
        .collect()
}

struct SessionEnd<'a, P: JsonRpcProtocol> {
    protocol: &'a P,
    context: TransportContext,
}

impl<P: JsonRpcProtocol> Drop for SessionEnd<'_, P> {
    fn drop(&mut self) {
        self.protocol.session_closed(&self.context);
    }
}

async fn session<P, S>(
    mut ws: WebSocketStream<S>,
    peer: SocketAddr,
    protocol: Arc<P>,
    stop: CancellationToken,
    echo: Arc<Mutex<EchoSlot>>,
) where
    P: JsonRpcProtocol + SessionProtocol,
    S: SocketIo,
{
    if write_frame(&mut ws, csm_message()).await.is_err() {
        return;
    }
    if !read_peer_csm(&mut ws, &stop).await {
        return;
    }
    let Some(permit) = protocol.try_admit() else {
        return;
    };
    let context = TransportContext {
        transport: "ws-coap".to_owned(),
        connection_id: peer.to_string(),
    };
    protocol.session_opened(&context);
    let _permit: AssociationPermit = permit;
    let _end = SessionEnd {
        protocol: protocol.as_ref(),
        context: context.clone(),
    };
    let (notify_tx, mut notify_rx) = mpsc::channel(STREAM_BUFFER);
    protocol.bind_notify(&context, notify_tx);
    let mut inbox: HashMap<crate::coap::AssemblyKey, BlockAssembly> = HashMap::new();
    let mut book = ObserveBook::default();
    let ids = AtomicU16::new(1);
    loop {
        enum Tick {
            Stop,
            Socket(Option<Result<Message, tungstenite::Error>>),
            Note(Option<Vec<u8>>),
        }
        let tick = tokio::select! {
            biased;
            _ = stop.cancelled() => Tick::Stop,
            msg = read_frame(&mut ws) => Tick::Socket(msg),
            doc = notify_rx.recv() => Tick::Note(doc),
        };
        match tick {
            Tick::Stop | Tick::Socket(None) | Tick::Socket(Some(Err(_))) => break,
            Tick::Note(None) => {}
            Tick::Note(Some(document)) => {
                let targets = notify_targets(&mut book, &ids);
                let _ = send_notify(&mut ws, &targets, &document, &echo).await;
            }
            Tick::Socket(Some(Ok(message))) => {
                let flow = match message {
                    Message::Ping(_) | Message::Pong(_) => Flow::Idle,
                    Message::Text(_) | Message::Close(_) | Message::Frame(_) => Flow::Close,
                    Message::Binary(bytes) => {
                        if let Some(token) = coap_ping_token(&bytes) {
                            let Ok(pong) = encode_signal(CODE_PONG_SIGNAL, &token) else {
                                break;
                            };
                            if write_frame(&mut ws, Message::binary(pong)).await.is_err() {
                                break;
                            }
                            Flow::Idle
                        } else {
                            post_flow(&bytes, &mut inbox, &mut book, &echo)
                        }
                    }
                };
                match flow {
                    Flow::Close => break,
                    Flow::Idle => {}
                    Flow::Unary(packet, document, observe) => {
                        reply_unary(
                            &mut ws,
                            protocol.as_ref(),
                            &context,
                            &packet,
                            &document,
                            observe,
                            &echo,
                        )
                        .await;
                    }
                    Flow::Stream(packet, document, observe) => {
                        if !drive_stream(
                            &mut ws,
                            &mut notify_rx,
                            protocol.as_ref(),
                            &context,
                            &stop,
                            &echo,
                            &mut book,
                            &ids,
                            packet.token,
                            document,
                            observe,
                        )
                        .await
                        {
                            break;
                        }
                    }
                }
            }
        }
    }
}

async fn read_peer_csm<S>(ws: &mut WebSocketStream<S>, stop: &CancellationToken) -> bool
where
    S: SocketIo,
{
    loop {
        let message = tokio::select! {
            biased;
            _ = stop.cancelled() => return false,
            message = read_frame(ws) => message,
        };
        match message {
            Some(Ok(Message::Binary(bytes))) if bytes.as_ref() == CSM => return true,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            _ => return false,
        }
    }
}

enum Flow {
    Idle,
    Close,
    Unary(Packet, Vec<u8>, Option<u32>),
    Stream(Packet, Vec<u8>, Option<u32>),
}

fn post_flow(
    bytes: &[u8],
    inbox: &mut HashMap<crate::coap::AssemblyKey, BlockAssembly>,
    book: &mut ObserveBook,
    echo: &Mutex<EchoSlot>,
) -> Flow {
    if bytes.len() > MAX_PACKET || len_rejected(bytes) {
        return Flow::Close;
    }
    let Ok(packet) = decode_message(bytes) else {
        return Flow::Idle;
    };
    if signal_closes(packet.code) {
        return Flow::Close;
    }
    if packet.code == CODE_EMPTY || packet.code != CODE_POST {
        return Flow::Idle;
    }
    if packet.oscore.is_some() || packet.payload.starts_with(b"WSU2") {
        return Flow::Idle;
    }
    note_post_echo(echo, &packet.echo);
    let document = match take_request(inbox, &packet) {
        RequestBody::Ready(body) => body,
        RequestBody::Incomplete | RequestBody::Drop => return Flow::Idle,
    };
    if document.starts_with(b"WSU2") || document.len() > MAX_MESSAGE_BYTES {
        return Flow::Idle;
    }
    let observe = registration_value(book, &packet.token, packet.observe);
    if request_is_stream(&document) {
        Flow::Stream(packet, document, observe)
    } else {
        Flow::Unary(packet, document, observe)
    }
}

async fn reply_unary<P, S>(
    ws: &mut WebSocketStream<S>,
    protocol: &P,
    context: &TransportContext,
    packet: &Packet,
    document: &[u8],
    observe: Option<u32>,
    echo: &Mutex<EchoSlot>,
) where
    P: JsonRpcProtocol,
    S: SocketIo,
{
    match protocol
        .handle_message_with_context(document, context)
        .await
    {
        Some(body) => {
            let _ = send_content(ws, &packet.token, &body, observe, echo).await;
        }
        None => {
            let Ok(bytes) = encode_message(CODE_EMPTY, &packet.token, &WireOptions::default(), b"")
            else {
                return;
            };
            let _ = write_frame(ws, Message::binary(bytes)).await;
        }
    }
}

async fn send_content<S>(
    ws: &mut WebSocketStream<S>,
    token: &[u8],
    frame: &[u8],
    observe: Option<u32>,
    echo: &Mutex<EchoSlot>,
) -> bool
where
    S: SocketIo,
{
    if frame.len() > MAX_MESSAGE_BYTES {
        return false;
    }
    let mut options = document_options(frame);
    options.observe = observe;
    options.echo = issued_echo(echo);
    let Ok(mut pieces) = split_body(token.len(), options, frame, false) else {
        return false;
    };
    echo_on_first_frame_only(&mut pieces);
    for (opts, chunk) in &pieces {
        let Ok(bytes) = encode_message(CODE_CONTENT, token, opts, chunk) else {
            return false;
        };
        if write_frame(ws, Message::binary(bytes)).await.is_err() {
            return false;
        }
    }
    true
}

async fn send_notify<S>(
    ws: &mut WebSocketStream<S>,
    targets: &[(Vec<u8>, Option<u32>)],
    document: &[u8],
    echo: &Mutex<EchoSlot>,
) -> bool
where
    S: SocketIo,
{
    if document.len() > MAX_MESSAGE_BYTES || targets.is_empty() {
        return true;
    }
    let echo_bytes = issued_echo(echo);
    for (token, observe) in targets {
        let mut options = document_options(document);
        options.observe = *observe;
        options.echo = echo_bytes.clone();
        let Ok(mut pieces) = split_body(token.len(), options, document, false) else {
            return false;
        };
        echo_on_first_frame_only(&mut pieces);
        for (opts, chunk) in &pieces {
            let Ok(bytes) = encode_message(CODE_CONTENT, token, opts, chunk) else {
                return false;
            };
            if write_frame(ws, Message::binary(bytes)).await.is_err() {
                return true;
            }
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
async fn drive_stream<P, S>(
    ws: &mut WebSocketStream<S>,
    notify_rx: &mut mpsc::Receiver<Vec<u8>>,
    protocol: &P,
    context: &TransportContext,
    stop: &CancellationToken,
    echo: &Mutex<EchoSlot>,
    book: &mut ObserveBook,
    ids: &AtomicU16,
    token: Vec<u8>,
    document: Vec<u8>,
    ack_observe: Option<u32>,
) -> bool
where
    P: SessionProtocol,
    S: SocketIo,
{
    let (egress, mut frames) = Egress::channel(STREAM_BUFFER);
    let handling = protocol.on_message(&document, &egress, context);
    tokio::pin!(handling);
    let mut ready: VecDeque<Bytes> = VecDeque::new();
    let mut handler_done = false;
    let mut tail: Option<Bytes> = None;
    let mut first = true;
    let mut sent_any = false;
    loop {
        if let Some(frame) = ready.pop_front() {
            let observe = if first { ack_observe } else { None };
            if !send_content(ws, &token, &frame, observe, echo).await {
                egress.cancel();
                return false;
            }
            first = false;
            sent_any = true;
            continue;
        }
        if handler_done && ready.is_empty() {
            if let Some(document) = tail.take() {
                let observe = if first { ack_observe } else { None };
                if !send_content(ws, &token, &document, observe, echo).await {
                    egress.cancel();
                    return false;
                }
                sent_any = true;
                continue;
            }
            if !sent_any {
                let Ok(bytes) =
                    encode_message(CODE_EMPTY, &token, &WireOptions::default(), b"")
                else {
                    return false;
                };
                if write_frame(ws, Message::binary(bytes)).await.is_err() {
                    return false;
                }
            }
            return true;
        }
        enum Tick {
            Stop,
            Socket(Option<Result<Message, tungstenite::Error>>),
            Note(Option<Vec<u8>>),
            Frame(Option<Bytes>),
            Done(Result<Option<Bytes>, json_rpc_transport::EgressClosed>),
        }
        let tick = tokio::select! {
            biased;
            _ = stop.cancelled() => Tick::Stop,
            msg = read_frame(ws) => Tick::Socket(msg),
            doc = notify_rx.recv() => Tick::Note(doc),
            frame = frames.recv(), if !handler_done => Tick::Frame(frame),
            result = &mut handling, if !handler_done => Tick::Done(result),
        };
        match tick {
            Tick::Stop | Tick::Socket(None) | Tick::Socket(Some(Err(_))) => {
                egress.cancel();
                return false;
            }
            Tick::Socket(Some(Ok(Message::Text(_) | Message::Close(_)))) => {
                egress.cancel();
                return false;
            }
            Tick::Socket(Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_)))) => {}
            Tick::Socket(Some(Ok(Message::Binary(bytes)))) => {
                if len_rejected(&bytes)
                    || decode_message(&bytes).is_ok_and(|packet| signal_closes(packet.code))
                {
                    egress.cancel();
                    return false;
                }
                if let Some(token) = coap_ping_token(&bytes) {
                    let Ok(pong) = encode_signal(CODE_PONG_SIGNAL, &token) else {
                        egress.cancel();
                        return false;
                    };
                    if write_frame(ws, Message::binary(pong)).await.is_err() {
                        egress.cancel();
                        return false;
                    }
                }
            }
            Tick::Note(Some(document)) => {
                let targets = notify_targets(book, ids);
                if !send_notify(ws, &targets, &document, echo).await {
                    egress.cancel();
                    return false;
                }
            }
            Tick::Note(None) => {}
            Tick::Frame(Some(frame)) => ready.push_back(frame),
            Tick::Frame(None) => {}
            Tick::Done(result) => {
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

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use json_rpc_transport::{
        Egress, JsonRpcProtocol, ProtocolFuture, SessionFuture, SessionProtocol, TransportContext,
    };
    use tokio::{
        io::{AsyncRead, AsyncWrite},
        net::{TcpListener, TcpStream},
        sync::mpsc,
        time::timeout,
    };
    use tokio_tungstenite::{
        WebSocketStream, client_async_with_config,
        tungstenite::{client::ClientRequestBuilder, http::header, Message},
    };

    use super::{accept_coap, csm_message, CSM, *};
    use crate::coap::{Block, CODE_CONTENT, CODE_POST, MAX_PACKET, WireOptions};
    use crate::coap_udp::document_options;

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

    struct Probe {
        tx: Mutex<Option<mpsc::Sender<Vec<u8>>>>,
    }

    impl Probe {
        fn new() -> Self {
            Self {
                tx: Mutex::new(None),
            }
        }

        fn sender(&self) -> Option<mpsc::Sender<Vec<u8>>> {
            self.tx
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
        }
    }

    impl JsonRpcProtocol for Probe {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            let echo = input.to_vec();
            Box::pin(async move { Some(Bytes::from(echo)) })
        }

        fn bind_notify(&self, _context: &TransportContext, sender: mpsc::Sender<Vec<u8>>) {
            *self.tx.lock().unwrap_or_else(|error| error.into_inner()) = Some(sender);
        }
    }

    impl SessionProtocol for Probe {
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

    async fn raw_client(address: SocketAddr) -> Ws {
        let stream = TcpStream::connect(address).await.unwrap();
        let uri = format!("ws://{address}/.well-known/coap").parse().unwrap();
        let request = ClientRequestBuilder::new(uri).with_sub_protocol("coap");
        let (ws, response) =
            client_async_with_config(request, stream, Some(ws_config()))
                .await
                .unwrap();
        let selected = response
            .headers()
            .get(header::SEC_WEBSOCKET_PROTOCOL)
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(selected, "coap");
        ws
    }

    async fn next_binary<S>(ws: &mut WebSocketStream<S>) -> Vec<u8>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let deadline = timeout(Duration::from_secs(2), async {
            loop {
                match read_frame(ws).await {
                    Some(Ok(Message::Binary(bytes))) => return bytes.to_vec(),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    other => panic!("expected a binary frame, got {other:?}"),
                }
            }
        });
        deadline.await.unwrap()
    }

    async fn exchange_csm<S>(ws: &mut WebSocketStream<S>)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let first = next_binary(ws).await;
        assert_eq!(first, CSM);
        write_frame(ws, csm_message()).await.unwrap();
    }

    fn content_is_json(raw: &[u8], token: &[u8], payload: &[u8]) -> Packet {
        assert_eq!(raw[0] >> 4, 0, "Len is not zero");
        assert_eq!(raw[0] & 0x0f, token.len() as u8);
        assert_eq!(raw[1], CODE_CONTENT);
        assert_eq!(&raw[2..2 + token.len()], token);
        assert!(!raw.starts_with(b"WSU2"));
        let packet = decode_message(raw).unwrap();
        assert_eq!(packet.payload, payload);
        assert!(!packet.payload.starts_with(b"WSU2"));
        assert!(packet.oscore.is_none());
        packet
    }

    #[tokio::test]
    async fn ws_coap_first_frame_is_csm_and_wsu2_is_rejected() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_ws_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let mut ws = raw_client(server.local_addr()).await;
        exchange_csm(&mut ws).await;
        let token = [0x11_u8, 0x22];
        let body = br#"{"method":"rpc","params":[1]}"#;
        let post = encode_message(CODE_POST, &token, &document_options(body), body).unwrap();
        assert_eq!(post[0] >> 4, 0);
        assert!(!post.starts_with(b"WSU2"));
        write_frame(&mut ws, Message::binary(post)).await.unwrap();
        let reply = next_binary(&mut ws).await;
        let packet = content_is_json(&reply, &token, body);
        assert_eq!(packet.token, token);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let mut rejected = raw_client(server.local_addr()).await;
        let csm = next_binary(&mut rejected).await;
        assert_eq!(csm, CSM);
        write_frame(
            &mut rejected,
            Message::binary(b"WSU2not-a-document".to_vec()),
        )
        .await
        .unwrap();
        let closed = timeout(Duration::from_secs(1), read_frame(&mut rejected)).await;
        match closed {
            Ok(Some(Ok(Message::Binary(bytes)))) => {
                assert!(bytes.as_ref() != body.as_slice());
                if let Ok(packet) = decode_message(&bytes) {
                    assert_ne!(packet.code, CODE_CONTENT);
                }
            }
            _ => {}
        }
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let stream = TcpStream::connect(server.local_addr()).await.unwrap();
        let bare = format!("ws://{}/.well-known/coap", server.local_addr());
        let handshake = client_async_with_config(bare, stream, Some(ws_config())).await;
        assert!(handshake.is_err());
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        server.shutdown().await;
    }

    const STREAM_BODY: &[u8] =
        br#"{"jsonrpc":"3.0","method":"once","id":1,"options":{"stream":true}}"#;

    #[tokio::test]
    async fn ws_coap_stream_observe_ack_stays_wsu2() {
        let probe = Arc::new(Probe::new());
        let server = serve_ws_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let mut ws = raw_client(server.local_addr()).await;
        exchange_csm(&mut ws).await;
        let token = [0x51_u8, 0x52];
        let options = WireOptions {
            observe: Some(0),
            ..document_options(STREAM_BODY)
        };
        let post = encode_message(CODE_POST, &token, &options, STREAM_BODY).unwrap();
        write_frame(&mut ws, Message::binary(post)).await.unwrap();
        let first_raw = next_binary(&mut ws).await;
        let second_raw = next_binary(&mut ws).await;
        let first = content_is_json(&first_raw, &token, br#"{"n":1}"#);
        let second = content_is_json(&second_raw, &token, br#"{"n":2}"#);
        assert_eq!(first.observe, Some(0));
        assert_eq!(second.observe, None);
        assert_eq!(first.token, token);
        assert_eq!(second.token, token);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn ws_coap_keeps_options_on_the_header() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_ws_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let mut ws = raw_client(server.local_addr()).await;
        exchange_csm(&mut ws).await;
        let document = b"{}";
        let token = [0x01_u8, 0x02];
        let post = encode_message(CODE_POST, &token, &WireOptions::default(), document).unwrap();
        write_frame(&mut ws, Message::binary(post)).await.unwrap();
        let reply = next_binary(&mut ws).await;
        let packet = content_is_json(&reply, &token, document);
        assert_eq!(packet.content_format, Some(50));
        assert!(packet.uri_path.is_none());
        assert!(packet.observe.is_none());
        assert!(packet.block2.is_none());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket =
                accept_hdr_async_with_config(stream, accept_coap, Some(ws_config()))
                    .await
                    .unwrap();
            write_frame(&mut socket, csm_message()).await.unwrap();
            loop {
                match read_frame(&mut socket).await {
                    Some(Ok(Message::Binary(bytes))) if bytes.as_ref() == CSM => {}
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    Some(Ok(Message::Binary(bytes))) => {
                        let request = decode_message(&bytes).unwrap();
                        assert_eq!(request.uri_path.as_deref(), Some(b"rpc".as_slice()));
                        assert_eq!(request.content_format, Some(50));
                        assert!(!request.payload.starts_with(b"WSU2"));
                        assert_eq!(request.payload, br#"{"method":"rpc"}"#);
                        assert_eq!(bytes[0] >> 4, 0);
                        let reply = encode_message(
                            CODE_CONTENT,
                            &request.token,
                            &document_options(&request.payload),
                            &request.payload,
                        )
                        .unwrap();
                        write_frame(&mut socket, Message::binary(reply)).await.unwrap();
                        break;
                    }
                    other => panic!("peer frame {other:?}"),
                }
            }
        });
        let client = WebSocketCoapClientTransport::connect(peer_addr)
            .await
            .unwrap();
        let response = client
            .send(Bytes::from_static(br#"{"method":"rpc"}"#))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.as_ref(), br#"{"method":"rpc"}"#);
        peer.await.unwrap();
        server.shutdown().await;
    }

    #[tokio::test]
    async fn ws_coap_notification_is_cut_from_the_wsu2_frame() {
        let large = serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": "note",
            "params": {"k": "y".repeat(4_000)}
        }))
        .unwrap();
        assert!(large.len() > MAX_PACKET);
        let probe = Arc::new(Probe::new());
        let server = serve_ws_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let mut ws = raw_client(server.local_addr()).await;
        exchange_csm(&mut ws).await;
        let sender = timeout(Duration::from_secs(1), async {
            loop {
                if let Some(sender) = probe.sender() {
                    return sender;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        sender.send(large.clone()).await.unwrap();
        let mut parts = Vec::new();
        let first = timeout(Duration::from_secs(1), next_binary(&mut ws))
            .await
            .unwrap();
        parts.push(first);
        loop {
            match timeout(Duration::from_millis(300), next_binary(&mut ws)).await {
                Ok(frame) => parts.push(frame),
                Err(_) => break,
            }
        }
        assert!(parts.len() > 1);
        let mut joined = Vec::new();
        let token = decode_message(&parts[0]).unwrap().token;
        for (index, raw) in parts.iter().enumerate() {
            assert!(!raw.starts_with(b"WSU2"));
            assert_eq!(raw[0] >> 4, 0);
            let packet = decode_message(raw).unwrap();
            assert_eq!(packet.code, CODE_CONTENT);
            assert_eq!(packet.token, token);
            assert!(!packet.payload.starts_with(b"WSU2"));
            let block = packet.block2.unwrap();
            assert_eq!(block.num, index as u32);
            assert_ne!(block.szx, 7);
            joined.extend_from_slice(&packet.payload);
        }
        assert_eq!(joined, large);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn ws_coap_observe_stays_wsu2() {
        let probe = Arc::new(Probe::new());
        let server = serve_ws_coap("127.0.0.1:0".parse().unwrap(), Arc::clone(&probe))
            .await
            .unwrap();
        let mut ws = raw_client(server.local_addr()).await;
        exchange_csm(&mut ws).await;
        let token = [0x0c_u8, 0x0d];
        let request = br#"{"jsonrpc":"2.0","method":"watch","id":1}"#;
        let options = WireOptions {
            observe: Some(0),
            ..document_options(request)
        };
        let post = encode_message(CODE_POST, &token, &options, request).unwrap();
        write_frame(&mut ws, Message::binary(post)).await.unwrap();
        let ack_raw = next_binary(&mut ws).await;
        let ack = content_is_json(&ack_raw, &token, request);
        assert!(ack.observe.is_some());
        let sender = timeout(Duration::from_secs(1), async {
            loop {
                if let Some(sender) = probe.sender() {
                    return sender;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let document = br#"{"jsonrpc":"2.0","method":"note","params":{"n":1}}"#;
        sender.send(document.to_vec()).await.unwrap();
        let note_raw = next_binary(&mut ws).await;
        let note = content_is_json(&note_raw, &token, document);
        assert!(note.observe.is_some());
        assert!(note.block2.is_none());
        assert_eq!(note.token, token);
        server.shutdown().await;
    }

    #[test]
    fn ws_coap_csm_option_writes_1152_and_signal_frames_have_no_body() {
        assert_eq!(CSM, [0x00, 0xE1]);
        assert_eq!(MAX_PACKET, 1152);
        let csm = encode_csm_max_message_size();
        assert_eq!(csm, [0x00, 0xE1, 0x22, 0x04, 0x80]);
        assert_ne!(csm, [0x00, 0xE1]);
        assert_eq!(decode_csm_max_message_size(&csm).unwrap(), 1152);
        assert!(decode_csm_max_message_size(&[0x00, 0xE1]).is_err());
        assert!(decode_csm_max_message_size(&[0x00, 0xE1, 0x23, 0x00, 0x04, 0x80]).is_err());
        assert!(decode_csm_max_message_size(&[0x30, 0xE1, 0x22, 0x04, 0x80]).is_err());
        assert_eq!(
            decode_csm_max_message_size(&[0x00, 0xE1, 0x22, 0x04, 0x81]).unwrap(),
            1153
        );
        let skipped = decode_message(&csm).unwrap();
        assert_eq!(skipped.code, 0xE1);
        assert!(skipped.payload.is_empty());
        assert!(skipped.token.is_empty());

        assert_eq!(encode_signal(0xE2, &[]).unwrap(), [0x00, 0xE2]);
        assert_eq!(encode_signal(0xE3, &[]).unwrap(), [0x00, 0xE3]);
        assert_eq!(encode_signal(0xE4, &[]).unwrap(), [0x00, 0xE4]);
        assert_eq!(encode_signal(0xE5, &[]).unwrap(), [0x00, 0xE5]);
        let ping = encode_signal(0xE2, &[0x42]).unwrap();
        assert_eq!(ping, [0x01, 0xE2, 0x42]);
        assert_eq!(decode_signal(&ping).unwrap(), (0xE2, vec![0x42]));
        assert_eq!(decode_signal(&[0x01, 0xE3, 0x42]).unwrap(), (0xE3, vec![0x42]));
        let wide = encode_signal(0xE2, &[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
        assert_eq!(wide[0], 0x08);
        assert!(encode_signal(0xE1, &[]).is_err());
        assert!(encode_signal(0xE2, &[0; 9]).is_err());

        for frame in [
            &[0x00, 0xE0][..],
            &[0x00, 0xE1],
            &[0x00, 0xE6],
            &[0x00, 0x02],
            &[0x00, 0x00],
            &[0x01, 0xE2],
            &[0x01, 0xE2, 0x42, 0xFF],
            &[0x10, 0xE2],
            &[0x09, 0xE2, 1, 2, 3, 4, 5, 6, 7, 8, 9],
        ] {
            assert!(decode_signal(frame).is_err());
        }
    }

    #[test]
    fn ws_coap_max_message_size_other_than_the_base() {
        assert_eq!(MAX_PACKET, 1152);
        assert_eq!(CSM, [0x00, 0xE1]);
        let other = encode_csm_max_message_size_value(512).unwrap();
        assert_eq!(other, [0x00, 0xE1, 0x22, 0x02, 0x00]);
        assert_ne!(other, CSM.to_vec());
        assert_ne!(other, encode_csm_max_message_size());
        assert_eq!(decode_csm_max_message_size(&other).unwrap(), 512);
        assert_eq!(
            decode_csm_max_message_size(&[0x00, 0xE1, 0x22, 0x04, 0x81]).unwrap(),
            1153
        );
        assert_eq!(decode_csm_max_message_size(&[0x00, 0xE1, 0x20]).unwrap(), 0);
        assert!(
            decode_csm_max_message_size(&[0x00, 0xE1, 0x25, 0x01, 0x00, 0x00, 0x00, 0x01])
                .is_err()
        );
        println!("witness max-message-size: 512 and 1153");
    }

    #[test]
    fn ws_coap_block_wise_transfer_is_empty() {
        let frame = encode_block_wise_transfer().unwrap();
        assert_eq!(frame, [0x00, 0xE1, 0x40]);
        assert_ne!(frame, CSM.to_vec());
        decode_block_wise_transfer(&frame).unwrap();
        assert!(decode_block_wise_transfer(&[0x00, 0xE1, 0x41, 0x00]).is_err());
        println!("witness block-wise-transfer: 00 e1 40");
    }

    #[test]
    fn ws_coap_custody_is_an_empty_option() {
        let ping = encode_custody(0xE2, &[]).unwrap();
        assert_eq!(ping, [0x00, 0xE2, 0x20]);
        assert_eq!(decode_custody(&ping).unwrap(), (0xE2, Vec::<u8>::new()));
        let pong = encode_custody(0xE3, &[0x42]).unwrap();
        assert_eq!(pong, [0x01, 0xE3, 0x42, 0x20]);
        assert_eq!(decode_custody(&pong).unwrap(), (0xE3, vec![0x42]));
        assert!(decode_custody(&[0x00, 0xE2, 0x21, 0x00]).is_err());
        assert!(encode_custody(0xE1, &[]).is_err());
        println!("witness custody: 00 e2 20");
    }

    #[test]
    fn ws_coap_alternative_address_is_an_authority() {
        let authority = b"127.0.0.1:9";
        let frame = encode_alternative_address(&[], authority).unwrap();
        assert_eq!(
            frame,
            [
                0x00, 0xE4, 0x2B, b'1', b'2', b'7', b'.', b'0', b'.', b'0', b'.', b'1', b':', b'9'
            ]
        );
        assert_eq!(decode_alternative_address(&frame).unwrap(), authority);
        assert!(encode_alternative_address(&[], b"").is_err());
        assert!(decode_alternative_address(&[0x00, 0xE4, 0x20]).is_err());
        assert!(encode_alternative_address(&[], &[b'a'; 256]).is_err());
        assert!(encode_alternative_address(&[], &[b'a'; 255]).is_ok());
        println!("witness alternative-address: 127.0.0.1:9");
    }

    #[test]
    fn ws_coap_hold_off_is_seconds() {
        let frame = encode_hold_off(&[], 30).unwrap();
        assert_eq!(frame, [0x00, 0xE4, 0x41, 0x1E]);
        assert_eq!(decode_hold_off(&frame).unwrap(), 30);
        assert!(decode_hold_off(&[0x00, 0xE4, 0x44, 0x01, 0x00, 0x00, 0x00]).is_err());
        println!("witness hold-off: 30");
    }

    #[test]
    fn ws_coap_bad_csm_option_names_option_4() {
        let frame = encode_bad_csm_option(&[], 4).unwrap();
        assert_eq!(frame, [0x00, 0xE5, 0x21, 0x04]);
        assert_eq!(decode_bad_csm_option(&frame).unwrap(), 4);
        assert!(decode_bad_csm_option(&[0x00, 0xE5, 0x23, 0x01, 0x00, 0x00]).is_err());
        println!("witness bad-csm-option: 4");
    }

    #[tokio::test]
    async fn ws_coap_ping_is_answered_with_the_same_token() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_ws_coap(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let mut ws = raw_client(server.local_addr()).await;
        exchange_csm(&mut ws).await;
        let ping = encode_signal(0xE2, &[0x42]).unwrap();
        assert_eq!(ping, [0x01, 0xE2, 0x42]);
        write_frame(&mut ws, Message::binary(ping)).await.unwrap();
        let pong = next_binary(&mut ws).await;
        assert_eq!(pong, [0x01, 0xE3, 0x42]);
        assert_eq!(hits.load(Ordering::Relaxed), 0);
        let body = br#"{"method":"rpc"}"#;
        let post = encode_message(CODE_POST, &[0x11], &document_options(body), body).unwrap();
        write_frame(&mut ws, Message::binary(post)).await.unwrap();
        let reply = next_binary(&mut ws).await;
        content_is_json(&reply, &[0x11], body);
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        println!("witness pong: 01 e3 42");
        server.shutdown().await;
    }

    #[test]
    fn ws_coap_bert_szx_7_keeps_a_non_final_multiple_of_1024() {
        let final_block = encode_message(
            CODE_CONTENT,
            &[],
            &WireOptions {
                block2: Some(Block {
                    num: 0,
                    more: false,
                    szx: 7,
                }),
                ..WireOptions::default()
            },
            &[0x61; 4],
        )
        .unwrap();
        let packet = decode_message(&final_block).unwrap();
        let block = packet.block2.clone().unwrap();
        assert_eq!(block.szx, 7);
        assert!(!block.more);
        assert_eq!(packet.payload, [0x61; 4]);

        let short = encode_message(
            CODE_CONTENT,
            &[],
            &WireOptions {
                block2: Some(Block {
                    num: 0,
                    more: true,
                    szx: 7,
                }),
                ..WireOptions::default()
            },
            &[0x62; 100],
        )
        .unwrap();
        assert!(decode_message(&short).is_err());

        let wide = encode_message(
            CODE_CONTENT,
            &[0x01],
            &WireOptions {
                block1: Some(Block {
                    num: 1,
                    more: true,
                    szx: 7,
                }),
                ..WireOptions::default()
            },
            &[0x63; 1024],
        )
        .unwrap();
        assert!(wide.len() <= MAX_PACKET);
        let packet = decode_message(&wide).unwrap();
        let block = packet.block1.unwrap();
        assert_eq!(block.szx, 7);
        assert!(block.more);
        assert_eq!(block.num, 1);
        assert_eq!(packet.payload.len(), 1024);
        println!("witness bert: final 4, non-final 1024, short rejected");
    }

    #[tokio::test]
    async fn ws_coap_coaps_listener_first_frame_is_csm() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coaps_ws(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let tcp = TcpStream::connect(server.local_addr()).await.unwrap();
        let config = crate::coap_tcp::client_config(false).unwrap();
        let mut tls = crate::coap_tcp::TlsStream::client(tcp, config).unwrap();
        timeout(Duration::from_secs(2), tls.finish_handshake())
            .await
            .unwrap()
            .unwrap();
        assert!(tls.alpn().is_none());
        let uri = format!("ws://{}/.well-known/coap", server.local_addr())
            .parse()
            .unwrap();
        let request = ClientRequestBuilder::new(uri).with_sub_protocol("coap");
        let (mut ws, response) =
            client_async_with_config(request, tls, Some(ws_config()))
                .await
                .unwrap();
        let selected = response
            .headers()
            .get(header::SEC_WEBSOCKET_PROTOCOL)
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(selected, "coap");
        exchange_csm(&mut ws).await;
        assert_eq!(hits.load(Ordering::Relaxed), 0);
        println!("witness coaps+ws: csm 00 e1");
        server.shutdown().await;
    }
}
