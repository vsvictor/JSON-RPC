//! HTTP/3 listener. One `POST /` is one request stream. The QUIC connection stays open.
//!
//! A unary document is one body and has no added newline. A stream call is
//! written on that same request stream with [`json_rpc_transport::LineFraming`]:
//! one JSON document and `\n` per frame. The stream ends with FIN after the
//! terminal frame. `GET /.well-known/json-rpc/notify` is one standing
//! `application/json` body on the request stream the client opened. It calls
//! [`JsonRpcProtocol::bind_notify`] and does not call the dispatcher. A second
//! notify request on that connection, while the body is still open, is status
//! 409 and does not replace the sender. Extended CONNECT stays off. Stopping
//! the listener sends an HTTP/3 GOAWAY and then closes the connection with
//! `H3_NO_ERROR` (`0x100`). One request does not use that code.

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::{Buf, Bytes};
use http::{Method, Response, StatusCode, header};
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    AssociationPermit, CancellationToken, Egress, JsonRpcProtocol, SHUTDOWN_DEADLINE, STREAM_BUFFER,
    SessionProtocol, SessionSet, TransportContext, shutdown_listener, spawn_session,
};
use crate::engine::{Endpoint, VarInt};
use tokio::{sync::mpsc, task::JoinHandle};

use crate::http_json::{framed_document, request_is_stream};

const PING_PATH: &str = "/.well-known/json-rpc/ping";
const NOTIFY_PATH: &str = "/.well-known/json-rpc/notify";
/// HTTP/3 `H3_NO_ERROR`. Listener shutdown only. A finished POST does not use it.
const H3_NO_ERROR: u32 = 0x100;

/// A running `http3` listener.
pub struct RunningHttp3 {
    local_addr: SocketAddr,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
    sessions: SessionSet,
    deadline: Duration,
}

impl RunningHttp3 {
    /// Address the endpoint is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// How long [`Self::shutdown`] waits before it aborts open connections.
    pub fn set_shutdown_deadline(&mut self, deadline: Duration) {
        self.deadline = deadline;
    }

    /// Send GOAWAY, close with `0x100`, and wait until the endpoint is idle.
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
}

impl Drop for RunningHttp3 {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Accept HTTP/3 POST until [`RunningHttp3::shutdown`].
///
/// `endpoint` was built with [`crate::apply_quic_profile`] and
/// the in-tree engine. ALPN is [`crate::H3_ALPN`]. Extended CONNECT is
/// not enabled. One QUIC connection is one JSON-RPC session. The next POST
/// uses that connection. `GET /.well-known/json-rpc/ping` returns `pong` and
/// does not call the dispatcher. `GET /.well-known/json-rpc/notify` keeps one
/// response open and binds the notification queue. Any other method gets
/// status 405.
///
/// # Errors
///
/// Returns the socket error when the endpoint has no local address.
pub fn serve_http3<P>(endpoint: Endpoint, protocol: Arc<P>) -> std::io::Result<RunningHttp3>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let local_addr = endpoint.local_addr()?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_http3(endpoint, protocol, task_stop, task_sessions).await;
    });
    Ok(RunningHttp3 {
        local_addr,
        stop,
        task: Some(task),
        sessions,
        deadline: SHUTDOWN_DEADLINE,
    })
}

async fn accept_http3<P>(
    endpoint: Endpoint,
    protocol: Arc<P>,
    stop: CancellationToken,
    sessions: SessionSet,
) where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let incoming = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            incoming = endpoint.accept() => incoming,
        };
        let Some(incoming) = incoming else {
            break;
        };
        let protocol = Arc::clone(&protocol);
        let stop = stop.clone();
        tasks.push(spawn_session(&sessions, async move {
            if let Ok(connecting) = incoming.accept()
                && let Ok(connection) = connecting.await
            {
                serve_connection(connection, protocol, stop).await;
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    endpoint.wait_idle().await;
}

struct SessionClose<P: JsonRpcProtocol> {
    protocol: Arc<P>,
    context: TransportContext,
    _permit: AssociationPermit,
}

impl<P: JsonRpcProtocol> Drop for SessionClose<P> {
    fn drop(&mut self) {
        self.protocol.session_closed(&self.context);
    }
}

async fn serve_connection<P>(
    connection: crate::engine::Connection,
    protocol: Arc<P>,
    stop: CancellationToken,
) where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let context = TransportContext {
        transport: "http3".to_owned(),
        connection_id: connection.stable_id().to_string(),
    };
    let Some(permit) = protocol.try_admit() else {
        connection.close(VarInt::from_u32(H3_NO_ERROR), b"association refused");
        return;
    };
    protocol.session_opened(&context);
    let _close = SessionClose {
        protocol: Arc::clone(&protocol),
        context: context.clone(),
        _permit: permit,
    };
    let notify_gate = NotifyGate::new();
    let notify_stop = CancellationToken::new();
    let mut h3 = match h3::server::builder()
        .build::<_, Bytes>(crate::h3_engine::Connection::new(connection.clone()))
        .await
    {
        Ok(session) => session,
        Err(_) => {
            connection.close(VarInt::from_u32(H3_NO_ERROR), b"");
            return;
        }
    };
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let accepted = tokio::select! {
            biased;
            _ = stop.cancelled() => {
                let _ = h3.shutdown(0).await;
                break;
            }
            accepted = h3.accept() => accepted,
        };
        let Ok(Some(resolver)) = accepted else {
            break;
        };
        let protocol = Arc::clone(&protocol);
        let context = context.clone();
        let notify_gate = Arc::clone(&notify_gate);
        let notify_stop = notify_stop.clone();
        tasks.push(tokio::spawn(async move {
            handle_request(resolver, protocol, context, notify_gate, notify_stop).await;
        }));
    }
    notify_stop.cancel();
    for task in tasks {
        let _ = task.await;
    }
    // `h3` server connection drop closes QUIC with H3_NO_ERROR (0x100).
    drop(h3);
}

async fn handle_request<P>(
    resolver: h3::server::RequestResolver<crate::h3_engine::Connection, Bytes>,
    protocol: Arc<P>,
    context: TransportContext,
    notify_gate: Arc<NotifyGate>,
    notify_stop: CancellationToken,
) where
    P: JsonRpcProtocol + SessionProtocol,
{
    let Ok((request, mut stream)) = resolver.resolve_request().await else {
        return;
    };
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    if method == Method::GET && path == PING_PATH {
        let _ = send_bytes(
            &mut stream,
            StatusCode::OK,
            Some(Bytes::from_static(b"pong")),
            false,
        )
        .await;
        return;
    }
    if method == Method::GET && path == NOTIFY_PATH {
        serve_notify(
            stream,
            protocol.as_ref(),
            &context,
            &notify_gate,
            &notify_stop,
        )
        .await;
        return;
    }
    if method != Method::POST || path != "/" {
        let status = if method == Method::POST || method == Method::GET {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::METHOD_NOT_ALLOWED
        };
        let _ = send_bytes(&mut stream, status, None, false).await;
        return;
    }
    let body = match read_limited(&mut stream).await {
        Ok(body) => body,
        Err(too_large) => {
            let status = if too_large {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                return;
            };
            let _ = send_bytes(&mut stream, status, None, false).await;
            return;
        }
    };
    if request_is_stream(&body) {
        let _ = write_frames(&mut stream, &protocol, &context, &body).await;
        return;
    }
    match protocol.handle_message_with_context(&body, &context).await {
        Some(document) => {
            let _ = send_bytes(&mut stream, StatusCode::OK, Some(document), true).await;
        }
        None => {
            let _ = send_bytes(&mut stream, StatusCode::NO_CONTENT, None, false).await;
        }
    }
}

/// One standing notify body. The request body is discarded. Dropping `rx`
/// closes the sender `bind_notify` stored, so the next `try_notify` is unbound
/// until a later GET claims this connection again.
async fn serve_notify<P>(
    mut stream: h3::server::RequestStream<crate::h3_engine::BidiStream<Bytes>, Bytes>,
    protocol: &P,
    context: &TransportContext,
    gate: &Arc<NotifyGate>,
    stop: &CancellationToken,
) where
    P: JsonRpcProtocol,
{
    let Some(lease) = gate.claim() else {
        let _ = send_bytes(&mut stream, StatusCode::CONFLICT, None, false).await;
        return;
    };
    let (mut send, mut recv) = stream.split();
    let response = match Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(())
    {
        Ok(response) => response,
        Err(_) => return,
    };
    if send.send_response(response).await.is_err() {
        return;
    }
    let (tx, mut rx) = mpsc::channel(STREAM_BUFFER);
    protocol.bind_notify(context, tx);
    let mut request_open = true;
    loop {
        tokio::select! {
            biased;
            document = rx.recv() => {
                let Some(document) = document else {
                    break;
                };
                if send.send_data(framed_document(&document)).await.is_err() {
                    break;
                }
            }
            incoming = recv.recv_data(), if request_open => {
                match incoming {
                    Ok(Some(mut chunk)) => {
                        let _ = chunk.copy_to_bytes(chunk.remaining());
                    }
                    Ok(None) => request_open = false,
                    Err(_) => break,
                }
            }
            _ = stop.cancelled() => break,
        }
    }
    drop(rx);
    drop(lease);
    let _ = send.finish().await;
}

struct NotifyGate {
    open: Mutex<bool>,
}

struct NotifyLease {
    gate: Arc<NotifyGate>,
}

impl NotifyGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            open: Mutex::new(false),
        })
    }

    fn claim(self: &Arc<Self>) -> Option<NotifyLease> {
        let mut open = match self.open.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        if *open {
            return None;
        }
        *open = true;
        drop(open);
        Some(NotifyLease {
            gate: Arc::clone(self),
        })
    }
}

impl Drop for NotifyLease {
    fn drop(&mut self) {
        let mut open = match self.gate.open.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        *open = false;
    }
}

async fn write_frames<P>(
    stream: &mut h3::server::RequestStream<crate::h3_engine::BidiStream<Bytes>, Bytes>,
    protocol: &P,
    context: &TransportContext,
    body: &[u8],
) -> Result<(), ()>
where
    P: SessionProtocol,
{
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(())
        .map_err(|_| ())?;
    stream.send_response(response).await.map_err(|_| ())?;
    let (egress, mut frames) = Egress::channel(STREAM_BUFFER);
    let handling = protocol.on_message(body, &egress, context);
    tokio::pin!(handling);
    let mut frames_open = true;
    let mut peer_gone = false;
    loop {
        tokio::select! {
            biased;
            frame = frames.recv(), if frames_open => {
                match frame {
                    Some(frame) => {
                        if !peer_gone
                            && stream
                                .send_data(framed_document(&frame))
                                .await
                                .is_err()
                        {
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
                    if stream.send_data(framed_document(&frame)).await.is_err() {
                        peer_gone = true;
                        egress.cancel();
                    }
                }
                if !peer_gone
                    && let Ok(Some(document)) = result
                    && stream.send_data(framed_document(&document)).await.is_err()
                {
                    peer_gone = true;
                    egress.cancel();
                }
                break;
            }
        }
    }
    if !peer_gone {
        stream.finish().await.map_err(|_| ())?;
    }
    Ok(())
}

/// `Err(true)` is a body past [`MAX_MESSAGE_BYTES`]. The dispatcher is not called.
async fn read_limited(
    stream: &mut h3::server::RequestStream<crate::h3_engine::BidiStream<Bytes>, Bytes>,
) -> Result<Vec<u8>, bool> {
    let mut out = Vec::new();
    loop {
        match stream.recv_data().await {
            Ok(Some(mut chunk)) => {
                let bytes = chunk.copy_to_bytes(chunk.remaining());
                if out.len().saturating_add(bytes.len()) > MAX_MESSAGE_BYTES {
                    return Err(true);
                }
                out.extend_from_slice(&bytes);
            }
            Ok(None) => return Ok(out),
            Err(_) => return Err(false),
        }
    }
}

async fn send_bytes(
    stream: &mut h3::server::RequestStream<crate::h3_engine::BidiStream<Bytes>, Bytes>,
    status: StatusCode,
    body: Option<Bytes>,
    json: bool,
) -> Result<(), ()> {
    let mut builder = Response::builder().status(status);
    if json {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    let response = builder.body(()).map_err(|_| ())?;
    stream.send_response(response).await.map_err(|_| ())?;
    if let Some(body) = body {
        stream.send_data(body).await.map_err(|_| ())?;
    }
    stream.finish().await.map_err(|_| ())?;
    Ok(())
}
