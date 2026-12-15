//! HTTP/1.1 on one keep-alive connection.
//!
//! A unary document is one body and has no added newline. A stream call is
//! the same `POST /` body, written with [`json_rpc_transport::LineFraming`]:
//! one JSON document and `\n` per frame. The body ends after the terminal
//! frame. `GET /.well-known/json-rpc/ping` returns `pong` and does not call
//! the dispatcher. `GET /.well-known/json-rpc/notify` is one standing
//! `application/json` body: it calls [`JsonRpcProtocol::bind_notify`] and does
//! not call the dispatcher. A second notify request on that connection, while
//! the body is still open, is status 409 and does not replace the sender.
//! [`serve_http1_with_health`] also answers `GET /healthz`,
//! `GET /metrics`, and `GET /metrics.json` from an [`HttpHealthReport`].
//! [`serve_http1`] does not.

use std::{
    convert::Infallible,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    body::Body,
    http::{Method, Request, StatusCode, header},
    response::Response,
};
use bytes::Bytes;
use http_body_util::{BodyExt, LengthLimitError, Limited};
use hyper::body::{Frame, Incoming};
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    AssociationPermit, CancellationToken, Egress, JsonRpcProtocol, SHUTDOWN_DEADLINE, STREAM_BUFFER,
    SessionProtocol, SessionSet, TransportContext, shutdown_listener, spawn_session,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
};

use crate::http_json::{framed_document, request_is_stream};

const PING_PATH: &str = "/.well-known/json-rpc/ping";
const NOTIFY_PATH: &str = "/.well-known/json-rpc/notify";

/// A running `http1` listener.
pub struct RunningHttp1 {
    local_addr: SocketAddr,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
    sessions: SessionSet,
    deadline: Duration,
}

impl RunningHttp1 {
    /// Address the listener is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// How long [`Self::shutdown`] waits before it aborts open connections.
    pub fn set_shutdown_deadline(&mut self, deadline: Duration) {
        self.deadline = deadline;
    }

    /// Stop accepting and wait until the accept loop finishes.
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

impl Drop for RunningHttp1 {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct App<P> {
    protocol: Arc<P>,
    context: TransportContext,
    health: Option<Arc<dyn HttpHealthReport>>,
    notify: Arc<NotifyGate>,
}

impl<P> Clone for App<P> {
    fn clone(&self) -> Self {
        Self {
            protocol: Arc::clone(&self.protocol),
            context: self.context.clone(),
            health: self.health.clone(),
            notify: Arc::clone(&self.notify),
        }
    }
}

/// One standing notify body per connection.
struct NotifyGate {
    open: Mutex<bool>,
}

/// Drops the claim when the standing body ends.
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

/// Standing notify body. `rx` drops before the lease, so the sender closes
/// before another GET on this connection can bind.
struct NotifyBody {
    rx: mpsc::Receiver<Vec<u8>>,
    _lease: NotifyLease,
}

impl hyper::body::Body for NotifyBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut().rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(document)) => {
                Poll::Ready(Some(Ok(Frame::data(framed_document(&document)))))
            }
            Poll::Ready(None) => Poll::Ready(None),
        }
    }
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

/// Body of one stream response. Dropping the sender finishes the body.
struct FrameBody {
    rx: mpsc::Receiver<Bytes>,
}

impl hyper::body::Body for FrameBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut().rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(bytes)) => Poll::Ready(Some(Ok(Frame::data(bytes)))),
            Poll::Ready(None) => Poll::Ready(None),
        }
    }
}

/// Text served by the health routes of [`serve_http1_with_health`].
pub trait HttpHealthReport: Send + Sync {
    /// Prometheus exposition returned by `GET /metrics`.
    fn prometheus(&self) -> String;

    /// JSON object returned by `GET /metrics.json`.
    fn json(&self) -> String;
}

/// Accept HTTP/1.1 until [`RunningHttp1::shutdown`].
///
/// One accepted socket is one JSON-RPC session. `POST /` calls the session.
/// A document response is status 200. `None` is status 204 with no body.
/// A stream call writes each frame with a trailing newline and finishes the
/// body after the terminal frame. The next request on the same socket is served.
///
/// # Errors
///
/// Returns the socket error when the listener has no local address.
pub fn serve_http1<P>(listener: TcpListener, protocol: Arc<P>) -> std::io::Result<RunningHttp1>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    serve_inner(listener, protocol, None)
}

/// Accept HTTP/1.1 until [`RunningHttp1::shutdown`], and serve health routes.
///
/// [`serve_http1`] routes stay. Three extra `GET` paths read `health` and do
/// not call the dispatcher. `/healthz` is status 200 with an empty body.
/// `/metrics` is [`HttpHealthReport::prometheus`]. `/metrics.json` is
/// [`HttpHealthReport::json`]. `POST` on those paths is 404. Any other method
/// is 405.
///
/// # Errors
///
/// Returns the socket error when the listener has no local address.
pub fn serve_http1_with_health<P>(
    listener: TcpListener,
    protocol: Arc<P>,
    health: Arc<dyn HttpHealthReport>,
) -> std::io::Result<RunningHttp1>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    serve_inner(listener, protocol, Some(health))
}

fn serve_inner<P>(
    listener: TcpListener,
    protocol: Arc<P>,
    health: Option<Arc<dyn HttpHealthReport>>,
) -> std::io::Result<RunningHttp1>
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let local_addr = listener.local_addr()?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_http1(listener, protocol, health, task_stop, task_sessions).await;
    });
    Ok(RunningHttp1 {
        local_addr,
        stop,
        task: Some(task),
        sessions,
        deadline: SHUTDOWN_DEADLINE,
    })
}

async fn accept_http1<P>(
    listener: TcpListener,
    protocol: Arc<P>,
    health: Option<Arc<dyn HttpHealthReport>>,
    stop: CancellationToken,
    sessions: SessionSet,
) where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let mut tasks = Vec::new();
    let mut next_id = 1_u64;
    loop {
        let accepted = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let Ok((socket, _)) = accepted else {
            break;
        };
        let id = next_id;
        next_id = next_id.saturating_add(1);
        let context = TransportContext {
            transport: "http1".to_owned(),
            connection_id: id.to_string(),
        };
        let app = App {
            protocol: Arc::clone(&protocol),
            context,
            health: health.clone(),
            notify: NotifyGate::new(),
        };
        let task_stop = stop.clone();
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        tasks.push(spawn_session(&sessions, async move {
            serve_socket(socket, app, task_stop).await;
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}

async fn serve_socket<P>(socket: TcpStream, app: App<P>, stop: CancellationToken)
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let Some(permit) = app.protocol.try_admit() else {
        return;
    };
    app.protocol.session_opened(&app.context);
    let _close = SessionClose {
        protocol: Arc::clone(&app.protocol),
        context: app.context.clone(),
        _permit: permit,
    };
    let io = hyper_util::rt::TokioIo::new(socket);
    let service = hyper::service::service_fn(move |request: Request<Incoming>| {
        let app = app.clone();
        async move { Ok::<_, Infallible>(dispatch(app, request).await) }
    });
    let connection = hyper::server::conn::http1::Builder::new().serve_connection(io, service);
    tokio::pin!(connection);
    tokio::select! {
        biased;
        _ = stop.cancelled() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
        result = connection.as_mut() => {
            let _ = result;
        }
    }
}

async fn dispatch<P>(app: App<P>, request: Request<Incoming>) -> Response
where
    P: JsonRpcProtocol + SessionProtocol + 'static,
{
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    if method == Method::GET && path == PING_PATH {
        return response(StatusCode::OK, Some(Bytes::from_static(b"pong")), false);
    }
    if method == Method::GET && path == NOTIFY_PATH {
        return notify_response(app);
    }
    if method == Method::GET
        && let Some(health) = app.health.as_deref()
    {
        match path.as_str() {
            "/healthz" => return status_only(StatusCode::OK),
            "/metrics" => {
                return response(
                    StatusCode::OK,
                    Some(Bytes::from(health.prometheus())),
                    false,
                );
            }
            "/metrics.json" => {
                return response(StatusCode::OK, Some(Bytes::from(health.json())), true);
            }
            _ => {}
        }
    }
    if method != Method::POST || path != "/" {
        let status = if method == Method::POST || method == Method::GET {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::METHOD_NOT_ALLOWED
        };
        return status_only(status);
    }
    let body = match read_limited(request.into_body()).await {
        Ok(body) => body,
        Err(too_large) => {
            let status = if too_large {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return status_only(status);
        }
    };
    if request_is_stream(&body) {
        return stream_response(app, body);
    }
    match app
        .protocol
        .handle_message_with_context(&body, &app.context)
        .await
    {
        Some(document) => response(StatusCode::OK, Some(document), true),
        None => status_only(StatusCode::NO_CONTENT),
    }
}

fn notify_response<P>(app: App<P>) -> Response
where
    P: JsonRpcProtocol + 'static,
{
    let Some(lease) = app.notify.claim() else {
        return status_only(StatusCode::CONFLICT);
    };
    let (tx, rx) = mpsc::channel(STREAM_BUFFER);
    app.protocol.bind_notify(&app.context, tx);
    let payload = Body::new(NotifyBody { rx, _lease: lease });
    response_body(StatusCode::OK, payload, true)
}

fn stream_response<P>(app: App<P>, body: Bytes) -> Response
where
    P: SessionProtocol + 'static,
{
    let (tx, rx) = mpsc::channel(STREAM_BUFFER);
    let protocol = Arc::clone(&app.protocol);
    let context = app.context.clone();
    tokio::spawn(async move {
        write_frames(protocol, body, context, tx).await;
    });
    let payload = Body::new(FrameBody { rx });
    response_body(StatusCode::OK, payload, true)
}

async fn write_frames<P>(
    protocol: Arc<P>,
    body: Bytes,
    context: TransportContext,
    sender: mpsc::Sender<Bytes>,
) where
    P: SessionProtocol,
{
    let (egress, mut frames) = Egress::channel(STREAM_BUFFER);
    let handling = protocol.on_message(&body, &egress, &context);
    tokio::pin!(handling);
    let mut frames_open = true;
    let mut peer_gone = false;
    loop {
        tokio::select! {
            biased;
            frame = frames.recv(), if frames_open => {
                match frame {
                    Some(frame) => {
                        if !peer_gone && sender.send(framed_document(&frame)).await.is_err() {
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
                    if sender.send(framed_document(&frame)).await.is_err() {
                        peer_gone = true;
                        egress.cancel();
                    }
                }
                if !peer_gone
                    && let Ok(Some(document)) = result
                {
                    let _ = sender.send(framed_document(&document)).await;
                }
                break;
            }
        }
    }
}

/// `Err(true)` is a body past [`MAX_MESSAGE_BYTES`]. The dispatcher is not called.
async fn read_limited(body: Incoming) -> Result<Bytes, bool> {
    match Limited::new(body, MAX_MESSAGE_BYTES).collect().await {
        Ok(collected) => Ok(collected.to_bytes()),
        Err(error) => Err(error.downcast_ref::<LengthLimitError>().is_some()),
    }
}

fn response(status: StatusCode, body: Option<Bytes>, json: bool) -> Response {
    let payload = body.map(Body::from).unwrap_or_else(Body::empty);
    response_body(status, payload, json)
}

fn response_body(status: StatusCode, payload: Body, json: bool) -> Response {
    let mut builder = Response::builder().status(status);
    if json {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    builder
        .body(payload)
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn status_only(status: StatusCode) -> Response {
    response(status, None, false)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use json_rpc_transport::{
        Egress, JsonRpcProtocol, ProtocolFuture, RuntimeMetrics, SessionFuture, SessionProtocol,
        TransportContext,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::*;

    const ZERO_JSON: &str =
        r#"{"streams_opened":0,"streams_finished":0,"streams_cancelled":0,"protocol_acks":0}"#;
    const OPENED_JSON: &str =
        r#"{"streams_opened":1,"streams_finished":0,"streams_cancelled":0,"protocol_acks":0}"#;
    const ZERO_PROM: &str = concat!(
        "# TYPE json_rpc_runtime_streams_opened counter\n",
        "json_rpc_runtime_streams_opened 0\n",
        "# TYPE json_rpc_runtime_streams_finished counter\n",
        "json_rpc_runtime_streams_finished 0\n",
        "# TYPE json_rpc_runtime_streams_cancelled counter\n",
        "json_rpc_runtime_streams_cancelled 0\n",
        "# TYPE json_rpc_runtime_protocol_acks counter\n",
        "json_rpc_runtime_protocol_acks 0\n",
    );

    #[derive(Default)]
    struct Counting {
        calls: AtomicUsize,
    }

    impl JsonRpcProtocol for Counting {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Some(Bytes::from_static(b"{\"ok\":true}")) })
        }
    }

    impl SessionProtocol for Counting {
        fn on_message<'a>(
            &'a self,
            _input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(None) })
        }
    }

    struct CounterReport {
        metrics: Arc<RuntimeMetrics>,
    }

    impl HttpHealthReport for CounterReport {
        fn prometheus(&self) -> String {
            let snapshot = self.metrics.snapshot();
            format!(
                concat!(
                    "# TYPE json_rpc_runtime_streams_opened counter\n",
                    "json_rpc_runtime_streams_opened {}\n",
                    "# TYPE json_rpc_runtime_streams_finished counter\n",
                    "json_rpc_runtime_streams_finished {}\n",
                    "# TYPE json_rpc_runtime_streams_cancelled counter\n",
                    "json_rpc_runtime_streams_cancelled {}\n",
                    "# TYPE json_rpc_runtime_protocol_acks counter\n",
                    "json_rpc_runtime_protocol_acks {}\n",
                ),
                snapshot.streams_opened,
                snapshot.streams_finished,
                snapshot.streams_cancelled,
                snapshot.protocol_acks,
            )
        }

        fn json(&self) -> String {
            let snapshot = self.metrics.snapshot();
            format!(
                "{{\"streams_opened\":{},\"streams_finished\":{},\"streams_cancelled\":{},\"protocol_acks\":{}}}",
                snapshot.streams_opened,
                snapshot.streams_finished,
                snapshot.streams_cancelled,
                snapshot.protocol_acks,
            )
        }
    }

    #[tokio::test]
    async fn health_routes_skip_the_dispatcher_and_follow_open_stream() {
        let plain = Arc::new(Counting::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = serve_http1(listener, Arc::clone(&plain)).unwrap();
        let addr = server.local_addr();
        expect(addr, "GET", "/healthz", 404, b"").await;
        expect(addr, "GET", "/metrics", 404, b"").await;
        expect(addr, "GET", "/metrics.json", 404, b"").await;
        assert_eq!(plain.calls.load(Ordering::Relaxed), 0);
        server.shutdown().await;

        let metrics = Arc::new(RuntimeMetrics::new());
        let health: Arc<dyn HttpHealthReport> = Arc::new(CounterReport {
            metrics: Arc::clone(&metrics),
        });
        let protocol = Arc::new(Counting::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server =
            serve_http1_with_health(listener, Arc::clone(&protocol), Arc::clone(&health)).unwrap();
        let addr = server.local_addr();

        expect(addr, "GET", "/healthz", 200, b"").await;
        let (status, body) = fetch(addr, "GET", "/metrics").await;
        assert_eq!(status, 200);
        assert_eq!(body, health.prometheus().into_bytes());
        assert_eq!(body, ZERO_PROM.as_bytes());
        let (status, body) = fetch(addr, "GET", "/metrics.json").await;
        assert_eq!(status, 200);
        assert_eq!(body, health.json().into_bytes());
        assert_eq!(body, ZERO_JSON.as_bytes());
        assert_eq!(protocol.calls.load(Ordering::Relaxed), 0);

        expect(addr, "POST", "/healthz", 404, b"").await;
        expect(addr, "POST", "/metrics", 404, b"").await;
        expect(addr, "POST", "/metrics.json", 404, b"").await;
        expect(addr, "PUT", "/metrics", 405, b"").await;
        expect(addr, "GET", "/other", 404, b"").await;
        expect(addr, "GET", PING_PATH, 200, b"pong").await;
        assert_eq!(protocol.calls.load(Ordering::Relaxed), 0);

        let (status, body) = fetch_body(
            addr,
            "POST",
            "/",
            r#"{"jsonrpc":"2.0","method":"echo","id":1}"#,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, br#"{"ok":true}"#);
        assert_eq!(protocol.calls.load(Ordering::Relaxed), 1);

        metrics.open_stream();
        let (status, body) = fetch(addr, "GET", "/metrics").await;
        assert_eq!(status, 200);
        let text = String::from_utf8(body).unwrap();
        assert_eq!(text, health.prometheus());
        assert!(text.contains("json_rpc_runtime_streams_opened 1\n"));
        let (status, body) = fetch(addr, "GET", "/metrics.json").await;
        assert_eq!(status, 200);
        assert_eq!(body, health.json().into_bytes());
        assert_eq!(body, OPENED_JSON.as_bytes());
        assert_eq!(protocol.calls.load(Ordering::Relaxed), 1);
        server.shutdown().await;
    }

    async fn expect(
        addr: std::net::SocketAddr,
        method: &str,
        path: &str,
        status: u16,
        body: &[u8],
    ) {
        let (got_status, got_body) = fetch_body(addr, method, path, "").await;
        assert_eq!(got_status, status, "{method} {path}");
        assert_eq!(got_body, body, "{method} {path}");
    }

    async fn fetch(addr: std::net::SocketAddr, method: &str, path: &str) -> (u16, Vec<u8>) {
        fetch_body(addr, method, path, "").await
    }

    async fn fetch_body(
        addr: std::net::SocketAddr,
        method: &str,
        path: &str,
        body: &str,
    ) -> (u16, Vec<u8>) {
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut received = Vec::new();
        let mut chunk = [0_u8; 2048];
        loop {
            let read = socket.read(&mut chunk).await.unwrap();
            let eof = read == 0;
            if !eof {
                received.extend_from_slice(&chunk[..read]);
            }
            if let Some(parsed) = parse_response(&received, eof) {
                return parsed;
            }
            assert!(!eof, "{method} {path} closed before a complete response");
        }
    }

    fn parse_response(buf: &[u8], eof: bool) -> Option<(u16, Vec<u8>)> {
        let header_end = buf.windows(4).position(|window| window == b"\r\n\r\n")?;
        let headers = std::str::from_utf8(&buf[..header_end]).ok()?;
        let mut lines = headers.split("\r\n");
        let status = lines.next()?.split_whitespace().nth(1)?.parse().ok()?;
        let mut length = None;
        for line in lines {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().ok()?);
            }
        }
        let start = header_end.saturating_add(4);
        match length {
            Some(length) if buf.len() >= start.saturating_add(length) => {
                Some((status, buf[start..start + length].to_vec()))
            }
            Some(_) => None,
            None if eof => Some((status, buf[start..].to_vec())),
            None => None,
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ProbeRefusal {
        Unbound,
        Full,
    }

    struct Probe {
        calls: AtomicUsize,
        state: Mutex<ProbeState>,
    }

    struct ProbeState {
        senders: HashMap<String, mpsc::Sender<Vec<u8>>>,
        binds: usize,
    }

    impl Probe {
        fn new() -> Self {
            Self {
                calls: AtomicUsize::new(0),
                state: Mutex::new(ProbeState {
                    senders: HashMap::new(),
                    binds: 0,
                }),
            }
        }

        fn try_notify(&self, id: &str, document: &[u8]) -> Result<(), ProbeRefusal> {
            let sender = match self.state.lock() {
                Ok(state) => state.senders.get(id).cloned(),
                Err(poison) => poison.into_inner().senders.get(id).cloned(),
            };
            let Some(sender) = sender else {
                return Err(ProbeRefusal::Unbound);
            };
            match sender.try_send(document.to_vec()) {
                Ok(()) => Ok(()),
                Err(mpsc::error::TrySendError::Full(_)) => Err(ProbeRefusal::Full),
                Err(mpsc::error::TrySendError::Closed(_)) => Err(ProbeRefusal::Unbound),
            }
        }

        fn close_sender(&self, id: &str) {
            match self.state.lock() {
                Ok(mut state) => {
                    state.senders.remove(id);
                }
                Err(poison) => {
                    poison.into_inner().senders.remove(id);
                }
            }
        }

        fn binds(&self) -> usize {
            match self.state.lock() {
                Ok(state) => state.binds,
                Err(poison) => poison.into_inner().binds,
            }
        }

        fn ids(&self) -> Vec<String> {
            match self.state.lock() {
                Ok(state) => state.senders.keys().cloned().collect(),
                Err(poison) => poison.into_inner().senders.keys().cloned().collect(),
            }
        }
    }

    impl JsonRpcProtocol for Probe {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Some(Bytes::from_static(b"{\"ok\":true}")) })
        }

        fn bind_notify(&self, context: &TransportContext, sender: mpsc::Sender<Vec<u8>>) {
            match self.state.lock() {
                Ok(mut state) => {
                    state.binds = state.binds.saturating_add(1);
                    state.senders.insert(context.connection_id.clone(), sender);
                }
                Err(poison) => {
                    let mut state = poison.into_inner();
                    state.binds = state.binds.saturating_add(1);
                    state.senders.insert(context.connection_id.clone(), sender);
                }
            }
        }

        fn session_closed(&self, context: &TransportContext) {
            self.close_sender(&context.connection_id);
        }
    }

    impl SessionProtocol for Probe {
        fn on_message<'a>(
            &'a self,
            _input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(None) })
        }
    }

    struct Standing {
        socket: TcpStream,
        raw: Vec<u8>,
        body: Vec<u8>,
        ended: bool,
    }

    const NOTE: &[u8] = br#"{"jsonrpc":"2.0","method":"note","params":{"k":1}}"#;
    const NOTE_LINE: &[u8] = b"{\"jsonrpc\":\"2.0\",\"method\":\"note\",\"params\":{\"k\":1}}\n";

    #[tokio::test]
    async fn notify_get_delivers_a_json_line() {
        let probe = Arc::new(Probe::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = serve_http1(listener, Arc::clone(&probe)).unwrap();
        let mut standing = open_notify(server.local_addr()).await;
        let id = bound_id(&probe).await;
        probe.try_notify(&id, NOTE).unwrap();
        let line = standing.read_line().await;
        assert_eq!(line, NOTE_LINE);
        let terminated = b"{\"b\":2}\n";
        probe.try_notify(&id, terminated).unwrap();
        let second = standing.read_line().await;
        assert_eq!(second, terminated);
        assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
        assert_eq!(probe.binds(), 1);
        drop(standing);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn closed_notify_get_is_unbound() {
        let probe = Arc::new(Probe::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = serve_http1(listener, Arc::clone(&probe)).unwrap();
        let standing = open_notify(server.local_addr()).await;
        let id = bound_id(&probe).await;
        drop(standing);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if probe.try_notify(&id, NOTE).is_err() {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("unbound");
        assert_eq!(probe.try_notify(&id, NOTE), Err(ProbeRefusal::Unbound));
        server.shutdown().await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unread_notify_queue_refuses_the_thirty_third() {
        let probe = Arc::new(Probe::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = serve_http1(listener, Arc::clone(&probe)).unwrap();
        let mut standing = open_notify(server.local_addr()).await;
        let id = bound_id(&probe).await;
        for n in 0..STREAM_BUFFER {
            probe
                .try_notify(&id, format!(r#"{{"n":{n}}}"#).as_bytes())
                .unwrap_or_else(|_| panic!("document {n}"));
        }
        assert_eq!(
            probe.try_notify(&id, br#"{"n":32}"#),
            Err(ProbeRefusal::Full)
        );
        for n in 0..STREAM_BUFFER {
            let line = standing.read_line().await;
            assert_eq!(line, format!("{{\"n\":{n}}}\n").into_bytes());
        }
        probe.try_notify(&id, br#"{"n":32}"#).unwrap();
        let line = standing.read_line().await;
        assert_eq!(line, b"{\"n\":32}\n");
        drop(standing);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn finished_notify_get_binds_again_without_409() {
        let probe = Arc::new(Probe::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = serve_http1(listener, Arc::clone(&probe)).unwrap();
        let mut standing = open_notify(server.local_addr()).await;
        let id = bound_id(&probe).await;
        probe.close_sender(&id);
        standing.read_end().await;
        assert_eq!(probe.try_notify(&id, NOTE), Err(ProbeRefusal::Unbound));
        standing.write_notify_request().await;
        let status = standing.read_headers().await;
        assert_eq!(status, 200);
        let again = bound_id(&probe).await;
        assert_eq!(probe.binds(), 2);
        probe.try_notify(&again, NOTE).unwrap();
        let line = standing.read_line().await;
        assert_eq!(line, NOTE_LINE);
        drop(standing);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn ping_and_post_do_not_bind_notify() {
        let probe = Arc::new(Probe::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = serve_http1(listener, Arc::clone(&probe)).unwrap();
        let addr = server.local_addr();
        expect(addr, "GET", PING_PATH, 200, b"pong").await;
        let (status, body) = fetch_body(
            addr,
            "POST",
            "/",
            r#"{"jsonrpc":"2.0","method":"echo","id":1}"#,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, br#"{"ok":true}"#);
        assert_eq!(probe.binds(), 0);
        assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
        server.shutdown().await;
    }

    struct Echo {
        calls: AtomicUsize,
    }

    impl JsonRpcProtocol for Echo {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let body = Bytes::copy_from_slice(input);
            Box::pin(async move { Some(body) })
        }
    }

    impl SessionProtocol for Echo {
        fn on_message<'a>(
            &'a self,
            _input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            Box::pin(async { Ok(None) })
        }
    }

    #[tokio::test]
    async fn repeated_get_ping_stays_pong_and_post_echo_returns_its_own_body() {
        let protocol = Arc::new(Echo {
            calls: AtomicUsize::new(0),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = serve_http1(listener, Arc::clone(&protocol)).unwrap();
        let addr = server.local_addr();
        expect(addr, "GET", PING_PATH, 200, b"pong").await;
        expect(addr, "GET", PING_PATH, 200, b"pong").await;
        assert_eq!(protocol.calls.load(Ordering::Relaxed), 0);

        let first = r#"{"jsonrpc":"2.0","method":"echo","params":["one"],"id":1}"#;
        let second = r#"{"jsonrpc":"2.0","method":"echo","params":["two"],"id":2}"#;
        assert!(!first.contains("idempotencyKey"));
        assert!(!second.contains("idempotencyKey"));
        assert_ne!(first, second);

        let (status, body) = fetch_body(addr, "POST", "/", first).await;
        assert_eq!(status, 200);
        assert_eq!(body, first.as_bytes());
        let (status, again) = fetch_body(addr, "POST", "/", second).await;
        assert_eq!(status, 200);
        assert_eq!(again, second.as_bytes());
        assert_ne!(again, body);
        assert_eq!(protocol.calls.load(Ordering::Relaxed), 2);
        server.shutdown().await;
    }

    async fn bound_id(probe: &Probe) -> String {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(id) = probe.ids().into_iter().next() {
                    return id;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("notify bound")
    }

    async fn open_notify(addr: std::net::SocketAddr) -> Standing {
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let request = format!(
            "GET {NOTIFY_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n"
        );
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut standing = Standing {
            socket,
            raw: Vec::new(),
            body: Vec::new(),
            ended: false,
        };
        let status = standing.read_headers().await;
        assert_eq!(status, 200);
        standing
    }

    impl Standing {
        async fn write_notify_request(&mut self) {
            let request = format!(
                "GET {NOTIFY_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n"
            );
            self.socket.write_all(request.as_bytes()).await.unwrap();
        }

        async fn read_headers(&mut self) -> u16 {
            self.ended = false;
            let header_end = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let Some(end) = self.raw.windows(4).position(|window| window == b"\r\n\r\n")
                    {
                        return end;
                    }
                    self.read_socket().await;
                }
            })
            .await
            .expect("headers");
            let headers = std::str::from_utf8(&self.raw[..header_end]).unwrap();
            let mut lines = headers.split("\r\n");
            let status = lines
                .next()
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse()
                .unwrap();
            if status == 200 {
                assert!(
                    headers
                        .lines()
                        .any(|line| line.eq_ignore_ascii_case("content-type: application/json"))
                );
            }
            let rest = self.raw.split_off(header_end + 4);
            self.raw = rest;
            self.pull_chunks();
            status
        }

        async fn read_line(&mut self) -> Vec<u8> {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let Some(pos) = self.body.iter().position(|byte| *byte == b'\n') {
                        return self.body.drain(..=pos).collect();
                    }
                    assert!(!self.ended, "standing body ended before a line");
                    self.read_socket().await;
                    self.pull_chunks();
                }
            })
            .await
            .expect("notify line")
        }

        async fn read_end(&mut self) {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if self.ended {
                        return;
                    }
                    self.read_socket().await;
                    self.pull_chunks();
                }
            })
            .await
            .expect("notify end");
        }

        async fn read_socket(&mut self) {
            let mut chunk = [0_u8; 4096];
            let read = self.socket.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "socket closed");
            self.raw.extend_from_slice(&chunk[..read]);
        }

        fn pull_chunks(&mut self) {
            loop {
                let Some(line_end) = self.raw.windows(2).position(|window| window == b"\r\n")
                else {
                    return;
                };
                let hex = std::str::from_utf8(&self.raw[..line_end]).unwrap_or("");
                let hex = hex.split(';').next().unwrap_or("").trim();
                let Ok(size) = usize::from_str_radix(hex, 16) else {
                    return;
                };
                let start = line_end + 2;
                if self.raw.len() < start + size + 2 {
                    return;
                }
                self.body
                    .extend_from_slice(&self.raw[start..start + size]);
                self.raw.drain(..start + size + 2);
                if size == 0 {
                    self.ended = true;
                    return;
                }
            }
        }
    }
}
