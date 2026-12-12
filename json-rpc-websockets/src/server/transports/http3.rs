//! `ws-http3` listener. HTTP/3 extended CONNECT, then RFC 6455.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Buf, Bytes};
use h3::ext::Protocol;
use http::{HeaderValue, Method, Request, Response, StatusCode, header};
use json_rpc_tcp::{LineCodec, drive_framed};
use json_rpc_transport::{
    CancellationToken, JsonRpcProtocol, SessionProtocol, SessionSet, TransportContext,
    spawn_session,
};
use json_rpc_quic::{Endpoint, VarInt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    task::JoinHandle,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{handshake::derive_accept_key, protocol::Role},
};

use crate::rfc6455::{attach_tungstenite, ws_config};
use crate::server::RunningWs;

const DUPLEX_BUFFER: usize = 64 * 1024;
const COPY_BUFFER: usize = 16 * 1024;
const H3_NO_ERROR: u32 = 0x100;

type H3Send = h3::server::RequestStream<json_rpc_quic::H3SendStream<Bytes>, Bytes>;
type H3Recv = h3::server::RequestStream<json_rpc_quic::H3RecvStream, Bytes>;

/// A running `ws-http3` listener.
pub struct RunningWsHttp3 {
    inner: RunningWs,
}

impl RunningWsHttp3 {
    /// Address the endpoint is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    /// Stop accepting and wait until the endpoint is idle.
    pub async fn shutdown(self) {
        self.inner.shutdown().await;
    }

    /// How long [`Self::shutdown`] waits before it aborts open sessions.
    pub fn set_shutdown_deadline(&mut self, deadline: std::time::Duration) {
        self.inner.set_shutdown_deadline(deadline);
    }
}

/// Accept WebSocket sessions over HTTP/3 until [`RunningWsHttp3::shutdown`].
///
/// `endpoint` was built with [`json_rpc_quic::apply_quic_profile`] and ALPN
/// `h3`. The listener advertises extended CONNECT and accepts
/// `:protocol = websocket`. A non-WebSocket request gets status 501. A bad
/// `Sec-WebSocket-*` pair gets status 400. After 200, JSON rides an RFC 6455
/// frame. This does not serve unary HTTP/3 POST.
///
/// # Errors
///
/// Returns the socket error when the endpoint has no local address.
pub fn serve_ws_http3<P>(endpoint: Endpoint, protocol: Arc<P>) -> std::io::Result<RunningWsHttp3>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let local_addr = endpoint.local_addr()?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_http3(endpoint, protocol, task_stop, task_sessions).await;
    });
    Ok(RunningWsHttp3 {
        inner: RunningWs::start(local_addr, stop, task, sessions),
    })
}

async fn accept_http3<P>(
    endpoint: Endpoint,
    protocol: Arc<P>,
    stop: CancellationToken,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let ids = Arc::new(AtomicU64::new(1));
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
        let ids = Arc::clone(&ids);
        let task_sessions = sessions.clone();
        tasks.push(spawn_session(&sessions, async move {
            if let Ok(connecting) = incoming.accept()
                && let Ok(connection) = connecting.await
            {
                serve_connection(connection, protocol, stop, ids, task_sessions).await;
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    endpoint.close(VarInt::from_u32(H3_NO_ERROR), b"server shutdown");
    endpoint.wait_idle().await;
}

async fn serve_connection<P>(
    connection: json_rpc_quic::Connection,
    protocol: Arc<P>,
    stop: CancellationToken,
    ids: Arc<AtomicU64>,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let mut builder = h3::server::builder();
    builder.enable_extended_connect(true);
    let mut h3 = match builder
        .build::<_, Bytes>(json_rpc_quic::H3Connection::new(connection.clone()))
        .await
    {
        Ok(session) => session,
        Err(_) => return,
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
        let stop = stop.clone();
        let id = ids.fetch_add(1, Ordering::Relaxed);
        tasks.push(spawn_session(&sessions, async move {
            handle_request(resolver, protocol, stop, id).await;
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    drop(h3);
    connection.close(VarInt::from_u32(H3_NO_ERROR), b"");
}

async fn handle_request<P>(
    resolver: h3::server::RequestResolver<json_rpc_quic::H3Connection, Bytes>,
    protocol: Arc<P>,
    stop: CancellationToken,
    id: u64,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let Ok((request, mut stream)) = resolver.resolve_request().await else {
        return;
    };
    if !is_websocket(&request) {
        let _ = send_status(&mut stream, StatusCode::NOT_IMPLEMENTED).await;
        return;
    }
    let Some(accept) = websocket_accept(request.headers()) else {
        let _ = send_status(&mut stream, StatusCode::BAD_REQUEST).await;
        return;
    };
    let Ok(response) = Response::builder()
        .status(StatusCode::OK)
        .header(header::SEC_WEBSOCKET_ACCEPT, accept)
        .body(())
    else {
        return;
    };
    if stream.send_response(response).await.is_err() {
        return;
    }
    let (send_stream, recv_stream) = stream.split();
    let (ws_io, bridge_io) = tokio::io::duplex(DUPLEX_BUFFER);
    let (send_task, recv_task) = spawn_bridge(bridge_io, send_stream, recv_stream);
    let socket = WebSocketStream::from_raw_socket(ws_io, Role::Server, Some(ws_config())).await;
    let (read, write) = attach_tungstenite(socket);
    let context = TransportContext {
        transport: "ws-http3".to_owned(),
        connection_id: format!("ws-http3-{id}"),
    };
    drive_framed(read, write, LineCodec, protocol, context, stop).await;
    send_task.abort();
    recv_task.abort();
}

fn is_websocket(request: &Request<()>) -> bool {
    request.method() == Method::CONNECT
        && request
            .extensions()
            .get::<Protocol>()
            .is_some_and(|protocol| protocol.as_str() == "websocket")
}

fn websocket_accept(headers: &http::HeaderMap) -> Option<HeaderValue> {
    let version = headers.get(header::SEC_WEBSOCKET_VERSION)?;
    if version.as_bytes() != b"13" {
        return None;
    }
    let key = headers.get(header::SEC_WEBSOCKET_KEY)?.as_bytes();
    if STANDARD.decode(key).ok()?.len() != 16 {
        return None;
    }
    HeaderValue::from_str(&derive_accept_key(key)).ok()
}

async fn send_status<S>(
    stream: &mut h3::server::RequestStream<S, Bytes>,
    status: StatusCode,
) -> Result<(), ()>
where
    S: h3::quic::SendStream<Bytes>,
{
    let response = Response::builder()
        .status(status)
        .body(())
        .map_err(|_| ())?;
    stream.send_response(response).await.map_err(|_| ())?;
    stream.finish().await.map_err(|_| ())?;
    Ok(())
}

fn spawn_bridge(
    bridge: DuplexStream,
    mut send_stream: H3Send,
    mut recv_stream: H3Recv,
) -> (JoinHandle<()>, JoinHandle<()>) {
    let (mut reader, mut writer) = tokio::io::split(bridge);
    let outgoing = tokio::spawn(async move {
        let mut buffer = [0_u8; COPY_BUFFER];
        loop {
            let count = match reader.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(count) => count,
            };
            if send_stream
                .send_data(Bytes::copy_from_slice(&buffer[..count]))
                .await
                .is_err()
            {
                break;
            }
        }
        let _ = send_stream.finish().await;
    });
    let incoming = tokio::spawn(async move {
        while let Ok(Some(mut data)) = recv_stream.recv_data().await {
            let bytes = data.copy_to_bytes(data.remaining());
            if writer.write_all(&bytes).await.is_err() {
                break;
            }
        }
        let _ = writer.shutdown().await;
    });
    (outgoing, incoming)
}
