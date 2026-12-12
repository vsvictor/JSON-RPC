//! `ws-http3`: RFC 6455 after an HTTP/3 extended CONNECT.
//!
//! `h3` completes the CONNECT handshake. The WebSocket bytes then ride that
//! request body. JSON sits in an RFC 6455 frame. This is not an HTTP POST.

use std::{future::poll_fn, net::SocketAddr};

use bytes::{Buf, Bytes};
use h3::ext::Protocol;
use http::{Method, Request, StatusCode, header};
use json_rpc_tcp::{FramedClient, LineCodec};
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    task::JoinHandle,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        handshake::{client::generate_key, derive_accept_key},
        protocol::Role,
    },
};

use crate::prefix::{FramePrefix, push_prefix};
use crate::rfc6455::{self, attach_tungstenite};

const DUPLEX_BUFFER: usize = 64 * 1024;
const COPY_BUFFER: usize = 16 * 1024;

type H3Sender = h3::client::SendRequest<json_rpc_quic::H3OpenStreams, Bytes>;
type H3Driver = JoinHandle<h3::error::ConnectionError>;

/// One `ws-http3` session.
pub struct WsHttp3ClientTransport {
    inner: FramedClient<LineCodec>,
    frames: FramePrefix,
    sender: Option<H3Sender>,
    driver: Option<H3Driver>,
    bridges: Vec<JoinHandle<()>>,
    _endpoint: json_rpc_quic::Endpoint,
    _connection: json_rpc_quic::Connection,
}

impl WsHttp3ClientTransport {
    /// Extended CONNECT to `https://{server_name}/`, then RFC 6455.
    ///
    /// `endpoint` uses ALPN `h3`. The CONNECT stream stays open for later
    /// WebSocket frames.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the QUIC handshake, the HTTP/3 session, or the
    /// WebSocket accept check fails.
    pub async fn connect(
        endpoint: &json_rpc_quic::Endpoint,
        address: SocketAddr,
        server_name: &str,
    ) -> Result<Self, TransportError> {
        let endpoint = endpoint.clone();
        let connection = endpoint
            .connect(address, server_name)
            .map_err(failed)?
            .await
            .map_err(failed)?;
        let (mut driver, mut sender) = h3::client::builder()
            .enable_extended_connect(true)
            .build(json_rpc_quic::H3Connection::new(connection.clone()))
            .await
            .map_err(failed)?;
        let driver = tokio::spawn(async move { poll_fn(|cx| driver.poll_close(cx)).await });

        let key = generate_key();
        let mut request = Request::builder()
            .method(Method::CONNECT)
            .uri(request_uri(server_name))
            .header(header::SEC_WEBSOCKET_VERSION, "13")
            .header(header::SEC_WEBSOCKET_KEY, &key)
            .body(())
            .map_err(failed)?;
        request.extensions_mut().insert(Protocol::WEBSOCKET);
        let stream = sender.send_request(request).await.map_err(failed)?;
        let (mut send_stream, mut recv_stream) = stream.split();
        let response = recv_stream.recv_response().await.map_err(failed)?;
        let expected = derive_accept_key(key.as_bytes());
        if response.status() != StatusCode::OK
            || response
                .headers()
                .get(header::SEC_WEBSOCKET_ACCEPT)
                .map(|value| value.as_bytes())
                != Some(expected.as_bytes())
        {
            return Err(TransportError::new("HTTP/3 WebSocket handshake failed"));
        }

        let frames = FramePrefix::new();
        let (websocket_io, bridge_io) = tokio::io::duplex(DUPLEX_BUFFER);
        let (mut bridge_read, mut bridge_write) = tokio::io::split(bridge_io);
        let written = frames.written_buf();
        let read = frames.read_buf();
        let outgoing = tokio::spawn(async move {
            let mut buffer = [0_u8; COPY_BUFFER];
            loop {
                let count = match bridge_read.read(&mut buffer).await {
                    Ok(0) | Err(_) => break,
                    Ok(count) => count,
                };
                push_prefix(&written, &buffer[..count]);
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
                push_prefix(&read, &bytes);
                if bridge_write.write_all(&bytes).await.is_err() {
                    break;
                }
            }
            let _ = bridge_write.shutdown().await;
        });

        let socket = WebSocketStream::from_raw_socket(
            websocket_io,
            Role::Client,
            Some(rfc6455::ws_config()),
        )
        .await;
        let (read, write) = attach_tungstenite(socket);
        Ok(Self {
            inner: FramedClient::spawn(read, write, LineCodec),
            frames,
            sender: Some(sender),
            driver: Some(driver),
            bridges: vec![outgoing, incoming],
            _endpoint: endpoint,
            _connection: connection,
        })
    }

    /// RFC 6455 bytes on the CONNECT body, before QUIC encryption.
    pub fn frame_prefix(&self) -> FramePrefix {
        self.frames.clone()
    }
}

impl RpcClientTransport for WsHttp3ClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        self.inner.send(message)
    }

    fn message_flow(&self) -> MessageFlow {
        self.inner.message_flow()
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        self.inner.set_session_observer(observer);
    }

    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        self.inner.open_exchange(message, cancel, buffer)
    }

    fn supports_transport_ping(&self) -> bool {
        self.inner.supports_transport_ping()
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.transport_ping()
    }

    fn restore<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.restore()
    }

    fn supports_reconnect(&self) -> bool {
        self.inner.supports_reconnect()
    }

    fn reconnect<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.reconnect()
    }

    fn close<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.close()
    }
}

impl Drop for WsHttp3ClientTransport {
    fn drop(&mut self) {
        if let Some(driver) = self.driver.take() {
            driver.abort();
        }
        for bridge in &self.bridges {
            bridge.abort();
        }
        self.sender.take();
    }
}

fn request_uri(server_name: &str) -> String {
    if server_name.contains(':') {
        format!("https://[{server_name}]/")
    } else {
        format!("https://{server_name}/")
    }
}

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}
