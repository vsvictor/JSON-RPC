//! HTTP/3 POST. One request stream per call. The QUIC connection stays open.
//!
//! `send` reads exactly one response. A stream call is read with
//! [`json_rpc_transport::LineFraming`] because the request asks for a stream.
//! The next call uses the same QUIC connection. Extended CONNECT is off.
//! `ws-http3` is a different listener.

use std::{future::poll_fn, net::SocketAddr};

use bytes::{Buf, Bytes};
use http::{Method, Request, StatusCode, header};
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, TransportError,
};
use tokio::sync::Mutex;

use crate::http_json::{request_is_stream, take_lines};

const PING_PATH: &str = "/.well-known/json-rpc/ping";

type H3Sender = h3::client::SendRequest<crate::h3_engine::OpenStreams, Bytes>;

/// One HTTP/3 connection built on a caller-supplied Quinn endpoint.
pub struct Http3ClientTransport {
    sender: Mutex<H3Sender>,
    driver: tokio::task::JoinHandle<h3::error::ConnectionError>,
    server_name: String,
    _endpoint: crate::engine::Endpoint,
    _connection: crate::engine::Connection,
}

impl Http3ClientTransport {
    /// Open one HTTP/3 connection. `endpoint` uses ALPN [`crate::H3_ALPN`] and
    /// was built with [`crate::apply_quic_profile`] and [`crate::engine::Endpoint::new`].
    ///
    /// # Errors
    ///
    /// Returns the QUIC handshake error or the HTTP/3 session error.
    pub async fn connect(
        endpoint: &crate::engine::Endpoint,
        address: SocketAddr,
        server_name: &str,
    ) -> Result<Self, TransportError> {
        let endpoint = endpoint.clone();
        let connection = endpoint
            .connect(address, server_name)
            .map_err(failed)?
            .await
            .map_err(failed)?;
        let (mut driver, sender) = h3::client::builder()
            .build::<_, _, Bytes>(crate::h3_engine::Connection::new(connection.clone()))
            .await
            .map_err(failed)?;
        let driver = tokio::spawn(async move { poll_fn(|cx| driver.poll_close(cx)).await });
        Ok(Self {
            sender: Mutex::new(sender),
            driver,
            server_name: server_name.to_owned(),
            _endpoint: endpoint,
            _connection: connection,
        })
    }

    /// `GET /.well-known/json-rpc/ping` on its own request stream.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the status is not 200 or the body is not
    /// `pong`.
    pub async fn ping(&self) -> Result<(), TransportError> {
        let response = self.exchange(Method::GET, PING_PATH, Bytes::new()).await?;
        if response.status != StatusCode::OK {
            return Err(status_error(response.status));
        }
        if response.body.as_ref() != b"pong" {
            return Err(TransportError::new("HTTP/3 ping body"));
        }
        Ok(())
    }

    async fn exchange(
        &self,
        method: Method,
        path: &str,
        message: Bytes,
    ) -> Result<HttpResponse, TransportError> {
        let request = Request::builder()
            .method(method)
            .uri(request_uri(&self.server_name, path))
            .header(header::CONTENT_TYPE, "application/json")
            .body(())
            .map_err(failed)?;
        let mut stream = {
            let mut sender = self.sender.lock().await;
            sender.send_request(request).await.map_err(failed)?
        };
        if !message.is_empty() {
            stream.send_data(message).await.map_err(failed)?;
        }
        stream.finish().await.map_err(failed)?;
        let response = stream.recv_response().await.map_err(failed)?;
        let status = response.status();
        let body = read_limited(&mut stream).await?;
        Ok(HttpResponse { status, body })
    }
}

struct HttpResponse {
    status: StatusCode,
    body: Bytes,
}

impl RpcClientTransport for Http3ClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        Box::pin(async move {
            if message.len() > MAX_MESSAGE_BYTES {
                return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
            }
            let response = self.exchange(Method::POST, "/", message).await?;
            if response.status == StatusCode::NO_CONTENT {
                return Ok(None);
            }
            if response.status.is_success() {
                return Ok(Some(response.body));
            }
            Err(status_error(response.status))
        })
    }

    fn message_flow(&self) -> MessageFlow {
        MessageFlow::OrderedDuplex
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
            let (tx, rx) = tokio::sync::mpsc::channel(buffer.max(1));
            if request_is_stream(&message) {
                let mut stream = self.start_request(Method::POST, "/", message).await?;
                tokio::spawn(async move {
                    if let Err(error) = push_lines(&mut stream, tx.clone()).await {
                        let _ = tx.send(Err(error)).await;
                    }
                });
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

    fn supports_transport_ping(&self) -> bool {
        true
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        Box::pin(async move { self.ping().await })
    }
}

impl Http3ClientTransport {
    async fn start_request(
        &self,
        method: Method,
        path: &str,
        message: Bytes,
    ) -> Result<h3::client::RequestStream<crate::h3_engine::BidiStream<Bytes>, Bytes>, TransportError> {
        let request = Request::builder()
            .method(method)
            .uri(request_uri(&self.server_name, path))
            .header(header::CONTENT_TYPE, "application/json")
            .body(())
            .map_err(failed)?;
        let mut stream = {
            let mut sender = self.sender.lock().await;
            sender.send_request(request).await.map_err(failed)?
        };
        if !message.is_empty() {
            stream.send_data(message).await.map_err(failed)?;
        }
        stream.finish().await.map_err(failed)?;
        Ok(stream)
    }
}

async fn push_lines(
    stream: &mut h3::client::RequestStream<crate::h3_engine::BidiStream<Bytes>, Bytes>,
    tx: tokio::sync::mpsc::Sender<Result<Bytes, TransportError>>,
) -> Result<(), TransportError> {
    let response = stream.recv_response().await.map_err(failed)?;
    let status = response.status();
    if status == StatusCode::NO_CONTENT {
        return Ok(());
    }
    if !status.is_success() {
        let _ = read_limited(stream).await;
        return Err(status_error(status));
    }
    let mut buffer = Vec::new();
    loop {
        match stream.recv_data().await {
            Ok(Some(mut chunk)) => {
                let bytes = chunk.copy_to_bytes(chunk.remaining());
                buffer.extend_from_slice(&bytes);
                if forward_lines(&mut buffer, &tx).await.is_err() {
                    drain_stream(stream).await?;
                    return Ok(());
                }
                if buffer.len() > MAX_MESSAGE_BYTES {
                    return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
                }
            }
            Ok(None) => {
                if !buffer.is_empty() {
                    let _ = tx.send(Ok(Bytes::from(buffer))).await;
                }
                return Ok(());
            }
            Err(error) => return Err(failed(error)),
        }
    }
}

async fn forward_lines(
    buffer: &mut Vec<u8>,
    tx: &tokio::sync::mpsc::Sender<Result<Bytes, TransportError>>,
) -> Result<(), ()> {
    for line in take_lines(buffer) {
        if line.len() > MAX_MESSAGE_BYTES {
            let _ = tx
                .send(Err(TransportError::new(
                    "document exceeds MAX_MESSAGE_BYTES",
                )))
                .await;
            return Err(());
        }
        if tx.send(Ok(line)).await.is_err() {
            return Err(());
        }
    }
    Ok(())
}

async fn drain_stream(
    stream: &mut h3::client::RequestStream<crate::h3_engine::BidiStream<Bytes>, Bytes>,
) -> Result<(), TransportError> {
    loop {
        match stream.recv_data().await {
            Ok(Some(_)) => {}
            Ok(None) => return Ok(()),
            Err(error) => return Err(failed(error)),
        }
    }
}

impl Drop for Http3ClientTransport {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

async fn read_limited(
    stream: &mut h3::client::RequestStream<crate::h3_engine::BidiStream<Bytes>, Bytes>,
) -> Result<Bytes, TransportError> {
    let mut out = Vec::new();
    loop {
        match stream.recv_data().await {
            Ok(Some(mut chunk)) => {
                let bytes = chunk.copy_to_bytes(chunk.remaining());
                if out.len().saturating_add(bytes.len()) > MAX_MESSAGE_BYTES {
                    return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
                }
                out.extend_from_slice(&bytes);
            }
            Ok(None) => return Ok(Bytes::from(out)),
            Err(error) => return Err(failed(error)),
        }
    }
}

fn request_uri(server_name: &str, path: &str) -> String {
    let path = path.trim_start_matches('/');
    if server_name.contains(':') {
        format!("https://[{server_name}]/{path}")
    } else {
        format!("https://{server_name}/{path}")
    }
}

fn status_error(status: StatusCode) -> TransportError {
    TransportError::new(format!("HTTP/3 status {}", status.as_u16()))
}

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}
