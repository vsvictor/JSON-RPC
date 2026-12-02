//! HTTP/1.1. One keep-alive connection, one `POST /` per call.
//!
//! `send` reads exactly one response. `204` is an empty transport response.
//! The connection mutex is released before the body is read. A stream call
//! is read with [`json_rpc_transport::LineFraming`] because the request
//! asks for a stream. The next call uses the same keep-alive connection.

use std::net::SocketAddr;

use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, TransportError,
};
use tokio::{net::TcpStream, sync::Mutex};

use crate::http_json::{request_is_stream, take_lines};

const PING_PATH: &str = "/.well-known/json-rpc/ping";

type Exchange = hyper::client::conn::http1::SendRequest<Full<Bytes>>;

/// One keep-alive HTTP/1.1 connection.
pub struct Http1ClientTransport {
    sender: Mutex<Exchange>,
    host: String,
}

impl Http1ClientTransport {
    /// Open one keep-alive connection and complete the HTTP/1 handshake.
    ///
    /// # Errors
    ///
    /// Returns the TCP connect error or the HTTP/1 handshake error.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        let stream = TcpStream::connect(address).await.map_err(failed)?;
        let io = TokioIo::new(stream);
        let (sender, connection) = hyper::client::conn::http1::handshake::<_, Full<Bytes>>(io)
            .await
            .map_err(failed)?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(Self {
            sender: Mutex::new(sender),
            host: address.to_string(),
        })
    }

    /// `GET /.well-known/json-rpc/ping`. Accepts only the body `pong`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the status is not 200 or the body is not
    /// `pong`.
    pub async fn ping(&self) -> Result<(), TransportError> {
        let response = self
            .round_trip(Method::GET, PING_PATH, Bytes::new())
            .await?;
        if response.status != StatusCode::OK {
            return Err(status_error(response.status));
        }
        if response.body.as_ref() != b"pong" {
            return Err(TransportError::new("HTTP/1.1 ping body"));
        }
        Ok(())
    }

    async fn round_trip(
        &self,
        method: Method,
        path: &str,
        message: Bytes,
    ) -> Result<HttpResponse, TransportError> {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, &self.host)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(message))
            .map_err(failed)?;
        let mut response = {
            let mut sender = self.sender.lock().await;
            sender.ready().await.map_err(failed)?;
            sender.send_request(request).await.map_err(failed)?
        };
        let status = response.status();
        let body = read_limited(response.body_mut()).await?;
        Ok(HttpResponse { status, body })
    }
}

struct HttpResponse {
    status: StatusCode,
    body: Bytes,
}

impl RpcClientTransport for Http1ClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        Box::pin(async move {
            if message.len() > MAX_MESSAGE_BYTES {
                return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
            }
            let response = self.round_trip(Method::POST, "/", message).await?;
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
                let body = self.begin_stream(message).await?;
                tokio::spawn(async move {
                    if let Err(error) = push_lines(body, tx.clone()).await {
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

impl Http1ClientTransport {
    async fn begin_stream(&self, message: Bytes) -> Result<Incoming, TransportError> {
        let request = Request::builder()
            .method(Method::POST)
            .uri("/")
            .header(header::HOST, &self.host)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(message))
            .map_err(failed)?;
        let mut response = {
            let mut sender = self.sender.lock().await;
            sender.ready().await.map_err(failed)?;
            sender.send_request(request).await.map_err(failed)?
        };
        let status = response.status();
        if status == StatusCode::NO_CONTENT {
            return Ok(response.into_body());
        }
        if !status.is_success() {
            let _ = read_limited(response.body_mut()).await;
            return Err(status_error(status));
        }
        Ok(response.into_body())
    }
}

async fn push_lines(
    mut body: Incoming,
    tx: tokio::sync::mpsc::Sender<Result<Bytes, TransportError>>,
) -> Result<(), TransportError> {
    let mut buffer = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(failed)?;
        let Some(data) = frame.data_ref() else {
            continue;
        };
        buffer.extend_from_slice(data);
        if forward_lines(&mut buffer, &tx).await.is_err() {
            drain_body(&mut body).await?;
            return Ok(());
        }
        if buffer.len() > MAX_MESSAGE_BYTES {
            return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
        }
    }
    if !buffer.is_empty() {
        let _ = tx.send(Ok(Bytes::from(buffer))).await;
    }
    Ok(())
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

async fn drain_body(body: &mut Incoming) -> Result<(), TransportError> {
    while let Some(frame) = body.frame().await {
        frame.map_err(failed)?;
    }
    Ok(())
}

async fn read_limited(body: &mut Incoming) -> Result<Bytes, TransportError> {
    let mut out = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(failed)?;
        let Some(data) = frame.data_ref() else {
            continue;
        };
        if out.len().saturating_add(data.len()) > MAX_MESSAGE_BYTES {
            return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
        }
        out.extend_from_slice(data);
    }
    Ok(Bytes::from(out))
}

fn status_error(status: StatusCode) -> TransportError {
    TransportError::new(format!("HTTP/1.1 status {}", status.as_u16()))
}

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}
