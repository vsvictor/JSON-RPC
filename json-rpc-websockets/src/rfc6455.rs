//! RFC 6455 byte seam for `ws-http1` and `ws-tls`.
//!
//! `tokio-tungstenite` and `axum` perform the handshake. This module moves
//! bytes after that. One text or binary message is one JSON document.
//! [`json_rpc_tcp::LineCodec`] still splits documents inside the pump, so
//! the newline stays off the WebSocket payload: the writer strips it and the
//! reader puts it back.

use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Bytes;
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::{STREAM_BUFFER, TransportError};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc::{self, OwnedPermit, Receiver, Sender, error::SendError},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{self, protocol::WebSocketConfig},
};

/// Tungstenite limits shared by the client and the TLS server.
pub(crate) fn ws_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_MESSAGE_BYTES))
        .write_buffer_size(0)
}

pub(crate) fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}

#[derive(Debug, PartialEq, Eq)]
enum Incoming {
    Data(Vec<u8>),
    Ignore,
    Close,
}

fn document_from_payload(payload: &[u8]) -> Incoming {
    if payload.len() > MAX_MESSAGE_BYTES {
        return Incoming::Close;
    }
    let mut line = payload.to_vec();
    if !line.ends_with(b"\n") && line.len() < MAX_MESSAGE_BYTES {
        line.push(b'\n');
    }
    Incoming::Data(line)
}

fn classify_tungstenite(message: tungstenite::Message) -> Incoming {
    match message {
        tungstenite::Message::Text(text) => document_from_payload(text.as_str().as_bytes()),
        tungstenite::Message::Binary(bytes) => document_from_payload(bytes.as_ref()),
        tungstenite::Message::Ping(_) | tungstenite::Message::Pong(_) => Incoming::Ignore,
        tungstenite::Message::Close(_) | tungstenite::Message::Frame(_) => Incoming::Close,
    }
}

fn tungstenite_outbound(payload: Vec<u8>) -> tungstenite::Message {
    match String::from_utf8(payload) {
        Ok(text) => tungstenite::Message::Text(text.into()),
        Err(error) => tungstenite::Message::Binary(Bytes::from(error.into_bytes())),
    }
}

fn classify_axum(message: axum::extract::ws::Message) -> Incoming {
    match message {
        axum::extract::ws::Message::Text(text) => document_from_payload(text.as_str().as_bytes()),
        axum::extract::ws::Message::Binary(bytes) => document_from_payload(bytes.as_ref()),
        axum::extract::ws::Message::Ping(_) | axum::extract::ws::Message::Pong(_) => {
            Incoming::Ignore
        }
        axum::extract::ws::Message::Close(_) => Incoming::Close,
    }
}

fn axum_outbound(payload: Vec<u8>) -> axum::extract::ws::Message {
    match String::from_utf8(payload) {
        Ok(text) => axum::extract::ws::Message::text(text),
        Err(error) => axum::extract::ws::Message::binary(error.into_bytes()),
    }
}

pub(crate) fn attach_tungstenite<S>(socket: WebSocketStream<S>) -> (WsByteRead, WsByteWrite)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    attach(socket, classify_tungstenite, tungstenite_outbound)
}

pub(crate) fn attach_axum(socket: axum::extract::ws::WebSocket) -> (WsByteRead, WsByteWrite) {
    attach(socket, classify_axum, axum_outbound)
}

fn attach<S, M, E>(
    socket: S,
    classify: fn(M) -> Incoming,
    outbound: fn(Vec<u8>) -> M,
) -> (WsByteRead, WsByteWrite)
where
    S: Stream<Item = Result<M, E>> + Sink<M, Error = E> + Unpin + Send + 'static,
    M: Send + 'static,
    E: Send + 'static,
{
    let (to_reader, reader_rx) = mpsc::channel(STREAM_BUFFER);
    let (writer_tx, writer_rx) = mpsc::channel(STREAM_BUFFER);
    tokio::spawn(async move {
        pump(socket, to_reader, writer_rx, classify, outbound).await;
    });
    (
        WsByteRead {
            rx: reader_rx,
            buf: Vec::new(),
            pos: 0,
        },
        WsByteWrite {
            tx: writer_tx,
            accum: Vec::new(),
            staged: 0,
            holding: false,
            pending: None,
        },
    )
}

async fn pump<S, M, E>(
    mut socket: S,
    to_reader: Sender<Vec<u8>>,
    mut cmds: Receiver<Vec<u8>>,
    classify: fn(M) -> Incoming,
    outbound: fn(Vec<u8>) -> M,
) where
    S: Stream<Item = Result<M, E>> + Sink<M, Error = E> + Unpin,
    M: Send,
{
    loop {
        tokio::select! {
            cmd = cmds.recv() => {
                match cmd {
                    Some(payload) => {
                        if socket.send(outbound(payload)).await.is_err() {
                            break;
                        }
                    }
                    None => {
                        let _ = socket.close().await;
                        break;
                    }
                }
            }
            incoming = socket.next() => {
                match incoming {
                    Some(Ok(message)) => match classify(message) {
                        Incoming::Data(line) => {
                            if to_reader.send(line).await.is_err() {
                                break;
                            }
                        }
                        Incoming::Ignore => {}
                        Incoming::Close => {
                            let _ = socket.flush().await;
                            break;
                        }
                    },
                    Some(Err(_)) | None => break,
                }
            }
        }
    }
}

pub(crate) struct WsByteRead {
    rx: Receiver<Vec<u8>>,
    buf: Vec<u8>,
    pos: usize,
}

pub(crate) struct WsByteWrite {
    tx: Sender<Vec<u8>>,
    accum: Vec<u8>,
    staged: usize,
    holding: bool,
    pending: Option<PendingSend>,
}

type Reserve = Pin<Box<dyn Future<Output = Result<OwnedPermit<Vec<u8>>, SendError<()>>> + Send>>;

struct PendingSend {
    line: Vec<u8>,
    wait: Reserve,
}

impl AsyncRead for WsByteRead {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.pos >= this.buf.len() {
            match this.rx.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Ready(Some(chunk)) => {
                    this.buf = chunk;
                    this.pos = 0;
                }
            }
        }
        let available = &this.buf[this.pos..];
        let n = available.len().min(out.remaining());
        if n == 0 {
            return Poll::Ready(Ok(()));
        }
        out.put_slice(&available[..n]);
        this.pos += n;
        if this.pos >= this.buf.len() {
            this.buf.clear();
            this.pos = 0;
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for WsByteWrite {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        loop {
            match poll_permit(this, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {}
            }
            match take_ready_line(&mut this.accum) {
                Ok(Some(line)) => {
                    arm_reserve(this, line);
                    continue;
                }
                Ok(None) => {}
                Err(error) => return Poll::Ready(Err(error)),
            }
            if this.holding {
                let n = this.staged;
                this.staged = 0;
                this.holding = false;
                if n > buf.len() {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "write retry was shorter than the accepted buffer",
                    )));
                }
                return Poll::Ready(Ok(n));
            }
            if this.accum.len().saturating_add(buf.len()) > MAX_MESSAGE_BYTES {
                return Poll::Ready(Err(too_big()));
            }
            this.accum.extend_from_slice(buf);
            this.holding = true;
            this.staged = buf.len();
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            match poll_permit(this, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {}
            }
            match take_ready_line(&mut this.accum) {
                Ok(Some(line)) => arm_reserve(this, line),
                Ok(None) => return Poll::Ready(Ok(())),
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            match poll_permit(this, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {}
            }
            match take_ready_line(&mut this.accum) {
                Ok(Some(line)) => {
                    arm_reserve(this, line);
                    continue;
                }
                Ok(None) => {}
                Err(error) => return Poll::Ready(Err(error)),
            }
            match take_tail(&mut this.accum) {
                Ok(Some(line)) => {
                    arm_reserve(this, line);
                    continue;
                }
                Ok(None) => {
                    this.holding = false;
                    this.staged = 0;
                    return Poll::Ready(Ok(()));
                }
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }
}

fn poll_permit(this: &mut WsByteWrite, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    let Some(pending) = this.pending.as_mut() else {
        return Poll::Ready(Ok(()));
    };
    let polled = pending.wait.as_mut().poll(cx);
    match polled {
        Poll::Pending => Poll::Pending,
        Poll::Ready(result) => {
            let pending = this.pending.take();
            match (result, pending) {
                (Ok(permit), Some(pending)) => {
                    permit.send(pending.line);
                    Poll::Ready(Ok(()))
                }
                _ => Poll::Ready(Err(broken())),
            }
        }
    }
}

fn arm_reserve(this: &mut WsByteWrite, line: Vec<u8>) {
    let tx = this.tx.clone();
    this.pending = Some(PendingSend {
        line,
        wait: Box::pin(async move { tx.reserve_owned().await }),
    });
}

fn take_ready_line(buffer: &mut Vec<u8>) -> io::Result<Option<Vec<u8>>> {
    loop {
        let Some(pos) = buffer.iter().position(|byte| *byte == b'\n') else {
            return Ok(None);
        };
        let mut rest = buffer.split_off(pos + 1);
        std::mem::swap(buffer, &mut rest);
        while matches!(rest.last(), Some(b'\n' | b'\r')) {
            rest.pop();
        }
        if rest.is_empty() {
            continue;
        }
        if rest.len() > MAX_MESSAGE_BYTES {
            return Err(too_big());
        }
        return Ok(Some(rest));
    }
}

fn take_tail(buffer: &mut Vec<u8>) -> io::Result<Option<Vec<u8>>> {
    if buffer.is_empty() {
        return Ok(None);
    }
    let mut line = std::mem::take(buffer);
    while matches!(line.last(), Some(b'\n' | b'\r')) {
        line.pop();
    }
    if line.is_empty() {
        return Ok(None);
    }
    if line.len() > MAX_MESSAGE_BYTES {
        return Err(too_big());
    }
    Ok(Some(line))
}

fn too_big() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "document exceeds MAX_MESSAGE_BYTES",
    )
}

fn broken() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "connection closed")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::{
        WebSocketStream,
        tungstenite::{Message, protocol::Role},
    };

    use super::*;

    #[test]
    fn lines_drop_the_delimiter_and_a_bare_payload_gains_one() {
        let mut buffer = b"\n{\"a\":1}\r\n{\"b\":2}".to_vec();
        assert_eq!(
            take_ready_line(&mut buffer).unwrap().unwrap(),
            br#"{"a":1}"#.to_vec()
        );
        assert!(take_ready_line(&mut buffer).unwrap().is_none());
        assert_eq!(buffer, br#"{"b":2}"#);
        assert_eq!(
            document_from_payload(br#"{"a":1}"#),
            Incoming::Data(b"{\"a\":1}\n".to_vec())
        );
        assert_eq!(
            document_from_payload(b"{\"a\":1}\n"),
            Incoming::Data(b"{\"a\":1}\n".to_vec())
        );
    }

    #[tokio::test]
    async fn one_message_is_one_document_with_or_without_a_newline() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (client_io, server_io) = tokio::io::duplex(16 * 1024);
            let client =
                WebSocketStream::from_raw_socket(client_io, Role::Client, Some(ws_config())).await;
            let mut server =
                WebSocketStream::from_raw_socket(server_io, Role::Server, Some(ws_config())).await;
            let (mut read, mut write) = attach_tungstenite(client);

            server
                .send(Message::Text("{\"a\":1}".into()))
                .await
                .unwrap();
            assert_eq!(read_line(&mut read).await, b"{\"a\":1}\n");

            write.write_all(b"{\"b\":2}\n").await.unwrap();
            match next_data(&mut server).await {
                Message::Text(text) => assert_eq!(text.as_str(), "{\"b\":2}"),
                other => panic!("expected a text frame, got {other:?}"),
            }

            write.write_all(b"#json-rpc-control-ping\n").await.unwrap();
            match next_data(&mut server).await {
                Message::Text(text) => assert_eq!(text.as_str(), "#json-rpc-control-ping"),
                other => panic!("expected the control line, got {other:?}"),
            }

            write.write_all(&[0xff, 0xfe, b'\n']).await.unwrap();
            match next_data(&mut server).await {
                Message::Binary(bytes) => assert_eq!(&bytes[..], &[0xff, 0xfe]),
                other => panic!("expected a binary frame, got {other:?}"),
            }
        })
        .await
        .expect("adapter round trip");
    }

    async fn read_line(read: &mut WsByteRead) -> Vec<u8> {
        let mut out = Vec::new();
        let mut buf = [0_u8; 8];
        while !out.contains(&b'\n') {
            let n = read.read(&mut buf).await.unwrap();
            assert!(n > 0, "peer closed before the newline");
            out.extend_from_slice(&buf[..n]);
        }
        out
    }

    async fn next_data(server: &mut WebSocketStream<tokio::io::DuplexStream>) -> Message {
        loop {
            match server.next().await.unwrap().unwrap() {
                Message::Ping(_) | Message::Pong(_) => {}
                message => return message,
            }
        }
    }
}
