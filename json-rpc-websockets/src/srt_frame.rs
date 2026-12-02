//! Message boundary between one libsrt message and the shared byte pump.
//!
//! The pump reads in fixed chunks. A raw JSON document has no delimiter, so
//! the reader inserts a local length that never goes out in `srt_sendmsg`.
//! `ws-srt` already has a `WSU2` length and is copied through unchanged.

use std::{
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_datagram::{SrtRead, SrtWrite};
use json_rpc_tcp::{ConnectionFraming, Decode};
use json_rpc_transport::TransportError;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::prefix::push_prefix;

const CONTROL_PING: &[u8] = b"#json-rpc-control-ping";
const CONTROL_PONG: &[u8] = b"#json-rpc-control-pong";

/// One JSON document per libsrt message. Encode adds no newline.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SrtJsonCodec;

impl ConnectionFraming for SrtJsonCodec {
    fn encode_document(&self, document: &[u8]) -> Result<Vec<u8>, TransportError> {
        if document.len() > MAX_MESSAGE_BYTES {
            return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
        }
        Ok(document.to_vec())
    }

    fn encode_ping(&self) -> Result<Vec<u8>, TransportError> {
        Ok(CONTROL_PING.to_vec())
    }

    fn encode_pong(&self, _payload: &[u8]) -> Result<Vec<u8>, TransportError> {
        Ok(CONTROL_PONG.to_vec())
    }

    fn encode_close(&self) -> Result<Vec<u8>, TransportError> {
        Ok(Vec::new())
    }

    fn decode(&self, buffer: &mut Vec<u8>) -> Result<Decode, TransportError> {
        loop {
            if buffer.len() < 4 {
                return Ok(Decode::Need);
            }
            let len = u32::from_be_bytes(length_prefix(buffer)?) as usize;
            if len > MAX_MESSAGE_BYTES {
                return Err(TransportError::new("frame exceeds MAX_MESSAGE_BYTES"));
            }
            let total = 4 + len;
            if buffer.len() < total {
                return Ok(Decode::Need);
            }
            let rest = buffer.split_off(total);
            let frame = std::mem::replace(buffer, rest);
            let payload = frame[4..].to_vec();
            if payload.is_empty() {
                continue;
            }
            if payload == CONTROL_PING {
                return Ok(Decode::Ping(payload));
            }
            if payload == CONTROL_PONG {
                return Ok(Decode::Pong(payload));
            }
            return Ok(Decode::Document(payload));
        }
    }
}

fn length_prefix(buffer: &[u8]) -> Result<[u8; 4], TransportError> {
    let mut bytes = [0_u8; 4];
    bytes.copy_from_slice(&buffer[..4]);
    Ok(bytes)
}

/// Bytes of one libsrt message, optionally behind a local length.
pub(crate) struct MessageRead {
    inner: SrtRead,
    pending: Vec<u8>,
    pos: usize,
    prefix: bool,
    capture: Option<Arc<Mutex<Vec<u8>>>>,
}

impl MessageRead {
    pub(crate) fn bytes(inner: SrtRead, capture: Option<Arc<Mutex<Vec<u8>>>>) -> Self {
        Self::new(inner, false, capture)
    }

    pub(crate) fn prefixed(inner: SrtRead, capture: Option<Arc<Mutex<Vec<u8>>>>) -> Self {
        Self::new(inner, true, capture)
    }

    fn new(inner: SrtRead, prefix: bool, capture: Option<Arc<Mutex<Vec<u8>>>>) -> Self {
        Self {
            inner,
            pending: Vec::new(),
            pos: 0,
            prefix,
            capture,
        }
    }

    fn take_message(&mut self, message: Vec<u8>) -> io::Result<()> {
        if let Some(capture) = &self.capture {
            push_prefix(capture, &message);
        }
        self.pending.clear();
        self.pos = 0;
        if self.prefix {
            let len = u32::try_from(message.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "SRT message exceeds u32")
            })?;
            self.pending.extend_from_slice(&len.to_be_bytes());
        }
        self.pending.extend_from_slice(&message);
        Ok(())
    }
}

impl AsyncRead for MessageRead {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.pos >= this.pending.len() {
            match this.inner.poll_message(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(None)) => return Poll::Ready(Ok(())),
                Poll::Ready(Ok(Some(message))) => {
                    if let Err(error) = this.take_message(message) {
                        return Poll::Ready(Err(error));
                    }
                }
            }
        }
        let rest = &this.pending[this.pos..];
        let n = rest.len().min(buf.remaining());
        buf.put_slice(&rest[..n]);
        this.pos += n;
        Poll::Ready(Ok(()))
    }
}

/// One `poll_write` buffer is one libsrt message.
pub(crate) struct MessageWrite {
    inner: SrtWrite,
}

impl MessageWrite {
    pub(crate) fn new(inner: SrtWrite) -> Self {
        Self { inner }
    }
}

impl AsyncWrite for MessageWrite {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        match self.get_mut().inner.poll_message(cx, buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => Poll::Ready(Ok(buf.len())),
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
