//! Plaintext application bytes, captured before QUIC encryption.
//!
//! Each side keeps at most 64 KiB. `ws-quic` records `WSU2` frames. `ws-http3`
//! records the RFC 6455 frames on the extended CONNECT body.

use std::{
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const PREFIX_CAP: usize = 64 * 1024;

/// Shared view of the bytes a session has written and read.
#[derive(Clone)]
pub struct FramePrefix {
    written: Arc<Mutex<Vec<u8>>>,
    read: Arc<Mutex<Vec<u8>>>,
}

impl FramePrefix {
    pub(crate) fn new() -> Self {
        Self {
            written: Arc::new(Mutex::new(Vec::new())),
            read: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub(crate) fn written_buf(&self) -> Arc<Mutex<Vec<u8>>> {
        Arc::clone(&self.written)
    }

    pub(crate) fn read_buf(&self) -> Arc<Mutex<Vec<u8>>> {
        Arc::clone(&self.read)
    }

    /// Bytes this session has written, up to 64 KiB.
    pub fn written(&self) -> Vec<u8> {
        snapshot(&self.written)
    }

    /// Bytes this session has read, up to 64 KiB.
    pub fn read(&self) -> Vec<u8> {
        snapshot(&self.read)
    }
}

pub(crate) fn push_prefix(prefix: &Mutex<Vec<u8>>, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    let mut guard = prefix.lock().unwrap_or_else(|poison| poison.into_inner());
    let room = PREFIX_CAP.saturating_sub(guard.len());
    if room == 0 {
        return;
    }
    let take = room.min(bytes.len());
    guard.extend_from_slice(&bytes[..take]);
}

fn snapshot(prefix: &Mutex<Vec<u8>>) -> Vec<u8> {
    prefix
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone()
}

pub(crate) struct PrefixRead<R> {
    inner: R,
    prefix: Arc<Mutex<Vec<u8>>>,
}

impl<R> PrefixRead<R> {
    pub(crate) fn new(inner: R, prefix: Arc<Mutex<Vec<u8>>>) -> Self {
        Self { inner, prefix }
    }
}

impl<R> AsyncRead for PrefixRead<R>
where
    R: AsyncRead + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let poll = Pin::new(&mut this.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &poll {
            let filled = buf.filled();
            if filled.len() > before {
                push_prefix(&this.prefix, &filled[before..]);
            }
        }
        poll
    }
}

pub(crate) struct PrefixWrite<W> {
    inner: W,
    prefix: Arc<Mutex<Vec<u8>>>,
}

impl<W> PrefixWrite<W> {
    pub(crate) fn new(inner: W, prefix: Arc<Mutex<Vec<u8>>>) -> Self {
        Self { inner, prefix }
    }
}

impl<W> AsyncWrite for PrefixWrite<W>
where
    W: AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &poll
            && *n > 0
        {
            push_prefix(&this.prefix, &buf[..*n]);
        }
        poll
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}
