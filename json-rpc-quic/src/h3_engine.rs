//! HTTP/3 on the in-tree engine. `h3` stays. `h3-quinn` does not.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

use bytes::{Buf, Bytes};
use h3::quic::{self, ConnectionErrorIncoming, StreamErrorIncoming, StreamId, WriteBuf};

use crate::engine::{self, Connection as EngineConnection};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// `h3` connection on one engine connection.
pub struct Connection {
    conn: EngineConnection,
    incoming_bi: Option<BoxFuture<Result<(engine::SendStream, engine::RecvStream), engine::ConnectionError>>>,
    incoming_uni: Option<BoxFuture<Result<engine::RecvStream, engine::ConnectionError>>>,
    opening_bi: Option<BoxFuture<Result<(engine::SendStream, engine::RecvStream), engine::ConnectionError>>>,
    opening_uni: Option<BoxFuture<Result<engine::SendStream, engine::ConnectionError>>>,
}

impl Connection {
    pub fn new(conn: EngineConnection) -> Self {
        Self {
            conn,
            incoming_bi: None,
            incoming_uni: None,
            opening_bi: None,
            opening_uni: None,
        }
    }
}

impl<B> quic::Connection<B> for Connection
where
    B: Buf,
{
    type RecvStream = RecvStream;
    type OpenStreams = OpenStreams;

    fn poll_accept_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, ConnectionErrorIncoming>> {
        if self.incoming_bi.is_none() {
            let conn = self.conn.clone();
            self.incoming_bi = Some(Box::pin(async move { conn.accept_bi().await }));
        }
        let polled = self.incoming_bi.as_mut().unwrap().as_mut().poll(cx);
        match polled {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.incoming_bi = None;
                let (send, recv) = result.map_err(undefined)?;
                Poll::Ready(Ok(BidiStream {
                    send: SendStream::new(send),
                    recv: RecvStream::new(recv),
                }))
            }
        }
    }

    fn poll_accept_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::RecvStream, ConnectionErrorIncoming>> {
        if self.incoming_uni.is_none() {
            let conn = self.conn.clone();
            self.incoming_uni = Some(Box::pin(async move { conn.accept_uni().await }));
        }
        let polled = self.incoming_uni.as_mut().unwrap().as_mut().poll(cx);
        match polled {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.incoming_uni = None;
                Poll::Ready(Ok(RecvStream::new(result.map_err(undefined)?)))
            }
        }
    }

    fn opener(&self) -> Self::OpenStreams {
        OpenStreams {
            conn: self.conn.clone(),
            opening_bi: Mutex::new(None),
            opening_uni: Mutex::new(None),
        }
    }
}

impl<B> quic::OpenStreams<B> for Connection
where
    B: Buf,
{
    type SendStream = SendStream<B>;
    type BidiStream = BidiStream<B>;

    fn poll_open_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
        if self.opening_bi.is_none() {
            let conn = self.conn.clone();
            self.opening_bi = Some(Box::pin(async move { conn.open_bi().await }));
        }
        let polled = self.opening_bi.as_mut().unwrap().as_mut().poll(cx);
        match polled {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.opening_bi = None;
                let (send, recv) = result.map_err(stream_from_connection)?;
                Poll::Ready(Ok(BidiStream {
                    send: SendStream::new(send),
                    recv: RecvStream::new(recv),
                }))
            }
        }
    }

    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
        if self.opening_uni.is_none() {
            let conn = self.conn.clone();
            self.opening_uni = Some(Box::pin(async move { conn.open_uni().await }));
        }
        let polled = self.opening_uni.as_mut().unwrap().as_mut().poll(cx);
        match polled {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.opening_uni = None;
                Poll::Ready(Ok(SendStream::new(result.map_err(stream_from_connection)?)))
            }
        }
    }

    fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
        close_connection(&self.conn, code, reason);
    }
}

/// Opens streams on a cloned connection.
///
/// An in-flight open is `Send` and not `Sync`. The mutex is taken only for
/// one poll and is not held across `.await`. Clone does not copy it.
pub struct OpenStreams {
    conn: EngineConnection,
    opening_bi: Mutex<
        Option<BoxFuture<Result<(engine::SendStream, engine::RecvStream), engine::ConnectionError>>>,
    >,
    opening_uni: Mutex<Option<BoxFuture<Result<engine::SendStream, engine::ConnectionError>>>>,
}

impl Clone for OpenStreams {
    fn clone(&self) -> Self {
        Self {
            conn: self.conn.clone(),
            opening_bi: Mutex::new(None),
            opening_uni: Mutex::new(None),
        }
    }
}

fn lock_slot<T>(slot: &Mutex<Option<BoxFuture<T>>>) -> MutexGuard<'_, Option<BoxFuture<T>>> {
    match slot.lock() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    }
}

impl<B> quic::OpenStreams<B> for OpenStreams
where
    B: Buf,
{
    type SendStream = SendStream<B>;
    type BidiStream = BidiStream<B>;

    fn poll_open_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
        let mut slot = lock_slot(&self.opening_bi);
        if slot.is_none() {
            let conn = self.conn.clone();
            *slot = Some(Box::pin(async move { conn.open_bi().await }));
        }
        let polled = slot.as_mut().unwrap().as_mut().poll(cx);
        match polled {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                *slot = None;
                drop(slot);
                let (send, recv) = result.map_err(stream_from_connection)?;
                Poll::Ready(Ok(BidiStream {
                    send: SendStream::new(send),
                    recv: RecvStream::new(recv),
                }))
            }
        }
    }

    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
        let mut slot = lock_slot(&self.opening_uni);
        if slot.is_none() {
            let conn = self.conn.clone();
            *slot = Some(Box::pin(async move { conn.open_uni().await }));
        }
        let polled = slot.as_mut().unwrap().as_mut().poll(cx);
        match polled {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                *slot = None;
                drop(slot);
                Poll::Ready(Ok(SendStream::new(result.map_err(stream_from_connection)?)))
            }
        }
    }

    fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
        close_connection(&self.conn, code, reason);
    }
}

pub struct BidiStream<B> {
    send: SendStream<B>,
    recv: RecvStream,
}

impl<B> quic::BidiStream<B> for BidiStream<B>
where
    B: Buf,
{
    type SendStream = SendStream<B>;
    type RecvStream = RecvStream;

    fn split(self) -> (Self::SendStream, Self::RecvStream) {
        (self.send, self.recv)
    }
}

impl<B: Buf> quic::RecvStream for BidiStream<B> {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>> {
        self.recv.poll_data(cx)
    }

    fn stop_sending(&mut self, error_code: u64) {
        self.recv.stop_sending(error_code);
    }

    fn recv_id(&self) -> StreamId {
        self.recv.recv_id()
    }
}

impl<B> quic::SendStream<B> for BidiStream<B>
where
    B: Buf,
{
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.send.poll_ready(cx)
    }

    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.send.poll_finish(cx)
    }

    fn reset(&mut self, reset_code: u64) {
        self.send.reset(reset_code);
    }

    fn send_data<D: Into<WriteBuf<B>>>(&mut self, data: D) -> Result<(), StreamErrorIncoming> {
        self.send.send_data(data)
    }

    fn send_id(&self) -> StreamId {
        self.send.send_id()
    }
}

impl<B> quic::SendStreamUnframed<B> for BidiStream<B>
where
    B: Buf,
{
    fn poll_send<D: Buf>(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut D,
    ) -> Poll<Result<usize, StreamErrorIncoming>> {
        self.send.poll_send(cx, buf)
    }
}

impl<B: Buf> quic::Is0rtt for BidiStream<B> {
    fn is_0rtt(&self) -> bool {
        false
    }
}

pub struct RecvStream {
    stream: engine::RecvStream,
    id: StreamId,
}

impl RecvStream {
    fn new(stream: engine::RecvStream) -> Self {
        let id = stream_id(stream.id());
        Self { stream, id }
    }
}

impl quic::RecvStream for RecvStream {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>> {
        self.stream.poll_receive(cx).map_err(unknown)
    }

    fn stop_sending(&mut self, error_code: u64) {
        let code = u32::try_from(error_code).unwrap_or(u32::MAX);
        let _ = self.stream.stop(engine::VarInt::from_u32(code));
    }

    fn recv_id(&self) -> StreamId {
        self.id
    }
}

impl quic::Is0rtt for RecvStream {
    fn is_0rtt(&self) -> bool {
        false
    }
}

pub struct SendStream<B> {
    stream: engine::SendStream,
    writing: Option<Bytes>,
    id: StreamId,
    _buf: std::marker::PhantomData<B>,
}

impl<B> SendStream<B>
where
    B: Buf,
{
    fn new(stream: engine::SendStream) -> Self {
        let id = stream_id(stream.id());
        Self {
            stream,
            writing: None,
            id,
            _buf: std::marker::PhantomData,
        }
    }
}

impl<B> quic::SendStream<B> for SendStream<B>
where
    B: Buf,
{
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        if let Some(mut data) = self.writing.take() {
            if !data.is_empty() {
                match self.stream.poll_send(&mut data, cx) {
                    Poll::Pending => {
                        self.writing = Some(data);
                        return Poll::Pending;
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(unknown(error))),
                    Poll::Ready(Ok(())) => {}
                }
            }
        }
        Poll::Ready(Ok(()))
    }

    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        std::task::ready!(self.poll_ready(cx))?;
        Poll::Ready(self.stream.finish().map_err(unknown))
    }

    fn reset(&mut self, reset_code: u64) {
        let code = u32::try_from(reset_code).unwrap_or(u32::MAX);
        let _ = self.stream.reset(engine::VarInt::from_u32(code));
    }

    fn send_data<D: Into<WriteBuf<B>>>(&mut self, data: D) -> Result<(), StreamErrorIncoming> {
        if self.writing.is_some() {
            return Err(StreamErrorIncoming::ConnectionErrorIncoming {
                connection_error: ConnectionErrorIncoming::InternalError(
                    "internal error in the http stack".to_string(),
                ),
            });
        }
        self.writing = Some(copy_buf(&mut data.into()));
        Ok(())
    }

    fn send_id(&self) -> StreamId {
        self.id
    }
}

impl<B> quic::SendStreamUnframed<B> for SendStream<B>
where
    B: Buf,
{
    fn poll_send<D: Buf>(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut D,
    ) -> Poll<Result<usize, StreamErrorIncoming>> {
        if self.writing.is_some() {
            return Poll::Ready(Err(StreamErrorIncoming::ConnectionErrorIncoming {
                connection_error: ConnectionErrorIncoming::InternalError(
                    "internal error in the http stack".to_string(),
                ),
            }));
        }
        let chunk = buf.chunk();
        if chunk.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let mut data = Bytes::copy_from_slice(chunk);
        let count = data.len();
        match self.stream.poll_send(&mut data, cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => {
                buf.advance(count);
                Poll::Ready(Ok(count))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(unknown(error))),
        }
    }
}

fn copy_buf(buf: &mut impl Buf) -> Bytes {
    let mut out = Vec::with_capacity(buf.remaining());
    while buf.has_remaining() {
        let chunk = buf.chunk();
        let count = chunk.len();
        out.extend_from_slice(chunk);
        buf.advance(count);
    }
    Bytes::from(out)
}

fn stream_id(id: u64) -> StreamId {
    StreamId::try_from(id).unwrap_or_else(|_| {
        StreamId::try_from(0).expect("stream id")
    })
}

fn close_connection(conn: &EngineConnection, code: h3::error::Code, reason: &[u8]) {
    let value = u32::try_from(code.value()).unwrap_or(u32::MAX);
    conn.close(engine::VarInt::from_u32(value), reason);
}

fn undefined(error: engine::ConnectionError) -> ConnectionErrorIncoming {
    ConnectionErrorIncoming::Undefined(Arc::new(error))
}

fn stream_from_connection(error: engine::ConnectionError) -> StreamErrorIncoming {
    StreamErrorIncoming::ConnectionErrorIncoming {
        connection_error: undefined(error),
    }
}

fn unknown(error: impl std::error::Error + Send + Sync + 'static) -> StreamErrorIncoming {
    StreamErrorIncoming::Unknown(Box::new(error))
}
