//! Stream registration and the session frame pump.
//!
//! The handler sees [`StreamSink`]. Frames are written by this module, through
//! [`Egress`] when the transport provided one.

use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

use json_rpc_transport::{CancellationToken, Egress, EgressClosed, STREAM_BUFFER};

use crate::{
    Dialect, IdGuard, Message, Registered, RegistrationError, RpcError, RpcId, RpcServer, Scope,
    StreamOption, TransportContext, WireKind, asks_for_stream, decode_message, lock, lookup_method,
    params_value, reject_name, stream_unsupported, success_bytes, trim_ascii, with_reason, write,
};

pub(crate) type StreamFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub(crate) type StreamHandler = Arc<dyn Fn(Value, StreamSink) -> StreamFuture + Send + Sync>;

/// Cancels one accepted stream. The session map holds this value.
pub(crate) struct StreamControl {
    pub(crate) cancel: CancellationToken,
}

struct Shared {
    phase: Mutex<Phase>,
    tx: mpsc::Sender<Bytes>,
    cancel: CancellationToken,
    dialect: Dialect,
    id: RpcId,
    max_chunks: u64,
}

enum Phase {
    Pending,
    Accepted { chunks: u64 },
    Closed,
}

/// Handle passed to a [`RpcServer::register_stream`] handler.
///
/// No frame leaves until [`Self::accept`]. The dispatcher owns [`Egress`].
pub struct StreamSink {
    inner: Arc<Shared>,
}

/// Accepted stream. [`Self::finish`] and [`Self::fail`] consume it.
pub struct StreamOut {
    inner: Arc<Shared>,
}

impl RpcServer {
    /// Registers a stream method. The handler returns `()` and emits frames
    /// through [`StreamSink`].
    ///
    /// # Errors
    ///
    /// [`RegistrationError::ReservedMethod`] when `name` starts with `rpc.`.
    /// [`RegistrationError::DuplicateMethod`] when `name` is already present.
    pub fn register_stream<F, Fut>(
        &self,
        name: impl Into<String>,
        handler: F,
    ) -> Result<(), RegistrationError>
    where
        F: Fn(Value, StreamSink) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let name = name.into();
        let mut methods = write(&self.state.methods);
        reject_name(&name, &methods)?;
        methods.insert(
            name,
            Registered::Stream(Arc::new(move |params, sink| {
                Box::pin(handler(params, sink))
            })),
        );
        Ok(())
    }

    pub(crate) async fn on_session(
        &self,
        input: &[u8],
        egress: &Egress,
        context: &TransportContext,
    ) -> Result<Option<Bytes>, EgressClosed> {
        let scope = self.scope_for(context);
        let input = trim_ascii(input);
        match stream_call(self, input, &scope) {
            Probe::NotStream => {}
            Probe::Failed(bytes) => return Ok(Some(Bytes::from(bytes))),
            Probe::Call(call) => {
                if let Some(target) = call.abort {
                    self.cancel_call(&scope, &json!({ "id": target }));
                    return Ok(Some(Bytes::from(success_bytes(
                        call.dialect,
                        &call.id,
                        Value::Null,
                    ))));
                }
                return self.serve_stream(call, egress, &scope).await;
            }
        }
        let permit = match self.admit_event_subscription(input, &scope) {
            SubscriptionAdmit::Refused(bytes) => return Ok(Some(Bytes::from(bytes))),
            SubscriptionAdmit::Admitted(permit) => Some(permit),
            SubscriptionAdmit::NotSubscription => None,
        };
        let result = self
            .forward_unary(input, egress, scope, Some(context.connection_id.clone()))
            .await;
        drop(permit);
        result
    }

    async fn forward_unary(
        &self,
        input: &[u8],
        egress: &Egress,
        scope: Scope,
        cache_id: Option<String>,
    ) -> Result<Option<Bytes>, EgressClosed> {
        if input.first() != Some(&b'{') {
            return Ok(self.dispatch(input, scope, cache_id).await.map(Bytes::from));
        }
        let (tx, mut rx) = mpsc::channel(STREAM_BUFFER);
        let dispatch = self.dispatch_object(input, &scope, Some(tx), cache_id);
        tokio::pin!(dispatch);
        let mut incoming = true;
        loop {
            tokio::select! {
                biased;
                _ = egress.cancellation().cancelled() => {
                    return Ok(None);
                }
                frame = rx.recv(), if incoming => {
                    match frame {
                        Some(frame) => egress.send(frame).await?,
                        None => incoming = false,
                    }
                }
                result = &mut dispatch => {
                    while let Ok(frame) = rx.try_recv() {
                        egress.send(frame).await?;
                    }
                    return Ok(result.map(Bytes::from));
                }
            }
        }
    }

    async fn serve_stream(
        &self,
        call: StreamCall,
        egress: &Egress,
        scope: &Scope,
    ) -> Result<Option<Bytes>, EgressClosed> {
        let StreamCall {
            dialect,
            method,
            params,
            id,
            abort: _,
        } = call;
        let Some(slot) = self.begin_id(scope, &id) else {
            return Ok(Some(Bytes::from(self.failure_bytes(
                dialect,
                &id,
                with_reason(RpcError::invalid_request(), "duplicate_id"),
            ))));
        };
        let guard = IdGuard {
            server: self.clone(),
            slot,
            id: id.clone(),
        };
        let Some(Registered::Stream(handler)) = lookup_method(&self.state.methods, &method) else {
            drop(guard);
            return Ok(Some(Bytes::from(self.failure_bytes(
                dialect,
                &id,
                stream_unsupported(dialect),
            ))));
        };
        if !self.reserve_stream() {
            drop(guard);
            return Ok(Some(Bytes::from(self.failure_bytes(
                dialect,
                &id,
                RpcError::for_dialect(dialect, WireKind::RateLimited),
            ))));
        }
        let permit = StreamPermit {
            server: self.clone(),
        };
        let Some(_request_permit) = self.permit().await else {
            drop(permit);
            drop(guard);
            return Ok(Some(Bytes::from(self.failure_bytes(
                dialect,
                &id,
                RpcError::internal_error(),
            ))));
        };
        let (tx, mut rx) = mpsc::channel(STREAM_BUFFER);
        let shared = Arc::new(Shared {
            phase: Mutex::new(Phase::Pending),
            tx,
            cancel: CancellationToken::new(),
            dialect,
            id: id.clone(),
            max_chunks: self.state.limits.max_stream_chunks as u64,
        });
        let control = Arc::new(StreamControl {
            cancel: shared.cancel.clone(),
        });
        self.insert_stream(scope, &id, Arc::clone(&control));
        let sink = StreamSink {
            inner: Arc::clone(&shared),
        };
        let _call = self.track_call();
        let task = handler(params, sink);
        tokio::pin!(task);
        let mut pending_cancel = None;
        let mut transport_done = false;
        loop {
            tokio::select! {
                biased;
                _ = egress.cancellation().cancelled(), if !transport_done => {
                    transport_done = true;
                    shared.cancel.cancel();
                }
                _ = shared.cancel.cancelled() => {
                    if let Some(frame) = Shared::take_cancel_frame(&shared) {
                        match shared.tx.try_send(frame) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(frame)) => {
                                if let Ok(queued) = rx.try_recv() {
                                    egress.send(queued).await?;
                                    let _ = shared.tx.try_send(frame);
                                } else {
                                    pending_cancel = Some(frame);
                                }
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                self.remove_stream(scope, &id);
                                return Err(EgressClosed);
                            }
                        }
                    }
                    break;
                }
                frame = rx.recv() => {
                    match frame {
                        Some(frame) => egress.send(frame).await?,
                        None => break,
                    }
                }
                _ = &mut task => break,
            }
        }
        while let Ok(frame) = rx.try_recv() {
            egress.send(frame).await?;
        }
        if let Some(frame) = pending_cancel {
            egress.send(frame).await?;
        }
        self.remove_stream(scope, &id);
        drop(permit);
        drop(guard);
        Ok(None)
    }

    fn admit_event_subscription(&self, input: &[u8], scope: &Scope) -> SubscriptionAdmit {
        let Some((dialect, id)) = event_subscription(self, input, scope) else {
            return SubscriptionAdmit::NotSubscription;
        };
        if !self.reserve_stream() {
            return SubscriptionAdmit::Refused(self.failure_bytes(
                dialect,
                &id,
                RpcError::for_dialect(dialect, WireKind::RateLimited),
            ));
        }
        SubscriptionAdmit::Admitted(StreamPermit {
            server: self.clone(),
        })
    }

    fn reserve_stream(&self) -> bool {
        let mut count = lock(&self.state.stream_count);
        if *count >= self.state.limits.max_inflight_streams {
            return false;
        }
        *count += 1;
        true
    }

    fn insert_stream(&self, scope: &Scope, id: &RpcId, control: Arc<StreamControl>) {
        let Scope::Session(key) = scope else {
            return;
        };
        if let Some(session) = lock(&self.state.sessions).get_mut(key) {
            session.streams.insert(id.clone(), control);
        }
    }

    fn remove_stream(&self, scope: &Scope, id: &RpcId) {
        let Scope::Session(key) = scope else {
            return;
        };
        if let Some(session) = lock(&self.state.sessions).get_mut(key) {
            session.streams.remove(id);
        }
    }
}

struct StreamPermit {
    server: RpcServer,
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        let mut count = lock(&self.server.state.stream_count);
        *count = count.saturating_sub(1);
    }
}

struct StreamCall {
    dialect: Dialect,
    method: String,
    params: Value,
    id: RpcId,
    abort: Option<RpcId>,
}

enum Probe {
    NotStream,
    Failed(Vec<u8>),
    Call(StreamCall),
}

enum SubscriptionAdmit {
    NotSubscription,
    /// Over `max_inflight_streams`. No outbound queue was opened.
    Refused(Vec<u8>),
    Admitted(StreamPermit),
}

fn event_subscription(server: &RpcServer, input: &[u8], scope: &Scope) -> Option<(Dialect, RpcId)> {
    if input.first() != Some(&b'{') {
        return None;
    }
    let allowed = server.allowed_for(scope);
    let Ok(Message::Request(request)) = decode_message(input, allowed) else {
        return None;
    };
    let method = request.method.as_deref()?;
    if !method.starts_with("events.") {
        return None;
    }
    let id = request.id.clone().unwrap_or(RpcId::Null);
    Some((request.dialect, id))
}

fn stream_call(server: &RpcServer, input: &[u8], scope: &Scope) -> Probe {
    if input.first() != Some(&b'{') {
        return Probe::NotStream;
    }
    let allowed = server.allowed_for(scope);
    let Ok(Message::Request(request)) = decode_message(input, allowed) else {
        return Probe::NotStream;
    };
    if !asks_for_stream(request.options()) {
        return Probe::NotStream;
    }
    let id = request.id.clone().unwrap_or(RpcId::Null);
    if request.options().idempotency_key().is_some() {
        return Probe::Failed(server.failure_bytes(
            request.dialect,
            &id,
            with_reason(RpcError::invalid_params(), "idempotency_stream"),
        ));
    }
    let abort = match request.options().stream() {
        StreamOption::Abort(target) => Some(target.clone()),
        _ => None,
    };
    if abort.is_none() && request.method.is_none() {
        return Probe::Failed(server.failure_bytes(
            request.dialect,
            &id,
            RpcError::invalid_request(),
        ));
    }
    let params = match params_value(request.params.as_ref()) {
        Ok(params) => params,
        Err(error) => {
            return Probe::Failed(server.failure_bytes(request.dialect, &id, error));
        }
    };
    Probe::Call(StreamCall {
        dialect: request.dialect,
        method: request.method.as_deref().unwrap_or("").to_owned(),
        params,
        id,
        abort,
    })
}

impl StreamSink {
    /// Accepts the stream. Frames may leave after this returns.
    ///
    /// # Errors
    ///
    /// `-32603` with `data.reason = "stream_state"` when the sink is not pending.
    pub async fn accept(&self) -> Result<StreamOut, RpcError> {
        let mut phase = lock_phase(&self.inner.phase);
        match *phase {
            Phase::Pending => {
                *phase = Phase::Accepted { chunks: 0 };
                drop(phase);
                Ok(StreamOut {
                    inner: Arc::clone(&self.inner),
                })
            }
            Phase::Accepted { .. } | Phase::Closed => Err(stream_state(self.inner.dialect)),
        }
    }

    /// Rejects a stream that has not been accepted and sends one error frame.
    ///
    /// A second close returns `Ok(())`.
    ///
    /// # Errors
    ///
    /// `-32603` with `data.reason = "stream_state"` when the sink was accepted.
    /// [`WireKind::ConnectionFailure`] when the frame queue is gone.
    pub async fn reject(self, error: RpcError) -> Result<(), RpcError> {
        {
            let mut phase = lock_phase(&self.inner.phase);
            match *phase {
                Phase::Closed => return Ok(()),
                Phase::Accepted { .. } => return Err(stream_state(self.inner.dialect)),
                Phase::Pending => *phase = Phase::Closed,
            }
        }
        let frame = end_error(&self.inner, 0, &error);
        self.inner.send_frame(frame).await
    }
}

impl StreamOut {
    /// Sends one data frame. `seq` starts at 0 on dialect `"4.0"`.
    ///
    /// # Errors
    ///
    /// `-32603` with `data.reason = "stream_state"` when the stream is not accepted.
    /// `-32013` when the chunk cap is already reached.
    /// [`RpcError::internal_error`] when the next `seq` would overflow.
    /// [`WireKind::ConnectionFailure`] when the frame queue is gone.
    pub async fn chunk(&self, data: Value) -> Result<(), RpcError> {
        match prepare_chunk(&self.inner, &data)? {
            Prepared::Frame(frame) => self.inner.send_frame(frame).await,
            Prepared::Terminal(error, frame) => {
                self.inner.send_frame(frame).await?;
                Err(error)
            }
        }
    }

    /// Sends one protocol ack with an empty body. The stream stays open.
    ///
    /// The ack is a JSON field. It does not consume a data `seq`, so the next
    /// `"4.0"` chunk is still `seq` 0.
    ///
    /// # Errors
    ///
    /// [`WireKind::ConnectionFailure`] when the frame queue is gone.
    pub async fn ack(&self) -> Result<(), RpcError> {
        let frame = crate::ack_frame(self.inner.dialect, &self.inner.id, None);
        self.inner.send_frame(Bytes::from(frame)).await
    }

    /// Terminal success. `seq` equals the number of data frames.
    ///
    /// A second close returns `Ok(())`.
    ///
    /// # Errors
    ///
    /// [`WireKind::ConnectionFailure`] when the frame queue is gone.
    pub async fn finish(self, result: Value) -> Result<(), RpcError> {
        let frame = {
            let mut phase = lock_phase(&self.inner.phase);
            match *phase {
                Phase::Closed => return Ok(()),
                Phase::Pending => return Err(stream_state(self.inner.dialect)),
                Phase::Accepted { chunks } => {
                    *phase = Phase::Closed;
                    end_result(&self.inner, chunks, &result)
                }
            }
        };
        self.inner.send_frame(frame).await
    }

    /// Terminal failure. `seq` equals the number of data frames.
    ///
    /// A second close returns `Ok(())`.
    ///
    /// # Errors
    ///
    /// [`WireKind::ConnectionFailure`] when the frame queue is gone.
    pub async fn fail(self, error: RpcError) -> Result<(), RpcError> {
        let frame = {
            let mut phase = lock_phase(&self.inner.phase);
            match *phase {
                Phase::Closed => return Ok(()),
                Phase::Pending => return Err(stream_state(self.inner.dialect)),
                Phase::Accepted { chunks } => {
                    *phase = Phase::Closed;
                    end_error(&self.inner, chunks, &error)
                }
            }
        };
        self.inner.send_frame(frame).await
    }

    /// Token owned by the server session.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.inner.cancel
    }
}

impl Shared {
    fn take_cancel_frame(shared: &Self) -> Option<Bytes> {
        let mut phase = lock_phase(&shared.phase);
        match *phase {
            Phase::Accepted { chunks } => {
                *phase = Phase::Closed;
                let error = RpcError::for_dialect(shared.dialect, WireKind::Cancelled);
                Some(end_error(shared, chunks, &error))
            }
            Phase::Pending => {
                *phase = Phase::Closed;
                None
            }
            Phase::Closed => None,
        }
    }

    async fn send_frame(&self, frame: Bytes) -> Result<(), RpcError> {
        self.tx
            .send(frame)
            .await
            .map_err(|_| RpcError::for_dialect(self.dialect, WireKind::ConnectionFailure))
    }
}

enum Prepared {
    Frame(Bytes),
    Terminal(RpcError, Bytes),
}

fn prepare_chunk(shared: &Shared, data: &Value) -> Result<Prepared, RpcError> {
    let mut phase = lock_phase(&shared.phase);
    let Phase::Accepted { chunks } = *phase else {
        return Err(stream_state(shared.dialect));
    };
    if chunks >= shared.max_chunks {
        *phase = Phase::Closed;
        let error = RpcError::for_dialect(shared.dialect, WireKind::PayloadTooLarge);
        return Ok(Prepared::Terminal(
            error.clone(),
            end_error(shared, chunks, &error),
        ));
    }
    let Some(next) = chunks.checked_add(1) else {
        *phase = Phase::Closed;
        let error = RpcError::internal_error();
        return Ok(Prepared::Terminal(
            error.clone(),
            end_error(shared, chunks, &error),
        ));
    };
    let frame = data_frame(shared, chunks, data);
    *phase = Phase::Accepted { chunks: next };
    Ok(Prepared::Frame(frame))
}

fn stream_state(dialect: Dialect) -> RpcError {
    let _ = dialect;
    with_reason(RpcError::internal_error(), "stream_state")
}

fn lock_phase(phase: &Mutex<Phase>) -> std::sync::MutexGuard<'_, Phase> {
    match phase.lock() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    }
}

fn data_frame(shared: &Shared, seq: u64, data: &Value) -> Bytes {
    let mut stream = Map::new();
    stream.insert("id".to_owned(), id_value(&shared.id));
    if shared.dialect == Dialect::V4 {
        stream.insert("seq".to_owned(), json!(seq));
    }
    stream.insert("data".to_owned(), data.clone());
    Bytes::from(object_bytes(shared.dialect, stream, None, None))
}

fn end_result(shared: &Shared, seq: u64, result: &Value) -> Bytes {
    let stream = stream_object(shared, seq);
    Bytes::from(object_bytes(
        shared.dialect,
        stream,
        Some(result.clone()),
        None,
    ))
}

fn end_error(shared: &Shared, seq: u64, error: &RpcError) -> Bytes {
    let stream = stream_object(shared, seq);
    Bytes::from(object_bytes(
        shared.dialect,
        stream,
        None,
        Some(error_value(shared.dialect, error)),
    ))
}

fn stream_object(shared: &Shared, seq: u64) -> Map<String, Value> {
    let mut stream = Map::new();
    stream.insert("id".to_owned(), id_value(&shared.id));
    if shared.dialect == Dialect::V4 {
        stream.insert("seq".to_owned(), json!(seq));
    }
    stream
}

fn object_bytes(
    dialect: Dialect,
    stream: Map<String, Value>,
    result: Option<Value>,
    error: Option<Value>,
) -> Vec<u8> {
    let mut body = Map::new();
    body.insert(
        "jsonrpc".to_owned(),
        Value::String(dialect.as_str().to_owned()),
    );
    body.insert("stream".to_owned(), Value::Object(stream));
    if let Some(result) = result {
        body.insert("result".to_owned(), result);
    }
    if let Some(error) = error {
        body.insert("error".to_owned(), error);
    }
    match serde_json::to_vec(&Value::Object(body)) {
        Ok(bytes) => bytes,
        Err(_) => {
            br#"{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":null}"#
                .to_vec()
        }
    }
}

fn error_value(dialect: Dialect, error: &RpcError) -> Value {
    let mut body = Map::new();
    body.insert("code".to_owned(), json!(error.code));
    if dialect == Dialect::V3 {
        body.insert("title".to_owned(), Value::String(error.message.clone()));
    }
    body.insert("message".to_owned(), Value::String(error.message.clone()));
    if let Some(data) = &error.data {
        body.insert("data".to_owned(), data.clone());
    }
    Value::Object(body)
}

fn id_value(id: &RpcId) -> Value {
    serde_json::to_value(id).unwrap_or(Value::Null)
}
