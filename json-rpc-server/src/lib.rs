//! JSON-RPC dispatcher.
//!
//! A new connection starts at `"2.0"`. [`RpcServer::new`] offers `"4.0"`
//! through `rpc.negotiate`. [`RpcServer::stay_dialect_2`] clears that offer
//! for a later session. [`RpcServer::enable_dialect_3`] also allows `"3.0"`.
//! [`RpcServer::enable_dialect_4`] sets the `"4.0"` offer again.
//! A session keeps the set it read in [`JsonRpcProtocol::session_opened`].
//! A `"4.0"` message is rejected until that session's negotiate succeeds.

#[cfg(test)]
extern crate self as json_rpc_server;

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    sync::{Semaphore, mpsc},
    task::JoinSet,
};

mod idempotency;
mod observe;
mod plugin;
mod rate;
mod sdp;
mod settings;
mod stream;
mod typed;

pub use idempotency::IdempotencyFileError;
pub use json_rpc_core::*;
pub use json_rpc_macros::{FromSettings, rpc_api};
pub use json_rpc_transport::{
    Egress, EgressClosed, JsonRpcProtocol, ProtocolFuture, ServerLimits, SessionFuture,
    SessionProtocol, TransportContext,
};
pub use plugin::{BoxedPlugin, Maintenance, PluginError, PluginHandle, ServerPlugin};
pub use rate::{RateLimitConfig, RateLimiter};
pub use settings::{FromSettings, Settings, SettingsError};
pub use stream::{StreamOut, StreamSink};
pub use typed::{NonBlank, NonNull, keep_null, parse_params};

/// Compatibility alias for [`ServerLimits`].
pub type TransportLimits = ServerLimits;

/// Errors from [`RpcServer::register`] and [`RpcServer::register_with_ack`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationError {
    /// The name starts with `rpc.`.
    ReservedMethod,
    /// This name is already registered.
    DuplicateMethod,
    /// `document_method` was asked for a name that is not registered.
    UnknownMethod,
}

impl std::fmt::Display for RegistrationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReservedMethod => {
                formatter.write_str("method names beginning with `rpc.` are reserved")
            }
            Self::DuplicateMethod => formatter.write_str("method is already registered"),
            Self::UnknownMethod => formatter.write_str("method or alias target is not registered"),
        }
    }
}

impl std::error::Error for RegistrationError {}

/// Handle passed to a [`RpcServer::register_with_ack`] handler.
///
/// On the unary [`JsonRpcProtocol::handle_message`] path, [`AckSink::send`]
/// fails and the handler may still return `Ok`. On a session path the same
/// call enqueues an `ack` frame and does not finish the call.
#[derive(Clone)]
pub struct AckSink {
    route: Option<AckRoute>,
}

impl std::fmt::Debug for AckSink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AckSink")
            .field("session", &self.route.is_some())
            .finish()
    }
}

#[derive(Clone)]
struct AckRoute {
    tx: mpsc::Sender<Bytes>,
    dialect: Dialect,
    id: RpcId,
}

impl AckSink {
    fn unary() -> Self {
        Self { route: None }
    }

    fn session(tx: mpsc::Sender<Bytes>, dialect: Dialect, id: RpcId) -> Self {
        Self {
            route: Some(AckRoute { tx, dialect, id }),
        }
    }

    /// Sends one protocol ack, or reports that this path cannot carry one.
    ///
    /// # Errors
    ///
    /// `-32005` with `data.reason = "ack_unsupported"` on the unary path.
    /// [`WireKind::ConnectionFailure`] when the session queue is gone.
    pub async fn send(&self, progress: Option<Progress>) -> Result<(), RpcError> {
        let Some(route) = &self.route else {
            return Err(RpcError::new(-32005, "Ack unsupported")
                .with_data(json!({ "reason": "ack_unsupported" })));
        };
        let bytes = ack_frame(route.dialect, &route.id, progress);
        route
            .tx
            .send(Bytes::from(bytes))
            .await
            .map_err(|_| RpcError::for_dialect(route.dialect, WireKind::ConnectionFailure))
    }
}

type HandlerFuture = Pin<Box<dyn Future<Output = Result<Value, RpcError>> + Send>>;
type Handler = Arc<dyn Fn(Value) -> HandlerFuture + Send + Sync>;
type AckHandler = Arc<dyn Fn(Value, AckSink) -> HandlerFuture + Send + Sync>;
type LimitedHandler = Arc<dyn Fn(Value, Dialect) -> HandlerFuture + Send + Sync>;

#[derive(Clone)]
enum Registered {
    Unary(Handler),
    Limited(LimitedHandler),
    Ack(AckHandler),
    Stream(stream::StreamHandler),
}

struct SessionState {
    allowed: DialectSet,
    /// `dialect_4` as it was when the session opened.
    v4: bool,
    /// Result object from the first successful negotiate.
    negotiated: Option<Value>,
    inflight: HashSet<RpcId>,
    /// Stream calls that can still be cancelled.
    streams: HashMap<RpcId, Arc<stream::StreamControl>>,
}

#[derive(Clone)]
struct MethodDocument {
    params_schema: Value,
    example_params: Value,
}

struct CallMetrics {
    active_requests: AtomicU64,
    rpc_calls_total: AtomicU64,
    rpc_errors_total: AtomicU64,
}

impl CallMetrics {
    fn new() -> Self {
        Self {
            active_requests: AtomicU64::new(0),
            rpc_calls_total: AtomicU64::new(0),
            rpc_errors_total: AtomicU64::new(0),
        }
    }

    fn begin(self: &Arc<Self>) -> ActiveCall {
        self.rpc_calls_total.fetch_add(1, Ordering::Relaxed);
        self.active_requests.fetch_add(1, Ordering::Relaxed);
        ActiveCall {
            metrics: Arc::clone(self),
        }
    }

    fn record_error(&self) {
        self.rpc_errors_total.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> ServerMetricsSnapshot {
        ServerMetricsSnapshot {
            active_requests: self.active_requests.load(Ordering::Relaxed),
            rpc_calls_total: self.rpc_calls_total.load(Ordering::Relaxed),
            rpc_errors_total: self.rpc_errors_total.load(Ordering::Relaxed),
        }
    }
}

/// One entered call. Dropped after the handler finishes, including `Err`.
pub(crate) struct ActiveCall {
    metrics: Arc<CallMetrics>,
}

impl Drop for ActiveCall {
    fn drop(&mut self) {
        self.metrics.active_requests.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Call counters for methods the dispatcher entered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ServerMetricsSnapshot {
    /// Handlers that are still running.
    pub active_requests: u64,
    /// Registered methods the dispatcher entered.
    pub rpc_calls_total: u64,
    /// Entered methods that returned `Err`.
    pub rpc_errors_total: u64,
}

struct State {
    methods: RwLock<HashMap<String, Registered>>,
    docs: RwLock<HashMap<String, MethodDocument>>,
    metrics: Arc<CallMetrics>,
    allowed: RwLock<DialectSet>,
    dialect_4: RwLock<bool>,
    sessions: Mutex<HashMap<String, SessionState>>,
    /// Terminal responses for this process. `session_closed` does not drop the map.
    idempotency: Mutex<idempotency::Cache>,
    stateless_inflight: Mutex<HashSet<RpcId>>,
    permits: Arc<Semaphore>,
    connections: Arc<Semaphore>,
    /// Streams that have reserved a slot. The lock is not held across `.await`.
    stream_count: Mutex<usize>,
    limits: ServerLimits,
    /// Raw JSON documents for one live association. Dropped in `session_closed`.
    notify: Mutex<HashMap<String, mpsc::Sender<Vec<u8>>>>,
    opened_hook: Mutex<Option<SessionHook>>,
    closed_hook: Mutex<Option<SessionHook>>,
}

type SessionHook = Arc<dyn Fn(&TransportContext) + Send + Sync>;

/// `try_notify` did not enqueue the document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotifyRefusal {
    /// No sender is bound for this connection.
    Unbound,
    /// The association queue already holds [`json_rpc_transport::STREAM_BUFFER`] documents.
    Full,
}

impl std::fmt::Display for NotifyRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unbound => formatter.write_str("notification has no session"),
            Self::Full => formatter.write_str("notification queue is full"),
        }
    }
}

impl std::error::Error for NotifyRefusal {}

/// Cloneable dispatcher. Handlers see `params` only. The dispatcher removes `options`.
#[derive(Clone)]
pub struct RpcServer {
    state: Arc<State>,
}

impl Default for RpcServer {
    fn default() -> Self {
        Self::new()
    }
}

impl RpcServer {
    /// Server with [`ServerLimits::default`].
    pub fn new() -> Self {
        Self::new_with_limits(ServerLimits::default())
    }

    /// Server with explicit limits.
    ///
    /// # Panics
    ///
    /// Panics when `max_connections` or `max_concurrent_requests` is zero.
    pub fn new_with_limits(limits: ServerLimits) -> Self {
        assert!(
            limits.max_connections > 0 && limits.max_concurrent_requests > 0,
            "server limits must be greater than zero"
        );
        let mut docs = HashMap::new();
        docs.insert("rpc.list_methods".to_owned(), list_methods_document());
        Self {
            state: Arc::new(State {
                methods: RwLock::new(HashMap::new()),
                docs: RwLock::new(docs),
                metrics: Arc::new(CallMetrics::new()),
                allowed: RwLock::new(DialectSet::v2_only()),
                dialect_4: RwLock::new(true),
                sessions: Mutex::new(HashMap::new()),
                idempotency: Mutex::new(idempotency::Cache::new()),
                stateless_inflight: Mutex::new(HashSet::new()),
                permits: Arc::new(Semaphore::new(limits.max_concurrent_requests)),
                connections: Arc::new(Semaphore::new(limits.max_connections)),
                stream_count: Mutex::new(0),
                limits,
                notify: Mutex::new(HashMap::new()),
                opened_hook: Mutex::new(None),
                closed_hook: Mutex::new(None),
            }),
        }
    }

    /// Server with [`ServerLimits::default`] and `Stored` entries read from `path`.
    ///
    /// A missing or empty file in an existing directory is an empty cache and
    /// is not created yet. The parent directory is not created. The environment
    /// is not read. The read holds an advisory lock on a sidecar in the same
    /// directory and releases that lock before this returns.
    ///
    /// # Errors
    ///
    /// [`IdempotencyFileError::Corrupt`] when `version` is not 1, the document
    /// does not decode, or an entry does not decode. [`IdempotencyFileError::Unavailable`]
    /// when the path cannot be read or the sidecar lock is refused. Either error
    /// leaves the target bytes unchanged.
    pub fn with_idempotency_file(
        path: impl AsRef<std::path::Path>,
    ) -> Result<Self, IdempotencyFileError> {
        let cache = idempotency::Cache::load(path.as_ref())?;
        let server = Self::new();
        *lock(&server.state.idempotency) = cache;
        Ok(server)
    }

    /// Empty builder. [`ServerDispatcherBuilder::build`] applies the limits.
    pub fn builder() -> ServerDispatcherBuilder {
        ServerDispatcherBuilder::new()
    }

    /// Limits captured at construction.
    pub fn limits(&self) -> &ServerLimits {
        &self.state.limits
    }

    /// Connection ids that currently have an open session.
    pub fn session_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = lock(&self.state.sessions).keys().cloned().collect();
        ids.sort();
        ids
    }

    /// Runs on `session_opened` and `session_closed`.
    ///
    /// The closed hook runs before the notification sender is dropped, on the
    /// same drop as the session, including an aborted session task.
    pub fn set_session_hooks<O, C>(&self, opened: O, closed: C)
    where
        O: Fn(&TransportContext) + Send + Sync + 'static,
        C: Fn(&TransportContext) + Send + Sync + 'static,
    {
        *lock(&self.state.opened_hook) = Some(Arc::new(opened));
        *lock(&self.state.closed_hook) = Some(Arc::new(closed));
    }

    /// Enqueue one JSON document for `connection_id`. The bytes are not a carrier frame.
    ///
    /// The call does not wait. A missing sender and a full queue both refuse.
    /// Dropping the session drops the sender. There is no second release.
    ///
    /// # Errors
    ///
    /// [`NotifyRefusal::Unbound`] when this connection has no queue.
    /// [`NotifyRefusal::Full`] when the queue already holds 32 documents.
    pub fn try_notify(&self, connection_id: &str, document: &[u8]) -> Result<(), NotifyRefusal> {
        let sender = lock(&self.state.notify).get(connection_id).cloned();
        let Some(sender) = sender else {
            return Err(NotifyRefusal::Unbound);
        };
        match sender.try_send(document.to_vec()) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(NotifyRefusal::Full),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(NotifyRefusal::Unbound),
        }
    }

    /// Dialect and negotiated features of an open session.
    ///
    /// `None` when `connection_id` has no session. Before negotiate, the dialect
    /// is the only dialect the session allows, or `"2.0"` when several are open.
    /// The feature set is empty until negotiate stores one.
    pub fn notification_dialect(&self, connection_id: &str) -> Option<(Dialect, FeatureSet)> {
        let sessions = lock(&self.state.sessions);
        let session = sessions.get(connection_id)?;
        Some(notification_dialect_of(session))
    }

    /// Allows dialect `"3.0"` for new sessions and for calls without a session.
    pub fn enable_dialect_3(&self) -> &Self {
        write(&self.state.allowed).insert(Dialect::V3);
        self
    }

    /// Lets a later `rpc.negotiate` return dialect `"4.0"`.
    ///
    /// [`Self::new`] already sets this flag. An open session keeps the flag it
    /// read in `session_opened`. Messages with `"jsonrpc":"4.0"` stay invalid
    /// until that session's negotiate succeeds.
    pub fn enable_dialect_4(&self) -> &Self {
        *write(&self.state.dialect_4) = true;
        self
    }

    /// Clears the `"4.0"` offer for a later session.
    ///
    /// An open session keeps the flag it read in `session_opened`.
    /// [`Self::enable_dialect_3`] stays set.
    pub fn stay_dialect_2(&self) -> &Self {
        *write(&self.state.dialect_4) = false;
        self
    }

    /// Sorted callable names, including `rpc.list_methods`, `rpc.negotiate`, and `rpc.sdp`.
    pub fn method_names(&self) -> Vec<String> {
        let mut names: Vec<_> = read(&self.state.methods).keys().cloned().collect();
        names.push("rpc.list_methods".to_owned());
        names.push("rpc.negotiate".to_owned());
        names.push("rpc.sdp".to_owned());
        names.sort();
        names
    }

    /// Records a params schema and an example for a name already in [`Self::method_names`].
    ///
    /// A second call for the same name replaces both values.
    ///
    /// # Errors
    ///
    /// [`RegistrationError::UnknownMethod`] when `name` is not registered.
    /// Nothing is stored in that case.
    pub fn document_method(
        &self,
        name: impl Into<String>,
        params_schema: Value,
        example_params: Value,
    ) -> Result<(), RegistrationError> {
        let name = name.into();
        if !self.contains_method(&name) {
            return Err(RegistrationError::UnknownMethod);
        }
        write(&self.state.docs).insert(
            name,
            MethodDocument {
                params_schema,
                example_params,
            },
        );
        Ok(())
    }

    /// One object per [`Self::method_names`] entry, in that order.
    ///
    /// A documented name includes `params_schema` and `example_request`.
    /// An undocumented name has only `name`.
    pub fn method_descriptions(&self) -> Vec<Value> {
        let names = self.method_names();
        let docs = read(&self.state.docs);
        names
            .into_iter()
            .map(|name| describe_method(&name, docs.get(&name)))
            .collect()
    }

    /// Counters for methods this server has entered.
    pub fn metrics(&self) -> ServerMetricsSnapshot {
        self.state.metrics.snapshot()
    }

    pub(crate) fn track_call(&self) -> ActiveCall {
        self.state.metrics.begin()
    }

    /// Registers a unary method. The handler receives `params` and no `options`.
    ///
    /// # Errors
    ///
    /// [`RegistrationError::ReservedMethod`] when `name` starts with `rpc.`.
    /// [`RegistrationError::DuplicateMethod`] when `name` is already present.
    pub fn register<F, Fut>(
        &self,
        name: impl Into<String>,
        handler: F,
    ) -> Result<(), RegistrationError>
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
    {
        let name = name.into();
        let mut methods = write(&self.state.methods);
        reject_name(&name, &methods)?;
        methods.insert(
            name,
            Registered::Unary(Arc::new(move |params| Box::pin(handler(params)))),
        );
        Ok(())
    }

    /// Registers a method that may try to send a protocol ack.
    ///
    /// The handler still receives only `params`. This phase does not send an ack
    /// before the handler, and [`AckSink::send`] fails on the unary path.
    ///
    /// # Errors
    ///
    /// [`RegistrationError::ReservedMethod`] when `name` starts with `rpc.`.
    /// [`RegistrationError::DuplicateMethod`] when `name` is already present.
    pub fn register_with_ack<F, Fut>(
        &self,
        name: impl Into<String>,
        handler: F,
    ) -> Result<(), RegistrationError>
    where
        F: Fn(Value, AckSink) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
    {
        let name = name.into();
        let mut methods = write(&self.state.methods);
        reject_name(&name, &methods)?;
        methods.insert(
            name,
            Registered::Ack(Arc::new(move |params, sink| {
                Box::pin(handler(params, sink))
            })),
        );
        Ok(())
    }

    /// Registers a unary method that spends one token before the body runs.
    ///
    /// `key` reads the bucket name from `params`. A refused check returns that
    /// error and does not call `handler`. [`Self::register`] stays unlimited.
    ///
    /// # Errors
    ///
    /// [`RegistrationError::ReservedMethod`] when `name` starts with `rpc.`.
    /// [`RegistrationError::DuplicateMethod`] when `name` is already present.
    pub fn register_with_limit<F, Fut, K>(
        &self,
        name: impl Into<String>,
        limiter: Arc<RateLimiter>,
        key: K,
        handler: F,
    ) -> Result<(), RegistrationError>
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
        K: Fn(&Value) -> Option<String> + Send + Sync + 'static,
    {
        let name = name.into();
        let mut methods = write(&self.state.methods);
        reject_name(&name, &methods)?;
        let handler: Handler = Arc::new(move |params| Box::pin(handler(params)));
        methods.insert(
            name,
            Registered::Limited(Arc::new(move |params, dialect| {
                let limiter = Arc::clone(&limiter);
                let handler = Arc::clone(&handler);
                let key = key(&params);
                Box::pin(async move {
                    limiter.check(key.as_deref(), dialect)?;
                    handler(params).await
                })
            })),
        );
        Ok(())
    }

    /// Records `name` on the handler already stored as `target`.
    ///
    /// The new name is checked before the target: `rpc.` is reserved even when
    /// `target` is missing, then a duplicate name, then an unknown target.
    /// Built-in `rpc.list_methods`, `rpc.negotiate`, and `rpc.sdp` are not targets.
    /// A schema already stored for `target` is copied. A later
    /// [`Self::document_method`] on `target` does not replace that copy.
    ///
    /// # Errors
    ///
    /// [`RegistrationError::ReservedMethod`], [`RegistrationError::DuplicateMethod`],
    /// or [`RegistrationError::UnknownMethod`].
    pub fn alias(
        &self,
        target: impl AsRef<str>,
        name: impl Into<String>,
    ) -> Result<(), RegistrationError> {
        let name = name.into();
        let target = target.as_ref();
        let mut methods = write(&self.state.methods);
        reject_name(&name, &methods)?;
        let Some(handler) = methods.get(target).cloned() else {
            return Err(RegistrationError::UnknownMethod);
        };
        methods.insert(name.clone(), handler);
        drop(methods);
        self.copy_document(target, &name);
        Ok(())
    }

    fn copy_document(&self, target: &str, name: &str) {
        let copied = read(&self.state.docs).get(target).cloned();
        if let Some(document) = copied {
            write(&self.state.docs).insert(name.to_owned(), document);
        }
    }

    /// Dispatch one message with the live dialect flag.
    ///
    /// `None` is a notification. An HTTP transport answers that with 204.
    pub async fn handle_bytes(&self, input: &[u8]) -> Option<Bytes> {
        self.dispatch(input, Scope::Stateless, None)
            .await
            .map(Bytes::from)
    }

    fn open_session(&self, context: &TransportContext) {
        let allowed = *read(&self.state.allowed);
        let v4 = *read(&self.state.dialect_4);
        lock(&self.state.sessions).insert(
            context.connection_id.clone(),
            SessionState {
                allowed,
                v4,
                negotiated: None,
                inflight: HashSet::new(),
                streams: HashMap::new(),
            },
        );
    }

    fn close_session(&self, context: &TransportContext) {
        lock(&self.state.notify).remove(&context.connection_id);
        let session = lock(&self.state.sessions).remove(&context.connection_id);
        // The session map is gone. The idempotency cache stays. This drop
        // cancels streams of this session and does not cancel a unary handler.
        if let Some(session) = session {
            for control in session.streams.values() {
                control.cancel.cancel();
            }
        }
    }

    fn scope_for(&self, context: &TransportContext) -> Scope {
        if lock(&self.state.sessions).contains_key(&context.connection_id) {
            Scope::Session(context.connection_id.clone())
        } else {
            Scope::Stateless
        }
    }

    fn allowed_for(&self, scope: &Scope) -> DialectSet {
        match scope {
            Scope::Stateless => *read(&self.state.allowed),
            Scope::Session(id) => {
                let found = lock(&self.state.sessions)
                    .get(id)
                    .map(|session| session.allowed);
                match found {
                    Some(allowed) => allowed,
                    None => *read(&self.state.allowed),
                }
            }
        }
    }

    fn begin_id(&self, scope: &Scope, id: &RpcId) -> Option<Slot> {
        match scope {
            Scope::Stateless => lock(&self.state.stateless_inflight)
                .insert(id.clone())
                .then_some(Slot::Stateless),
            Scope::Session(key) => {
                let mut sessions = lock(&self.state.sessions);
                if let Some(session) = sessions.get_mut(key) {
                    return session
                        .inflight
                        .insert(id.clone())
                        .then_some(Slot::Session(key.clone()));
                }
                drop(sessions);
                lock(&self.state.stateless_inflight)
                    .insert(id.clone())
                    .then_some(Slot::Stateless)
            }
        }
    }

    fn end_id(&self, slot: &Slot, id: &RpcId) {
        match slot {
            Slot::Stateless => {
                lock(&self.state.stateless_inflight).remove(id);
            }
            Slot::Session(key) => {
                if let Some(session) = lock(&self.state.sessions).get_mut(key) {
                    session.inflight.remove(id);
                }
            }
        }
    }

    async fn dispatch(
        &self,
        input: &[u8],
        scope: Scope,
        cache_id: Option<String>,
    ) -> Option<Vec<u8>> {
        let input = trim_ascii(input);
        if input.is_empty() {
            return Some(self.failure_bytes(Dialect::V2, &RpcId::Null, RpcError::parse_error()));
        }
        match input[0] {
            b'[' => self.dispatch_batch(input, scope, cache_id).await,
            b'{' => self.dispatch_object(input, &scope, None, cache_id).await,
            _ => Some(self.failure_bytes(Dialect::V2, &RpcId::Null, RpcError::invalid_request())),
        }
    }

    async fn dispatch_batch(
        &self,
        input: &[u8],
        scope: Scope,
        cache_id: Option<String>,
    ) -> Option<Vec<u8>> {
        let elements = match serde_json::from_slice::<Vec<&serde_json::value::RawValue>>(input) {
            Ok(elements) => elements,
            Err(error) => {
                let rpc = if error.is_syntax() || error.is_eof() || error.is_io() {
                    RpcError::parse_error()
                } else {
                    RpcError::invalid_request()
                };
                return Some(self.failure_bytes(Dialect::V2, &RpcId::Null, rpc));
            }
        };
        if let Some(error) = batch_block(
            &elements,
            self.allowed_for(&scope),
            self.state.limits.max_batch_items,
        ) {
            return Some(self.failure_bytes(Dialect::V2, &RpcId::Null, error));
        }
        let owned: Vec<String> = elements
            .into_iter()
            .map(|element| element.get().to_owned())
            .collect();
        let mut tasks = JoinSet::new();
        for raw in owned {
            let server = self.clone();
            let scope = scope.clone();
            let cache_id = cache_id.clone();
            // Completion order matches the previous dispatcher, which joins as tasks finish.
            tasks.spawn(async move {
                let response = server
                    .dispatch_object(raw.as_bytes(), &scope, None, cache_id)
                    .await;
                // The cache keeps the first bytes. This copy exists only in the batch array.
                response.map(|bytes| server.stamp_batch_element(&raw, bytes))
            });
        }
        let mut responses = Vec::new();
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Some(bytes)) => responses.push(bytes),
                Ok(None) => {}
                Err(_) => responses.push(self.failure_bytes(
                    Dialect::V2,
                    &RpcId::Null,
                    RpcError::internal_error(),
                )),
            }
        }
        if responses.is_empty() {
            None
        } else {
            Some(join_array(&responses))
        }
    }

    async fn dispatch_object(
        &self,
        input: &[u8],
        scope: &Scope,
        ack_tx: Option<mpsc::Sender<Bytes>>,
        cache_id: Option<String>,
    ) -> Option<Vec<u8>> {
        match self.dispatch_negotiate(input, scope) {
            NegotiateDispatch::Silent => return None,
            NegotiateDispatch::Response(bytes) => return Some(bytes),
            NegotiateDispatch::NotNegotiate => {}
        }
        let allowed = self.allowed_for(scope);
        match decode_message(input, allowed) {
            Ok(Message::Request(request)) => {
                Some(self.run_request(request, scope, ack_tx, cache_id).await)
            }
            // A message with no id is a notification. Bad params stay silent and skip the handler.
            Ok(Message::Notification(notification)) => {
                if notification.method.as_ref() == "request.cancel" {
                    if let Ok(params) = params_value(notification.params.as_ref()) {
                        self.cancel_call(scope, &params);
                    }
                    return None;
                }
                if let Ok(params) = params_value(notification.params.as_ref()) {
                    self.run_notification(
                        notification.method.as_ref(),
                        params,
                        notification.dialect,
                    )
                    .await;
                }
                None
            }
            Ok(Message::StreamChunk(chunk)) => Some(self.failure_bytes(
                chunk.dialect,
                &chunk.id,
                stream_unsupported(chunk.dialect),
            )),
            Ok(Message::StreamEnd(end)) => {
                Some(self.failure_bytes(end.dialect, &end.id, stream_unsupported(end.dialect)))
            }
            Ok(message) => Some(self.failure_bytes(
                message.dialect(),
                &RpcId::Null,
                RpcError::invalid_request(),
            )),
            Err(error) => {
                let (dialect, id) = peek_failure(input, allowed);
                Some(self.failure_bytes(dialect, &id, error))
            }
        }
    }

    async fn run_request(
        &self,
        request: RequestMessage<'_>,
        scope: &Scope,
        ack_tx: Option<mpsc::Sender<Bytes>>,
        cache_id: Option<String>,
    ) -> Vec<u8> {
        let trace = observe::CallTrace::capture(&request);
        if asks_for_stream(request.options()) {
            let error = if trace.key.is_some() {
                idempotency_reason("idempotency_stream")
            } else {
                stream_unsupported(trace.dialect)
            };
            return self.finish_error(&trace, error);
        }
        let params = match params_value(request.params.as_ref()) {
            Ok(params) => params,
            Err(_)
                if (trace.method == "rpc.list_methods" || trace.method == "rpc.sdp")
                    && raw_json_null(request.params.as_ref()) =>
            {
                Value::Null
            }
            Err(error) => return self.finish_error(&trace, error),
        };
        if trace.method.is_empty() {
            return self.finish_error(&trace, RpcError::invalid_request());
        }
        // Keyed unary call of a stream-only method. No slot, so nobody waits on `-32030`.
        if trace.key.is_some()
            && matches!(
                lookup_method(&self.state.methods, &trace.method),
                Some(Registered::Stream(_))
            )
        {
            return self.finish_error(&trace, idempotency_reason("idempotency_stream"));
        }
        let reservation = match self.cached_terminal(&trace, cache_id.as_deref()).await {
            Some(Gate::Done(bytes)) => return bytes,
            Some(Gate::Lead(reservation)) => Some(reservation),
            None => None,
        };
        let Some(slot) = self.begin_id(scope, &trace.rpc_id) else {
            return self.finish_error(
                &trace,
                with_reason(RpcError::invalid_request(), "duplicate_id"),
            );
        };
        let guard = IdGuard {
            server: self.clone(),
            slot,
            id: trace.rpc_id.clone(),
        };
        if trace.method == "request.cancel" {
            // Test builds only. An open gate returns in this same poll, so
            // `cancel_call` still runs with no production await in front of it.
            #[cfg(test)]
            cancel_gate::wait().await;
            self.cancel_call(scope, &params);
            drop(guard);
            let bytes = success_bytes(trace.dialect, &trace.rpc_id, Value::Null);
            // `publish` takes the reservation. A later `Drop` must not turn this success into `-32030`.
            publish(reservation, &bytes);
            observe::emit(&trace, None);
            return bytes;
        }
        // Unkeyed unary call of a stream-only method. A key is refused before
        // a slot is reserved, so this path does not publish.
        if matches!(
            lookup_method(&self.state.methods, &trace.method),
            Some(Registered::Stream(_))
        ) {
            drop(guard);
            return self.finish_error(&trace, stream_unsupported(trace.dialect));
        }
        let Some(_permit) = self.permit().await else {
            drop(guard);
            return self.finish_error(&trace, RpcError::internal_error());
        };
        let sink = match ack_tx {
            Some(tx) => AckSink::session(tx, trace.dialect, trace.rpc_id.clone()),
            None => AckSink::unary(),
        };
        let outcome = self
            .invoke(&trace.method, params, sink, trace.dialect)
            .await;
        drop(guard);
        match outcome {
            Ok(result) => {
                let bytes = success_bytes(trace.dialect, &trace.rpc_id, result);
                publish(reservation, &bytes);
                observe::emit(&trace, None);
                bytes
            }
            Err(error) => {
                let code = error.code;
                let bytes = self.failure_bytes(trace.dialect, &trace.rpc_id, error);
                publish(reservation, &bytes);
                observe::emit(&trace, Some(code));
                bytes
            }
        }
    }

    /// Stored bytes, a conflict, a full map, or the leader reservation.
    ///
    /// `None` means this call has no key or no live session, so the handler runs
    /// and nothing is stored. A waiter parks here, before `begin_id` and `permit`.
    async fn cached_terminal(
        &self,
        trace: &observe::CallTrace,
        cache_id: Option<&str>,
    ) -> Option<Gate> {
        let Some(key) = trace.key.clone() else {
            return None;
        };
        let Some(connection_id) = cache_id else {
            return None;
        };
        {
            let sessions = lock(&self.state.sessions);
            if !sessions.contains_key(connection_id) {
                return None;
            }
        }
        let begun = {
            let mut cache = lock(&self.state.idempotency);
            cache.begin(key.clone(), trace.method.clone(), trace.params_raw.clone())
        };
        match begun {
            idempotency::Begin::Lead(attempt) => Some(Gate::Lead(Reservation {
                state: Arc::clone(&self.state),
                key,
                attempt,
                done: false,
            })),
            idempotency::Begin::Wait(waiting) => match waiting.await {
                Ok(idempotency::Outcome::Terminal(bytes)) => {
                    observe::emit(trace, observe::error_code(&bytes));
                    Some(Gate::Done(bytes))
                }
                Ok(idempotency::Outcome::Lost) | Err(_) => Some(Gate::Done(self.finish_error(
                    trace,
                    RpcError::for_dialect(trace.dialect, WireKind::ConnectionFailure),
                ))),
            },
            idempotency::Begin::Replay(bytes) => {
                observe::emit(trace, observe::error_code(&bytes));
                Some(Gate::Done(bytes))
            }
            idempotency::Begin::Conflict => Some(Gate::Done(
                self.finish_error(trace, idempotency_reason("idempotency_conflict")),
            )),
            idempotency::Begin::Full => Some(Gate::Done(self.finish_error(
                trace,
                with_reason(RpcError::internal_error(), "idempotency_full"),
            ))),
            idempotency::Begin::Storage => Some(Gate::Done(self.finish_error(
                trace,
                RpcError::for_dialect(trace.dialect, WireKind::Storage),
            ))),
        }
    }

    fn finish_error(&self, trace: &observe::CallTrace, error: RpcError) -> Vec<u8> {
        let code = error.code;
        let bytes = self.failure_bytes(trace.dialect, &trace.rpc_id, error);
        observe::emit(trace, Some(code));
        bytes
    }

    fn cancel_call(&self, scope: &Scope, params: &Value) {
        let Some(id) = cancel_target(params) else {
            return;
        };
        let Scope::Session(key) = scope else {
            return;
        };
        let token = lock(&self.state.sessions)
            .get(key)
            .and_then(|session| session.streams.get(&id))
            .map(|control| control.cancel.clone());
        if let Some(token) = token {
            token.cancel();
        }
    }

    async fn run_notification(&self, method: &str, params: Value, dialect: Dialect) {
        if !self.contains_method(method) {
            return;
        }
        let Some(_permit) = self.permit().await else {
            return;
        };
        let _ = self.invoke(method, params, AckSink::unary(), dialect).await;
    }

    fn contains_method(&self, method: &str) -> bool {
        method == "rpc.list_methods"
            || method == "rpc.negotiate"
            || method == "rpc.sdp"
            || read(&self.state.methods).contains_key(method)
    }

    async fn permit(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.state.permits.clone().acquire_owned().await.ok()
    }

    async fn invoke(
        &self,
        method: &str,
        params: Value,
        ack: AckSink,
        dialect: Dialect,
    ) -> Result<Value, RpcError> {
        if method == "rpc.list_methods" {
            let _active = self.track_call();
            let outcome = self.list_methods(params);
            if outcome.is_err() {
                self.state.metrics.record_error();
            }
            return outcome;
        }
        if method == "rpc.sdp" {
            let _active = self.track_call();
            let outcome = sdp::call(params);
            if outcome.is_err() {
                self.state.metrics.record_error();
            }
            return outcome;
        }
        let registered = lookup_method(&self.state.methods, method);
        match registered {
            Some(Registered::Unary(handler)) => self.run_counted(handler(params)).await,
            Some(Registered::Limited(handler)) => self.run_counted(handler(params, dialect)).await,
            Some(Registered::Ack(handler)) => self.run_counted(handler(params, ack)).await,
            Some(Registered::Stream(_)) => Err(stream_unsupported(Dialect::V2)),
            None => Err(RpcError::method_not_found()),
        }
    }

    async fn run_counted<F>(&self, call: F) -> Result<Value, RpcError>
    where
        F: Future<Output = Result<Value, RpcError>>,
    {
        let _active = self.state.metrics.begin();
        let outcome = call.await;
        if outcome.is_err() {
            self.state.metrics.record_error();
        }
        outcome
    }

    fn run_negotiate(
        &self,
        scope: &Scope,
        params: Option<&Value>,
    ) -> Result<(Dialect, Value), RpcError> {
        let _active = self.state.metrics.begin();
        let outcome = self.compute_negotiate(scope, params);
        if outcome.is_err() {
            self.state.metrics.record_error();
        }
        outcome
    }

    fn list_methods(&self, params: Value) -> Result<Value, RpcError> {
        if names_only(&params) {
            Ok(json!(self.method_names()))
        } else if describe_only(&params) {
            Ok(json!(self.method_descriptions()))
        } else {
            Err(RpcError::invalid_params())
        }
    }

    fn dispatch_negotiate(&self, input: &[u8], scope: &Scope) -> NegotiateDispatch {
        let Some(kind) = negotiate_kind(input) else {
            return NegotiateDispatch::NotNegotiate;
        };
        let NegotiateKind::Call {
            dialect,
            id,
            params,
        } = kind
        else {
            return NegotiateDispatch::Silent;
        };
        if dialect != Dialect::V2 {
            return NegotiateDispatch::Response(self.failure_bytes(
                Dialect::V2,
                &id,
                RpcError::invalid_request(),
            ));
        }
        let Some(slot) = self.begin_id(scope, &id) else {
            return NegotiateDispatch::Response(self.failure_bytes(
                Dialect::V2,
                &id,
                with_reason(RpcError::invalid_request(), "duplicate_id"),
            ));
        };
        let guard = IdGuard {
            server: self.clone(),
            slot,
            id: id.clone(),
        };
        if let Some(result) = self.cached_negotiate(scope) {
            let _active = self.track_call();
            let bytes = success_bytes(Dialect::V2, &id, result);
            drop(guard);
            return NegotiateDispatch::Response(bytes);
        }
        let outcome = self.run_negotiate(scope, params.as_ref());
        let response = match outcome {
            Ok((chosen, result)) => {
                let result = self.store_negotiate(scope, chosen, result);
                success_bytes(Dialect::V2, &id, result)
            }
            Err(error) => self.failure_bytes(Dialect::V2, &id, error),
        };
        drop(guard);
        NegotiateDispatch::Response(response)
    }

    fn cached_negotiate(&self, scope: &Scope) -> Option<Value> {
        let Scope::Session(id) = scope else {
            return None;
        };
        lock(&self.state.sessions)
            .get(id)
            .and_then(|session| session.negotiated.clone())
    }

    fn compute_negotiate(
        &self,
        scope: &Scope,
        params: Option<&Value>,
    ) -> Result<(Dialect, Value), RpcError> {
        let Some(params) = params else {
            return Err(RpcError::invalid_params());
        };
        let params: NegotiateParams =
            serde_json::from_value(params.clone()).map_err(|_| RpcError::invalid_params())?;
        let client_dialects = parse_dialects(&params.dialects)?;
        let client_features = parse_features(&params.features)?;
        let policy = self.negotiate_policy(scope);
        let mut server_dialects = DialectSet::v2_only();
        if policy.v3 {
            server_dialects.insert(Dialect::V3);
        }
        if policy.v4 {
            server_dialects.insert(Dialect::V4);
        }
        let Some(chosen) = newest_common(client_dialects, server_dialects) else {
            return Err(RpcError::invalid_params());
        };
        let features = intersect_features(client_features);
        Ok((
            chosen,
            json!({
                "dialect": chosen.as_str(),
                "features": features,
                "maxMessageBytes": MAX_MESSAGE_BYTES,
            }),
        ))
    }

    fn negotiate_policy(&self, scope: &Scope) -> NegotiatePolicy {
        match scope {
            Scope::Stateless => NegotiatePolicy {
                v3: read(&self.state.allowed).contains(Dialect::V3),
                v4: *read(&self.state.dialect_4),
            },
            Scope::Session(id) => {
                let sessions = lock(&self.state.sessions);
                match sessions.get(id) {
                    Some(session) => NegotiatePolicy {
                        v3: session.allowed.contains(Dialect::V3),
                        v4: session.v4,
                    },
                    None => NegotiatePolicy {
                        v3: read(&self.state.allowed).contains(Dialect::V3),
                        v4: *read(&self.state.dialect_4),
                    },
                }
            }
        }
    }

    fn store_negotiate(&self, scope: &Scope, chosen: Dialect, result: Value) -> Value {
        let Scope::Session(id) = scope else {
            return result;
        };
        let mut sessions = lock(&self.state.sessions);
        let Some(session) = sessions.get_mut(id) else {
            return result;
        };
        if let Some(existing) = &session.negotiated {
            return existing.clone();
        }
        session.allowed = DialectSet::only(chosen);
        session.negotiated = Some(result.clone());
        result
    }

    /// Replaces `id` on a copy of one batch element. A missing or null request
    /// `id` leaves the bytes alone. The stored cache entry is not this copy.
    fn stamp_batch_element(&self, request: &str, response: Vec<u8>) -> Vec<u8> {
        let Some(request_id) = batch_request_id(request) else {
            return response;
        };
        let Ok(mut value) = serde_json::from_slice::<Value>(&response) else {
            return response;
        };
        let Some(object) = value.as_object_mut() else {
            return response;
        };
        if object.get("id") == Some(&request_id) {
            return response;
        }
        object.insert("id".to_owned(), request_id.clone());
        match serde_json::to_vec(&value) {
            Ok(bytes) => bytes,
            Err(_) => self.stamp_internal(request, &request_id),
        }
    }

    fn stamp_internal(&self, request: &str, request_id: &Value) -> Vec<u8> {
        let dialect = match version_of(request) {
            Version::Known(dialect) => dialect,
            Version::Absent | Version::Unknown => Dialect::V2,
        };
        let id = serde_json::from_value(request_id.clone()).unwrap_or(RpcId::Null);
        self.failure_bytes(dialect, &id, RpcError::internal_error())
    }

    fn failure_bytes(&self, dialect: Dialect, id: &RpcId, error: RpcError) -> Vec<u8> {
        let error = adapt_application_error(dialect, error);
        if dialect == Dialect::V3 {
            return to_bytes(&V3Failure {
                jsonrpc: Dialect::V3.as_str(),
                error: V3Error {
                    code: error.code,
                    title: &error.message,
                    message: &error.message,
                    data: error.data.as_ref(),
                },
                id,
            });
        }
        to_bytes(&RpcFailure {
            jsonrpc: dialect.as_str().to_owned(),
            error,
            id: id.clone(),
        })
    }
}

impl JsonRpcProtocol for RpcServer {
    fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
        Box::pin(async move { self.handle_bytes(input).await })
    }

    fn handle_message_with_context<'a>(
        &'a self,
        input: &'a [u8],
        context: &'a TransportContext,
    ) -> ProtocolFuture<'a> {
        let scope = self.scope_for(context);
        // Unary POST shares the session cache only for `http1` and `http3`.
        // `connection_id` only checks that this session exists. It is not part
        // of the key. `coap`, `ws-coap`, `test`, and every other transport stay
        // outside the cache.
        let cache_id = if context.transport == "http1" || context.transport == "http3" {
            Some(context.connection_id.clone())
        } else {
            None
        };
        Box::pin(async move { self.dispatch(input, scope, cache_id).await.map(Bytes::from) })
    }

    fn try_admit(&self) -> Option<json_rpc_transport::AssociationPermit> {
        match self.state.connections.clone().try_acquire_owned() {
            Ok(permit) => Some(json_rpc_transport::AssociationPermit::hold(permit)),
            Err(error) => {
                tracing::debug!(%error, "association refused");
                None
            }
        }
    }

    fn session_opened(&self, context: &TransportContext) {
        self.open_session(context);
        let hook = lock(&self.state.opened_hook).as_ref().map(Arc::clone);
        if let Some(hook) = hook {
            hook(context);
        }
    }

    fn session_closed(&self, context: &TransportContext) {
        let hook = lock(&self.state.closed_hook).as_ref().map(Arc::clone);
        if let Some(hook) = hook {
            hook(context);
        }
        self.close_session(context);
    }

    fn bind_notify(&self, context: &TransportContext, sender: mpsc::Sender<Vec<u8>>) {
        lock(&self.state.notify).insert(context.connection_id.clone(), sender);
    }
}

impl SessionProtocol for RpcServer {
    fn on_message<'a>(
        &'a self,
        input: &'a [u8],
        egress: &'a Egress,
        context: &'a TransportContext,
    ) -> SessionFuture<'a> {
        Box::pin(async move { self.on_session(input, egress, context).await })
    }
}

/// Startup registration. `register` returns the same builder so callers can chain.
pub struct ServerDispatcherBuilder {
    methods: HashMap<String, Registered>,
    limits: ServerLimits,
}

impl ServerDispatcherBuilder {
    /// No methods. Limits are [`ServerLimits::default`].
    pub fn new() -> Self {
        Self {
            methods: HashMap::new(),
            limits: ServerLimits::default(),
        }
    }

    /// Replaces the limits applied by [`Self::build`].
    pub fn set_limits(mut self, limits: ServerLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Registers one unary method.
    ///
    /// # Errors
    ///
    /// [`RegistrationError::ReservedMethod`] when `name` starts with `rpc.`.
    /// [`RegistrationError::DuplicateMethod`] when `name` is already present.
    pub fn register<F, Fut>(
        mut self,
        name: impl Into<String>,
        handler: F,
    ) -> Result<Self, RegistrationError>
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
    {
        let name = name.into();
        reject_name(&name, &self.methods)?;
        self.methods.insert(
            name,
            Registered::Unary(Arc::new(move |params| Box::pin(handler(params)))),
        );
        Ok(self)
    }

    /// Builds the server and installs the methods registered so far.
    ///
    /// # Panics
    ///
    /// Panics when a connection or request limit is zero. See [`RpcServer::new_with_limits`].
    pub fn build(self) -> RpcServer {
        let server = RpcServer::new_with_limits(self.limits);
        *write(&server.state.methods) = self.methods;
        server
    }
}

impl Default for ServerDispatcherBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
enum Scope {
    Stateless,
    Session(String),
}

enum Slot {
    Stateless,
    Session(String),
}

struct IdGuard {
    server: RpcServer,
    slot: Slot,
    id: RpcId,
}

impl Drop for IdGuard {
    fn drop(&mut self) {
        self.server.end_id(&self.slot, &self.id);
    }
}

#[derive(Serialize)]
struct V3Failure<'a> {
    jsonrpc: &'a str,
    error: V3Error<'a>,
    id: &'a RpcId,
}

#[derive(Serialize)]
struct V3Error<'a> {
    code: i64,
    title: &'a str,
    message: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<&'a Value>,
}

fn lookup_method(
    methods: &RwLock<HashMap<String, Registered>>,
    method: &str,
) -> Option<Registered> {
    read(methods).get(method).cloned()
}

fn list_methods_document() -> MethodDocument {
    MethodDocument {
        params_schema: json!({
            "oneOf": [
                {
                    "type": "object",
                    "properties": {
                        "describe": { "type": "boolean" }
                    },
                    "additionalProperties": false
                },
                { "type": "array", "maxItems": 0 }
            ]
        }),
        example_params: json!({ "describe": true }),
    }
}

fn describe_method(name: &str, document: Option<&MethodDocument>) -> Value {
    let mut item = serde_json::Map::new();
    item.insert("name".to_owned(), Value::String(name.to_owned()));
    if let Some(document) = document {
        item.insert("params_schema".to_owned(), document.params_schema.clone());
        item.insert(
            "example_request".to_owned(),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": name,
                "params": document.example_params.clone(),
            }),
        );
    }
    Value::Object(item)
}

fn names_only(params: &Value) -> bool {
    params.is_null()
        || params.as_object().is_some_and(|object| object.is_empty())
        || params.as_array().is_some_and(|items| items.is_empty())
        || describe_flag(params) == Some(false)
}

fn describe_only(params: &Value) -> bool {
    describe_flag(params) == Some(true)
}

fn describe_flag(params: &Value) -> Option<bool> {
    let object = params.as_object()?;
    if object.len() != 1 {
        return None;
    }
    match object.get("describe") {
        Some(Value::Bool(value)) => Some(*value),
        _ => None,
    }
}

fn reject_name(name: &str, methods: &HashMap<String, Registered>) -> Result<(), RegistrationError> {
    if name.starts_with("rpc.") {
        return Err(RegistrationError::ReservedMethod);
    }
    if methods.contains_key(name) {
        return Err(RegistrationError::DuplicateMethod);
    }
    Ok(())
}

fn asks_for_stream(options: &Options) -> bool {
    matches!(options.stream(), StreamOption::On | StreamOption::Abort(_))
}

fn stream_unsupported(dialect: Dialect) -> RpcError {
    RpcError::for_dialect(dialect, WireKind::StreamUnsupported)
}

fn with_reason(error: RpcError, reason: &str) -> RpcError {
    error.with_data(json!({ "reason": reason }))
}

fn idempotency_reason(reason: &'static str) -> RpcError {
    with_reason(RpcError::invalid_params(), reason)
}

enum Gate {
    Done(Vec<u8>),
    Lead(Reservation),
}

/// Owns one in-flight attempt. Drop without `remember` cancels it and wakes waiters.
struct Reservation {
    state: Arc<State>,
    key: IdempotencyKey,
    attempt: u64,
    done: bool,
}

impl Reservation {
    fn remember(mut self, bytes: Vec<u8>) {
        self.done = true;
        let waiters = {
            let mut cache = lock(&self.state.idempotency);
            cache.finish(&self.key, self.attempt, bytes.clone())
        };
        idempotency::deliver(waiters, idempotency::Outcome::Terminal(bytes));
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let waiters = {
            let mut cache = lock(&self.state.idempotency);
            cache.abandon(&self.key, self.attempt)
        };
        idempotency::deliver(waiters, idempotency::Outcome::Lost);
    }
}

fn publish(reservation: Option<Reservation>, bytes: &[u8]) {
    if let Some(reservation) = reservation {
        reservation.remember(bytes.to_vec());
    }
}

/// Historical storage and rate-limit errors carry no `data`. Rewrite them for the reply dialect.
fn adapt_application_error(dialect: Dialect, error: RpcError) -> RpcError {
    let kind = match (error.code, error.data.is_none()) {
        (STORAGE_ERROR_CODE, true) => WireKind::Storage,
        (RATE_LIMIT_ERROR_CODE, true) => WireKind::RateLimited,
        _ => return error,
    };
    let message = error.message;
    let mut mapped = RpcError::for_dialect(dialect, kind);
    mapped.message = message;
    mapped
}

fn raw_json_null(params: Option<&RawJson<'_>>) -> bool {
    params.is_some_and(|raw| raw.as_str().trim_ascii() == "null")
}

fn params_value(params: Option<&RawJson<'_>>) -> Result<Value, RpcError> {
    let Some(params) = params else {
        return Ok(Value::Null);
    };
    let text = params.as_str().trim_ascii();
    if !(text.starts_with('[') || text.starts_with('{')) {
        return Err(RpcError::invalid_request());
    }
    serde_json::from_str(text).map_err(|_| RpcError::invalid_request())
}

fn cancel_target(params: &Value) -> Option<RpcId> {
    match params.get("id") {
        Some(Value::Null) => Some(RpcId::Null),
        Some(value) => serde_json::from_value(value.clone()).ok(),
        None => None,
    }
}

pub(crate) fn ack_frame(dialect: Dialect, id: &RpcId, progress: Option<Progress>) -> Vec<u8> {
    let ack = progress_ack(progress);
    encode_ack_body(dialect, id, ack)
}

fn progress_ack(progress: Option<Progress>) -> Value {
    match progress {
        None => json!({}),
        Some(progress) => match progress.total() {
            Some(total) => json!({ "progress": progress.current(), "total": total }),
            None => json!({ "progress": progress.current() }),
        },
    }
}

fn encode_ack_body(dialect: Dialect, id: &RpcId, ack: Value) -> Vec<u8> {
    let id = serde_json::to_value(id).unwrap_or(Value::Null);
    let body = json!({
        "jsonrpc": dialect.as_str(),
        "ack": ack,
        "id": id,
    });
    match serde_json::to_vec(&body) {
        Ok(bytes) => bytes,
        Err(_) => {
            br#"{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":null}"#
                .to_vec()
        }
    }
}

fn success_bytes(dialect: Dialect, id: &RpcId, result: Value) -> Vec<u8> {
    to_bytes(&RpcSuccess {
        jsonrpc: dialect.as_str().to_owned(),
        result,
        id: id.clone(),
    })
}

fn to_bytes<T: Serialize>(value: &T) -> Vec<u8> {
    match serde_json::to_vec(value) {
        Ok(bytes) => bytes,
        Err(_) => {
            br#"{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":null}"#
                .to_vec()
        }
    }
}

/// `id` of one batch request. Null and a missing field do not stamp.
fn batch_request_id(raw: &str) -> Option<Value> {
    let value = serde_json::from_str::<Value>(raw).ok()?;
    let id = value.get("id")?;
    if id.is_null() { None } else { Some(id.clone()) }
}

fn join_array(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(b'[');
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(part);
    }
    out.push(b']');
    out
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |index| index + 1);
    &bytes[start..end]
}

enum Version {
    Absent,
    Known(Dialect),
    Unknown,
}

fn version_of(raw: &str) -> Version {
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return Version::Absent;
    };
    match value.get("jsonrpc").and_then(Value::as_str) {
        None => Version::Absent,
        Some(text) => match Dialect::from_wire(text) {
            Some(dialect) => Version::Known(dialect),
            None => Version::Unknown,
        },
    }
}

fn stream_flag_is_true(raw: &str) -> bool {
    #[derive(serde::Deserialize)]
    struct Probe {
        options: Option<ProbeOptions>,
    }
    #[derive(serde::Deserialize)]
    struct ProbeOptions {
        stream: Option<Value>,
    }
    serde_json::from_str::<Probe>(raw)
        .ok()
        .and_then(|probe| probe.options)
        .and_then(|options| options.stream)
        == Some(Value::Bool(true))
}

fn batch_block(
    elements: &[&serde_json::value::RawValue],
    allowed: DialectSet,
    limit: usize,
) -> Option<RpcError> {
    if elements.is_empty() {
        return Some(RpcError::invalid_request());
    }
    if elements.len() > limit {
        return Some(with_reason(RpcError::invalid_request(), "batch_too_large"));
    }
    if elements
        .iter()
        .any(|element| stream_flag_is_true(element.get()))
    {
        return Some(with_reason(RpcError::invalid_request(), "stream_in_batch"));
    }
    let mut seen = None;
    for element in elements {
        match version_of(element.get()) {
            Version::Absent => {}
            Version::Unknown => {
                return Some(with_reason(RpcError::invalid_request(), "mixed_dialect"));
            }
            Version::Known(dialect) if !allowed.contains(dialect) => {
                return Some(with_reason(RpcError::invalid_request(), "mixed_dialect"));
            }
            Version::Known(dialect) => match seen {
                None => seen = Some(dialect),
                Some(previous) if previous != dialect => {
                    return Some(with_reason(RpcError::invalid_request(), "mixed_dialect"));
                }
                Some(_) => {}
            },
        }
    }
    None
}

fn peek_failure(bytes: &[u8], allowed: DialectSet) -> (Dialect, RpcId) {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return (Dialect::V2, RpcId::Null);
    };
    let dialect = match value
        .get("jsonrpc")
        .and_then(Value::as_str)
        .and_then(Dialect::from_wire)
    {
        Some(dialect) if allowed.contains(dialect) => dialect,
        _ => Dialect::V2,
    };
    let id = match value.get("id") {
        Some(Value::Null) => RpcId::Null,
        Some(id) => match serde_json::from_value::<RpcId>(id.clone()) {
            Ok(id) => id,
            Err(_) => RpcId::Null,
        },
        None => RpcId::Null,
    };
    (dialect, id)
}

fn read<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    match lock.read() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    }
}

fn write<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    match lock.write() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    }
}

fn lock<T>(lock: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match lock.lock() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    }
}

enum NegotiateDispatch {
    NotNegotiate,
    Silent,
    Response(Vec<u8>),
}

enum NegotiateKind {
    Silent,
    Call {
        dialect: Dialect,
        id: RpcId,
        params: Option<Value>,
    },
}

struct NegotiatePolicy {
    v3: bool,
    v4: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NegotiateParams {
    dialects: Vec<String>,
    features: Vec<String>,
}

/// Features this unary server advertises. The §4.3 example returns this set.
const SERVER_FEATURES: [Feature; 3] = [Feature::Stream, Feature::Ack, Feature::Abort];

fn negotiate_kind(input: &[u8]) -> Option<NegotiateKind> {
    let mut allowed = DialectSet::v2_only();
    allowed.insert(Dialect::V3);
    allowed.insert(Dialect::V4);
    match decode_message(input, allowed).ok()? {
        Message::Notification(notification) if notification.method.as_ref() == "rpc.negotiate" => {
            Some(NegotiateKind::Silent)
        }
        Message::Request(request) if request.method.as_deref() == Some("rpc.negotiate") => {
            let params = match request.params.as_ref() {
                Some(raw) => Some(serde_json::from_str(raw.as_str()).unwrap_or(Value::Null)),
                None => None,
            };
            Some(NegotiateKind::Call {
                dialect: request.dialect,
                id: request.id.clone().unwrap_or(RpcId::Null),
                params,
            })
        }
        _ => None,
    }
}

fn parse_dialects(names: &[String]) -> Result<DialectSet, RpcError> {
    let mut dialects = DialectSet::empty();
    for name in names {
        let Some(dialect) = Dialect::from_wire(name) else {
            return Err(RpcError::invalid_params());
        };
        dialects.insert(dialect);
    }
    Ok(dialects)
}

fn parse_features(names: &[String]) -> Result<FeatureSet, RpcError> {
    let mut features = FeatureSet::default();
    for name in names {
        let Some(feature) = Feature::from_wire(name) else {
            return Err(with_reason(RpcError::invalid_params(), "unknown_feature"));
        };
        features.insert(feature);
    }
    Ok(features)
}

fn notification_dialect_of(session: &SessionState) -> (Dialect, FeatureSet) {
    if let Some(negotiated) = &session.negotiated {
        let dialect = negotiated
            .get("dialect")
            .and_then(Value::as_str)
            .and_then(Dialect::from_wire)
            .unwrap_or(Dialect::V2);
        let mut features = FeatureSet::default();
        if let Some(names) = negotiated.get("features").and_then(Value::as_array) {
            for name in names {
                if let Some(feature) = name.as_str().and_then(Feature::from_wire) {
                    features.insert(feature);
                }
            }
        }
        return (dialect, features);
    }
    let present: Vec<Dialect> = [Dialect::V2, Dialect::V3, Dialect::V4]
        .into_iter()
        .filter(|dialect| session.allowed.contains(*dialect))
        .collect();
    let dialect = if present.len() == 1 {
        present[0]
    } else {
        Dialect::V2
    };
    (dialect, FeatureSet::default())
}

fn newest_common(client: DialectSet, server: DialectSet) -> Option<Dialect> {
    [Dialect::V4, Dialect::V3, Dialect::V2]
        .into_iter()
        .find(|dialect| client.contains(*dialect) && server.contains(*dialect))
}

fn intersect_features(client: FeatureSet) -> Vec<&'static str> {
    [
        Feature::Stream,
        Feature::Ack,
        Feature::Progress,
        Feature::Bidirectional,
        Feature::Idempotency,
        Feature::Abort,
        Feature::Events,
    ]
    .into_iter()
    .filter(|feature| client.contains(*feature) && SERVER_FEATURES.contains(feature))
    .map(Feature::as_str)
    .collect()
}

#[cfg(test)]
mod cancel_gate {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use tokio::sync::Notify;

    static OPEN: AtomicBool = AtomicBool::new(true);
    static HELD: AtomicUsize = AtomicUsize::new(0);
    static BUSY: AtomicBool = AtomicBool::new(false);
    static WAKE: Notify = Notify::const_new();

    /// One test closes the gate at a time. Held until parked callers have left `wait`.
    pub(crate) struct Turn;

    pub(crate) fn turn() -> Turn {
        while BUSY.swap(true, Ordering::AcqRel) {
            std::thread::yield_now();
        }
        Turn
    }

    impl Drop for Turn {
        fn drop(&mut self) {
            BUSY.store(false, Ordering::Release);
        }
    }

    /// Closes the cancel gate until dropped, including when the witness panics.
    pub(crate) struct Closed;

    impl Closed {
        pub(crate) fn new() -> Self {
            OPEN.store(false, Ordering::Release);
            Self
        }
    }

    impl Drop for Closed {
        fn drop(&mut self) {
            OPEN.store(true, Ordering::Release);
            // Every parked caller. `notify_waiters` does not store a permit.
            WAKE.notify_waiters();
        }
    }

    /// Callers parked on a closed gate. Zero while the gate is open.
    pub(crate) fn held() -> usize {
        HELD.load(Ordering::Acquire)
    }

    /// Decrements [`HELD`] if the caller future is dropped while parked.
    struct Holding;

    impl Holding {
        fn arm() -> Self {
            HELD.fetch_add(1, Ordering::Release);
            Self
        }
    }

    impl Drop for Holding {
        fn drop(&mut self) {
            HELD.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Parks only while [`Closed`] is alive. An open gate does not poll `WAKE`.
    pub(crate) async fn wait() {
        loop {
            if OPEN.load(Ordering::Acquire) {
                return;
            }
            // Creation subscribes to `notify_waiters` before this task parks.
            let notified = WAKE.notified();
            // A release between the first load and this one stores no permit.
            if OPEN.load(Ordering::Acquire) {
                return;
            }
            let _holding = Holding::arm();
            notified.await;
        }
    }
}

#[cfg(test)]
mod rpc_api_tests;
#[cfg(test)]
mod tests;
