//! Client session.
//!
//! The session keeps one pending table for outbound calls. An ack or a chunk
//! moves that call's deadline and does not finish it. The session does not
//! open a socket. A duplex transport delivers frames into this loop.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
pub use json_rpc_core::*;
use json_rpc_transport::{CancellationToken, InboundMessage, MessageFlow, STREAM_BUFFER};
pub use json_rpc_transport::{ClientTransportFuture, RpcClientTransport, TransportError};
use serde_json::{Map, Value};
use tokio::{
    sync::{Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};
use tracing::debug;

mod liveness;
mod reconnect;

pub use reconnect::{ReconnectPolicy, ReconnectSupervisor};

const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_OUTBOUND_QUEUE_CAPACITY: usize = 64;
const DEFAULT_MAX_IN_FLIGHT_REQUESTS: usize = 256;

/// Client-side call error.
#[derive(Clone, Debug)]
pub enum RpcClientError {
    /// The transport rejected the buffer.
    Transport(TransportError),
    /// JSON encode or decode failed.
    Serialization(String),
    /// The peer returned a frame this client cannot use.
    InvalidResponse(String),
    /// A limit or timeout in the config is zero.
    InvalidConfiguration(String),
    /// The transport returned an empty body for a call.
    MissingResponse,
    /// The response id is not the id of this call.
    IdMismatch,
    /// No ack and no terminal frame arrived before the deadline.
    Timeout {
        /// Method that timed out.
        method: String,
        /// Timeout that was in force when the call started.
        timeout: Duration,
    },
    /// The caller dropped the call.
    Cancelled {
        /// Method that was cancelled.
        method: String,
    },
    /// The session task is gone.
    SessionClosed,
    /// The peer returned an error object.
    Remote(RpcError),
}

impl std::fmt::Display for RpcClientError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(error) => write!(formatter, "transport error: {error}"),
            Self::Serialization(error) => write!(formatter, "JSON serialization error: {error}"),
            Self::InvalidResponse(message) => {
                write!(formatter, "invalid JSON-RPC response: {message}")
            }
            Self::InvalidConfiguration(message) => {
                write!(formatter, "invalid client configuration: {message}")
            }
            Self::MissingResponse => formatter.write_str("server did not return a response"),
            Self::IdMismatch => formatter.write_str("response ID does not match request ID"),
            Self::Timeout { method, timeout } => write!(
                formatter,
                "request `{method}` timed out after {} ms",
                timeout.as_millis()
            ),
            Self::Cancelled { method } => write!(formatter, "request `{method}` was cancelled"),
            Self::SessionClosed => formatter.write_str("client session is closed"),
            Self::Remote(error) => {
                write!(formatter, "remote error {}: {}", error.code, error.message)
            }
        }
    }
}

impl std::error::Error for RpcClientError {}

/// One element of [`RpcClient::batch`]. The client assigns `id`.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchElement {
    /// Method name.
    pub method: String,
    /// Omitted on the wire when absent.
    pub params: Option<Value>,
    /// Omitted on the wire when absent. Rejected on dialect `"2.0"`.
    pub options: Option<Options>,
    /// A notification has no `id` and no result element.
    pub notification: bool,
}

/// Client-side queue and in-flight caps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientLimits {
    /// Bound on commands waiting to enter the session task.
    pub outbound_queue_capacity: usize,
    /// Calls the session will keep in flight at once.
    pub max_in_flight_requests: usize,
    /// Frames queued for one call. A full queue waits instead of allocating.
    pub stream_buffer: usize,
}

impl Default for ClientLimits {
    fn default() -> Self {
        Self {
            outbound_queue_capacity: DEFAULT_OUTBOUND_QUEUE_CAPACITY,
            max_in_flight_requests: DEFAULT_MAX_IN_FLIGHT_REQUESTS,
            stream_buffer: STREAM_BUFFER,
        }
    }
}

/// Compatibility alias for [`ClientLimits`].
pub type TransportLimits = ClientLimits;

/// Answers one request that arrived from the server.
pub type DispatchFuture = Pin<Box<dyn Future<Output = Result<Value, RpcError>> + Send>>;

type InboundCall = Arc<dyn Fn(String, Option<Value>) -> DispatchFuture + Send + Sync>;

/// Inbound method handler. The default answers `-32601` and logs the method.
#[derive(Clone)]
pub struct InboundDispatcher {
    call: InboundCall,
}

impl InboundDispatcher {
    /// `call` runs on the session task until it finishes or the id is cancelled.
    pub fn new<F, Fut>(call: F) -> Self
    where
        F: Fn(String, Option<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
    {
        Self {
            call: Arc::new(move |method, params| Box::pin(call(method, params))),
        }
    }

    /// Handler that returns a value without awaiting.
    pub fn from_sync<F>(call: F) -> Self
    where
        F: Fn(String, Option<Value>) -> Result<Value, RpcError> + Send + Sync + 'static,
    {
        Self::new(move |method, params| std::future::ready(call(method, params)))
    }

    fn dispatch(&self, method: String, params: Option<Value>) -> DispatchFuture {
        (self.call)(method, params)
    }
}

impl Default for InboundDispatcher {
    fn default() -> Self {
        Self {
            call: default_inbound(),
        }
    }
}

impl std::fmt::Debug for InboundDispatcher {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("InboundDispatcher")
    }
}

impl PartialEq for InboundDispatcher {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.call, &other.call)
    }
}

impl Eq for InboundDispatcher {}

fn default_inbound() -> InboundCall {
    static DEFAULT: OnceLock<InboundCall> = OnceLock::new();
    Arc::clone(DEFAULT.get_or_init(|| {
        Arc::new(|method, _params| {
            Box::pin(async move {
                debug!(method = %method, "inbound method is not implemented");
                Err(RpcError::method_not_found())
            })
        })
    }))
}

/// Ping interval and the number of missed pongs tolerated before `restore`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientLivenessConfig {
    /// `None` does not ping. A positive duration is both the interval and the
    /// deadline of one ping, `restore`, or `reconnect`.
    pub ping_frequency: Option<Duration>,
    /// Missed pongs before `restore`. Zero is rejected.
    pub max_missed_pongs: u32,
}

impl Default for ClientLivenessConfig {
    fn default() -> Self {
        Self {
            ping_frequency: None,
            max_missed_pongs: 3,
        }
    }
}

/// Immutable client policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcClientConfig {
    /// Deadline for one call. A protocol ack shifts it by this duration.
    pub request_timeout: Duration,
    /// Queue and in-flight caps.
    pub limits: ClientLimits,
    /// `StayV2` does not send `rpc.negotiate`.
    pub dialect: DialectPreference,
    /// Replaces the default `-32601` answer for a server request.
    pub inbound: InboundDispatcher,
    /// Ping interval. `None` does not start pinging.
    pub liveness: ClientLivenessConfig,
}

impl Default for RpcClientConfig {
    fn default() -> Self {
        Self {
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            limits: ClientLimits::default(),
            dialect: DialectPreference::StayV2,
            inbound: InboundDispatcher::default(),
            liveness: ClientLivenessConfig::default(),
        }
    }
}

/// Counters a caller can read. These are not written to a health exporter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientMetricsSnapshot {
    /// Calls sitting in the pending table.
    pub active_requests: usize,
    /// Protocol acks the session accepted.
    pub protocol_acks: u64,
    /// A second terminal result for a call that already finished.
    pub duplicate_terminal: u64,
    /// A response whose id is not in the pending table.
    pub unknown_id: u64,
}

#[derive(Default)]
struct ClientMetrics {
    active_requests: AtomicUsize,
    protocol_acks: AtomicU64,
    duplicate_terminal: AtomicU64,
    unknown_id: AtomicU64,
}

impl ClientMetrics {
    fn snapshot(&self) -> ClientMetricsSnapshot {
        ClientMetricsSnapshot {
            active_requests: self.active_requests.load(Ordering::Relaxed),
            protocol_acks: self.protocol_acks.load(Ordering::Relaxed),
            duplicate_terminal: self.duplicate_terminal.load(Ordering::Relaxed),
            unknown_id: self.unknown_id.load(Ordering::Relaxed),
        }
    }
}

/// What [`RpcClient::request_observed`] yields.
#[derive(Clone, Debug, PartialEq)]
pub enum CallEvent {
    /// A protocol ack. The call is still open.
    Ack {
        /// Progress, when the ack carried it.
        progress: Option<Progress>,
    },
    /// One stream data frame.
    Chunk {
        /// `seq` when the frame carried one.
        seq: Option<u64>,
        /// `stream.data`.
        data: Value,
    },
    /// Terminal success.
    Success(Value),
    /// Terminal peer error.
    Failure(RpcError),
}

/// How a pending call treats a protocol ack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PendingKind {
    /// Ignore acks. Call paths in this phase use [`PendingKind::UnaryWithAck`].
    #[allow(dead_code)]
    Unary,
    /// An ack shifts the deadline and does not finish the call.
    UnaryWithAck,
}

#[derive(Clone, Debug)]
enum Startup {
    Pending,
    Ready(Dialect),
    Failed(RpcClientError),
}

enum Waiter {
    Value(oneshot::Sender<Result<Option<Bytes>, RpcClientError>>),
    Observed(mpsc::Sender<CallEvent>),
}

struct DispatchCommand {
    token: u64,
    method: String,
    id: Option<RpcId>,
    dialect: Dialect,
    payload: Bytes,
    timeout: Duration,
    kind: PendingKind,
    waiter: Waiter,
}

struct PendingEntry {
    method: String,
    id: Option<RpcId>,
    dialect: Dialect,
    timeout: Duration,
    deadline: Instant,
    kind: PendingKind,
    /// Dropping the sender stops the transport task without a second `Complete`.
    #[allow(dead_code)]
    cancel: oneshot::Sender<()>,
    /// Dropping the permit frees an in-flight slot.
    #[allow(dead_code)]
    permit: tokio::sync::OwnedSemaphorePermit,
    waiter: Waiter,
    /// Next `seq` expected on an ordered stream.
    next_seq: u64,
    /// A terminal frame already closed this call.
    terminal: bool,
    /// Cancels the duplex exchange. Dropping it does not reset a unary send.
    cancel_stream: CancellationToken,
}

enum SessionCommand {
    Dispatch(DispatchCommand),
    Complete {
        token: u64,
        result: Result<Option<Bytes>, RpcClientError>,
    },
    /// Injected by the session test. Production calls do not build this variant.
    #[allow(dead_code)]
    Ack {
        token: u64,
        progress: Option<Progress>,
    },
    Cancel {
        token: u64,
    },
    /// One response frame for an open exchange.
    Frame {
        token: u64,
        bytes: Bytes,
    },
    /// The exchange produced no more frames.
    ExchangeClosed {
        token: u64,
    },
    /// The transport failed while the exchange was open.
    TransportFailed {
        token: u64,
        error: TransportError,
    },
    /// The nearest pending deadline has passed.
    Expire,
    /// A server request read from the injected transport.
    Inbound(InboundMessage),
    /// The inbound handler finished and left `incoming`.
    InboundFinished {
        id: RpcId,
    },
    /// Cancel one id in `incoming`. A missing id is not an error.
    CancelIncoming {
        id: RpcId,
    },
}

struct RpcClientState<T> {
    config: RpcClientConfig,
    commands: mpsc::Sender<SessionCommand>,
    next_id: AtomicU64,
    next_token: AtomicU64,
    startup: watch::Receiver<Startup>,
    metrics: Arc<ClientMetrics>,
    task: Mutex<Option<JoinHandle<()>>>,
    liveness_task: Mutex<Option<JoinHandle<()>>>,
    transport: Arc<T>,
    frequency: watch::Sender<Option<Duration>>,
    max_missed_pongs: Arc<AtomicU32>,
    stopped: Arc<Mutex<Option<TransportError>>>,
    /// One batch occupies the connection until its document arrives.
    batch_open: Arc<AtomicBool>,
}

/// Cloneable client. Clones share the session and the id sequence.
pub struct RpcClient<T> {
    state: Arc<RpcClientState<T>>,
}

impl<T> Clone for RpcClient<T> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
        }
    }
}

impl<T> Drop for RpcClientState<T> {
    fn drop(&mut self) {
        abort_task(&self.task);
        abort_task(&self.liveness_task);
    }
}

fn abort_task(slot: &Mutex<Option<JoinHandle<()>>>) {
    let task = match slot.lock() {
        Ok(mut guard) => guard.take(),
        Err(poison) => poison.into_inner().take(),
    };
    if let Some(task) = task {
        task.abort();
    }
}

impl<T> RpcClient<T>
where
    T: RpcClientTransport,
{
    /// Client with [`RpcClientConfig::default`].
    pub fn new(transport: T) -> Self {
        Self::from_valid_config(transport, RpcClientConfig::default())
    }

    /// Client with an explicit config.
    ///
    /// # Errors
    ///
    /// [`RpcClientError::InvalidConfiguration`] when `request_timeout`,
    /// `outbound_queue_capacity`, `max_in_flight_requests`, or `stream_buffer`
    /// is zero, when `max_missed_pongs` is zero, or when `ping_frequency` is
    /// zero. [`RpcClientError::Transport`] with `transport ping is not available`
    /// when a frequency is set on a transport that cannot ping.
    ///
    /// # Examples
    ///
    /// ```
    /// # async fn demo() -> Result<(), json_rpc_client::RpcClientError> {
    /// use json_rpc_client::{RpcClient, RpcClientConfig};
    /// use json_rpc_client::{ClientTransportFuture, RpcClientTransport};
    /// use bytes::Bytes;
    ///
    /// struct Hang;
    /// impl RpcClientTransport for Hang {
    ///     fn send<'a>(&'a self, _message: Bytes) -> ClientTransportFuture<'a> {
    ///         Box::pin(std::future::pending())
    ///     }
    /// }
    ///
    /// let client = RpcClient::new_with_config(Hang, RpcClientConfig::default())?;
    /// # let _ = client;
    /// # Ok(())
    /// # }
    /// ```
    pub fn new_with_config(transport: T, config: RpcClientConfig) -> Result<Self, RpcClientError> {
        validate_config(&config)?;
        if config.liveness.ping_frequency.is_some() && !transport.supports_transport_ping() {
            return Err(RpcClientError::Transport(TransportError::new(
                "transport ping is not available",
            )));
        }
        Ok(Self::from_valid_config(transport, config))
    }

    fn from_valid_config(transport: T, config: RpcClientConfig) -> Self {
        let transport = Arc::new(transport);
        let metrics = Arc::new(ClientMetrics::default());
        let (commands, rx) = mpsc::channel(config.limits.outbound_queue_capacity);
        let (startup_tx, startup_rx) = watch::channel(Startup::Pending);
        let permits = Arc::new(Semaphore::new(config.limits.max_in_flight_requests));
        let inbound = config.inbound.clone();
        let (frequency_tx, frequency_rx) = watch::channel(config.liveness.ping_frequency);
        let max_missed_pongs = Arc::new(AtomicU32::new(config.liveness.max_missed_pongs));
        let stopped = Arc::new(Mutex::new(None));
        let batch_open = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn(run_session(
            Arc::clone(&transport),
            rx,
            commands.clone(),
            Arc::clone(&metrics),
            permits,
            config.dialect,
            config.request_timeout,
            config.limits.stream_buffer,
            startup_tx,
            inbound,
        ));
        let liveness_task = tokio::spawn(liveness::run(
            Arc::clone(&transport),
            frequency_rx,
            Arc::clone(&max_missed_pongs),
            Arc::clone(&stopped),
        ));
        Self {
            state: Arc::new(RpcClientState {
                config,
                commands,
                next_id: AtomicU64::new(1),
                next_token: AtomicU64::new(1),
                startup: startup_rx,
                metrics,
                task: Mutex::new(Some(task)),
                liveness_task: Mutex::new(Some(liveness_task)),
                transport,
                frequency: frequency_tx,
                max_missed_pongs,
                stopped,
                batch_open,
            }),
        }
    }

    /// Replace the missed-pong threshold. The loop reads it on each failure.
    ///
    /// # Errors
    ///
    /// [`RpcClientError::InvalidConfiguration`] when `value` is zero. The stored
    /// threshold stays unchanged.
    pub fn set_max_missed_pongs(&self, value: u32) -> Result<(), RpcClientError> {
        if value == 0 {
            return Err(RpcClientError::InvalidConfiguration(
                "max_missed_pongs must be at least 1".to_owned(),
            ));
        }
        self.state.max_missed_pongs.store(value, Ordering::Relaxed);
        Ok(())
    }

    /// Replace the ping interval. `None` stops pinging and does not call
    /// `transport_ping`. A rejected value leaves the stored interval unchanged.
    ///
    /// # Errors
    ///
    /// [`RpcClientError::InvalidConfiguration`] when `frequency` is zero.
    /// [`RpcClientError::Transport`] with `transport ping is not available`
    /// when the transport cannot ping. [`RpcClientError::SessionClosed`] when
    /// the liveness task has stopped.
    pub fn set_ping_frequency(&self, frequency: Option<Duration>) -> Result<(), RpcClientError> {
        if let Some(period) = frequency {
            if period.is_zero() {
                return Err(RpcClientError::InvalidConfiguration(
                    "ping_frequency must be greater than zero".to_owned(),
                ));
            }
            if !self.state.transport.supports_transport_ping() {
                return Err(RpcClientError::Transport(TransportError::new(
                    "transport ping is not available",
                )));
            }
        }
        self.state
            .frequency
            .send(frequency)
            .map_err(|_| RpcClientError::SessionClosed)?;
        Ok(())
    }

    /// Current counters.
    pub fn metrics(&self) -> ClientMetricsSnapshot {
        self.state.metrics.snapshot()
    }

    /// Cancel one inbound request.
    ///
    /// An id that is not in the incoming table is logged at debug and is not
    /// an error for this caller. The reply does not complete an outbound call.
    ///
    /// # Errors
    ///
    /// [`RpcClientError::SessionClosed`] when the session task has stopped.
    pub async fn cancel_incoming(&self, id: RpcId) -> Result<(), RpcClientError> {
        self.state
            .commands
            .send(SessionCommand::CancelIncoming { id })
            .await
            .map_err(|_| RpcClientError::SessionClosed)
    }

    /// One call. The result is the JSON `result` value.
    ///
    /// This method does not take [`Options`] and does not show a protocol ack.
    /// An ack still shifts the deadline. A `-32601` from `rpc.negotiate` leaves
    /// the client on `"2.0"` and is not returned here.
    ///
    /// # Errors
    ///
    /// [`RpcClientError::SessionClosed`] when the session task has stopped.
    /// [`RpcClientError::Timeout`] when the shifted deadline passes.
    /// [`RpcClientError::Remote`] when the peer returns an error object.
    /// [`RpcClientError::Cancelled`] when the returned future is dropped.
    /// [`RpcClientError::Transport`] when the transport fails.
    ///
    /// # Examples
    ///
    /// ```
    /// # async fn demo(client: &json_rpc_client::RpcClient<impl json_rpc_client::RpcClientTransport>) -> Result<(), json_rpc_client::RpcClientError> {
    /// let value = client.request_value("echo", None).await?;
    /// # let _ = value;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn request_value(
        &self,
        method: impl Into<String>,
        params: Option<Value>,
    ) -> Result<Value, RpcClientError> {
        self.fail_if_stopped()?;
        let dialect = self.dialect().await?;
        let method = method.into();
        let id = self.next_id();
        let payload = encode_call(dialect, &method, params.as_ref(), &id, None)?;
        let (tx, rx) = oneshot::channel();
        let token = self.state.next_token.fetch_add(1, Ordering::Relaxed);
        self.enqueue(DispatchCommand {
            token,
            method: method.clone(),
            id: Some(id.clone()),
            dialect,
            payload: Bytes::from(payload),
            timeout: self.state.config.request_timeout,
            kind: PendingKind::UnaryWithAck,
            waiter: Waiter::Value(tx),
        })
        .await?;
        let bytes = PendingResponse {
            token,
            method,
            session: self.state.commands.clone(),
            receiver: Some(rx),
            finished: false,
        }
        .wait()
        .await?;
        let bytes = bytes.ok_or(RpcClientError::MissingResponse)?;
        parse_response(&bytes, dialect, &id)
    }

    /// Documents without `id` on this session are passed to `observe`.
    ///
    /// The callback does not complete [`Self::request`], does not take an
    /// idempotency slot, and does not enter the inbound dispatcher. A document
    /// with `id` stays on the call that owns that id.
    pub fn set_session_observer<F, Fut>(&self, observe: F)
    where
        F: Fn(Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.state
            .transport
            .set_session_observer(json_rpc_transport::SessionObserver::new(observe));
    }

    /// One call that yields ack events and then one terminal event.
    ///
    /// # Errors
    ///
    /// [`RpcClientError::SessionClosed`] when the session task has stopped.
    /// [`RpcClientError::InvalidResponse`] when `options` are set on dialect `"2.0"`.
    /// The terminal frame itself arrives on the returned channel.
    ///
    /// # Examples
    ///
    /// ```
    /// # async fn demo(client: &json_rpc_client::RpcClient<impl json_rpc_client::RpcClientTransport>) -> Result<(), json_rpc_client::RpcClientError> {
    /// let mut events = client.request_observed("echo", None, None).await?;
    /// # let _ = events.recv().await;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn request_observed(
        &self,
        method: impl Into<String>,
        params: Option<Value>,
        options: Option<Options>,
    ) -> Result<mpsc::Receiver<CallEvent>, RpcClientError> {
        self.fail_if_stopped()?;
        let dialect = self.dialect().await?;
        let method = method.into();
        let id = self.next_id();
        let payload = encode_call(dialect, &method, params.as_ref(), &id, options.as_ref())?;
        let (events_tx, events_rx) = mpsc::channel(self.state.config.limits.stream_buffer);
        let token = self.state.next_token.fetch_add(1, Ordering::Relaxed);
        let commands = self.state.commands.clone();
        let closed = events_tx.clone();
        self.enqueue(DispatchCommand {
            token,
            method,
            id: Some(id),
            dialect,
            payload: Bytes::from(payload),
            timeout: self.state.config.request_timeout,
            kind: PendingKind::UnaryWithAck,
            waiter: Waiter::Observed(events_tx),
        })
        .await?;
        tokio::spawn(async move {
            closed.closed().await;
            let _ = commands.send(SessionCommand::Cancel { token }).await;
        });
        Ok(events_rx)
    }

    /// One JSON array. Results come back in request order.
    ///
    /// Each element is encoded by [`encode_call`] in the session dialect. A
    /// notification omits `id` and produces no result element. `id` values
    /// come from the client counter. An empty array is rejected here and is
    /// not sent. A second call before this one finishes is
    /// [`RpcClientError::InvalidResponse`] and is not sent.
    ///
    /// The whole array uses one in-flight permit and one `transport.send`.
    /// Element ids are not inserted into the unary call table.
    ///
    /// # Errors
    ///
    /// [`RpcClientError::InvalidResponse`] when the array is empty, another
    /// batch is in flight, a notification carries options, options are set on
    /// dialect `"2.0"`, or the response array has a foreign, repeated, or
    /// missing id. [`RpcClientError::Remote`] when the peer returns one error
    /// object for the whole array. [`RpcClientError::MissingResponse`] when a
    /// batch that contains a request comes back with an empty body.
    /// [`RpcClientError::Timeout`] names the method `batch`.
    ///
    /// # Examples
    ///
    /// ```
    /// # async fn demo(client: &json_rpc_client::RpcClient<impl json_rpc_client::RpcClientTransport>) -> Result<(), json_rpc_client::RpcClientError> {
    /// use json_rpc_client::BatchElement;
    /// let values = client
    ///     .batch(&[BatchElement {
    ///         method: "echo".to_owned(),
    ///         params: None,
    ///         options: None,
    ///         notification: false,
    ///     }])
    ///     .await?;
    /// # let _ = values;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn batch(&self, elements: &[BatchElement]) -> Result<Vec<Value>, RpcClientError> {
        self.fail_if_stopped()?;
        if elements.is_empty() {
            return Err(RpcClientError::InvalidResponse("batch is empty".to_owned()));
        }
        if self
            .state
            .batch_open
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(RpcClientError::InvalidResponse(
                "a batch is already in flight".to_owned(),
            ));
        }
        let flight = BatchFlight {
            flag: Arc::clone(&self.state.batch_open),
        };
        let result = self.dispatch_batch(elements).await;
        drop(flight);
        result
    }

    async fn dispatch_batch(
        &self,
        elements: &[BatchElement],
    ) -> Result<Vec<Value>, RpcClientError> {
        let dialect = self.dialect().await?;
        let (payload, requests) = self.encode_batch(dialect, elements)?;
        let expects = !requests.is_empty();
        let (tx, rx) = oneshot::channel();
        let token = self.state.next_token.fetch_add(1, Ordering::Relaxed);
        self.enqueue(DispatchCommand {
            token,
            method: "batch".to_owned(),
            id: None,
            dialect,
            payload: Bytes::from(payload),
            timeout: self.state.config.request_timeout,
            kind: PendingKind::UnaryWithAck,
            waiter: Waiter::Value(tx),
        })
        .await?;
        let body = PendingResponse {
            token,
            method: "batch".to_owned(),
            session: self.state.commands.clone(),
            receiver: Some(rx),
            finished: false,
        }
        .wait()
        .await?;
        if !expects {
            return Ok(Vec::new());
        }
        let Some(bytes) = body else {
            return Err(RpcClientError::MissingResponse);
        };
        demux_batch(&bytes, &requests)
    }

    fn encode_batch(
        &self,
        dialect: Dialect,
        elements: &[BatchElement],
    ) -> Result<(Vec<u8>, Vec<RpcId>), RpcClientError> {
        let mut items = Vec::with_capacity(elements.len());
        let mut requests = Vec::new();
        for element in elements {
            if element.notification {
                if element
                    .options
                    .as_ref()
                    .is_some_and(|options| !options_are_empty(options))
                {
                    return Err(RpcClientError::InvalidResponse(
                        "a notification does not carry options".to_owned(),
                    ));
                }
                let bytes =
                    encode_notification(dialect, &element.method, element.params.as_ref())?;
                items.push(
                    serde_json::from_slice(&bytes)
                        .map_err(|error| RpcClientError::Serialization(error.to_string()))?,
                );
                continue;
            }
            let id = self.next_id();
            let bytes = encode_call(
                dialect,
                &element.method,
                element.params.as_ref(),
                &id,
                element.options.as_ref(),
            )?;
            items.push(
                serde_json::from_slice(&bytes)
                    .map_err(|error| RpcClientError::Serialization(error.to_string()))?,
            );
            requests.push(id);
        }
        let payload = serde_json::to_vec(&Value::Array(items))
            .map_err(|error| RpcClientError::Serialization(error.to_string()))?;
        Ok((payload, requests))
    }

    async fn dialect(&self) -> Result<Dialect, RpcClientError> {
        let mut startup = self.state.startup.clone();
        loop {
            let current = startup.borrow().clone();
            match current {
                Startup::Pending => {
                    if startup.changed().await.is_err() {
                        return Err(RpcClientError::SessionClosed);
                    }
                }
                Startup::Ready(dialect) => return Ok(dialect),
                Startup::Failed(error) => return Err(error),
            }
        }
    }

    fn next_id(&self) -> RpcId {
        RpcId::number(self.state.next_id.fetch_add(1, Ordering::Relaxed))
    }

    async fn enqueue(&self, command: DispatchCommand) -> Result<(), RpcClientError> {
        self.fail_if_stopped()?;
        self.state
            .commands
            .send(SessionCommand::Dispatch(command))
            .await
            .map_err(|_| RpcClientError::SessionClosed)
    }

    fn fail_if_stopped(&self) -> Result<(), RpcClientError> {
        let guard = match self.state.stopped.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        match guard.as_ref() {
            Some(error) => Err(RpcClientError::Transport(error.clone())),
            None => Ok(()),
        }
    }
}

struct BatchFlight {
    flag: Arc<AtomicBool>,
}

impl Drop for BatchFlight {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

struct PendingResponse {
    token: u64,
    method: String,
    session: mpsc::Sender<SessionCommand>,
    receiver: Option<oneshot::Receiver<Result<Option<Bytes>, RpcClientError>>>,
    finished: bool,
}

impl PendingResponse {
    async fn wait(mut self) -> Result<Option<Bytes>, RpcClientError> {
        let Some(receiver) = self.receiver.take() else {
            return Err(RpcClientError::SessionClosed);
        };
        let result = match receiver.await {
            Ok(result) => result,
            Err(_) => Err(RpcClientError::SessionClosed),
        };
        self.finished = true;
        result
    }
}

impl Drop for PendingResponse {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let _ = self
            .session
            .try_send(SessionCommand::Cancel { token: self.token });
        debug!(method = %self.method, "client request future dropped");
    }
}

fn validate_config(config: &RpcClientConfig) -> Result<(), RpcClientError> {
    if config.request_timeout.is_zero() {
        return Err(RpcClientError::InvalidConfiguration(
            "request_timeout must be greater than zero".to_owned(),
        ));
    }
    if config.limits.outbound_queue_capacity == 0 {
        return Err(RpcClientError::InvalidConfiguration(
            "outbound_queue_capacity must be at least 1".to_owned(),
        ));
    }
    if config.limits.max_in_flight_requests == 0 {
        return Err(RpcClientError::InvalidConfiguration(
            "max_in_flight_requests must be at least 1".to_owned(),
        ));
    }
    if config.limits.stream_buffer == 0 {
        return Err(RpcClientError::InvalidConfiguration(
            "stream_buffer must be at least 1".to_owned(),
        ));
    }
    if config.liveness.max_missed_pongs == 0 {
        return Err(RpcClientError::InvalidConfiguration(
            "max_missed_pongs must be at least 1".to_owned(),
        ));
    }
    if config
        .liveness
        .ping_frequency
        .is_some_and(|period| period.is_zero())
    {
        return Err(RpcClientError::InvalidConfiguration(
            "ping_frequency must be greater than zero".to_owned(),
        ));
    }
    Ok(())
}

/// Outbound calls. The JSON-RPC id is the key. A server request is not inserted.
struct Outbound {
    outgoing: HashMap<RpcId, PendingEntry>,
    tokens: HashMap<u64, RpcId>,
    unkeyed: HashMap<u64, PendingEntry>,
}

impl Outbound {
    fn new() -> Self {
        Self {
            outgoing: HashMap::new(),
            tokens: HashMap::new(),
            unkeyed: HashMap::new(),
        }
    }

    fn insert(&mut self, token: u64, entry: PendingEntry) -> Option<PendingEntry> {
        let Some(id) = entry.id.clone() else {
            return self.unkeyed.insert(token, entry);
        };
        self.tokens.insert(token, id.clone());
        self.outgoing.insert(id, entry)
    }

    fn get_mut(&mut self, token: &u64) -> Option<&mut PendingEntry> {
        if let Some(id) = self.tokens.get(token).cloned() {
            return self.outgoing.get_mut(&id);
        }
        self.unkeyed.get_mut(token)
    }

    fn remove(&mut self, token: &u64) -> Option<PendingEntry> {
        if let Some(id) = self.tokens.remove(token) {
            return self.outgoing.remove(&id);
        }
        self.unkeyed.remove(token)
    }

    fn values(&self) -> impl Iterator<Item = &PendingEntry> {
        self.outgoing.values().chain(self.unkeyed.values())
    }

    fn iter(&self) -> impl Iterator<Item = (&u64, &PendingEntry)> {
        let Self {
            outgoing,
            tokens,
            unkeyed,
        } = self;
        let keyed = tokens
            .iter()
            .filter_map(|(token, id)| outgoing.get(id).map(|entry| (token, entry)));
        keyed.chain(unkeyed.iter())
    }

    fn drain(&mut self) -> Vec<(u64, PendingEntry)> {
        let tokens = std::mem::take(&mut self.tokens);
        let mut outgoing = std::mem::take(&mut self.outgoing);
        let mut items = Vec::new();
        for (token, id) in tokens {
            if let Some(entry) = outgoing.remove(&id) {
                items.push((token, entry));
            }
        }
        items.extend(std::mem::take(&mut self.unkeyed));
        items
    }
}

struct IncomingTable {
    incoming: HashMap<RpcId, CancellationToken>,
}

impl Drop for IncomingTable {
    fn drop(&mut self) {
        for token in self.incoming.values() {
            token.cancel();
        }
    }
}

impl Deref for IncomingTable {
    type Target = HashMap<RpcId, CancellationToken>;

    fn deref(&self) -> &Self::Target {
        &self.incoming
    }
}

impl DerefMut for IncomingTable {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.incoming
    }
}

struct StopReader {
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl Drop for StopReader {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

fn spawn_inbound_reader<T>(transport: &Arc<T>, tx: &mpsc::Sender<SessionCommand>) -> StopReader
where
    T: RpcClientTransport,
{
    if transport.message_flow() != MessageFlow::OrderedDuplex {
        return StopReader {
            stop: CancellationToken::new(),
            task: None,
        };
    }
    let stop = CancellationToken::new();
    let transport = Arc::clone(transport);
    let tx = tx.clone();
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                accepted = transport.accept_inbound() => accepted,
            };
            match accepted {
                Ok(message) => {
                    if tx.send(SessionCommand::Inbound(message)).await.is_err() {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
    });
    StopReader {
        stop,
        task: Some(task),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_session<T>(
    transport: Arc<T>,
    mut rx: mpsc::Receiver<SessionCommand>,
    tx: mpsc::Sender<SessionCommand>,
    metrics: Arc<ClientMetrics>,
    permits: Arc<Semaphore>,
    preference: DialectPreference,
    timeout: Duration,
    stream_buffer: usize,
    startup: watch::Sender<Startup>,
    dispatcher: InboundDispatcher,
) where
    T: RpcClientTransport,
{
    let startup_state = match negotiate(&transport, preference, timeout).await {
        Ok(dialect) => Startup::Ready(dialect),
        Err(error) => Startup::Failed(error),
    };
    let _ = startup.send(startup_state);
    let mut incoming = IncomingTable {
        incoming: HashMap::new(),
    };
    let mut pending = Outbound::new();
    let mut finished: HashSet<u64> = HashSet::new();
    let _stop_reader = spawn_inbound_reader(&transport, &tx);
    while let Some(command) = next_command(&mut rx, &pending).await {
        match command {
            SessionCommand::Dispatch(command) => {
                cancel_matching(
                    &transport,
                    &mut pending,
                    &mut finished,
                    &metrics,
                    &command.payload,
                )
                .await;
                let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
                    deliver(
                        command.waiter,
                        &command.method,
                        command.dialect,
                        command.id.as_ref(),
                        Err(RpcClientError::SessionClosed),
                    )
                    .await;
                    continue;
                };
                let (cancel, cancel_rx) = oneshot::channel();
                let token = command.token;
                let payload = command.payload;
                let method = command.method.clone();
                let transport = Arc::clone(&transport);
                let tx = tx.clone();
                let cancel_stream = CancellationToken::new();
                if transport.message_flow() == MessageFlow::Unary || document_is_array(&payload) {
                    tokio::spawn(async move {
                        tokio::select! {
                            result = transport.send(payload) => {
                                let result = match result {
                                    Ok(body) => Ok(body),
                                    Err(error) => Err(RpcClientError::Transport(error)),
                                };
                                let _ = tx
                                    .send(SessionCommand::Complete { token, result })
                                    .await;
                            }
                            _ = cancel_rx => {}
                        }
                    });
                } else {
                    let cancel_stream = cancel_stream.clone();
                    tokio::spawn(async move {
                        let exchange = transport
                            .open_exchange(payload, cancel_stream, stream_buffer)
                            .await;
                        let mut exchange = match exchange {
                            Ok(frames) => frames,
                            Err(error) => {
                                let _ = tx
                                    .send(SessionCommand::TransportFailed { token, error })
                                    .await;
                                return;
                            }
                        };
                        while let Some(item) = exchange.recv().await {
                            match item {
                                Ok(bytes) => {
                                    if tx
                                        .send(SessionCommand::Frame { token, bytes })
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                                Err(error) => {
                                    let _ = tx
                                        .send(SessionCommand::TransportFailed { token, error })
                                        .await;
                                    return;
                                }
                            }
                        }
                        let _ = tx.send(SessionCommand::ExchangeClosed { token }).await;
                    });
                }
                metrics.active_requests.fetch_add(1, Ordering::Relaxed);
                pending.insert(
                    token,
                    PendingEntry {
                        method,
                        id: command.id,
                        dialect: command.dialect,
                        timeout: command.timeout,
                        deadline: Instant::now() + command.timeout,
                        kind: command.kind,
                        cancel,
                        permit,
                        waiter: command.waiter,
                        next_seq: 0,
                        terminal: false,
                        cancel_stream,
                    },
                );
            }
            SessionCommand::Ack { token, progress } => {
                let sender = {
                    let Some(entry) = pending.get_mut(&token) else {
                        debug!(token, "ack for an unknown token");
                        continue;
                    };
                    if entry.kind != PendingKind::UnaryWithAck {
                        continue;
                    }
                    entry.deadline += entry.timeout;
                    metrics.protocol_acks.fetch_add(1, Ordering::Relaxed);
                    match &entry.waiter {
                        Waiter::Observed(events) => Some(events.clone()),
                        Waiter::Value(_) => None,
                    }
                };
                if let Some(sender) = sender {
                    let _ = sender.send(CallEvent::Ack { progress }).await;
                }
            }
            SessionCommand::Complete { token, result } => {
                let Some(entry) = pending.remove(&token) else {
                    if finished.contains(&token) {
                        metrics.duplicate_terminal.fetch_add(1, Ordering::Relaxed);
                    } else {
                        metrics.unknown_id.fetch_add(1, Ordering::Relaxed);
                    }
                    continue;
                };
                if let Ok(Some(bytes)) = &result {
                    if let (Some(expected), Some(actual)) = (&entry.id, response_id(bytes)) {
                        if &actual != expected {
                            metrics.unknown_id.fetch_add(1, Ordering::Relaxed);
                            pending.insert(token, entry);
                            continue;
                        }
                    }
                }
                finished.insert(token);
                metrics.active_requests.fetch_sub(1, Ordering::Relaxed);
                let method = entry.method.clone();
                let dialect = entry.dialect;
                let id = entry.id.clone();
                deliver(entry.waiter, &method, dialect, id.as_ref(), result).await;
            }
            SessionCommand::Cancel { token } => {
                finish_cancelled(
                    &transport,
                    &mut pending,
                    &mut finished,
                    &metrics,
                    token,
                    true,
                )
                .await;
            }
            SessionCommand::Frame { token, bytes } => {
                accept_frame(
                    &transport,
                    &mut pending,
                    &mut finished,
                    &metrics,
                    token,
                    bytes,
                )
                .await;
            }
            SessionCommand::ExchangeClosed { token } => {
                close_exchange(&mut pending, &mut finished, &metrics, token).await;
            }
            SessionCommand::TransportFailed { token, error } => {
                let Some(entry) = pending.remove(&token) else {
                    continue;
                };
                entry.cancel_stream.cancel();
                finished.insert(token);
                metrics.active_requests.fetch_sub(1, Ordering::Relaxed);
                let method = entry.method.clone();
                deliver(
                    entry.waiter,
                    &method,
                    entry.dialect,
                    entry.id.as_ref(),
                    Err(RpcClientError::Transport(error)),
                )
                .await;
            }
            SessionCommand::Expire => {
                expire(&transport, &mut pending, &mut finished, &metrics).await;
            }
            SessionCommand::Inbound(message) => {
                accept_inbound(&dispatcher, &mut incoming, &tx, message);
            }
            SessionCommand::InboundFinished { id } => {
                incoming.remove(&id);
            }
            SessionCommand::CancelIncoming { id } => match incoming.remove(&id) {
                Some(token) => token.cancel(),
                None => debug!(id = ?id, "cancel for an id that is not incoming"),
            },
        }
    }
    for (_, entry) in pending.drain() {
        entry.cancel_stream.cancel();
        metrics.active_requests.fetch_sub(1, Ordering::Relaxed);
        let method = entry.method.clone();
        deliver(
            entry.waiter,
            &method,
            entry.dialect,
            entry.id.as_ref(),
            Err(RpcClientError::SessionClosed),
        )
        .await;
    }
}

async fn next_command(
    rx: &mut mpsc::Receiver<SessionCommand>,
    pending: &Outbound,
) -> Option<SessionCommand> {
    let deadline = pending.values().map(|entry| entry.deadline).min();
    tokio::select! {
        biased;
        command = rx.recv() => command,
        _ = sleep_until_deadline(deadline), if deadline.is_some() => {
            Some(SessionCommand::Expire)
        }
    }
}

async fn sleep_until_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn expire<T: RpcClientTransport>(
    transport: &T,
    pending: &mut Outbound,
    finished: &mut HashSet<u64>,
    metrics: &ClientMetrics,
) {
    let now = Instant::now();
    let due: Vec<u64> = pending
        .iter()
        .filter(|(_, entry)| entry.deadline <= now)
        .map(|(token, _)| *token)
        .collect();
    for token in due {
        let Some(entry) = pending.remove(&token) else {
            continue;
        };
        entry.cancel_stream.cancel();
        finished.insert(token);
        metrics.active_requests.fetch_sub(1, Ordering::Relaxed);
        send_cancel(transport, &entry).await;
        let method = entry.method.clone();
        let timeout = entry.timeout;
        deliver(
            entry.waiter,
            &method,
            entry.dialect,
            entry.id.as_ref(),
            Err(RpcClientError::Timeout {
                method: method.clone(),
                timeout,
            }),
        )
        .await;
    }
}

async fn deliver(
    waiter: Waiter,
    method: &str,
    dialect: Dialect,
    id: Option<&RpcId>,
    result: Result<Option<Bytes>, RpcClientError>,
) {
    match waiter {
        Waiter::Value(sender) => {
            let _ = sender.send(result);
        }
        Waiter::Observed(sender) => {
            let event = observed_event(method, dialect, id, result);
            let _ = sender.send(event).await;
        }
    }
}

fn observed_event(
    _method: &str,
    dialect: Dialect,
    id: Option<&RpcId>,
    result: Result<Option<Bytes>, RpcClientError>,
) -> CallEvent {
    match result {
        Ok(Some(bytes)) => match id {
            Some(id) => match parse_response(&bytes, dialect, id) {
                Ok(value) => CallEvent::Success(value),
                Err(RpcClientError::Remote(error)) => CallEvent::Failure(error),
                Err(_) => CallEvent::Failure(RpcError::internal_error()),
            },
            None => CallEvent::Failure(RpcError::internal_error()),
        },
        Ok(None) => CallEvent::Failure(RpcError::internal_error()),
        Err(RpcClientError::Remote(error)) => CallEvent::Failure(error),
        Err(RpcClientError::Timeout { .. }) => {
            CallEvent::Failure(RpcError::new(-32008, "Request timeout"))
        }
        Err(RpcClientError::Cancelled { .. }) => {
            CallEvent::Failure(RpcError::new(-32800, "Cancelled"))
        }
        Err(_) => CallEvent::Failure(RpcError::internal_error()),
    }
}

async fn negotiate<T: RpcClientTransport>(
    transport: &T,
    preference: DialectPreference,
    timeout: Duration,
) -> Result<Dialect, RpcClientError> {
    let DialectPreference::Offer { dialects, features } = preference else {
        return Ok(Dialect::V2);
    };
    // An offer of only `"4.0"` opens on that dialect. `rpc.negotiate` is a
    // `"2.0"` document, and a missing method would lower the session to `"2.0"`.
    if dialects == DialectSet::only(Dialect::V4) {
        return Ok(Dialect::V4);
    }
    let payload = encode_negotiate(dialects, features)?;
    let response = match tokio::time::timeout(timeout, transport.send(Bytes::from(payload))).await {
        Ok(result) => result.map_err(RpcClientError::Transport)?,
        Err(_) => {
            return Err(RpcClientError::Timeout {
                method: "rpc.negotiate".to_owned(),
                timeout,
            });
        }
    };
    let Some(bytes) = response else {
        return Err(RpcClientError::MissingResponse);
    };
    interpret_negotiate(&bytes, dialects)
}

fn interpret_negotiate(bytes: &[u8], offered: DialectSet) -> Result<Dialect, RpcClientError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| RpcClientError::Serialization(error.to_string()))?;
    let Some(object) = value.as_object() else {
        return Err(RpcClientError::InvalidResponse(
            "expected an object".to_owned(),
        ));
    };
    if object.get("jsonrpc").and_then(Value::as_str) != Some(VERSION) {
        return Err(RpcClientError::InvalidResponse(
            "negotiate response must be 2.0".to_owned(),
        ));
    }
    if let Some(error) = object.get("error") {
        let error: RpcError = serde_json::from_value(error.clone())
            .map_err(|failure| RpcClientError::Serialization(failure.to_string()))?;
        if error.code == -32601 && offered.contains(Dialect::V2) {
            return Ok(Dialect::V2);
        }
        return Err(RpcClientError::Remote(error));
    }
    let dialect = object
        .get("result")
        .and_then(|result| result.get("dialect"))
        .and_then(Value::as_str)
        .and_then(Dialect::from_wire)
        .ok_or_else(|| {
            RpcClientError::InvalidResponse("negotiate result has no dialect".to_owned())
        })?;
    if !offered.contains(dialect) {
        return Err(RpcClientError::InvalidResponse(
            "negotiate dialect was not offered".to_owned(),
        ));
    }
    Ok(dialect)
}

fn encode_negotiate(dialects: DialectSet, features: FeatureSet) -> Result<Vec<u8>, RpcClientError> {
    let body = serde_json::json!({
        "jsonrpc": VERSION,
        "method": "rpc.negotiate",
        "params": {
            "dialects": dialect_names(dialects),
            "features": feature_names(features),
        },
        "id": 0,
    });
    serde_json::to_vec(&body).map_err(|error| RpcClientError::Serialization(error.to_string()))
}

fn dialect_names(set: DialectSet) -> Vec<&'static str> {
    [Dialect::V2, Dialect::V3, Dialect::V4]
        .into_iter()
        .filter(|dialect| set.contains(*dialect))
        .map(Dialect::as_str)
        .collect()
}

fn feature_names(set: FeatureSet) -> Vec<&'static str> {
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
    .filter(|feature| set.contains(*feature))
    .map(Feature::as_str)
    .collect()
}

fn document_is_array(payload: &[u8]) -> bool {
    payload
        .iter()
        .find(|byte| !byte.is_ascii_whitespace())
        .copied()
        == Some(b'[')
}

fn encode_notification(
    dialect: Dialect,
    method: &str,
    params: Option<&Value>,
) -> Result<Vec<u8>, RpcClientError> {
    let bytes = encode_call(dialect, method, params, &RpcId::number(0), None)?;
    let mut value: Value = serde_json::from_slice(&bytes)
        .map_err(|error| RpcClientError::Serialization(error.to_string()))?;
    if let Some(object) = value.as_object_mut() {
        object.remove("id");
    }
    serde_json::to_vec(&value).map_err(|error| RpcClientError::Serialization(error.to_string()))
}

fn demux_batch(bytes: &[u8], request_ids: &[RpcId]) -> Result<Vec<Value>, RpcClientError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| RpcClientError::Serialization(error.to_string()))?;
    if let Some(object) = value.as_object() {
        if let Some(error) = object.get("error") {
            let error = serde_json::from_value(error.clone())
                .map_err(|failure| RpcClientError::Serialization(failure.to_string()))?;
            return Err(RpcClientError::Remote(error));
        }
        return Err(RpcClientError::InvalidResponse(
            "batch response is not an array".to_owned(),
        ));
    }
    let Some(items) = value.as_array() else {
        return Err(RpcClientError::InvalidResponse(
            "batch response is not an array".to_owned(),
        ));
    };
    let mut by_id = HashMap::new();
    for item in items {
        let Some(object) = item.as_object() else {
            return Err(RpcClientError::InvalidResponse(
                "batch response element is not an object".to_owned(),
            ));
        };
        let Some(id) = response_id_value(object.get("id")) else {
            return Err(RpcClientError::InvalidResponse(
                "batch response element has no id".to_owned(),
            ));
        };
        if !request_ids.contains(&id) {
            return Err(RpcClientError::InvalidResponse(
                "batch response has a foreign id".to_owned(),
            ));
        }
        if by_id.insert(id, Value::Object(object.clone())).is_some() {
            return Err(RpcClientError::InvalidResponse(
                "batch response repeats an id".to_owned(),
            ));
        }
    }
    if by_id.len() != request_ids.len() {
        return Err(RpcClientError::InvalidResponse(
            "batch response is missing an id".to_owned(),
        ));
    }
    Ok(request_ids
        .iter()
        .filter_map(|id| by_id.remove(id))
        .collect())
}

fn encode_call(
    dialect: Dialect,
    method: &str,
    params: Option<&Value>,
    id: &RpcId,
    options: Option<&Options>,
) -> Result<Vec<u8>, RpcClientError> {
    let mut body = Map::new();
    body.insert(
        "jsonrpc".to_owned(),
        Value::String(dialect.as_str().to_owned()),
    );
    body.insert("method".to_owned(), Value::String(method.to_owned()));
    if let Some(params) = params {
        body.insert("params".to_owned(), params.clone());
    }
    body.insert(
        "id".to_owned(),
        serde_json::to_value(id)
            .map_err(|error| RpcClientError::Serialization(error.to_string()))?,
    );
    if let Some(options) = options {
        if !options_are_empty(options) {
            if dialect == Dialect::V2 {
                return Err(RpcClientError::InvalidResponse(
                    "options require dialect 3.0 or 4.0".to_owned(),
                ));
            }
            body.insert("options".to_owned(), options_value(options)?);
        }
    }
    serde_json::to_vec(&Value::Object(body))
        .map_err(|error| RpcClientError::Serialization(error.to_string()))
}

fn options_are_empty(options: &Options) -> bool {
    matches!(options.stream(), StreamOption::Off)
        && options.ack() == AckMode::Off
        && options.idempotency_key().is_none()
        && options.timeout().is_none()
        && options.trace_id().is_none()
}

fn options_value(options: &Options) -> Result<Value, RpcClientError> {
    let mut body = Map::new();
    match options.stream() {
        StreamOption::Off => {}
        StreamOption::On => {
            body.insert("stream".to_owned(), Value::Bool(true));
        }
        StreamOption::Abort(id) => {
            body.insert(
                "stream".to_owned(),
                serde_json::to_value(id)
                    .map_err(|error| RpcClientError::Serialization(error.to_string()))?,
            );
            body.insert("abort".to_owned(), Value::Bool(true));
        }
    }
    match options.ack() {
        AckMode::Off => {}
        AckMode::Once => {
            body.insert("ack".to_owned(), Value::Bool(true));
        }
        AckMode::Progress => {
            body.insert("ack".to_owned(), Value::String("progress".to_owned()));
        }
    }
    if let Some(key) = options.idempotency_key() {
        body.insert(
            "idempotencyKey".to_owned(),
            Value::String(key.as_str().to_owned()),
        );
    }
    if let Some(timeout) = options.timeout() {
        let millis = u64::try_from(timeout.as_millis()).map_err(|_| {
            RpcClientError::InvalidResponse("timeoutMs does not fit u64".to_owned())
        })?;
        body.insert(
            "timeoutMs".to_owned(),
            serde_json::to_value(millis)
                .map_err(|error| RpcClientError::Serialization(error.to_string()))?,
        );
    }
    if let Some(trace_id) = options.trace_id() {
        body.insert(
            "traceId".to_owned(),
            Value::String(trace_id.as_str().to_owned()),
        );
    }
    Ok(Value::Object(body))
}

fn parse_response(bytes: &[u8], dialect: Dialect, id: &RpcId) -> Result<Value, RpcClientError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| RpcClientError::Serialization(error.to_string()))?;
    let Some(object) = value.as_object() else {
        return Err(RpcClientError::InvalidResponse(
            "expected an object".to_owned(),
        ));
    };
    if object.get("jsonrpc").and_then(Value::as_str) != Some(dialect.as_str()) {
        return Err(RpcClientError::InvalidResponse(
            "response dialect does not match the request".to_owned(),
        ));
    }
    let Some(response_id) = response_id_value(object.get("id")) else {
        return Err(RpcClientError::InvalidResponse("missing id".to_owned()));
    };
    if &response_id != id {
        return Err(RpcClientError::IdMismatch);
    }
    match (object.get("result"), object.get("error")) {
        (Some(result), None) => Ok(result.clone()),
        (None, Some(error)) => {
            let error = serde_json::from_value(error.clone())
                .map_err(|failure| RpcClientError::Serialization(failure.to_string()))?;
            Err(RpcClientError::Remote(error))
        }
        _ => Err(RpcClientError::InvalidResponse(
            "exactly one of result and error is required".to_owned(),
        )),
    }
}

fn response_id(bytes: &[u8]) -> Option<RpcId> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    response_id_value(value.get("id"))
}

fn response_id_value(value: Option<&Value>) -> Option<RpcId> {
    match value {
        Some(Value::Null) => Some(RpcId::Null),
        Some(value) => serde_json::from_value(value.clone()).ok(),
        None => None,
    }
}

async fn cancel_matching<T: RpcClientTransport>(
    transport: &T,
    pending: &mut Outbound,
    finished: &mut HashSet<u64>,
    metrics: &ClientMetrics,
    payload: &[u8],
) {
    let Ok(value) = serde_json::from_slice::<Value>(payload) else {
        return;
    };
    if value.get("method").and_then(Value::as_str) != Some("request.cancel") {
        return;
    }
    let Some(id) = value
        .get("params")
        .and_then(|params| params.get("id"))
        .and_then(|id| serde_json::from_value::<RpcId>(id.clone()).ok())
    else {
        return;
    };
    let tokens: Vec<u64> = pending
        .iter()
        .filter(|(_, entry)| entry.id.as_ref() == Some(&id))
        .map(|(token, _)| *token)
        .collect();
    for token in tokens {
        // The payload itself is the cancel document and is written next.
        finish_cancelled(transport, pending, finished, metrics, token, false).await;
    }
}

async fn finish_cancelled<T: RpcClientTransport>(
    transport: &T,
    pending: &mut Outbound,
    finished: &mut HashSet<u64>,
    metrics: &ClientMetrics,
    token: u64,
    notify: bool,
) {
    let Some(entry) = pending.remove(&token) else {
        debug!(token, "cancel for an unknown token");
        return;
    };
    entry.cancel_stream.cancel();
    finished.insert(token);
    metrics.active_requests.fetch_sub(1, Ordering::Relaxed);
    if notify {
        send_cancel(transport, &entry).await;
    }
    let method = entry.method.clone();
    deliver(
        entry.waiter,
        &method,
        entry.dialect,
        entry.id.as_ref(),
        Err(RpcClientError::Cancelled {
            method: method.clone(),
        }),
    )
    .await;
}

async fn send_cancel<T: RpcClientTransport>(transport: &T, entry: &PendingEntry) {
    if transport.message_flow() == MessageFlow::Unary {
        return;
    }
    let Some(id) = entry.id.as_ref() else {
        return;
    };
    let Ok(bytes) = encode_cancel(entry.dialect, id) else {
        return;
    };
    let _ = transport.send(Bytes::from(bytes)).await;
}

fn encode_cancel(dialect: Dialect, id: &RpcId) -> Result<Vec<u8>, RpcClientError> {
    let id = serde_json::to_value(id)
        .map_err(|error| RpcClientError::Serialization(error.to_string()))?;
    let body = serde_json::json!({
        "jsonrpc": dialect.as_str(),
        "method": "request.cancel",
        "params": { "id": id },
    });
    serde_json::to_vec(&body).map_err(|error| RpcClientError::Serialization(error.to_string()))
}

async fn accept_frame<T: RpcClientTransport>(
    transport: &T,
    pending: &mut Outbound,
    finished: &mut HashSet<u64>,
    metrics: &ClientMetrics,
    token: u64,
    bytes: Bytes,
) {
    if finished.contains(&token) {
        return;
    }
    let frame = trim_frame(&bytes);
    let after = {
        let Some(entry) = pending.get_mut(&token) else {
            metrics.unknown_id.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if entry.terminal {
            return;
        }
        classify_frame(entry, metrics, frame)
    };
    match after {
        FrameAfter::Idle => {}
        FrameAfter::Chunk { sender, seq, data } => {
            if let Some(sender) = sender
                && sender.send(CallEvent::Chunk { seq, data }).await.is_err()
            {
                finish_cancelled(transport, pending, finished, metrics, token, true).await;
            }
        }
        FrameAfter::Ack { sender, progress } => {
            if let Some(sender) = sender {
                let _ = sender.send(CallEvent::Ack { progress }).await;
            }
        }
        FrameAfter::Finish(result) => {
            let Some(entry) = pending.remove(&token) else {
                return;
            };
            if result.is_err() {
                entry.cancel_stream.cancel();
            }
            finished.insert(token);
            metrics.active_requests.fetch_sub(1, Ordering::Relaxed);
            let method = entry.method.clone();
            deliver(
                entry.waiter,
                &method,
                entry.dialect,
                entry.id.as_ref(),
                result,
            )
            .await;
        }
    }
}

enum FrameAfter {
    Idle,
    Chunk {
        sender: Option<mpsc::Sender<CallEvent>>,
        seq: Option<u64>,
        data: Value,
    },
    Ack {
        sender: Option<mpsc::Sender<CallEvent>>,
        progress: Option<Progress>,
    },
    Finish(Result<Option<Bytes>, RpcClientError>),
}

fn classify_frame(entry: &mut PendingEntry, metrics: &ClientMetrics, bytes: &[u8]) -> FrameAfter {
    let message = match decode_message(bytes, all_dialects()) {
        Ok(message) => message,
        Err(error) => {
            return FrameAfter::Finish(Err(RpcClientError::InvalidResponse(error.message)));
        }
    };
    if message.dialect() != entry.dialect {
        return FrameAfter::Finish(Err(RpcClientError::InvalidResponse(
            "response dialect does not match the request".to_owned(),
        )));
    }
    let Some(id) = frame_id(&message) else {
        return FrameAfter::Finish(Err(RpcClientError::InvalidResponse(
            "response frame has no id".to_owned(),
        )));
    };
    if entry.id.as_ref() != Some(&id) {
        metrics.unknown_id.fetch_add(1, Ordering::Relaxed);
        return FrameAfter::Idle;
    }
    match message {
        Message::Ack(ack) => {
            entry.deadline += entry.timeout;
            metrics.protocol_acks.fetch_add(1, Ordering::Relaxed);
            FrameAfter::Ack {
                sender: observed_sender(entry),
                progress: ack_progress(ack.body.as_str()),
            }
        }
        Message::StreamChunk(chunk) => match note_seq(entry, chunk.seq.as_ref(), false) {
            SeqDecision::Ignore => FrameAfter::Idle,
            SeqDecision::Gap => FrameAfter::Finish(Err(RpcClientError::Remote(stream_gap()))),
            SeqDecision::Overflow => {
                FrameAfter::Finish(Err(RpcClientError::Remote(RpcError::internal_error())))
            }
            SeqDecision::Accept(seq) => match serde_json::from_str::<Value>(chunk.data.as_str()) {
                Ok(data) => {
                    entry.deadline += entry.timeout;
                    FrameAfter::Chunk {
                        sender: observed_sender(entry),
                        seq,
                        data,
                    }
                }
                Err(error) => {
                    FrameAfter::Finish(Err(RpcClientError::InvalidResponse(error.to_string())))
                }
            },
        },
        Message::StreamEnd(end) => match note_seq(entry, end.seq.as_ref(), true) {
            SeqDecision::Ignore => FrameAfter::Idle,
            SeqDecision::Gap => FrameAfter::Finish(Err(RpcClientError::Remote(stream_gap()))),
            SeqDecision::Overflow => {
                FrameAfter::Finish(Err(RpcClientError::Remote(RpcError::internal_error())))
            }
            SeqDecision::Accept(_) => match stream_end_bytes(entry.dialect, &end.id, &end) {
                Ok(body) => FrameAfter::Finish(Ok(Some(body))),
                Err(error) => FrameAfter::Finish(Err(error)),
            },
        },
        Message::Success(_) | Message::Failure(_) => match note_seq(entry, None, true) {
            SeqDecision::Ignore => FrameAfter::Idle,
            SeqDecision::Gap | SeqDecision::Overflow => {
                FrameAfter::Finish(Err(RpcClientError::Remote(RpcError::internal_error())))
            }
            SeqDecision::Accept(_) => FrameAfter::Finish(Ok(Some(Bytes::copy_from_slice(bytes)))),
        },
        Message::Request(_) | Message::Notification(_) => FrameAfter::Finish(Err(
            RpcClientError::InvalidResponse("expected a response frame".to_owned()),
        )),
    }
}

fn observed_sender(entry: &PendingEntry) -> Option<mpsc::Sender<CallEvent>> {
    match &entry.waiter {
        Waiter::Observed(sender) => Some(sender.clone()),
        Waiter::Value(_) => None,
    }
}

fn frame_id(message: &Message<'_>) -> Option<RpcId> {
    match message {
        Message::Success(message) => Some(message.id.clone()),
        Message::Failure(message) => Some(message.id.clone()),
        Message::Ack(message) => Some(message.id.clone()),
        Message::StreamChunk(message) => Some(message.id.clone()),
        Message::StreamEnd(message) => Some(message.id.clone()),
        Message::Request(message) => message.id.clone(),
        Message::Notification(_) => None,
    }
}

enum SeqDecision {
    Accept(Option<u64>),
    Ignore,
    Gap,
    Overflow,
}

fn note_seq(
    entry: &mut PendingEntry,
    seq: Option<&serde_json::Number>,
    terminal: bool,
) -> SeqDecision {
    if entry.terminal {
        return SeqDecision::Ignore;
    }
    let Some(seq) = seq else {
        if terminal {
            entry.terminal = true;
        }
        return SeqDecision::Accept(None);
    };
    let Some(seq) = seq.as_u64() else {
        return SeqDecision::Gap;
    };
    if seq < entry.next_seq {
        return SeqDecision::Ignore;
    }
    if seq > entry.next_seq {
        return SeqDecision::Gap;
    }
    if terminal {
        entry.terminal = true;
        return SeqDecision::Accept(Some(seq));
    }
    match entry.next_seq.checked_add(1) {
        Some(next) => {
            entry.next_seq = next;
            SeqDecision::Accept(Some(seq))
        }
        None => SeqDecision::Overflow,
    }
}

fn ack_progress(body: &str) -> Option<Progress> {
    let value: Value = serde_json::from_str(body).ok()?;
    let current = value.get("progress")?.as_u64()?;
    let total = value.get("total").and_then(Value::as_u64);
    Some(Progress::new(current, total))
}

fn stream_end_bytes(
    dialect: Dialect,
    id: &RpcId,
    end: &StreamEnd<'_>,
) -> Result<Bytes, RpcClientError> {
    if let Some(error) = &end.error {
        let mut rpc = RpcError::new(error.code, error.message.as_ref());
        if let Some(data) = &error.data {
            let data = serde_json::from_str(data.as_str())
                .map_err(|failure| RpcClientError::InvalidResponse(failure.to_string()))?;
            rpc = rpc.with_data(data);
        }
        return document(dialect, id, serde_json::json!({ "error": rpc }));
    }
    let Some(result) = &end.result else {
        return Err(RpcClientError::InvalidResponse(
            "stream end has no result".to_owned(),
        ));
    };
    let result = serde_json::from_str::<Value>(result.as_str())
        .map_err(|failure| RpcClientError::InvalidResponse(failure.to_string()))?;
    document(dialect, id, serde_json::json!({ "result": result }))
}

fn document(dialect: Dialect, id: &RpcId, mut body: Value) -> Result<Bytes, RpcClientError> {
    let Some(object) = body.as_object_mut() else {
        return Err(RpcClientError::InvalidResponse(
            "response frame is not an object".to_owned(),
        ));
    };
    object.insert(
        "jsonrpc".to_owned(),
        Value::String(dialect.as_str().to_owned()),
    );
    object.insert(
        "id".to_owned(),
        serde_json::to_value(id)
            .map_err(|error| RpcClientError::Serialization(error.to_string()))?,
    );
    serde_json::to_vec(&body)
        .map(Bytes::from)
        .map_err(|error| RpcClientError::Serialization(error.to_string()))
}

fn stream_gap() -> RpcError {
    RpcError::internal_error().with_data(serde_json::json!({ "reason": "stream_gap" }))
}

fn trim_frame(bytes: &[u8]) -> &[u8] {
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

fn all_dialects() -> DialectSet {
    let mut dialects = DialectSet::v2_only();
    dialects.insert(Dialect::V3);
    dialects.insert(Dialect::V4);
    dialects
}

async fn close_exchange(
    pending: &mut Outbound,
    finished: &mut HashSet<u64>,
    metrics: &ClientMetrics,
    token: u64,
) {
    let Some(entry) = pending.remove(&token) else {
        return;
    };
    finished.insert(token);
    metrics.active_requests.fetch_sub(1, Ordering::Relaxed);
    let method = entry.method.clone();
    deliver(
        entry.waiter,
        &method,
        entry.dialect,
        entry.id.as_ref(),
        Err(RpcClientError::MissingResponse),
    )
    .await;
}

fn accept_inbound(
    dispatcher: &InboundDispatcher,
    incoming: &mut IncomingTable,
    tx: &mpsc::Sender<SessionCommand>,
    message: InboundMessage,
) {
    let InboundRequest {
        jsonrpc,
        method,
        params,
        id,
    } = match parse_inbound(&message.bytes) {
        InboundKind::Notification => {
            message.respond(None);
            return;
        }
        InboundKind::Invalid { jsonrpc, id } => {
            message.respond(Some(encode_inbound(
                &jsonrpc,
                &id,
                Err(RpcError::invalid_request()),
            )));
            return;
        }
        InboundKind::Request(request) => request,
    };
    if incoming.contains_key(&id) {
        let error =
            RpcError::invalid_request().with_data(serde_json::json!({ "reason": "duplicate_id" }));
        message.respond(Some(encode_inbound(&jsonrpc, &id, Err(error))));
        return;
    }
    let cancel = CancellationToken::new();
    incoming.insert(id.clone(), cancel.clone());
    let dispatcher = dispatcher.clone();
    let tx = tx.clone();
    tokio::spawn(async move {
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            result = dispatcher.dispatch(method, params) => Some(result),
        };
        match result {
            Some(result) => message.respond(Some(encode_inbound(&jsonrpc, &id, result))),
            None => message.respond(None),
        }
        let _ = tx.send(SessionCommand::InboundFinished { id }).await;
    });
}

struct InboundRequest {
    jsonrpc: String,
    method: String,
    params: Option<Value>,
    id: RpcId,
}

enum InboundKind {
    Notification,
    Invalid { jsonrpc: String, id: RpcId },
    Request(InboundRequest),
}

fn parse_inbound(bytes: &[u8]) -> InboundKind {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return InboundKind::Invalid {
            jsonrpc: VERSION.to_owned(),
            id: RpcId::Null,
        };
    };
    let Some(object) = value.as_object() else {
        return InboundKind::Invalid {
            jsonrpc: VERSION.to_owned(),
            id: RpcId::Null,
        };
    };
    let jsonrpc = object
        .get("jsonrpc")
        .and_then(Value::as_str)
        .unwrap_or(VERSION)
        .to_owned();
    let Some(method) = object.get("method").and_then(Value::as_str) else {
        let id = object
            .get("id")
            .and_then(|id| serde_json::from_value(id.clone()).ok())
            .unwrap_or(RpcId::Null);
        return InboundKind::Invalid { jsonrpc, id };
    };
    if method.is_empty() {
        let id = object
            .get("id")
            .and_then(|id| serde_json::from_value(id.clone()).ok())
            .unwrap_or(RpcId::Null);
        return InboundKind::Invalid { jsonrpc, id };
    }
    if !object.contains_key("id") {
        return InboundKind::Notification;
    }
    let Some(id) = object
        .get("id")
        .and_then(|id| serde_json::from_value(id.clone()).ok())
    else {
        return InboundKind::Invalid {
            jsonrpc,
            id: RpcId::Null,
        };
    };
    let params = match object.get("params") {
        None => None,
        Some(params) if params.is_object() || params.is_array() => Some(params.clone()),
        Some(_) => return InboundKind::Invalid { jsonrpc, id },
    };
    InboundKind::Request(InboundRequest {
        jsonrpc,
        method: method.to_owned(),
        params,
        id,
    })
}

fn encode_inbound(jsonrpc: &str, id: &RpcId, result: Result<Value, RpcError>) -> Bytes {
    let encoded = match result {
        Ok(result) => serde_json::to_vec(&RpcSuccess {
            jsonrpc: jsonrpc.to_owned(),
            result,
            id: id.clone(),
        }),
        Err(error) => serde_json::to_vec(&RpcFailure {
            jsonrpc: jsonrpc.to_owned(),
            error,
            id: id.clone(),
        }),
    };
    Bytes::from(encoded.unwrap_or_else(|_| {
        br#"{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":null}"#
            .to_vec()
    }))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use json_rpc_transport::{ExchangeFuture, InboundMessage};
    use serde_json::{Value, json};

    use super::*;

    struct Scripted {
        replies: Mutex<VecDeque<Vec<u8>>>,
        seen: Mutex<Vec<Value>>,
    }

    impl Scripted {
        fn new(replies: Vec<Vec<u8>>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                seen: Mutex::new(Vec::new()),
            }
        }

        fn seen(&self) -> Vec<Value> {
            self.seen
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
        }
    }

    impl RpcClientTransport for Scripted {
        fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
            let value = serde_json::from_slice(&message).unwrap_or(Value::Null);
            self.seen
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(value);
            let reply = self
                .replies
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .pop_front();
            Box::pin(async move { Ok(reply.map(Bytes::from)) })
        }
    }

    struct Pend;

    impl RpcClientTransport for Pend {
        fn send<'a>(&'a self, _message: Bytes) -> ClientTransportFuture<'a> {
            Box::pin(std::future::pending())
        }
    }

    fn offer_all() -> DialectPreference {
        let mut dialects = DialectSet::v2_only();
        dialects.insert(Dialect::V3);
        dialects.insert(Dialect::V4);
        let mut features = FeatureSet::default();
        for feature in [
            Feature::Stream,
            Feature::Ack,
            Feature::Progress,
            Feature::Bidirectional,
            Feature::Idempotency,
            Feature::Abort,
            Feature::Events,
        ] {
            features.insert(feature);
        }
        DialectPreference::Offer { dialects, features }
    }

    fn failure(code: i64) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "error": {"code": code, "message": "Method not found"},
            "id": 0
        }))
        .unwrap()
    }

    fn negotiated(dialect: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "result": {"dialect": dialect, "features": [], "maxMessageBytes": 1},
            "id": 0
        }))
        .unwrap()
    }

    fn echo(dialect: &str, id: u64) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "jsonrpc": dialect,
            "result": 7,
            "id": id
        }))
        .unwrap()
    }

    async fn until(mut ready: impl FnMut() -> bool) {
        for _ in 0..50 {
            if ready() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition was not met");
    }

    #[tokio::test(start_paused = true)]
    async fn ack_shifts_the_deadline_and_request_value_returns_the_result() {
        let client = RpcClient::new_with_config(
            Pend,
            RpcClientConfig {
                request_timeout: Duration::from_millis(50),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        let call = {
            let client = client.clone();
            tokio::spawn(async move { client.request_value("echo", Some(json!(1))).await })
        };
        until(|| client.metrics().active_requests == 1).await;
        client
            .state
            .commands
            .send(SessionCommand::Ack {
                token: 1,
                progress: None,
            })
            .await
            .unwrap();
        until(|| client.metrics().protocol_acks == 1).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        let body = echo("2.0", 1);
        client
            .state
            .commands
            .send(SessionCommand::Complete {
                token: 1,
                result: Ok(Some(Bytes::from(body))),
            })
            .await
            .unwrap();
        let value = call.await.unwrap().unwrap();
        assert_eq!(value, json!(7));
        client
            .state
            .commands
            .send(SessionCommand::Complete {
                token: 1,
                result: Ok(Some(Bytes::from(echo("2.0", 1)))),
            })
            .await
            .unwrap();
        until(|| client.metrics().duplicate_terminal == 1).await;
        client
            .state
            .commands
            .send(SessionCommand::Complete {
                token: 99,
                result: Ok(Some(Bytes::from(echo("2.0", 99)))),
            })
            .await
            .unwrap();
        until(|| client.metrics().unknown_id == 1).await;
        client
            .state
            .commands
            .send(SessionCommand::Cancel { token: 40 })
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn observed_call_yields_ack_then_success() {
        let client = RpcClient::new_with_config(
            Pend,
            RpcClientConfig {
                request_timeout: Duration::from_millis(50),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        let mut events = client.request_observed("echo", None, None).await.unwrap();
        until(|| client.metrics().active_requests == 1).await;
        client
            .state
            .commands
            .send(SessionCommand::Ack {
                token: 1,
                progress: Some(Progress::new(1, None)),
            })
            .await
            .unwrap();
        client
            .state
            .commands
            .send(SessionCommand::Complete {
                token: 1,
                result: Ok(Some(Bytes::from(echo("2.0", 1)))),
            })
            .await
            .unwrap();
        assert_eq!(
            events.recv().await,
            Some(CallEvent::Ack {
                progress: Some(Progress::new(1, None))
            })
        );
        assert_eq!(events.recv().await, Some(CallEvent::Success(json!(7))));
    }

    fn offer_v4() -> DialectPreference {
        DialectPreference::Offer {
            dialects: DialectSet::only(Dialect::V4),
            features: FeatureSet::default(),
        }
    }

    #[tokio::test]
    async fn a_new_connection_writes_4_and_stay_v2_writes_2() {
        let opened = Arc::new(Scripted::new(vec![echo("4.0", 1)]));
        let client = RpcClient::new_with_config(
            Arc::clone(&opened),
            RpcClientConfig {
                dialect: offer_v4(),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        assert_eq!(client.request_value("echo", None).await.unwrap(), json!(7));
        let seen = opened.seen();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["jsonrpc"], "4.0");
        assert_eq!(seen[0]["method"], "echo");

        let stay = Arc::new(Scripted::new(vec![echo("2.0", 1)]));
        let client = RpcClient::new_with_config(
            Arc::clone(&stay),
            RpcClientConfig {
                dialect: DialectPreference::StayV2,
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        assert_eq!(client.request_value("echo", None).await.unwrap(), json!(7));
        let seen = stay.seen();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["jsonrpc"], "2.0");
        assert_eq!(seen[0]["method"], "echo");
    }

    #[test]
    fn a_2_document_with_options_is_invalid_request() {
        let plain = br#"{"jsonrpc":"2.0","method":"ping","id":1}"#;
        let message = decode_message(plain, DialectSet::v2_only()).unwrap();
        assert_eq!(message.dialect().as_str(), "2.0");
        let with_options =
            br#"{"jsonrpc":"2.0","method":"ping","id":1,"options":{"stream":true}}"#;
        let error = decode_message(with_options, DialectSet::v2_only()).unwrap_err();
        assert_eq!(error.code, -32600);
    }

    #[tokio::test]
    async fn negotiate_failure_stays_on_2_and_success_selects_the_dialect() {
        let missing = Arc::new(Scripted::new(vec![failure(-32601), echo("2.0", 1)]));
        let client = RpcClient::new_with_config(
            Arc::clone(&missing),
            RpcClientConfig {
                dialect: offer_all(),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            client.request_value("echo", Some(json!(1))).await.unwrap(),
            json!(7)
        );
        let seen = missing.seen();
        assert_eq!(seen[0]["method"], "rpc.negotiate");
        assert_eq!(seen[1]["jsonrpc"], "2.0");
        assert_eq!(seen[1]["method"], "echo");

        for (dialect, reply) in [("3.0", negotiated("3.0")), ("4.0", negotiated("4.0"))] {
            let script = Arc::new(Scripted::new(vec![reply, echo(dialect, 1)]));
            let client = RpcClient::new_with_config(
                Arc::clone(&script),
                RpcClientConfig {
                    dialect: offer_all(),
                    ..RpcClientConfig::default()
                },
            )
            .unwrap();
            assert_eq!(client.request_value("echo", None).await.unwrap(), json!(7));
            assert_eq!(script.seen()[1]["jsonrpc"], dialect);
        }

        let stay = Arc::new(Scripted::new(vec![echo("2.0", 1)]));
        let client = RpcClient::new(Arc::clone(&stay));
        assert_eq!(client.request_value("echo", None).await.unwrap(), json!(7));
        assert_eq!(stay.seen().len(), 1);
        assert_eq!(stay.seen()[0]["method"], "echo");
    }

    struct Holding {
        sent: Mutex<Vec<Value>>,
    }

    impl Holding {
        fn new() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
            }
        }

        fn sent(&self) -> Vec<Value> {
            self.sent
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
        }

        fn record(&self, message: &[u8]) {
            let value = serde_json::from_slice(message).unwrap_or(Value::Null);
            self.sent
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(value);
        }
    }

    impl RpcClientTransport for Holding {
        fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
            self.record(&message);
            Box::pin(async move { Ok(None) })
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
            self.record(&message);
            Box::pin(async move {
                let (tx, rx) = mpsc::channel(buffer.max(1));
                tokio::spawn(async move {
                    cancel.cancelled().await;
                    drop(tx);
                });
                Ok(rx)
            })
        }
    }

    fn cancel_notification(transport: &Holding) -> Option<Value> {
        transport
            .sent()
            .into_iter()
            .find(|value| value.get("method").and_then(Value::as_str) == Some("request.cancel"))
    }

    fn assert_cancel(value: &Value) {
        assert!(value.get("id").is_none());
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["method"], "request.cancel");
        assert_eq!(value["params"]["id"], 1);
    }

    #[tokio::test]
    async fn duplex_drop_sends_request_cancel() {
        let transport = Arc::new(Holding::new());
        let client = RpcClient::new(Arc::clone(&transport));
        let events = client.request_observed("echo", None, None).await.unwrap();
        until(|| {
            transport
                .sent()
                .iter()
                .any(|value| value.get("method").and_then(Value::as_str) == Some("echo"))
        })
        .await;
        drop(events);
        until(|| cancel_notification(&transport).is_some()).await;
        assert_cancel(&cancel_notification(&transport).unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn duplex_expire_sends_request_cancel_and_reports_timeout() {
        let transport = Arc::new(Holding::new());
        let client = RpcClient::new_with_config(
            Arc::clone(&transport),
            RpcClientConfig {
                request_timeout: Duration::from_millis(50),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        let mut events = client.request_observed("echo", None, None).await.unwrap();
        until(|| {
            transport
                .sent()
                .iter()
                .any(|value| value.get("method").and_then(Value::as_str) == Some("echo"))
        })
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        until(|| cancel_notification(&transport).is_some()).await;
        assert_cancel(&cancel_notification(&transport).unwrap());
        match events.recv().await {
            Some(CallEvent::Failure(error)) => assert_eq!(error.code, -32008),
            other => panic!("expected timeout, got {other:?}"),
        }
    }

    struct PipeState {
        inbound: Mutex<VecDeque<Bytes>>,
        replies: Mutex<Vec<tokio::sync::oneshot::Receiver<Option<Bytes>>>>,
        accepts: AtomicUsize,
        flow: MessageFlow,
        held: Mutex<Vec<mpsc::Sender<Result<Bytes, TransportError>>>>,
    }

    struct Pipe {
        state: Arc<PipeState>,
    }

    impl Pipe {
        fn new(flow: MessageFlow, inbound: Vec<Bytes>) -> (Self, Arc<PipeState>) {
            let state = Arc::new(PipeState {
                inbound: Mutex::new(inbound.into()),
                replies: Mutex::new(Vec::new()),
                accepts: AtomicUsize::new(0),
                flow,
                held: Mutex::new(Vec::new()),
            });
            (
                Self {
                    state: Arc::clone(&state),
                },
                state,
            )
        }
    }

    impl RpcClientTransport for Pipe {
        fn send<'a>(&'a self, _message: Bytes) -> ClientTransportFuture<'a> {
            Box::pin(async move { Ok(Some(Bytes::from(echo("2.0", 1)))) })
        }

        fn message_flow(&self) -> MessageFlow {
            self.state.flow
        }

        fn open_exchange<'a>(
            &'a self,
            _message: Bytes,
            _cancel: CancellationToken,
            buffer: usize,
        ) -> ExchangeFuture<'a> {
            let state = Arc::clone(&self.state);
            Box::pin(async move {
                let (tx, rx) = mpsc::channel(buffer.max(1));
                state
                    .held
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push(tx);
                Ok(rx)
            })
        }

        fn accept_inbound<'a>(&'a self) -> json_rpc_transport::InboundFuture<'a> {
            let state = Arc::clone(&self.state);
            Box::pin(async move {
                let next = state
                    .inbound
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .pop_front();
                match next {
                    Some(bytes) => {
                        state.accepts.fetch_add(1, Ordering::Relaxed);
                        let (message, reply) = InboundMessage::new(bytes);
                        state
                            .replies
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .push(reply);
                        Ok(message)
                    }
                    None => std::future::pending().await,
                }
            })
        }
    }

    fn request_bytes(id: Value) -> Bytes {
        Bytes::from(
            serde_json::to_vec(&json!({
                "jsonrpc": "2.0",
                "method": "server.ping",
                "id": id
            }))
            .unwrap(),
        )
    }

    async fn next_reply(state: &PipeState, index: usize) -> Option<Bytes> {
        for _ in 0..200 {
            let received = {
                let mut replies = state
                    .replies
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if replies.len() > index {
                    match replies[index].try_recv() {
                        Ok(body) => Some(body),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => None,
                        Err(tokio::sync::oneshot::error::TryRecvError::Closed) => Some(None),
                    }
                } else {
                    None
                }
            };
            if let Some(body) = received {
                return body;
            }
            tokio::task::yield_now().await;
        }
        panic!("inbound reply {index} did not arrive");
    }

    #[tokio::test]
    async fn inbound_result_does_not_complete_request_value() {
        let (pipe, state) = Pipe::new(MessageFlow::OrderedDuplex, vec![request_bytes(json!(1))]);
        let client = RpcClient::new_with_config(
            pipe,
            RpcClientConfig {
                inbound: InboundDispatcher::from_sync(|_method, _params| Ok(json!("inbound"))),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        let caller = client.clone();
        let call = tokio::spawn(async move { caller.request_value("echo", None).await });
        until(|| state.accepts.load(Ordering::Relaxed) == 1).await;
        let body = next_reply(&state, 0).await.expect("inbound reply");
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["id"], 1);
        assert_eq!(value["result"], "inbound");
        assert!(value.get("error").is_none());
        let finished = tokio::time::timeout(Duration::from_millis(50), call).await;
        assert!(finished.is_err());
        assert_eq!(client.metrics().active_requests, 1);
    }

    fn gate() -> (
        tokio::sync::watch::Sender<bool>,
        tokio::sync::watch::Receiver<bool>,
        tokio::sync::watch::Sender<bool>,
        tokio::sync::watch::Receiver<bool>,
    ) {
        let started = tokio::sync::watch::channel(false);
        let release = tokio::sync::watch::channel(false);
        (started.0, started.1, release.0, release.1)
    }

    #[tokio::test]
    async fn duplicate_inbound_id_rejects_the_second_request() {
        let (pipe, state) = Pipe::new(
            MessageFlow::OrderedDuplex,
            vec![request_bytes(json!(7)), request_bytes(json!(7))],
        );
        let (started_tx, mut started_rx, release_tx, release_rx) = gate();
        let client = RpcClient::new_with_config(
            pipe,
            RpcClientConfig {
                inbound: InboundDispatcher::new(move |_method, _params| {
                    let started_tx = started_tx.clone();
                    let mut release_rx = release_rx.clone();
                    async move {
                        let _ = started_tx.send(true);
                        let _ = release_rx.wait_for(|open| *open).await;
                        Ok(json!("first"))
                    }
                }),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        started_rx.wait_for(|open| *open).await.unwrap();
        let duplicate = next_reply(&state, 1).await.expect("duplicate reply");
        let duplicate: Value = serde_json::from_slice(&duplicate).unwrap();
        assert_eq!(duplicate["error"]["code"], -32600);
        assert_eq!(duplicate["error"]["data"]["reason"], "duplicate_id");
        assert_eq!(duplicate["id"], 7);
        release_tx.send(true).unwrap();
        let first = next_reply(&state, 0).await.expect("first reply");
        let first: Value = serde_json::from_slice(&first).unwrap();
        assert_eq!(first["result"], "first");
        assert_eq!(first["id"], 7);
        drop(client);
    }

    #[tokio::test]
    async fn two_null_ids_are_one_incoming_key() {
        let (pipe, state) = Pipe::new(
            MessageFlow::OrderedDuplex,
            vec![request_bytes(Value::Null), request_bytes(Value::Null)],
        );
        let (started_tx, mut started_rx, release_tx, release_rx) = gate();
        let client = RpcClient::new_with_config(
            pipe,
            RpcClientConfig {
                inbound: InboundDispatcher::new(move |_method, _params| {
                    let started_tx = started_tx.clone();
                    let mut release_rx = release_rx.clone();
                    async move {
                        let _ = started_tx.send(true);
                        let _ = release_rx.wait_for(|open| *open).await;
                        Ok(Value::Null)
                    }
                }),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        started_rx.wait_for(|open| *open).await.unwrap();
        let duplicate = next_reply(&state, 1).await.expect("duplicate null");
        let duplicate: Value = serde_json::from_slice(&duplicate).unwrap();
        assert_eq!(duplicate["id"], Value::Null);
        assert_eq!(duplicate["error"]["data"]["reason"], "duplicate_id");
        release_tx.send(true).unwrap();
        drop(client);
    }

    #[tokio::test]
    async fn default_inbound_dispatcher_is_method_not_found() {
        let (pipe, state) = Pipe::new(MessageFlow::OrderedDuplex, vec![request_bytes(json!(4))]);
        let client = RpcClient::new(pipe);
        let body = next_reply(&state, 0).await.expect("default reply");
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["error"]["code"], -32601);
        assert_eq!(value["id"], 4);
        drop(client);
    }

    #[tokio::test]
    async fn notification_reply_stays_empty_and_missing_cancel_is_ok() {
        let note = Bytes::from_static(br#"{"jsonrpc":"2.0","method":"note","params":{"a":1}}"#);
        let (pipe, state) = Pipe::new(MessageFlow::OrderedDuplex, vec![note]);
        let client = RpcClient::new(pipe);
        client.cancel_incoming(RpcId::number(99)).await.unwrap();
        assert!(next_reply(&state, 0).await.is_none());
    }

    #[tokio::test]
    async fn cancel_of_a_live_inbound_id_stops_the_handler() {
        let (pipe, state) = Pipe::new(MessageFlow::OrderedDuplex, vec![request_bytes(json!(5))]);
        let (started_tx, mut started_rx) = tokio::sync::watch::channel(false);
        let client = RpcClient::new_with_config(
            pipe,
            RpcClientConfig {
                inbound: InboundDispatcher::new(move |_method, _params| {
                    let started_tx = started_tx.clone();
                    async move {
                        let _ = started_tx.send(true);
                        std::future::pending::<Result<Value, RpcError>>().await
                    }
                }),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        started_rx.wait_for(|open| *open).await.unwrap();
        client.cancel_incoming(RpcId::number(5)).await.unwrap();
        assert!(next_reply(&state, 0).await.is_none());
    }

    #[tokio::test]
    async fn unordered_duplex_does_not_accept_inbound() {
        let (pipe, state) = Pipe::new(MessageFlow::UnorderedDuplex, vec![request_bytes(json!(1))]);
        let client = RpcClient::new(pipe);
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(state.accepts.load(Ordering::Relaxed), 0);
        drop(client);
    }

    struct Probe {
        pings: Arc<AtomicUsize>,
        restores: Arc<AtomicUsize>,
        reconnects: Arc<AtomicUsize>,
        closed: Arc<AtomicBool>,
        fail_ping: bool,
        fail_restore: bool,
        ping: bool,
        reconnect: bool,
        close_ok: bool,
    }

    impl Probe {
        fn live() -> Self {
            Self {
                pings: Arc::new(AtomicUsize::new(0)),
                restores: Arc::new(AtomicUsize::new(0)),
                reconnects: Arc::new(AtomicUsize::new(0)),
                closed: Arc::new(AtomicBool::new(false)),
                fail_ping: true,
                fail_restore: false,
                ping: true,
                reconnect: false,
                close_ok: false,
            }
        }
    }

    impl RpcClientTransport for Probe {
        fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
            let closed = self.closed.load(Ordering::Relaxed);
            Box::pin(async move {
                if closed {
                    return Err(TransportError::new("connection closed"));
                }
                let value: Value = serde_json::from_slice(&message).unwrap_or(Value::Null);
                let id = value.get("id").cloned().unwrap_or(Value::Null);
                let body = json!({"jsonrpc": "2.0", "id": id, "result": "ok"});
                Ok(Some(Bytes::from(serde_json::to_vec(&body).unwrap())))
            })
        }

        fn supports_transport_ping(&self) -> bool {
            self.ping
        }

        fn transport_ping<'a>(&'a self) -> json_rpc_transport::ControlFuture<'a> {
            let pings = Arc::clone(&self.pings);
            let fail = self.fail_ping;
            Box::pin(async move {
                pings.fetch_add(1, Ordering::Relaxed);
                if fail {
                    Err(TransportError::new("ping failed"))
                } else {
                    Ok(())
                }
            })
        }

        fn restore<'a>(&'a self) -> json_rpc_transport::ControlFuture<'a> {
            let restores = Arc::clone(&self.restores);
            let fail = self.fail_restore;
            Box::pin(async move {
                restores.fetch_add(1, Ordering::Relaxed);
                if fail {
                    Err(TransportError::new("restore failed"))
                } else {
                    Ok(())
                }
            })
        }

        fn supports_reconnect(&self) -> bool {
            self.reconnect
        }

        fn reconnect<'a>(&'a self) -> json_rpc_transport::ControlFuture<'a> {
            let reconnects = Arc::clone(&self.reconnects);
            Box::pin(async move {
                reconnects.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
        }

        fn close<'a>(&'a self) -> json_rpc_transport::ControlFuture<'a> {
            if !self.close_ok {
                return Box::pin(std::future::ready(Err(TransportError::new(
                    "close is not available",
                ))));
            }
            let closed = Arc::clone(&self.closed);
            Box::pin(async move {
                closed.store(true, Ordering::Relaxed);
                Ok(())
            })
        }
    }

    fn liveness_config(period: Duration) -> RpcClientConfig {
        RpcClientConfig {
            liveness: ClientLivenessConfig {
                ping_frequency: Some(period),
                max_missed_pongs: 3,
            },
            ..RpcClientConfig::default()
        }
    }

    async fn settle() {
        for _ in 0..40 {
            tokio::task::yield_now().await;
        }
    }

    async fn until_count(counter: &AtomicUsize, expected: usize, period: Duration) {
        tokio::time::advance(period).await;
        for _ in 0..40 {
            if counter.load(Ordering::Relaxed) >= expected {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("count stayed at {}", counter.load(Ordering::Relaxed));
    }

    #[tokio::test(start_paused = true)]
    async fn two_misses_keep_the_session_and_the_third_calls_restore() {
        let period = Duration::from_secs(1);
        let probe = Probe::live();
        let pings = Arc::clone(&probe.pings);
        let restores = Arc::clone(&probe.restores);
        let client = RpcClient::new_with_config(probe, liveness_config(period)).unwrap();
        let rejected = client.set_max_missed_pongs(0).unwrap_err();
        assert!(
            rejected
                .to_string()
                .contains("max_missed_pongs must be at least 1"),
            "{rejected}"
        );
        settle().await;
        assert_eq!(pings.load(Ordering::Relaxed), 0);
        until_count(&pings, 1, period).await;
        until_count(&pings, 2, period).await;
        assert_eq!(restores.load(Ordering::Relaxed), 0);
        assert_eq!(
            client.request_value("echo", None).await.unwrap(),
            json!("ok")
        );
        until_count(&pings, 3, period).await;
        settle().await;
        assert_eq!(restores.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn frequency_on_a_transport_without_ping_fails_before_the_loop() {
        let mut probe = Probe::live();
        probe.ping = false;
        let pings = Arc::clone(&probe.pings);
        let error = match RpcClient::new_with_config(probe, liveness_config(Duration::from_secs(1)))
        {
            Ok(_client) => panic!("a transport without ping must not start"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("transport ping is not available"),
            "{error}"
        );
        assert_eq!(pings.load(Ordering::Relaxed), 0);
        let mut quiet = Probe::live();
        quiet.ping = false;
        let client = RpcClient::new(quiet);
        let error = client
            .set_ping_frequency(Some(Duration::from_secs(1)))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("transport ping is not available"),
            "{error}"
        );
        let zero = client.set_ping_frequency(Some(Duration::ZERO)).unwrap_err();
        assert!(
            zero.to_string()
                .contains("ping_frequency must be greater than zero"),
            "{zero}"
        );
    }

    #[tokio::test]
    async fn zero_liveness_limits_are_rejected() {
        let mut config = liveness_config(Duration::ZERO);
        let error = match RpcClient::new_with_config(Probe::live(), config.clone()) {
            Ok(_client) => panic!("zero ping_frequency must be rejected"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("ping_frequency must be greater than zero"),
            "{error}"
        );
        config.liveness.ping_frequency = None;
        config.liveness.max_missed_pongs = 0;
        let error = match RpcClient::new_with_config(Probe::live(), config) {
            Ok(_client) => panic!("zero max_missed_pongs must be rejected"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("max_missed_pongs must be at least 1"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn close_rejects_the_next_send_and_a_second_close_succeeds() {
        let mut probe = Probe::live();
        probe.close_ok = true;
        probe.fail_ping = false;
        RpcClientTransport::close(&probe).await.unwrap();
        let error = probe.send(Bytes::from_static(b"{}")).await.unwrap_err();
        assert_eq!(error.to_string(), "connection closed");
        RpcClientTransport::close(&probe).await.unwrap();
        let error = RpcClientTransport::close(&Pend).await.unwrap_err();
        assert_eq!(error.to_string(), "close is not available");
    }

    #[tokio::test(start_paused = true)]
    async fn failed_restore_reconnects_once_inside_the_pause_budget() {
        let period = Duration::from_secs(1);
        let mut probe = Probe::live();
        probe.fail_restore = true;
        probe.reconnect = true;
        let pings = Arc::clone(&probe.pings);
        let restores = Arc::clone(&probe.restores);
        let reconnects = Arc::clone(&probe.reconnects);
        let _client = RpcClient::new_with_config(probe, liveness_config(period)).unwrap();
        settle().await;
        until_count(&pings, 1, period).await;
        until_count(&pings, 2, period).await;
        until_count(&pings, 3, period).await;
        settle().await;
        assert_eq!(restores.load(Ordering::Relaxed), 3);
        assert_eq!(reconnects.load(Ordering::Relaxed), 0);
        until_count(&reconnects, 1, period).await;
        assert_eq!(reconnects.load(Ordering::Relaxed), 1);
    }

    fn element(method: &str) -> BatchElement {
        BatchElement {
            method: method.to_owned(),
            params: None,
            options: None,
            notification: false,
        }
    }

    fn invalid(error: RpcClientError) -> String {
        match error {
            RpcClientError::InvalidResponse(message) => message,
            other => panic!("expected InvalidResponse, got {other}"),
        }
    }

    #[tokio::test]
    async fn batch_reorders_responses_and_leaves_a_unary_call_alone() {
        let transport = Split::new();
        let client = RpcClient::new(Arc::clone(&transport));
        let unary = client.request_value("echo", None);
        let binding = [element("slow"), element("fast")];
        let batch = client.batch(&binding);
        let (unary, batch) = tokio::join!(unary, batch);
        assert_eq!(unary.unwrap(), json!("unary"));
        let batch = batch.unwrap();
        let first = batch[0]["id"].as_u64().unwrap();
        let second = batch[1]["id"].as_u64().unwrap();
        assert!(first < second);
        assert_eq!(batch[0]["result"], batch[0]["id"]);
        assert_eq!(batch[1]["result"], batch[1]["id"]);
        assert_eq!(transport.exchanges.load(Ordering::Relaxed), 1);
        assert_eq!(transport.batches.lock().expect("batches").len(), 1);
    }

    #[tokio::test]
    async fn an_empty_batch_and_dialect_2_options_are_not_sent() {
        let script = Arc::new(Scripted::new(vec![]));
        let client = RpcClient::new(Arc::clone(&script));
        assert_eq!(invalid(client.batch(&[]).await.unwrap_err()), "batch is empty");
        let options = Options::with_idempotency_key(IdempotencyKey::try_from("retry-1").unwrap());
        let error = client
            .batch(&[BatchElement {
                method: "echo".to_owned(),
                params: None,
                options: Some(options),
                notification: false,
            }])
            .await
            .unwrap_err();
        assert!(invalid(error).contains("options require dialect 3.0 or 4.0"));
        assert!(script.seen().is_empty());
    }

    #[tokio::test]
    async fn a_notification_batch_does_not_wait_for_a_body() {
        let script = Arc::new(Scripted::new(vec![br#"{"not":"a body"}"#.to_vec()]));
        let client = RpcClient::new(Arc::clone(&script));
        let values = client
            .batch(&[BatchElement {
                method: "note".to_owned(),
                params: Some(json!({"a": 1})),
                options: None,
                notification: true,
            }])
            .await
            .unwrap();
        assert!(values.is_empty());
        let sent = script.seen();
        assert_eq!(sent.len(), 1);
        assert!(sent[0][0].get("id").is_none());
        assert!(sent[0][0].get("options").is_none());
        assert_eq!(script.seen().len(), 1);
    }

    #[tokio::test]
    async fn a_batch_puts_the_idempotency_key_on_the_element() {
        let reply = serde_json::to_vec(&json!([
            {"jsonrpc": "3.0", "result": {"n": 1}, "id": 1}
        ]))
        .unwrap();
        let script = Arc::new(Scripted::new(vec![negotiated("3.0"), reply]));
        let client = RpcClient::new_with_config(
            Arc::clone(&script),
            RpcClientConfig {
                dialect: offer_all(),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        let options = Options::with_idempotency_key(IdempotencyKey::try_from("retry-1").unwrap());
        let values = client
            .batch(&[BatchElement {
                method: "charge".to_owned(),
                params: Some(json!({"a": 1})),
                options: Some(options),
                notification: false,
            }])
            .await
            .unwrap();
        assert_eq!(values[0]["result"]["n"], 1);
        let sent = script.seen();
        assert_eq!(sent[0]["method"], "rpc.negotiate");
        assert_eq!(sent[1][0]["jsonrpc"], "3.0");
        assert_eq!(sent[1][0]["options"]["idempotencyKey"], "retry-1");
        assert!(sent[1].get("options").is_none());
    }

    #[tokio::test]
    async fn a_foreign_duplicate_or_missing_id_fails_the_whole_batch() {
        let foreign = serde_json::to_vec(&json!([
            {"jsonrpc": "2.0", "result": "x", "id": 9}
        ]))
        .unwrap();
        let duplicate = serde_json::to_vec(&json!([
            {"jsonrpc": "2.0", "result": "a", "id": 1},
            {"jsonrpc": "2.0", "result": "b", "id": 1}
        ]))
        .unwrap();
        let missing = serde_json::to_vec(&json!([
            {"jsonrpc": "2.0", "result": "a", "id": 1}
        ]))
        .unwrap();
        let element_error = serde_json::to_vec(&json!([
            {"jsonrpc": "2.0", "error": {"code": -32601, "message": "Method not found"}, "id": 2},
            {"jsonrpc": "2.0", "result": "ok", "id": 1}
        ]))
        .unwrap();
        let whole = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "error": {
                "code": -32600,
                "message": "Invalid Request",
                "data": {"reason": "batch_too_large"}
            },
            "id": null
        }))
        .unwrap();
        let empty_body = Arc::new(Scripted::new(vec![]));
        let client = RpcClient::new(Arc::clone(&empty_body));
        assert!(matches!(
            client.batch(&[element("echo")]).await.unwrap_err(),
            RpcClientError::MissingResponse
        ));

        for (body, needle) in [
            (foreign, "foreign id"),
            (duplicate, "repeats an id"),
            (missing, "missing an id"),
        ] {
            let script = Arc::new(Scripted::new(vec![body]));
            let client = RpcClient::new(script);
            let error = client
                .batch(&[element("one"), element("two")])
                .await
                .unwrap_err();
            assert!(invalid(error).contains(needle), "{needle}");
        }

        let script = Arc::new(Scripted::new(vec![element_error]));
        let client = RpcClient::new(script);
        let values = client
            .batch(&[element("ok"), element("missing")])
            .await
            .unwrap();
        assert_eq!(values[0]["result"], "ok");
        assert_eq!(values[1]["error"]["code"], -32601);

        let script = Arc::new(Scripted::new(vec![whole]));
        let client = RpcClient::new(script);
        match client.batch(&[element("echo")]).await.unwrap_err() {
            RpcClientError::Remote(error) => {
                assert_eq!(error.code, -32600);
                assert_eq!(error.data.unwrap()["reason"], "batch_too_large");
            }
            other => panic!("{other}"),
        }
    }

    #[tokio::test]
    async fn a_second_batch_is_rejected_before_it_is_sent() {
        let transport = Arc::new(Park::new());
        let client = RpcClient::new(Arc::clone(&transport));
        let first = {
            let client = client.clone();
            tokio::spawn(async move { client.batch(&[element("a"), element("b")]).await })
        };
        until(|| transport.sent.lock().expect("sent").len() == 1).await;
        let error = client.batch(&[element("c")]).await.unwrap_err();
        assert_eq!(invalid(error), "a batch is already in flight");
        assert_eq!(transport.sent.lock().expect("sent").len(), 1);
        transport
            .gate
            .lock()
            .expect("gate")
            .take()
            .unwrap()
            .send(())
            .unwrap();
        let values = first.await.unwrap().unwrap();
        assert_eq!(values[0]["result"], "a");
        assert_eq!(values[1]["result"], "b");
        assert!(values[0]["id"].as_u64().unwrap() < values[1]["id"].as_u64().unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_timeout_names_the_method_batch() {
        let client = RpcClient::new_with_config(
            Pend,
            RpcClientConfig {
                request_timeout: Duration::from_millis(50),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
        let call = {
            let client = client.clone();
            tokio::spawn(async move { client.batch(&[element("echo")]).await })
        };
        until(|| client.metrics().active_requests == 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        match call.await.unwrap().unwrap_err() {
            RpcClientError::Timeout { method, timeout } => {
                assert_eq!(method, "batch");
                assert_eq!(timeout, Duration::from_millis(50));
            }
            other => panic!("{other}"),
        }
    }

    struct Split {
        exchanges: AtomicUsize,
        batches: Mutex<Vec<Value>>,
    }

    impl Split {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                exchanges: AtomicUsize::new(0),
                batches: Mutex::new(Vec::new()),
            })
        }
    }

    impl RpcClientTransport for Split {
        fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
            let value: Value = serde_json::from_slice(&message).unwrap_or(Value::Null);
            self.batches
                .lock()
                .expect("batches")
                .push(value.clone());
            Box::pin(async move {
                let Some(items) = value.as_array() else {
                    return Ok(None);
                };
                let mut ids: Vec<Value> = items
                    .iter()
                    .filter_map(|item| item.get("id").cloned())
                    .collect();
                ids.reverse();
                let body: Vec<Value> = ids
                    .into_iter()
                    .map(|id| json!({"jsonrpc": "2.0", "result": id.clone(), "id": id}))
                    .collect();
                Ok(Some(Bytes::from(serde_json::to_vec(&body).unwrap())))
            })
        }

        fn message_flow(&self) -> MessageFlow {
            MessageFlow::OrderedDuplex
        }

        fn open_exchange<'a>(
            &'a self,
            message: Bytes,
            _cancel: CancellationToken,
            buffer: usize,
        ) -> ExchangeFuture<'a> {
            self.exchanges.fetch_add(1, Ordering::Relaxed);
            let value: Value = serde_json::from_slice(&message).unwrap_or(Value::Null);
            let id = value.get("id").cloned().unwrap_or(Value::Null);
            Box::pin(async move {
                let (tx, rx) = mpsc::channel(buffer.max(1));
                let body = json!({"jsonrpc": "2.0", "result": "unary", "id": id});
                tokio::spawn(async move {
                    let _ = tx
                        .send(Ok(Bytes::from(serde_json::to_vec(&body).unwrap())))
                        .await;
                });
                Ok(rx)
            })
        }
    }

    struct Park {
        sent: Mutex<Vec<Value>>,
        gate: Mutex<Option<oneshot::Sender<()>>>,
    }

    impl Park {
        fn new() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                gate: Mutex::new(None),
            }
        }
    }

    impl RpcClientTransport for Park {
        fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
            let value: Value = serde_json::from_slice(&message).unwrap_or(Value::Null);
            self.sent.lock().expect("sent").push(value);
            let (tx, rx) = oneshot::channel();
            *self.gate.lock().expect("gate") = Some(tx);
            Box::pin(async move {
                let _ = rx.await;
                let body = json!([
                    {"jsonrpc": "2.0", "result": "b", "id": 2},
                    {"jsonrpc": "2.0", "result": "a", "id": 1}
                ]);
                Ok(Some(Bytes::from(serde_json::to_vec(&body).unwrap())))
            })
        }

        fn message_flow(&self) -> MessageFlow {
            MessageFlow::OrderedDuplex
        }

        fn open_exchange<'a>(
            &'a self,
            _message: Bytes,
            _cancel: CancellationToken,
            _buffer: usize,
        ) -> ExchangeFuture<'a> {
            Box::pin(async { Err(TransportError::new("batch must use send")) })
        }
    }
}
