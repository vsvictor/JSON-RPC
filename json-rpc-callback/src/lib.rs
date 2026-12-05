//! Callback listener and notification codec.
//!
//! A callback is a JSON-RPC notification: method and params, no `id`.
//! [`encode_notification`] writes [`json_rpc_core::VERSION`].
//! [`encode_notification_with_dialect`] writes `"2.0"`, `"3.0"`, or `"4.0"`.
//! [`CallbackListener`] reads [`PushSource`] bytes supplied by the caller.

use std::{future::Future, io, pin::Pin, sync::Arc, time::Duration};

use bytes::Bytes;
use json_rpc_core::{Dialect, RpcRequest, VERSION};
use serde_json::Value;
use tokio::{sync::Notify, task::JoinHandle};

/// Future returned by [`PushSource::recv_push`].
pub type PushFuture<'a> = Pin<Box<dyn Future<Output = io::Result<Bytes>> + Send + 'a>>;

/// Byte source for [`CallbackListener`].
///
/// This crate does not open a QUIC, TCP, or other carrier socket.
/// The caller supplies the source.
pub trait PushSource: Send + Sync {
    /// Next push body. `Err` is a source failure, not an invalid document.
    fn recv_push(&self) -> PushFuture<'_>;
}

/// Receives decoded callback notifications.
pub trait CallbackHandler: Send + Sync {
    /// One notification that [`decode_notification`] accepted.
    fn on_message(&self, message: CallbackMessage) {
        let _ = message;
    }

    /// The source failed. A cancelled listener does not call this.
    fn on_closed(&self) {}
}

/// Reads a [`PushSource`] until [`Self::stop`].
///
/// `spawn` needs a Tokio runtime. Drop sends the same stop signal as [`Self::stop`].
pub struct CallbackListener {
    stop: Arc<Notify>,
    task: JoinHandle<()>,
}

impl CallbackListener {
    /// Start the read loop on `source`.
    pub fn spawn<S>(source: Arc<S>, handler: Arc<dyn CallbackHandler>) -> Self
    where
        S: PushSource + 'static,
    {
        let stop = Arc::new(Notify::new());
        let cancel = Arc::clone(&stop);
        let task = tokio::spawn(run(source, handler, cancel));
        Self { stop, task }
    }

    /// `true` until the spawned task has finished.
    pub fn is_running(&self) -> bool {
        !self.task.is_finished()
    }

    /// Cancel the loop. A wait on [`PushSource::recv_push`] or the pause ends
    /// without a further [`CallbackHandler::on_closed`].
    pub fn stop(&self) {
        self.stop.notify_one();
    }
}

impl Drop for CallbackListener {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn run<S>(source: Arc<S>, handler: Arc<dyn CallbackHandler>, stop: Arc<Notify>)
where
    S: PushSource,
{
    loop {
        let recv = std::pin::pin!(source.recv_push());
        tokio::select! {
            biased;
            () = stop.notified() => break,
            result = recv => {
                match result {
                    Ok(bytes) => match decode_notification(&bytes) {
                        Ok(message) => handler.on_message(message),
                        Err(_) => tracing::warn!("dropping invalid callback"),
                    },
                    Err(error) => {
                        tracing::debug!(%error, "callback source interrupted");
                        handler.on_closed();
                        tokio::select! {
                            biased;
                            () = stop.notified() => break,
                            () = tokio::time::sleep(Duration::from_secs(1)) => {}
                        }
                    }
                }
            }
        }
    }
}

/// Why a callback document was rejected.
#[derive(Debug)]
pub enum CallbackError {
    /// The document is not a JSON-RPC notification.
    InvalidMessage(String),
}

impl std::fmt::Display for CallbackError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidMessage(reason) => write!(formatter, "invalid callback message: {reason}"),
        }
    }
}

impl std::error::Error for CallbackError {}

/// Method and params of one callback notification.
#[derive(Debug, Clone, PartialEq)]
pub struct CallbackMessage {
    /// Notification method.
    pub method: String,
    /// Object or array params. Absent when the document omitted `params`.
    pub params: Option<Value>,
}

/// Encode a notification through [`RpcRequest::notification`].
///
/// # Errors
///
/// [`CallbackError::InvalidMessage`] when `method` is empty, starts with
/// `rpc.`, or `params` is neither an object nor an array.
///
/// # Examples
///
/// ```
/// use json_rpc_callback::encode_notification;
/// use serde_json::json;
///
/// let text = encode_notification("auth.token", Some(json!({"a": 1}))).expect("notification");
/// assert_eq!(
///     text,
///     r#"{"jsonrpc":"2.0","method":"auth.token","params":{"a":1}}"#
/// );
/// ```
pub fn encode_notification(method: &str, params: Option<Value>) -> Result<String, CallbackError> {
    encode_notification_with_dialect(VERSION, method, params)
}

/// Encode a notification with `dialect` `"2.0"`, `"3.0"`, or `"4.0"`.
///
/// The document has `jsonrpc`, `method`, and `params` when `params` is `Some`.
/// `id` and `options` are omitted.
///
/// # Errors
///
/// [`CallbackError::InvalidMessage`] when `dialect` is unknown, `method` is
/// empty, starts with `rpc.`, or `params` is neither an object nor an array.
pub fn encode_notification_with_dialect(
    dialect: &str,
    method: &str,
    params: Option<Value>,
) -> Result<String, CallbackError> {
    let Some(dialect) = Dialect::from_wire(dialect) else {
        return Err(CallbackError::InvalidMessage("unknown dialect".to_owned()));
    };
    if method.trim().is_empty() || method.starts_with("rpc.") {
        return Err(CallbackError::InvalidMessage(
            "invalid method name".to_owned(),
        ));
    }
    if let Some(params) = &params
        && !(params.is_object() || params.is_array())
    {
        return Err(CallbackError::InvalidMessage(
            "params must be an object or an array".to_owned(),
        ));
    }
    let mut message = RpcRequest::notification(method, params);
    message.jsonrpc = dialect.as_str().to_owned();
    serde_json::to_string(&message)
        .map_err(|error| CallbackError::InvalidMessage(error.to_string()))
}

/// Decode a notification. A document that carries `id` is a request.
///
/// # Errors
///
/// [`CallbackError::InvalidMessage`] when the bytes are not a `"2.0"`
/// notification, the method is empty, or `params` is neither an object nor an array.
pub fn decode_notification(bytes: &[u8]) -> Result<CallbackMessage, CallbackError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| CallbackError::InvalidMessage(error.to_string()))?;
    let Some(object) = value.as_object() else {
        return Err(CallbackError::InvalidMessage(
            "expected an object".to_owned(),
        ));
    };
    if object.contains_key("id") {
        return Err(CallbackError::InvalidMessage(
            "a request with an id is not a notification".to_owned(),
        ));
    }
    if object.get("jsonrpc").and_then(Value::as_str) != Some(VERSION) {
        return Err(CallbackError::InvalidMessage(
            "jsonrpc must be 2.0".to_owned(),
        ));
    }
    let Some(method) = object.get("method").and_then(Value::as_str) else {
        return Err(CallbackError::InvalidMessage("missing method".to_owned()));
    };
    if method.is_empty() {
        return Err(CallbackError::InvalidMessage("empty method".to_owned()));
    }
    let params = match object.get("params") {
        None => None,
        Some(params) if params.is_object() || params.is_array() => Some(params.clone()),
        Some(_) => {
            return Err(CallbackError::InvalidMessage(
                "params must be an object or an array".to_owned(),
            ));
        }
    };
    Ok(CallbackMessage {
        method: method.to_owned(),
        params,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn encodes_notification_without_id() {
        let text = encode_notification("auth.token", Some(json!({"a": 1}))).unwrap();
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["method"], "auth.token");
        assert_eq!(value["params"], json!({"a": 1}));
        assert!(value.get("id").is_none());
        let again = serde_json::to_string(&RpcRequest::notification(
            "auth.token",
            Some(json!({"a": 1})),
        ))
        .unwrap();
        assert_eq!(text, again);
    }

    #[test]
    fn encodes_a_4_0_notification_without_id_or_options() {
        let text =
            encode_notification_with_dialect("4.0", "auth.token", Some(json!({"a": 1}))).unwrap();
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["jsonrpc"], "4.0");
        assert_eq!(value["method"], "auth.token");
        assert_eq!(value["params"], json!({"a": 1}));
        assert!(value.get("id").is_none());
        assert!(value.get("options").is_none());
        assert!(encode_notification_with_dialect("4.0", "rpc.hidden", None).is_err());
        assert!(encode_notification_with_dialect("4.0", "", None).is_err());
        assert!(encode_notification_with_dialect("4.0", "m", Some(json!(5))).is_err());
        assert!(encode_notification_with_dialect("9.9", "m", None).is_err());
    }

    #[test]
    fn rejects_reserved_and_scalar_params() {
        assert!(encode_notification("rpc.hidden", None).is_err());
        assert!(encode_notification("", None).is_err());
        assert!(encode_notification("m", Some(json!(5))).is_err());
    }

    #[test]
    fn decode_accepts_notifications_only() {
        let message =
            decode_notification(br#"{"jsonrpc":"2.0","method":"m","params":{"x":1}}"#).unwrap();
        assert_eq!(message.method, "m");
        assert_eq!(message.params, Some(json!({"x": 1})));
        assert!(decode_notification(br#"{"jsonrpc":"2.0","method":"m","id":1}"#).is_err());
        assert!(decode_notification(br#"{"jsonrpc":"2.0","method":"m","id":null}"#).is_err());
        assert!(decode_notification(br#"{"jsonrpc":"2.0","result":1,"id":1}"#).is_err());
        assert!(decode_notification(br#"{"jsonrpc":"1.0","method":"m"}"#).is_err());
        assert!(decode_notification(br#"{"jsonrpc":"2.0","method":"m","params":3}"#).is_err());
        assert!(decode_notification(b"nonsense").is_err());
    }

    use std::{
        collections::VecDeque,
        io,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use bytes::Bytes;
    use tokio::sync::Notify;

    struct Script {
        items: Mutex<VecDeque<io::Result<Bytes>>>,
        ready: Notify,
    }

    impl Script {
        fn from(items: impl IntoIterator<Item = io::Result<Bytes>>) -> Self {
            Self {
                items: Mutex::new(items.into_iter().collect()),
                ready: Notify::new(),
            }
        }

        fn pop(&self) -> Option<io::Result<Bytes>> {
            self.items
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .pop_front()
        }
    }

    impl PushSource for Script {
        fn recv_push(&self) -> PushFuture<'_> {
            Box::pin(async move {
                loop {
                    let wait = self.ready.notified();
                    tokio::pin!(wait);
                    if let Some(item) = self.pop() {
                        return item;
                    }
                    wait.await;
                }
            })
        }
    }

    struct Record {
        messages: Mutex<Vec<CallbackMessage>>,
        closed: AtomicUsize,
        closed_at: Mutex<Option<Instant>>,
        message_at: Mutex<Option<Instant>>,
    }

    impl Record {
        fn new() -> Self {
            Self {
                messages: Mutex::new(Vec::new()),
                closed: AtomicUsize::new(0),
                closed_at: Mutex::new(None),
                message_at: Mutex::new(None),
            }
        }

        fn closed(&self) -> usize {
            self.closed.load(Ordering::Relaxed)
        }

        fn messages(&self) -> Vec<CallbackMessage> {
            self.messages
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
        }

        fn closed_at(&self) -> Instant {
            self.closed_at
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .expect("on_closed")
        }

        fn message_at(&self) -> Instant {
            self.message_at
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .expect("on_message")
        }
    }

    impl CallbackHandler for Record {
        fn on_message(&self, message: CallbackMessage) {
            self.messages
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(message);
            self.message_at
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .get_or_insert_with(Instant::now);
        }

        fn on_closed(&self) {
            self.closed.fetch_add(1, Ordering::Relaxed);
            self.closed_at
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .get_or_insert_with(Instant::now);
        }
    }

    async fn stop_listener(listener: &CallbackListener) {
        listener.stop();
        for _ in 0..100 {
            if !listener.is_running() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("listener still running");
    }

    fn hello() -> Bytes {
        Bytes::from_static(br#"{"jsonrpc":"2.0","method":"hello","params":[1]}"#)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn listener_delivers_one_notification_and_stops() {
        let source = Arc::new(Script::from([
            Ok(Bytes::from_static(b"nonsense")),
            Ok(hello()),
        ]));
        let record = Arc::new(Record::new());
        let handler: Arc<dyn CallbackHandler> = record.clone();
        let listener = CallbackListener::spawn(Arc::clone(&source), handler);
        for _ in 0..100 {
            if record.messages().len() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let messages = record.messages();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].method, "hello");
        assert_eq!(messages[0].params, Some(json!([1])));
        assert_eq!(record.closed(), 0);
        assert!(listener.is_running());
        stop_listener(&listener).await;
        assert!(!listener.is_running());
        assert_eq!(record.closed(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn source_error_closes_once_then_delivers_after_pause() {
        let source = Arc::new(Script::from([Err(io::Error::other("down")), Ok(hello())]));
        let record = Arc::new(Record::new());
        let handler: Arc<dyn CallbackHandler> = record.clone();
        let listener = CallbackListener::spawn(source, handler);
        for _ in 0..100 {
            if record.closed() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(record.closed(), 1);
        assert!(record.messages().is_empty());
        for _ in 0..400 {
            if !record.messages().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let messages = record.messages();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].method, "hello");
        assert_eq!(messages[0].params, Some(json!([1])));
        assert!(
            record
                .message_at()
                .saturating_duration_since(record.closed_at())
                >= Duration::from_secs(1)
        );
        assert_eq!(record.closed(), 1);
        stop_listener(&listener).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_during_the_pause_does_not_close_again() {
        let source = Arc::new(Script::from([Err(io::Error::other("down")), Ok(hello())]));
        let record = Arc::new(Record::new());
        let handler: Arc<dyn CallbackHandler> = record.clone();
        let listener = CallbackListener::spawn(source, handler);
        for _ in 0..100 {
            if record.closed() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(record.closed(), 1);
        stop_listener(&listener).await;
        assert!(!listener.is_running());
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(record.closed(), 1);
        assert!(record.messages().is_empty());
    }
}
