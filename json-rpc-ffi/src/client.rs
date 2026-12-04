//! Blocking session over the existing client.
//!
//! `negotiate` reads the `result` object from the bytes `send` already returned.
//! Dialect selection stays in the client session.

use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use json_rpc::client::ClientTransportFuture;
use json_rpc::{
    BatchElement, CallEvent, Dialect, DialectPreference, DialectSet, Feature, FeatureSet,
    MessageFlow, Options, RpcClient, RpcClientConfig, RpcClientError, RpcClientTransport,
    RpcError,
};
use serde_json::Value;

const STAY_V2: &str = r#"{"dialect":"2.0"}"#;

/// Failure of a foreign client call.
///
/// `Display` is this text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FfiError {
    message: String,
}

impl FfiError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for FfiError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for FfiError {}

/// Receives one JSON object per [`CallEvent`].
#[uniffi::export(with_foreign)]
pub trait StreamHandler: Send + Sync {
    /// One ack, chunk, success, or failure.
    fn on_event(&self, event_json: String);
}

/// Receives one session notification. A call's [`StreamHandler::on_event`] does not.
#[uniffi::export(with_foreign)]
pub trait SessionNotify: Send + Sync {
    /// One JSON document that has no `id`.
    fn on_notification(&self, document_json: String);
}

/// Client session the foreign boundary can call without a socket.
pub struct FfiClient<T> {
    session: Mutex<Option<RpcClient<Observed<T>>>>,
    transport: Arc<T>,
    started: Mutex<bool>,
    copied: Arc<Mutex<Option<Copied>>>,
    runtime: tokio::runtime::Runtime,
}

impl<T> FfiClient<T>
where
    T: RpcClientTransport,
{
    /// Session that has not negotiated yet.
    ///
    /// # Errors
    ///
    /// [`FfiError`] when the background runtime cannot start.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn demo(transport: impl json_rpc::RpcClientTransport) -> Result<(), json_rpc_ffi::FfiError> {
    /// let client = json_rpc_ffi::FfiClient::new(transport)?;
    /// # let _ = client;
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(transport: T) -> Result<Self, FfiError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .enable_io()
            .build()
            .map_err(|error| FfiError::new(error.to_string()))?;
        Ok(Self::new_on(runtime, transport))
    }

    /// Keep `runtime` for the carrier `new` already accepted.
    ///
    /// `runtime` is `current_thread` with time and I/O. Tasks the carrier
    /// spawned while connecting stay on this runtime.
    pub(crate) fn new_on(runtime: tokio::runtime::Runtime, transport: T) -> Self {
        Self {
            session: Mutex::new(None),
            transport: Arc::new(transport),
            started: Mutex::new(false),
            copied: Arc::new(Mutex::new(None)),
            runtime,
        }
    }

    /// Apply a dialect preference and return the negotiated result object.
    ///
    /// `StayV2` does not send `rpc.negotiate` and returns `{"dialect":"2.0"}`.
    /// `Offer` sends the client's existing `"2.0"` `rpc.negotiate` document.
    /// A peer `-32601` stays on `"2.0"` and is not an error.
    ///
    /// # Errors
    ///
    /// [`FfiError`] when `preference_json` is not one preference object, a
    /// dialect or feature name is unknown, `offer` lists no dialects, or the
    /// peer refuses negotiation with any code other than `-32601`.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn demo(client: &json_rpc_ffi::FfiClient<impl json_rpc::RpcClientTransport>) -> Result<(), json_rpc_ffi::FfiError> {
    /// let chosen = client.negotiate(r#"{"kind":"stay_v2"}"#.to_owned())?;
    /// # let _ = chosen;
    /// # Ok(())
    /// # }
    /// ```
    pub fn negotiate(&self, preference_json: String) -> Result<String, FfiError> {
        let preference = parse_preference(&preference_json)?;
        self.start(preference)?;
        match preference {
            DialectPreference::StayV2 => Ok(STAY_V2.to_owned()),
            DialectPreference::Offer { .. } => match snapshot(&self.copied) {
                Some(Copied::Result(text)) => Ok(text),
                Some(Copied::StayV2) => Ok(STAY_V2.to_owned()),
                Some(Copied::Rejected(message)) => Err(FfiError::new(message)),
                None => Err(FfiError::new("rpc.negotiate did not finish")),
            },
        }
    }

    /// One observed call. `on_event` runs once per [`CallEvent`].
    ///
    /// Absent `params_json` omits `params`. Absent `options_json` omits
    /// `options`. The only accepted options object is `{"stream":true}`.
    ///
    /// # Errors
    ///
    /// [`FfiError`] when `params_json` or `options_json` is not usable, the
    /// session rejects the call, or the event channel closes without a
    /// terminal event.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn demo(
    /// #     client: &json_rpc_ffi::FfiClient<impl json_rpc::RpcClientTransport>,
    /// #     handler: std::sync::Arc<dyn json_rpc_ffi::StreamHandler>,
    /// # ) -> Result<(), json_rpc_ffi::FfiError> {
    /// client.request_observed("echo".to_owned(), None, None, handler)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn request_observed(
        &self,
        method: String,
        params_json: Option<String>,
        options_json: Option<String>,
        handler: Arc<dyn StreamHandler>,
    ) -> Result<(), FfiError> {
        let params = parse_params(params_json)?;
        let options = parse_options(options_json)?;
        if lock(&self.session).is_none() {
            self.start(DialectPreference::StayV2)?;
        }
        let client = lock(&self.session)
            .clone()
            .ok_or_else(|| FfiError::new("session is not open"))?;
        self.runtime.block_on(async move {
            let mut events = client
                .request_observed(method, params, options)
                .await
                .map_err(|error| FfiError::new(error.to_string()))?;
            loop {
                match events.recv().await {
                    Some(event) => {
                        let terminal =
                            matches!(event, CallEvent::Success(_) | CallEvent::Failure(_));
                        handler.on_event(event_json(&event)?);
                        if terminal {
                            return Ok(());
                        }
                    }
                    None => {
                        return Err(FfiError::new("call ended without a terminal event"));
                    }
                }
            }
        })
    }

    /// Session notifications. `on_notification` is not [`StreamHandler::on_event`].
    ///
    /// An absent session starts with `StayV2`, the same way [`Self::request_observed`] does.
    /// The callback runs once per document that has no `id`. The next document stays in
    /// the carrier queue until this callback returns.
    ///
    /// # Errors
    ///
    /// [`FfiError`] when the session cannot start.
    pub fn observe_session(&self, handler: Arc<dyn SessionNotify>) -> Result<(), FfiError> {
        if lock(&self.session).is_none() {
            self.start(DialectPreference::StayV2)?;
        }
        let client = lock(&self.session)
            .clone()
            .ok_or_else(|| FfiError::new("session is not open"))?;
        client.set_session_observer(move |bytes| {
            let handler = Arc::clone(&handler);
            async move {
                let Ok(document) = String::from_utf8(bytes.to_vec()) else {
                    return;
                };
                handler.on_notification(document);
            }
        });
        Ok(())
    }

    /// One [`RpcClientTransport::transport_ping`] on the carrier [`Self::new`] stored.
    ///
    /// # Errors
    ///
    /// [`FfiError`] with the carrier's text. The default text is
    /// `transport ping is not available`.
    pub fn transport_ping(&self) -> Result<(), FfiError> {
        let transport = Arc::clone(&self.transport);
        self.runtime
            .block_on(transport.transport_ping())
            .map_err(|error| FfiError::new(error.to_string()))
    }

    /// One [`RpcClientTransport::restore`] on that same carrier.
    ///
    /// The default restore calls [`RpcClientTransport::transport_ping`].
    ///
    /// # Errors
    ///
    /// [`FfiError`] with the carrier's text.
    pub fn restore_connection(&self) -> Result<(), FfiError> {
        let transport = Arc::clone(&self.transport);
        self.runtime
            .block_on(transport.restore())
            .map_err(|error| FfiError::new(error.to_string()))
    }

    /// One [`RpcClientTransport::close`] on that same carrier.
    ///
    /// The default text is `close is not available`. After `Ok(())`, a later
    /// send and a second close stay whatever the carrier already does.
    ///
    /// # Errors
    ///
    /// [`FfiError`] with the carrier's text.
    pub fn close(&self) -> Result<(), FfiError> {
        let transport = Arc::clone(&self.transport);
        self.runtime
            .block_on(transport.close())
            .map_err(|error| FfiError::new(error.to_string()))
    }

    fn start(&self, preference: DialectPreference) -> Result<(), FfiError> {
        {
            let mut started = lock(&self.started);
            if *started {
                return Err(FfiError::new("session already started"));
            }
            *started = true;
        }
        let observed = Observed {
            inner: Arc::clone(&self.transport),
            copied: Arc::clone(&self.copied),
        };
        let config = RpcClientConfig {
            dialect: preference,
            ..RpcClientConfig::default()
        };
        let timeout = config.request_timeout;
        let client = self.runtime.block_on(async {
            let client = RpcClient::new_with_config(observed, config)
                .map_err(|error| FfiError::new(error.to_string()))?;
            if matches!(preference, DialectPreference::Offer { .. }) {
                wait_copied(&self.copied, timeout).await?;
            } else {
                tokio::task::yield_now().await;
            }
            Ok(client)
        })?;
        *lock(&self.session) = Some(client);
        Ok(())
    }

    /// One unary call. The string is the JSON value of the terminal success.
    ///
    /// A closed session opens as [`DialectPreference::StayV2`], the same start
    /// [`Self::request_observed`] uses. `params_json` is parsed before anything
    /// is sent. `options` stay absent. An ack is not part of the returned
    /// string.
    ///
    /// # Errors
    ///
    /// [`FfiError`] when `params_json` is not JSON, the session rejects the
    /// call, the peer returns an error object, a stream chunk arrives, or the
    /// event channel closes without a terminal event. A chunk and a closed
    /// channel both use `call ended without a terminal event`.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn demo(client: &json_rpc_ffi::FfiClient<impl json_rpc::RpcClientTransport>) -> Result<(), json_rpc_ffi::FfiError> {
    /// let result = client.call("echo".to_owned(), None)?;
    /// # let _ = result;
    /// # Ok(())
    /// # }
    /// ```
    pub fn call(&self, method: String, params_json: Option<String>) -> Result<String, FfiError> {
        let params = parse_params(params_json)?;
        if lock(&self.session).is_none() {
            self.start(DialectPreference::StayV2)?;
        }
        let client = lock(&self.session)
            .clone()
            .ok_or_else(|| FfiError::new("session is not open"))?;
        self.runtime.block_on(async move {
            let mut events = client
                .request_observed(method, params, None)
                .await
                .map_err(|error| FfiError::new(error.to_string()))?;
            loop {
                match events.recv().await {
                    Some(CallEvent::Ack { .. }) => {}
                    Some(CallEvent::Success(value)) => {
                        return serde_json::to_string(&value)
                            .map_err(|error| FfiError::new(error.to_string()));
                    }
                    Some(CallEvent::Failure(error)) => {
                        return Err(FfiError::new(RpcClientError::Remote(error).to_string()));
                    }
                    Some(CallEvent::Chunk { .. }) | None => {
                        return Err(FfiError::new("call ended without a terminal event"));
                    }
                }
            }
        })
    }

    /// One batch. The string is a JSON array of response objects in request order.
    ///
    /// `elements_json` is an array of objects with `method`, optional `params`
    /// and `options`, and an optional `notification` flag. A notification does
    /// not add a result element. [`Self::call`] stays one call.
    ///
    /// # Errors
    ///
    /// [`FfiError`] when `elements_json` is not that array, an element has no
    /// method, `options` is not usable, or [`RpcClient::batch`] fails.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn demo(client: &json_rpc_ffi::FfiClient<impl json_rpc::RpcClientTransport>) -> Result<(), json_rpc_ffi::FfiError> {
    /// let results = client.batch(r#"[{"method":"echo"}]"#.to_owned())?;
    /// # let _ = results;
    /// # Ok(())
    /// # }
    /// ```
    pub fn batch(&self, elements_json: String) -> Result<String, FfiError> {
        let elements = parse_batch(&elements_json)?;
        if lock(&self.session).is_none() {
            self.start(DialectPreference::StayV2)?;
        }
        let client = lock(&self.session)
            .clone()
            .ok_or_else(|| FfiError::new("session is not open"))?;
        self.runtime.block_on(async move {
            let values = client
                .batch(&elements)
                .await
                .map_err(|error| FfiError::new(error.to_string()))?;
            serde_json::to_string(&Value::Array(values))
                .map_err(|error| FfiError::new(error.to_string()))
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Copied {
    Result(String),
    StayV2,
    Rejected(String),
}

struct Observed<T> {
    inner: Arc<T>,
    copied: Arc<Mutex<Option<Copied>>>,
}

impl<T> RpcClientTransport for Observed<T>
where
    T: RpcClientTransport,
{
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        let negotiate = is_negotiate(&message);
        let copied = Arc::clone(&self.copied);
        Box::pin(async move {
            let response = self.inner.send(message).await;
            if negotiate {
                let note = match &response {
                    Ok(Some(bytes)) => copied_result(bytes),
                    Ok(None) => Copied::Rejected("server did not return a response".to_owned()),
                    Err(error) => Copied::Rejected(error.to_string()),
                };
                *lock(&copied) = Some(note);
            }
            response
        })
    }

    fn message_flow(&self) -> MessageFlow {
        self.inner.message_flow()
    }

    fn accept_inbound<'a>(&'a self) -> json_rpc::InboundFuture<'a> {
        self.inner.accept_inbound()
    }

    fn set_session_observer(&self, observer: json_rpc::SessionObserver) {
        self.inner.set_session_observer(observer);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn snapshot(copied: &Mutex<Option<Copied>>) -> Option<Copied> {
    lock(copied).clone()
}

async fn wait_copied(
    copied: &Mutex<Option<Copied>>,
    timeout: std::time::Duration,
) -> Result<(), FfiError> {
    let wait = async {
        loop {
            if lock(copied).is_some() {
                return;
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(timeout, wait)
        .await
        .map_err(|_| FfiError::new("rpc.negotiate did not finish"))?;
    Ok(())
}

fn is_negotiate(message: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(message) else {
        return false;
    };
    value.get("method").and_then(Value::as_str) == Some("rpc.negotiate")
}

fn copied_result(bytes: &[u8]) -> Copied {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Copied::Rejected("negotiate response is not JSON".to_owned());
    };
    let Some(object) = value.as_object() else {
        return Copied::Rejected("negotiate response must be an object".to_owned());
    };
    if object.get("jsonrpc").and_then(Value::as_str) != Some(json_rpc::VERSION) {
        return Copied::Rejected("negotiate response must be 2.0".to_owned());
    }
    if let Some(error) = object.get("error") {
        return match serde_json::from_value::<RpcError>(error.clone()) {
            Ok(error) if error.code == -32601 => Copied::StayV2,
            Ok(error) => Copied::Rejected(format!("negotiate refused with {}", error.code)),
            Err(error) => Copied::Rejected(error.to_string()),
        };
    }
    let Some(result) = object.get("result") else {
        return Copied::Rejected("negotiate result is missing".to_owned());
    };
    if result
        .get("dialect")
        .and_then(Value::as_str)
        .and_then(Dialect::from_wire)
        .is_none()
    {
        return Copied::Rejected("negotiate result has no dialect".to_owned());
    }
    match serde_json::to_string(result) {
        Ok(text) => Copied::Result(text),
        Err(error) => Copied::Rejected(error.to_string()),
    }
}

fn parse_preference(text: &str) -> Result<DialectPreference, FfiError> {
    let value: Value =
        serde_json::from_str(text).map_err(|error| FfiError::new(error.to_string()))?;
    let Some(object) = value.as_object() else {
        return Err(FfiError::new("preference must be a JSON object"));
    };
    let Some(kind) = object.get("kind").and_then(Value::as_str) else {
        return Err(FfiError::new("preference needs a kind"));
    };
    match kind {
        "stay_v2" => Ok(DialectPreference::StayV2),
        "offer" => parse_offer(object),
        _ => Err(FfiError::new(format!("unknown preference kind {kind}"))),
    }
}

fn parse_offer(object: &serde_json::Map<String, Value>) -> Result<DialectPreference, FfiError> {
    let Some(dialects) = object.get("dialects").and_then(Value::as_array) else {
        return Err(FfiError::new("offer needs dialects"));
    };
    if dialects.is_empty() {
        return Err(FfiError::new("offer dialects are empty"));
    }
    let mut set = DialectSet::empty();
    for item in dialects {
        let Some(name) = item.as_str() else {
            return Err(FfiError::new("dialect name must be a string"));
        };
        let Some(dialect) = Dialect::from_wire(name) else {
            return Err(FfiError::new(format!("unknown dialect {name}")));
        };
        set.insert(dialect);
    }
    let mut features = FeatureSet::default();
    if let Some(list) = object.get("features") {
        let Some(list) = list.as_array() else {
            return Err(FfiError::new("features must be an array"));
        };
        for item in list {
            let Some(name) = item.as_str() else {
                return Err(FfiError::new("feature name must be a string"));
            };
            let Some(feature) = Feature::from_wire(name) else {
                return Err(FfiError::new(format!("unknown feature {name}")));
            };
            features.insert(feature);
        }
    }
    Ok(DialectPreference::Offer {
        dialects: set,
        features,
    })
}

fn parse_batch(text: &str) -> Result<Vec<BatchElement>, FfiError> {
    let value: Value =
        serde_json::from_str(text).map_err(|error| FfiError::new(error.to_string()))?;
    let Some(items) = value.as_array() else {
        return Err(FfiError::new("batch must be an array"));
    };
    let mut elements = Vec::with_capacity(items.len());
    for item in items {
        let Some(object) = item.as_object() else {
            return Err(FfiError::new("batch element must be an object"));
        };
        let Some(method) = object.get("method").and_then(Value::as_str) else {
            return Err(FfiError::new("batch element requires method"));
        };
        let params = object.get("params").cloned();
        let options = match object.get("options") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                Options::from_json(value).map_err(|error| {
                    FfiError::new(format!("{}: {}", error.code, error.message))
                })?,
            ),
        };
        let notification = match object.get("notification") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(flag)) => *flag,
            Some(_) => return Err(FfiError::new("notification must be a boolean")),
        };
        elements.push(BatchElement {
            method: method.to_owned(),
            params,
            options,
            notification,
        });
    }
    Ok(elements)
}

fn parse_params(text: Option<String>) -> Result<Option<Value>, FfiError> {
    match text {
        None => Ok(None),
        Some(text) => serde_json::from_str(&text).map_err(|error| FfiError::new(error.to_string())),
    }
}

fn parse_options(text: Option<String>) -> Result<Option<Options>, FfiError> {
    let Some(text) = text else {
        return Ok(None);
    };
    let value: Value =
        serde_json::from_str(&text).map_err(|error| FfiError::new(error.to_string()))?;
    let Some(object) = value.as_object() else {
        return Err(FfiError::new("options must be an object"));
    };
    if object.len() == 1 && object.get("stream") == Some(&Value::Bool(true)) {
        return Ok(Some(Options::open_stream()));
    }
    Err(FfiError::new("unsupported options"))
}

fn event_json(event: &CallEvent) -> Result<String, FfiError> {
    match event {
        CallEvent::Ack { progress: None } => Ok(r#"{"event":"ack","progress":null}"#.to_owned()),
        CallEvent::Ack {
            progress: Some(progress),
        } => {
            let total = match progress.total() {
                Some(total) => total.to_string(),
                None => "null".to_owned(),
            };
            Ok(format!(
                "{{\"event\":\"ack\",\"progress\":{{\"current\":{},\"total\":{total}}}}}",
                progress.current()
            ))
        }
        CallEvent::Chunk { seq, data } => {
            let seq = match seq {
                Some(seq) => seq.to_string(),
                None => "null".to_owned(),
            };
            let data =
                serde_json::to_string(data).map_err(|error| FfiError::new(error.to_string()))?;
            Ok(format!(
                "{{\"event\":\"chunk\",\"seq\":{seq},\"data\":{data}}}"
            ))
        }
        CallEvent::Success(result) => {
            let result =
                serde_json::to_string(result).map_err(|error| FfiError::new(error.to_string()))?;
            Ok(format!("{{\"event\":\"success\",\"result\":{result}}}"))
        }
        CallEvent::Failure(error) => {
            let error =
                serde_json::to_string(error).map_err(|error| FfiError::new(error.to_string()))?;
            Ok(format!("{{\"event\":\"failure\",\"error\":{error}}}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use json_rpc::client::ClientTransportFuture;
    use json_rpc::{MessageFlow, Progress, RpcClientTransport, RpcError};
    use serde_json::{Value, json};

    use super::*;

    struct Memory {
        replies: Mutex<VecDeque<Vec<u8>>>,
        sent: Mutex<Vec<Value>>,
        flow: MessageFlow,
    }

    impl Memory {
        fn new(replies: Vec<Vec<u8>>) -> Self {
            Self::with_flow(replies, MessageFlow::Unary)
        }

        fn duplex(replies: Vec<Vec<u8>>) -> Self {
            Self::with_flow(replies, MessageFlow::OrderedDuplex)
        }

        fn with_flow(replies: Vec<Vec<u8>>, flow: MessageFlow) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                sent: Mutex::new(Vec::new()),
                flow,
            }
        }

        fn sent(&self) -> Vec<Value> {
            self.sent.lock().expect("sent lock").clone()
        }
    }

    impl RpcClientTransport for Memory {
        fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
            let value = serde_json::from_slice(&message).unwrap_or(Value::Null);
            self.sent.lock().expect("sent lock").push(value);
            let reply = self.replies.lock().expect("reply lock").pop_front();
            Box::pin(async move { Ok(reply.map(Bytes::from)) })
        }

        fn message_flow(&self) -> MessageFlow {
            self.flow
        }
    }

    struct Collect(Mutex<Vec<String>>);

    impl Collect {
        fn new() -> Self {
            Self(Mutex::new(Vec::new()))
        }

        fn events(&self) -> Vec<String> {
            self.0.lock().expect("events").clone()
        }
    }

    impl StreamHandler for Collect {
        fn on_event(&self, event_json: String) {
            self.0.lock().expect("events").push(event_json);
        }
    }

    fn document(value: Value) -> Vec<u8> {
        serde_json::to_vec(&value).expect("document")
    }

    fn negotiate_ok() -> Vec<u8> {
        document(json!({
            "jsonrpc": "2.0",
            "result": {
                "dialect": "4.0",
                "features": ["stream"],
                "maxMessageBytes": 16777216
            },
            "id": 0
        }))
    }

    fn negotiate_missing() -> Vec<u8> {
        document(json!({
            "jsonrpc": "2.0",
            "error": {"code": -32601, "message": "Method not found"},
            "id": 0
        }))
    }

    fn negotiate_refused() -> Vec<u8> {
        document(json!({
            "jsonrpc": "2.0",
            "error": {"code": -32602, "message": "Invalid params"},
            "id": 0
        }))
    }

    fn echo_ok() -> Vec<u8> {
        document(json!({
            "jsonrpc": "2.0",
            "result": ["ok"],
            "id": 1
        }))
    }

    const OFFER: &str = r#"{"kind":"offer","dialects":["2.0","4.0"],"features":["stream"]}"#;

    #[test]
    fn negotiate() {
        let stay = Arc::new(Memory::new(vec![]));
        let client = FfiClient::new(Arc::clone(&stay)).expect("client");
        assert_eq!(
            client
                .negotiate(r#"{"kind":"stay_v2"}"#.to_owned())
                .expect("stay"),
            STAY_V2
        );
        assert!(stay.sent().is_empty());

        let offered = Arc::new(Memory::new(vec![negotiate_ok()]));
        let client = FfiClient::new(Arc::clone(&offered)).expect("client");
        let text = client.negotiate(OFFER.to_owned()).expect("offer");
        let result: Value = serde_json::from_str(&text).expect("result json");
        assert_eq!(result["dialect"], "4.0");
        assert_eq!(result["features"], json!(["stream"]));
        assert_eq!(result["maxMessageBytes"], 16_777_216);
        assert!(result.get("jsonrpc").is_none());
        let sent = offered.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["jsonrpc"], "2.0");
        assert_eq!(sent[0]["method"], "rpc.negotiate");

        let missing = Arc::new(Memory::new(vec![negotiate_missing()]));
        let client = FfiClient::new(Arc::clone(&missing)).expect("client");
        assert_eq!(
            client.negotiate(OFFER.to_owned()).expect("missing method"),
            STAY_V2
        );
        assert_eq!(missing.sent().len(), 1);
        assert_eq!(missing.sent()[0]["method"], "rpc.negotiate");

        let refused = Arc::new(Memory::new(vec![negotiate_refused()]));
        let client = FfiClient::new(Arc::clone(&refused)).expect("client");
        assert!(client.negotiate(OFFER.to_owned()).is_err());
        assert_eq!(refused.sent().len(), 1);

        let broken = Arc::new(Memory::new(vec![negotiate_ok()]));
        let client = FfiClient::new(Arc::clone(&broken)).expect("client");
        assert!(client.negotiate("{".to_owned()).is_err());
        assert!(broken.sent().is_empty());

        let unknown = Arc::new(Memory::new(vec![negotiate_ok()]));
        let client = FfiClient::new(Arc::clone(&unknown)).expect("client");
        assert!(
            client
                .negotiate(
                    r#"{"kind":"offer","dialects":["9.0"],"features":["stream"]}"#.to_owned()
                )
                .is_err()
        );
        assert!(unknown.sent().is_empty());

        let empty = Arc::new(Memory::new(vec![negotiate_ok()]));
        let client = FfiClient::new(Arc::clone(&empty)).expect("client");
        assert!(
            client
                .negotiate(r#"{"kind":"offer","dialects":[],"features":["stream"]}"#.to_owned())
                .is_err()
        );
        assert!(empty.sent().is_empty());
    }

    #[test]
    fn request_observed() {
        let transport = Arc::new(Memory::new(vec![echo_ok()]));
        let client = FfiClient::new(Arc::clone(&transport)).expect("client");
        let handler = Arc::new(Collect::new());
        client
            .request_observed("echo".to_owned(), None, None, handler.clone())
            .expect("observed");
        let events = handler.events();
        assert_eq!(events.len(), 1);
        let event: Value = serde_json::from_str(&events[0]).expect("event json");
        assert_eq!(event["event"], "success");
        assert_eq!(event["result"], json!(["ok"]));
        assert!(
            transport
                .sent()
                .iter()
                .all(|message| message["method"] != "rpc.negotiate")
        );

        let rejected = Arc::new(Memory::new(vec![]));
        let client = FfiClient::new(Arc::clone(&rejected)).expect("client");
        let handler = Arc::new(Collect::new());
        assert!(
            client
                .request_observed(
                    "echo".to_owned(),
                    None,
                    Some(r#"{"ack":true}"#.to_owned()),
                    handler,
                )
                .is_err()
        );
        assert!(rejected.sent().is_empty());
    }

    #[test]
    fn batch_returns_responses_in_request_order() {
        let reply = document(json!([
            {"jsonrpc": "2.0", "result": "third", "id": 2},
            {"jsonrpc": "2.0", "result": "first", "id": 1}
        ]));
        let transport = Arc::new(Memory::duplex(vec![reply]));
        let client = FfiClient::new(Arc::clone(&transport)).expect("client");
        let text = client
            .batch(
                r#"[{"method":"first","params":["a"]},{"method":"note","notification":true},{"method":"third"}]"#
                    .to_owned(),
            )
            .expect("batch");
        let value: Value = serde_json::from_str(&text).expect("json");
        assert_eq!(value[0]["result"], "first");
        assert_eq!(value[1]["result"], "third");
        assert_eq!(value.as_array().expect("array").len(), 2);
        let sent = transport.sent();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].as_array().expect("batch")[1].get("id").is_none());
        assert_eq!(sent[0][0]["method"], "first");
        assert_eq!(sent[0][2]["method"], "third");

        let blocked = Arc::new(Memory::new(vec![]));
        let client = FfiClient::new(Arc::clone(&blocked)).expect("client");
        assert!(
            client
                .batch(r#"[{"method":"echo","options":{"idempotencyKey":"k"}}]"#.to_owned())
                .is_err()
        );
        assert!(blocked.sent().is_empty());
    }

    #[test]
    fn call_returns_the_terminal_value() {
        let transport = Arc::new(Memory::new(vec![echo_ok()]));
        let client = FfiClient::new(Arc::clone(&transport)).expect("client");
        assert_eq!(
            client.call("echo".to_owned(), None).expect("call"),
            r#"["ok"]"#
        );

        let missing = Arc::new(Memory::new(vec![document(json!({
            "jsonrpc": "2.0",
            "error": {"code": -32601, "message": "Method not found"},
            "id": 1
        }))]));
        let client = FfiClient::new(Arc::clone(&missing)).expect("client");
        let error = client.call("missing".to_owned(), None).expect_err("remote");
        assert!(error.to_string().contains("remote error -32601"), "{error}");

        let chunk = Arc::new(Memory::duplex(vec![
            document(json!({
                "jsonrpc": "2.0",
                "result": {
                    "dialect": "3.0",
                    "features": ["stream"],
                    "maxMessageBytes": 16777216
                },
                "id": 0
            })),
            document(json!({
                "jsonrpc": "3.0",
                "stream": {"id": 1, "data": "Log entry 1"}
            })),
        ]));
        let client = FfiClient::new(Arc::clone(&chunk)).expect("client");
        client
            .negotiate(
                r#"{"kind":"offer","dialects":["2.0","3.0"],"features":["stream"]}"#.to_owned(),
            )
            .expect("dialect");
        let error = client.call("echo".to_owned(), None).expect_err("chunk");
        assert_eq!(error.to_string(), "call ended without a terminal event");
        assert!(!error.to_string().contains("Log entry 1"));

        let broken = Arc::new(Memory::new(vec![echo_ok()]));
        let client = FfiClient::new(Arc::clone(&broken)).expect("client");
        assert!(
            client
                .call("echo".to_owned(), Some("{".to_owned()))
                .is_err()
        );
        assert!(broken.sent().is_empty());
    }

    #[test]
    fn call_events_are_one_json_object() {
        assert_eq!(
            event_json(&CallEvent::Ack { progress: None }).expect("ack"),
            r#"{"event":"ack","progress":null}"#
        );
        assert_eq!(
            event_json(&CallEvent::Ack {
                progress: Some(Progress::new(1, None))
            })
            .expect("progress"),
            r#"{"event":"ack","progress":{"current":1,"total":null}}"#
        );
        assert_eq!(
            event_json(&CallEvent::Chunk {
                seq: Some(0),
                data: json!({"n": 1})
            })
            .expect("chunk"),
            r#"{"event":"chunk","seq":0,"data":{"n":1}}"#
        );
        assert_eq!(
            event_json(&CallEvent::Success(json!(["ok"]))).expect("success"),
            r#"{"event":"success","result":["ok"]}"#
        );
        assert_eq!(
            event_json(&CallEvent::Failure(RpcError::internal_error())).expect("failure"),
            r#"{"event":"failure","error":{"code":-32603,"message":"Internal error"}}"#
        );
    }

    struct SharedCarrier {
        ping: std::sync::atomic::AtomicUsize,
        restore: std::sync::atomic::AtomicUsize,
        close: std::sync::atomic::AtomicUsize,
        hit: std::sync::atomic::AtomicUsize,
    }

    impl SharedCarrier {
        fn new() -> Self {
            Self {
                ping: std::sync::atomic::AtomicUsize::new(0),
                restore: std::sync::atomic::AtomicUsize::new(0),
                close: std::sync::atomic::AtomicUsize::new(0),
                hit: std::sync::atomic::AtomicUsize::new(0),
            }
        }

        fn mark(&self) {
            self.hit.store(
                std::ptr::from_ref(self) as usize,
                std::sync::atomic::Ordering::SeqCst,
            );
        }
    }

    impl RpcClientTransport for SharedCarrier {
        fn send<'a>(&'a self, _message: Bytes) -> ClientTransportFuture<'a> {
            Box::pin(async { Ok(None) })
        }

        fn transport_ping<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), json_rpc::TransportError>> + Send + 'a>,
        > {
            self.ping.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.mark();
            Box::pin(async { Ok(()) })
        }

        fn restore<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), json_rpc::TransportError>> + Send + 'a>,
        > {
            self.restore
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.mark();
            Box::pin(async { Ok(()) })
        }

        fn close<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), json_rpc::TransportError>> + Send + 'a>,
        > {
            self.close.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.mark();
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn transport_ping_restore_and_close_use_the_same_arc() {
        let carrier = Arc::new(SharedCarrier::new());
        let client = FfiClient::new(Arc::clone(&carrier)).expect("client");
        client
            .negotiate(r#"{"kind":"stay_v2"}"#.to_owned())
            .expect("session");
        let place = Arc::as_ptr(&carrier) as usize;

        client.transport_ping().expect("ping");
        assert_eq!(carrier.ping.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(carrier.hit.load(std::sync::atomic::Ordering::SeqCst), place);

        client.restore_connection().expect("restore");
        assert_eq!(carrier.restore.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(carrier.ping.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(carrier.hit.load(std::sync::atomic::Ordering::SeqCst), place);

        client.close().expect("close");
        client.close().expect("second close");
        assert_eq!(carrier.close.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(carrier.hit.load(std::sync::atomic::Ordering::SeqCst), place);

        let plain = Arc::new(Memory::new(vec![]));
        let client = FfiClient::new(Arc::clone(&plain)).expect("plain");
        assert_eq!(
            client
                .transport_ping()
                .expect_err("default ping")
                .to_string(),
            "transport ping is not available"
        );
        assert_eq!(
            client
                .restore_connection()
                .expect_err("default restore")
                .to_string(),
            "transport ping is not available"
        );
        assert_eq!(
            client.close().expect_err("default close").to_string(),
            "close is not available"
        );
        assert!(plain.sent().is_empty());
    }
}
