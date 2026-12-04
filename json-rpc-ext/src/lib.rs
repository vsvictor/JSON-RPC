//! Application-level event subscriptions.
//!
//! `events.event` is a notification. Method and params stay the same in every
//! dialect. Dialect `"4.0"` with the agreed `events` capability changes only
//! the `jsonrpc` string. [`EventAuthorizer`] receives the server-side id.
//! That id is not read from `params`. Error codes come from
//! [`RpcError::for_dialect`].

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use json_rpc_core::{Dialect, FeatureSet, RpcError, VERSION, WireKind};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

const DEFAULT_OUTBOUND_CAPACITY: usize = 128;
const DEFAULT_CLIENT_EVENT_CAPACITY: usize = 128;

/// `events.subscribe`.
pub const SUBSCRIBE_METHOD: &str = "events.subscribe";
/// `events.unsubscribe`.
pub const UNSUBSCRIBE_METHOD: &str = "events.unsubscribe";
/// `events.publish`.
pub const PUBLISH_METHOD: &str = "events.publish";
/// `events.event`.
pub const EVENT_NOTIFICATION_METHOD: &str = "events.event";

/// Whether `method` is handled by this extension.
pub fn is_extension_method(method: &str) -> bool {
    matches!(
        method,
        SUBSCRIBE_METHOD | UNSUBSCRIBE_METHOD | PUBLISH_METHOD
    )
}

/// One target of `events.publish`.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(untagged)]
#[serde(rename_all_fields = "camelCase")]
pub enum EventTarget {
    /// Direct delivery. The wire field is `clientId`.
    Client {
        /// Server-assigned id of the recipient.
        client_id: String,
    },
    /// Every subscriber of this topic.
    Topic {
        /// Topic name.
        topic: String,
    },
}

/// Params of one `events.event` notification.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct EventNotification {
    /// Topic of a group event. Omitted for a direct event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    /// Event name.
    pub event: String,
    /// Application payload.
    pub data: Value,
    /// Subscription ids that matched on this connection.
    pub subscriptions: Vec<String>,
}

impl EventNotification {
    /// Notification document.
    ///
    /// Dialect `"4.0"` with [`json_rpc_core::Feature::Events`] in `features`
    /// writes `"jsonrpc":"4.0"`. Every other case writes `"2.0"`. Method and
    /// params are the same document either way. The value has no `id`.
    pub fn to_document(&self, dialect: Dialect, features: FeatureSet) -> Value {
        let jsonrpc = if dialect == Dialect::V4 && features.contains(json_rpc_core::Feature::Events)
        {
            dialect.as_str()
        } else {
            VERSION
        };
        json!({
            "jsonrpc": jsonrpc,
            "method": EVENT_NOTIFICATION_METHOD,
            "params": self,
        })
    }

    /// [`Self::to_document`] encoded as JSON bytes. Empty when encoding fails.
    pub fn to_document_bytes(&self, dialect: Dialect, features: FeatureSet) -> Vec<u8> {
        serde_json::to_vec(&self.to_document(dialect, features)).unwrap_or_default()
    }
}

/// Authorization policy. Each method receives the server-side id.
pub trait EventAuthorizer: Send + Sync + 'static {
    /// Whether `client_id` may subscribe to `topic` and `event`.
    fn can_subscribe(&self, client_id: &str, topic: &str, event: &str) -> bool;
    /// Whether `client_id` may publish `event` to `topic`.
    fn can_publish_topic(&self, client_id: &str, topic: &str, event: &str) -> bool;
    /// Whether `client_id` may address `target_client_id`.
    fn can_send_to_client(&self, client_id: &str, target_client_id: &str, event: &str) -> bool;
}

/// Policy that allows every operation.
#[derive(Clone, Copy, Debug, Default)]
pub struct AllowAllEvents;

impl EventAuthorizer for AllowAllEvents {
    fn can_subscribe(&self, _: &str, _: &str, _: &str) -> bool {
        true
    }

    fn can_publish_topic(&self, _: &str, _: &str, _: &str) -> bool {
        true
    }

    fn can_send_to_client(&self, _: &str, _: &str, _: &str) -> bool {
        true
    }
}

/// In-memory subscription table.
#[derive(Clone)]
pub struct EventServer {
    state: Arc<ServerState>,
}

struct ServerState {
    authorizer: Arc<dyn EventAuthorizer>,
    clients: Mutex<HashMap<String, ClientEntry>>,
    next_client: AtomicU64,
    next_subscription: AtomicU64,
    outbound_capacity: usize,
    dialect: Dialect,
}

struct ClientEntry {
    outbound: Outbound,
    subscriptions: Vec<Subscription>,
}

enum Outbound {
    Memory(mpsc::Sender<EventNotification>),
    Direct(Arc<dyn Fn(&EventNotification) -> bool + Send + Sync>),
}

fn deliver_outbound(outbound: &Outbound, notification: EventNotification) -> bool {
    match outbound {
        Outbound::Memory(sender) => sender.try_send(notification).is_ok(),
        Outbound::Direct(send) => send(&notification),
    }
}

#[derive(Clone)]
struct Subscription {
    id: String,
    topic: String,
    event: String,
}

/// Outbound events for one authenticated connection.
///
/// Dropping it removes that server-side id.
pub struct ClientConnection {
    client_id: String,
    receiver: mpsc::Receiver<EventNotification>,
    state: Arc<ServerState>,
}

impl ClientConnection {
    /// Server-side id of this connection.
    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Next event for this connection.
    pub async fn recv(&mut self) -> Option<EventNotification> {
        self.receiver.recv().await
    }
}

impl Drop for ClientConnection {
    fn drop(&mut self) {
        disconnect(&self.state, &self.client_id);
    }
}

impl EventServer {
    /// Server on dialect `"2.0"` with room for `outbound_capacity` events per connection.
    ///
    /// # Errors
    ///
    /// [`RpcError::invalid_params`] when `outbound_capacity` is zero.
    pub fn new(
        authorizer: Arc<dyn EventAuthorizer>,
        outbound_capacity: usize,
    ) -> Result<Self, RpcError> {
        Self::with_dialect(authorizer, outbound_capacity, Dialect::V2)
    }

    /// Same table, with the dialect used by [`RpcError::for_dialect`].
    ///
    /// # Errors
    ///
    /// [`RpcError::invalid_params`] when `outbound_capacity` is zero.
    pub fn with_dialect(
        authorizer: Arc<dyn EventAuthorizer>,
        outbound_capacity: usize,
        dialect: Dialect,
    ) -> Result<Self, RpcError> {
        if outbound_capacity == 0 {
            return Err(RpcError::invalid_params());
        }
        Ok(Self {
            state: Arc::new(ServerState {
                authorizer,
                clients: Mutex::new(HashMap::new()),
                next_client: AtomicU64::new(1),
                next_subscription: AtomicU64::new(1),
                outbound_capacity,
                dialect,
            }),
        })
    }

    /// Server on dialect `"2.0"` with the default queue capacity.
    pub fn with_default_capacity(authorizer: Arc<dyn EventAuthorizer>) -> Self {
        Self::with_dialect(authorizer, DEFAULT_OUTBOUND_CAPACITY, Dialect::V2)
            .unwrap_or_else(|_| unreachable_capacity())
    }

    /// Register a connection and assign its id.
    pub fn connect(&self) -> ClientConnection {
        loop {
            let client_id = format!(
                "client-{}",
                self.state.next_client.fetch_add(1, Ordering::Relaxed)
            );
            if let Ok(connection) = self.connect_with_id(client_id) {
                return connection;
            }
        }
    }

    /// Register `client_id`. The id is the one the server already authenticated.
    ///
    /// # Errors
    ///
    /// [`RpcError::invalid_params`] when `client_id` is empty.
    /// [`WireKind::Disconnected`] through [`RpcError::for_dialect`] when that id is already connected.
    pub fn connect_with_id(
        &self,
        client_id: impl Into<String>,
    ) -> Result<ClientConnection, RpcError> {
        let client_id = client_id.into();
        if client_id.is_empty() {
            return Err(RpcError::invalid_params());
        }
        let (sender, receiver) = mpsc::channel(self.state.outbound_capacity);
        let mut clients = lock_clients(&self.state);
        if clients.contains_key(&client_id) {
            return Err(code(&self.state, WireKind::Disconnected));
        }
        clients.insert(
            client_id.clone(),
            ClientEntry {
                outbound: Outbound::Memory(sender),
                subscriptions: Vec::new(),
            },
        );
        drop(clients);
        Ok(ClientConnection {
            client_id,
            receiver,
            state: Arc::clone(&self.state),
        })
    }

    /// Register `client_id` with a sender that delivers one notification immediately.
    ///
    /// `send` returns whether that recipient accepted the document. A `false`
    /// result does not increment the publish recipient count. This path does
    /// not use the unread queue from [`Self::connect`].
    ///
    /// # Errors
    ///
    /// [`RpcError::invalid_params`] when `client_id` is empty.
    /// [`WireKind::Disconnected`] through [`RpcError::for_dialect`] when that id is already connected.
    pub fn bind_direct(
        &self,
        client_id: impl Into<String>,
        send: Arc<dyn Fn(&EventNotification) -> bool + Send + Sync>,
    ) -> Result<(), RpcError> {
        let client_id = client_id.into();
        if client_id.is_empty() {
            return Err(RpcError::invalid_params());
        }
        let mut clients = lock_clients(&self.state);
        if clients.contains_key(&client_id) {
            return Err(code(&self.state, WireKind::Disconnected));
        }
        clients.insert(
            client_id,
            ClientEntry {
                outbound: Outbound::Direct(send),
                subscriptions: Vec::new(),
            },
        );
        Ok(())
    }

    /// Remove `client_id`. A later publish does not count it.
    pub fn unbind(&self, client_id: &str) {
        disconnect(&self.state, client_id);
    }

    /// [`Self::handle_message`] for the id bound to `connection`.
    ///
    /// # Errors
    ///
    /// [`WireKind::Disconnected`] when `connection` belongs to another server.
    pub fn handle_connection(
        &self,
        connection: &ClientConnection,
        message: Value,
    ) -> Result<Option<Value>, RpcError> {
        if !Arc::ptr_eq(&self.state, &connection.state) {
            return Err(code(&self.state, WireKind::Disconnected));
        }
        Ok(self.handle_message(&connection.client_id, message))
    }

    /// One extension request for an already authenticated `client_id`.
    ///
    /// A call with `id` returns a response. A notification returns `None`.
    /// Identity is `client_id`. Fields inside `params` are not an identity.
    pub fn handle_message(&self, client_id: &str, message: Value) -> Option<Value> {
        let id = message
            .as_object()
            .and_then(|object| object.get("id"))
            .filter(|id| valid_id(id))
            .cloned();
        let response_id = id.clone().unwrap_or(Value::Null);
        let Some(object) = message.as_object() else {
            return Some(error_response(response_id, RpcError::invalid_request()));
        };
        if object.get("jsonrpc").and_then(Value::as_str) != Some(VERSION) {
            return Some(error_response(response_id, RpcError::invalid_request()));
        }
        let Some(method) = object.get("method").and_then(Value::as_str) else {
            return Some(error_response(response_id, RpcError::invalid_request()));
        };
        if object.get("id").is_some_and(|id| !valid_id(id)) {
            return Some(error_response(Value::Null, RpcError::invalid_request()));
        }
        let params = match object.get("params") {
            Some(Value::Object(params)) => params,
            _ => return self.respond(id, Err(RpcError::invalid_params())),
        };
        if !lock_clients(&self.state).contains_key(client_id) {
            return self.respond(id, Err(code(&self.state, WireKind::Disconnected)));
        }
        let result = match method {
            SUBSCRIBE_METHOD => self.subscribe(client_id, params),
            UNSUBSCRIBE_METHOD => self.unsubscribe(client_id, params),
            PUBLISH_METHOD => self.publish(client_id, params),
            _ => Err(RpcError::method_not_found()),
        };
        self.respond(id, result)
    }

    fn respond(&self, id: Option<Value>, result: Result<Value, RpcError>) -> Option<Value> {
        let id = id?;
        Some(match result {
            Ok(result) => json!({"jsonrpc": VERSION, "result": result, "id": id}),
            Err(error) => error_response(id, error),
        })
    }

    fn subscribe(&self, client_id: &str, params: &Map<String, Value>) -> Result<Value, RpcError> {
        let topic = required_string(params, "topic")?;
        let event = required_string(params, "event")?;
        if !self.state.authorizer.can_subscribe(client_id, topic, event) {
            return Err(code(&self.state, WireKind::Forbidden));
        }
        let mut clients = lock_clients(&self.state);
        let entry = clients
            .get_mut(client_id)
            .ok_or_else(|| code(&self.state, WireKind::Disconnected))?;
        let id = format!(
            "sub-{}",
            self.state.next_subscription.fetch_add(1, Ordering::Relaxed)
        );
        entry.subscriptions.push(Subscription {
            id: id.clone(),
            topic: topic.to_owned(),
            event: event.to_owned(),
        });
        Ok(json!({"subscription": id}))
    }

    fn unsubscribe(&self, client_id: &str, params: &Map<String, Value>) -> Result<Value, RpcError> {
        let subscription_id = required_string(params, "subscription")?;
        let mut clients = lock_clients(&self.state);
        let entry = clients
            .get_mut(client_id)
            .ok_or_else(|| code(&self.state, WireKind::Disconnected))?;
        let Some(index) = entry
            .subscriptions
            .iter()
            .position(|subscription| subscription.id == subscription_id)
        else {
            return Err(code(&self.state, WireKind::NotFound));
        };
        entry.subscriptions.remove(index);
        Ok(json!({"unsubscribed": true}))
    }

    fn publish(&self, client_id: &str, params: &Map<String, Value>) -> Result<Value, RpcError> {
        let event = required_string(params, "event")?;
        let target = params
            .get("target")
            .and_then(Value::as_object)
            .ok_or_else(RpcError::invalid_params)?;
        let data = params
            .get("data")
            .cloned()
            .ok_or_else(RpcError::invalid_params)?;
        let client_target = target.get("clientId").and_then(Value::as_str);
        let topic_target = target.get("topic").and_then(Value::as_str);
        if target.len() != 1 || client_target.is_some() == topic_target.is_some() {
            return Err(RpcError::invalid_params());
        }
        if let Some(target_id) = client_target {
            if target_id.is_empty() {
                return Err(RpcError::invalid_params());
            }
            if !self
                .state
                .authorizer
                .can_send_to_client(client_id, target_id, event)
            {
                return Err(code(&self.state, WireKind::Forbidden));
            }
            let mut clients = lock_clients(&self.state);
            let Some(entry) = clients.get_mut(target_id) else {
                return Ok(json!({"accepted": true, "recipients": 0}));
            };
            let accepted = deliver_outbound(
                &entry.outbound,
                EventNotification {
                    topic: None,
                    event: event.to_owned(),
                    data,
                    subscriptions: Vec::new(),
                },
            );
            return Ok(json!({
                "accepted": true,
                "recipients": usize::from(accepted)
            }));
        }
        let topic = topic_target
            .filter(|topic| !topic.is_empty())
            .ok_or_else(RpcError::invalid_params)?;
        if !self
            .state
            .authorizer
            .can_publish_topic(client_id, topic, event)
        {
            return Err(code(&self.state, WireKind::Forbidden));
        }
        let mut clients = lock_clients(&self.state);
        let mut recipients = 0usize;
        for entry in clients.values_mut() {
            let matching: Vec<String> = entry
                .subscriptions
                .iter()
                .filter(|subscription| subscription.topic == topic && subscription.event == event)
                .map(|subscription| subscription.id.clone())
                .collect();
            if matching.is_empty() {
                continue;
            }
            if deliver_outbound(
                &entry.outbound,
                EventNotification {
                    topic: Some(topic.to_owned()),
                    event: event.to_owned(),
                    data: data.clone(),
                    subscriptions: matching,
                },
            ) {
                recipients += 1;
            }
        }
        Ok(json!({"accepted": true, "recipients": recipients}))
    }
}

fn lock_clients(state: &ServerState) -> std::sync::MutexGuard<'_, HashMap<String, ClientEntry>> {
    state
        .clients
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
}

fn disconnect(state: &ServerState, client_id: &str) {
    lock_clients(state).remove(client_id);
}

fn required_string<'a>(params: &'a Map<String, Value>, key: &str) -> Result<&'a str, RpcError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(RpcError::invalid_params)
}

fn valid_id(id: &Value) -> bool {
    matches!(id, Value::Null | Value::String(_) | Value::Number(_))
}

fn error_response(id: Value, error: RpcError) -> Value {
    json!({"jsonrpc": VERSION, "error": error, "id": id})
}

fn code(state: &ServerState, kind: WireKind) -> RpcError {
    RpcError::for_dialect(state.dialect, kind)
}

type RequestFuture = Pin<Box<dyn Future<Output = Result<Value, RpcError>> + Send>>;
type RequestHandler = dyn Fn(String, Value) -> RequestFuture + Send + Sync;

/// Client helper for the extension methods and inbound `events.event` notifications.
#[derive(Clone)]
pub struct EventClient {
    request: Arc<RequestHandler>,
    events_sender: mpsc::Sender<EventNotification>,
    events_receiver: Arc<tokio::sync::Mutex<mpsc::Receiver<EventNotification>>>,
}

impl EventClient {
    /// Helper with the default event queue.
    pub fn new<F, Fut>(request: F) -> Self
    where
        F: Fn(String, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
    {
        Self::from_handler(box_handler(request), DEFAULT_CLIENT_EVENT_CAPACITY)
    }

    /// Helper with room for `event_capacity` notifications.
    ///
    /// # Errors
    ///
    /// [`RpcError::invalid_params`] when `event_capacity` is zero.
    pub fn with_event_capacity<F, Fut>(request: F, event_capacity: usize) -> Result<Self, RpcError>
    where
        F: Fn(String, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
    {
        if event_capacity == 0 {
            return Err(RpcError::invalid_params());
        }
        Ok(Self::from_handler(box_handler(request), event_capacity))
    }

    fn from_handler(request: Arc<RequestHandler>, event_capacity: usize) -> Self {
        let (events_sender, events_receiver) = mpsc::channel(event_capacity);
        Self {
            request,
            events_sender,
            events_receiver: Arc::new(tokio::sync::Mutex::new(events_receiver)),
        }
    }

    /// Subscribe to `topic` and `event`.
    ///
    /// # Errors
    ///
    /// The request function's error, or [`RpcError::internal_error`] when the
    /// result has no `subscription` string.
    pub async fn subscribe(
        &self,
        topic: impl Into<String>,
        event: impl Into<String>,
    ) -> Result<String, RpcError> {
        let result = (self.request)(
            SUBSCRIBE_METHOD.to_owned(),
            json!({
                "topic": topic.into(),
                "event": event.into()
            }),
        )
        .await?;
        result
            .get("subscription")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(RpcError::internal_error)
    }

    /// Remove one subscription.
    ///
    /// # Errors
    ///
    /// The request function's error, or [`RpcError::internal_error`] when the
    /// result has no `unsubscribed` bool.
    pub async fn unsubscribe(&self, subscription: impl Into<String>) -> Result<bool, RpcError> {
        let result = (self.request)(
            UNSUBSCRIBE_METHOD.to_owned(),
            json!({ "subscription": subscription.into() }),
        )
        .await?;
        result
            .get("unsubscribed")
            .and_then(Value::as_bool)
            .ok_or_else(RpcError::internal_error)
    }

    /// Publish `event` with `data` to `target`.
    ///
    /// # Errors
    ///
    /// The request function's error, or [`RpcError::internal_error`] when the
    /// result is not a publish result.
    pub async fn publish(
        &self,
        target: EventTarget,
        event: impl Into<String>,
        data: Value,
    ) -> Result<PublishResult, RpcError> {
        let target = match target {
            EventTarget::Client { client_id } => json!({"clientId": client_id}),
            EventTarget::Topic { topic } => json!({"topic": topic}),
        };
        let result = (self.request)(
            PUBLISH_METHOD.to_owned(),
            json!({
                "target": target,
                "event": event.into(),
                "data": data
            }),
        )
        .await?;
        serde_json::from_value(result).map_err(|_| RpcError::internal_error())
    }

    /// Queue one `events.event` notification.
    ///
    /// `"2.0"` and `"4.0"` are accepted. Any other `jsonrpc` string, a request
    /// `id`, or a different method returns `false`.
    pub fn handle_notification(&self, message: &Value) -> bool {
        let Some(object) = message.as_object() else {
            return false;
        };
        let jsonrpc = object.get("jsonrpc").and_then(Value::as_str);
        let version_ok = jsonrpc == Some(VERSION) || jsonrpc == Some(Dialect::V4.as_str());
        if !version_ok
            || object.get("method").and_then(Value::as_str) != Some(EVENT_NOTIFICATION_METHOD)
            || object.contains_key("id")
        {
            return false;
        }
        let Some(params) = object.get("params") else {
            return false;
        };
        let Ok(notification) = serde_json::from_value::<EventNotification>(params.clone()) else {
            return false;
        };
        self.events_sender.try_send(notification).is_ok()
    }

    /// Next queued notification.
    pub async fn next_event(&self) -> Option<EventNotification> {
        self.events_receiver.lock().await.recv().await
    }
}

fn box_handler<F, Fut>(request: F) -> Arc<RequestHandler>
where
    F: Fn(String, Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
{
    Arc::new(move |method, params| Box::pin(request(method, params)))
}

/// Result of `events.publish`.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PublishResult {
    /// The server accepted the publish.
    pub accepted: bool,
    /// Connections that received the event.
    pub recipients: usize,
}

fn unreachable_capacity() -> EventServer {
    EventServer {
        state: Arc::new(ServerState {
            authorizer: Arc::new(AllowAllEvents),
            clients: Mutex::new(HashMap::new()),
            next_client: AtomicU64::new(1),
            next_subscription: AtomicU64::new(1),
            outbound_capacity: DEFAULT_OUTBOUND_CAPACITY,
            dialect: Dialect::V2,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Mutex;

    fn request(method: &str, params: Value, id: Value) -> Value {
        json!({"jsonrpc": VERSION, "method": method, "params": params, "id": id})
    }

    fn response_result(response: Option<Value>) -> Value {
        response.unwrap()["result"].clone()
    }

    struct DenyEvents;

    impl EventAuthorizer for DenyEvents {
        fn can_subscribe(&self, _: &str, _: &str, _: &str) -> bool {
            false
        }
        fn can_publish_topic(&self, _: &str, _: &str, _: &str) -> bool {
            false
        }
        fn can_send_to_client(&self, _: &str, _: &str, _: &str) -> bool {
            false
        }
    }

    struct Recorded(Arc<Mutex<Vec<String>>>);

    impl EventAuthorizer for Recorded {
        fn can_subscribe(&self, client_id: &str, _: &str, _: &str) -> bool {
            self.0
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(client_id.to_owned());
            true
        }
        fn can_publish_topic(&self, client_id: &str, _: &str, _: &str) -> bool {
            self.0
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(client_id.to_owned());
            true
        }
        fn can_send_to_client(&self, client_id: &str, _: &str, _: &str) -> bool {
            self.0
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(client_id.to_owned());
            true
        }
    }

    #[test]
    fn target_uses_client_id_wire_casing() {
        assert_eq!(
            serde_json::to_value(EventTarget::Client {
                client_id: "client-17".into()
            })
            .unwrap(),
            json!({"clientId":"client-17"})
        );
    }

    #[test]
    fn event_document_changes_only_the_4_0_version_string() {
        let notification = EventNotification {
            topic: Some("room:42".to_owned()),
            event: "chat.message".to_owned(),
            data: json!({"text": "hello"}),
            subscriptions: vec!["sub-1".to_owned()],
        };
        let mut features = FeatureSet::default();
        features.insert(json_rpc_core::Feature::Events);
        let v2 = notification.to_document(Dialect::V2, features);
        let v4 = notification.to_document(Dialect::V4, features);
        let v4_without = notification.to_document(Dialect::V4, FeatureSet::default());
        let v3 = notification.to_document(Dialect::V3, features);
        assert_eq!(v2["jsonrpc"], "2.0");
        assert_eq!(v4["jsonrpc"], "4.0");
        assert_eq!(v4_without["jsonrpc"], "2.0");
        assert_eq!(v3["jsonrpc"], "2.0");
        assert_eq!(v2["method"], v4["method"]);
        assert_eq!(v2["params"], v4["params"]);
        assert_eq!(v2["method"], EVENT_NOTIFICATION_METHOD);
        assert!(v2.get("id").is_none());
        assert!(v4.get("id").is_none());
    }

    #[test]
    fn codes_follow_for_dialect() {
        for dialect in [Dialect::V2, Dialect::V3, Dialect::V4] {
            let server = EventServer::with_dialect(Arc::new(DenyEvents), 4, dialect).unwrap();
            let _client = server.connect_with_id("client").unwrap();
            let forbidden = server
                .handle_message(
                    "client",
                    request(
                        "events.subscribe",
                        json!({"topic":"room","event":"message","clientId":"forged"}),
                        json!(1),
                    ),
                )
                .unwrap();
            assert_eq!(
                forbidden["error"]["code"],
                RpcError::for_dialect(dialect, WireKind::Forbidden).code
            );
            let missing = server
                .handle_message(
                    "client",
                    request(
                        "events.unsubscribe",
                        json!({"subscription":"missing"}),
                        json!(2),
                    ),
                )
                .unwrap();
            assert_eq!(
                missing["error"]["code"],
                RpcError::for_dialect(dialect, WireKind::NotFound).code
            );
            let gone = server
                .handle_message(
                    "other",
                    request(
                        "events.subscribe",
                        json!({"topic":"room","event":"message"}),
                        json!(3),
                    ),
                )
                .unwrap();
            assert_eq!(
                gone["error"]["code"],
                RpcError::for_dialect(dialect, WireKind::Disconnected).code
            );
        }
    }

    #[test]
    fn authorizer_receives_the_server_id() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let server = EventServer::with_default_capacity(Arc::new(Recorded(Arc::clone(&seen))));
        let _client = server.connect_with_id("server-7").unwrap();
        server.handle_message(
            "server-7",
            request(
                "events.subscribe",
                json!({"topic":"room","event":"message","clientId":"forged"}),
                json!(1),
            ),
        );
        let ids = seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        assert_eq!(ids, vec!["server-7".to_owned()]);
    }

    #[tokio::test]
    async fn publishes_one_group_notification_for_multiple_matching_subscriptions() {
        let server = EventServer::with_default_capacity(Arc::new(AllowAllEvents));
        let mut alice = server.connect_with_id("alice").unwrap();
        let _bob = server.connect_with_id("bob").unwrap();
        let first = response_result(server.handle_message(
            "alice",
            request(
                "events.subscribe",
                json!({"topic":"room:42","event":"chat.message"}),
                json!(1),
            ),
        ))["subscription"]
            .as_str()
            .unwrap()
            .to_owned();
        let second = response_result(server.handle_message(
            "alice",
            request(
                "events.subscribe",
                json!({"topic":"room:42","event":"chat.message"}),
                json!(2),
            ),
        ))["subscription"]
            .as_str()
            .unwrap()
            .to_owned();
        response_result(server.handle_message(
            "bob",
            request(
                "events.subscribe",
                json!({"topic":"room:42","event":"chat.message"}),
                json!(3),
            ),
        ));
        let result = response_result(server.handle_message(
            "alice",
            request(
                "events.publish",
                json!({"target":{"topic":"room:42"},"event":"chat.message","data":{"text":"hello"}}),
                json!(4),
            ),
        ));
        assert_eq!(result, json!({"accepted": true, "recipients": 2}));
        let event = alice.recv().await.unwrap();
        assert_eq!(event.topic.as_deref(), Some("room:42"));
        assert_eq!(event.subscriptions, vec![first, second]);
        assert_eq!(event.data, json!({"text": "hello"}));
        assert!(alice.receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn direct_publish_omits_topic_and_disconnect_cleans_up() {
        let server = EventServer::with_default_capacity(Arc::new(AllowAllEvents));
        let mut client = server.connect_with_id("client-17").unwrap();
        let _sender = server.connect_with_id("sender").unwrap();
        response_result(server.handle_message(
            "sender",
            request(
                "events.publish",
                json!({"target":{"clientId":"client-17"},"event":"notification","data":null}),
                json!(1),
            ),
        ));
        let event = client.recv().await.unwrap();
        assert_eq!(event.topic, None);
        assert!(event.subscriptions.is_empty());
        drop(client);
        assert_eq!(
            response_result(server.handle_message(
                "sender",
                request(
                    "events.publish",
                    json!({"target":{"clientId":"client-17"},"event":"notification","data":null}),
                    json!(2),
                ),
            )),
            json!({"accepted": true, "recipients": 0})
        );
    }

    #[tokio::test]
    async fn unsubscribe_and_notifications_follow_json_rpc_response_rules() {
        let server = EventServer::with_default_capacity(Arc::new(AllowAllEvents));
        let mut client = server.connect_with_id("client").unwrap();
        let result = response_result(server.handle_message(
            "client",
            request(
                "events.subscribe",
                json!({"topic":"Case","event":"changed"}),
                json!("s"),
            ),
        ));
        let sub = result["subscription"].as_str().unwrap();
        assert!(
            server
                .handle_message(
                    "client",
                    json!({
                        "jsonrpc": VERSION,
                        "method": "events.unsubscribe",
                        "params": {"subscription": sub}
                    })
                )
                .is_none()
        );
        let publish = server.handle_message(
            "client",
            request(
                "events.publish",
                json!({"target":{"topic":"Case"},"event":"changed","data":true}),
                json!(5),
            ),
        );
        assert_eq!(response_result(publish)["recipients"], 0);
        assert!(client.receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn client_helper_builds_requests_and_dispatches_notifications() {
        let client = EventClient::new(|method, params| async move {
            Ok(match method.as_str() {
                "events.subscribe" => json!({"subscription":"sub-1","topic":params["topic"]}),
                "events.unsubscribe" => json!({"unsubscribed":true}),
                "events.publish" => json!({"accepted":true,"recipients":1}),
                _ => return Err(RpcError::method_not_found()),
            })
        });
        assert_eq!(client.subscribe("room", "message").await.unwrap(), "sub-1");
        assert!(client.unsubscribe("sub-1").await.unwrap());
        assert_eq!(
            client
                .publish(
                    EventTarget::Topic {
                        topic: "room".into()
                    },
                    "message",
                    json!(1)
                )
                .await
                .unwrap(),
            PublishResult {
                accepted: true,
                recipients: 1
            }
        );
        assert!(client.handle_notification(&json!({
            "jsonrpc":"2.0","method":"events.event",
            "params":{"event":"message","data":1,"subscriptions":["sub-1"]}
        })));
        assert_eq!(client.next_event().await.unwrap().data, json!(1));
        assert!(client.handle_notification(&json!({
            "jsonrpc":"4.0","method":"events.event",
            "params":{"event":"message","data":2,"subscriptions":["sub-1"]}
        })));
        assert_eq!(client.next_event().await.unwrap().data, json!(2));
    }
}
