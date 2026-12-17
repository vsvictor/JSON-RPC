//! MQTT client. QoS 1, not retained. `ws-mqtt` puts one `WSU2` frame in `payload`.
//! [`MqttClientTransport::connect_with_config`] speaks OASIS MQTT 3.1.1.
//! [`MqttClientTransport::connect_v5_with_config`] speaks MQTT 5.
//! [`encode_connect_frame`] writes the CONNECT the caller named, including an
//! MQTT 5 will on [`MqttConnectVersion::V5Will`]. [`encode_auth_frame`] writes
//! one AUTH frame. Neither function opens a socket.

use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};
use tokio::sync::{RwLock, mpsc, oneshot};

use crate::id::new_id;
use crate::limit::{bounded, nonzero};
use crate::route::Router;
use crate::wire::{self, Kind, SessionMeta};

/// Broker settings for [`MqttClientTransport`] and [`WebSocketMqttClientTransport`].
#[derive(Clone, PartialEq, Eq)]
pub struct MqttConfig {
    /// `mqtt://` or `mqtts://`. Printed as `<redacted>`.
    pub broker_url: String,
    /// Exact request topic. The default is `json-rpc/requests`.
    pub request_topic: String,
    /// Limit for connect, subscribe, publish confirmation, and close.
    pub operation_timeout: Duration,
    /// Metadata heartbeat interval.
    pub heartbeat_interval: Duration,
    /// PEM CA for `mqtts://`. Absent uses the system store.
    pub ca_certificate: Option<Vec<u8>>,
}

impl Default for MqttConfig {
    fn default() -> Self {
        Self {
            broker_url: "mqtt://127.0.0.1:1883".to_owned(),
            request_topic: "json-rpc/requests".to_owned(),
            operation_timeout: Duration::from_secs(10),
            heartbeat_interval: Duration::from_secs(10),
            ca_certificate: None,
        }
    }
}

impl MqttConfig {
    /// `mqtt://` URL for a broker address. Credentials stay in [`Self::broker_url`].
    pub fn for_address(address: SocketAddr) -> Self {
        Self {
            broker_url: format!("mqtt://{address}"),
            ..Self::default()
        }
    }
}

impl std::fmt::Debug for MqttConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MqttConfig")
            .field("broker_url", &"<redacted>")
            .field("request_topic", &self.request_topic)
            .field("operation_timeout", &self.operation_timeout)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .finish_non_exhaustive()
    }
}

/// JSON-RPC client for one MQTT broker.
///
/// [`Self::connect`] and [`Self::connect_with_config`] speak OASIS MQTT 3.1.1.
/// [`Self::connect_v5`] and [`Self::connect_v5_with_config`] speak MQTT 5.
pub struct MqttClientTransport {
    config: MqttConfig,
    #[cfg(feature = "mqtt")]
    engine: Option<Arc<Engine>>,
}

/// One `WSU2` frame inside each MQTT payload.
pub struct WebSocketMqttClientTransport {
    inner: MqttClientTransport,
}

impl MqttClientTransport {
    /// Connect to `address` with the default topic and timeouts.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the crate is built without feature `mqtt`
    /// ([`crate::MQTT_NOT_LINKED`]), when the derived URL or topic is
    /// rejected, or when connect, subscribe, or metadata `open` fails
    /// inside the operation timeout.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with_config(MqttConfig::for_address(address)).await
    }

    /// Connect, subscribe to the private reply topic, and send metadata `open`.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when feature `mqtt` is off
    /// ([`crate::MQTT_NOT_LINKED`]), when the URL is outside `mqtt://` and
    /// `mqtts://`, when a CA is set on a URL outside `mqtts://`, when the
    /// request topic is empty or contains `#`, `+`, or NUL, when either
    /// timeout is zero, or when connect, subscribe, or metadata `open`
    /// fails inside the operation timeout.
    pub async fn connect_with_config(config: MqttConfig) -> Result<Self, TransportError> {
        Self::connect_kind(config, false, false).await
    }

    /// Connect at MQTT 5, subscribe, and send metadata `open`.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`Self::connect_with_config`].
    /// The CONNECT protocol level is `0x05`. [`Self::connect_with_config`]
    /// stays level `0x04`.
    pub async fn connect_v5(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_v5_with_config(MqttConfig::for_address(address)).await
    }

    /// Connect at MQTT 5 with an explicit [`MqttConfig`].
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`Self::connect_with_config`].
    /// The CONNECT protocol level is `0x05`. [`Self::connect_with_config`]
    /// stays level `0x04`.
    pub async fn connect_v5_with_config(config: MqttConfig) -> Result<Self, TransportError> {
        Self::connect_kind(config, false, true).await
    }

    async fn connect_kind(
        config: MqttConfig,
        websocket: bool,
        mqtt5: bool,
    ) -> Result<Self, TransportError> {
        #[cfg(not(feature = "mqtt"))]
        {
            let _ = (config, websocket, mqtt5);
            return Err(TransportError::new(crate::MQTT_NOT_LINKED));
        }
        #[cfg(feature = "mqtt")]
        {
            validate(&config)?;
            let engine = Engine::new(config.clone(), websocket, mqtt5);
            engine.start().await?;
            Ok(Self {
                config,
                engine: Some(engine),
            })
        }
    }

    /// Unsolicited bytes. After the push queue overflows, this returns close.
    ///
    /// # Errors
    ///
    /// [`TransportError`] with [`crate::MQTT_NOT_LINKED`] when feature `mqtt`
    /// is off, `push closed` after the queue overflows or the session ends,
    /// or `broker connection lost` when the session is already gone.
    pub async fn receive_push(&self) -> Result<Bytes, TransportError> {
        #[cfg(not(feature = "mqtt"))]
        {
            let _ = self;
            return Err(TransportError::new(crate::MQTT_NOT_LINKED));
        }
        #[cfg(feature = "mqtt")]
        {
            let engine = self.engine()?;
            engine.router.receive_push().await
        }
    }

    /// New reply topic. In-flight exchanges end. Requests are not replayed.
    ///
    /// # Errors
    ///
    /// [`TransportError`] with [`crate::MQTT_NOT_LINKED`] when feature `mqtt`
    /// is off, or the connect and subscribe failures of
    /// [`Self::connect_with_config`].
    pub async fn reconnect(&self) -> Result<(), TransportError> {
        #[cfg(not(feature = "mqtt"))]
        {
            let _ = self;
            return Err(TransportError::new(crate::MQTT_NOT_LINKED));
        }
        #[cfg(feature = "mqtt")]
        {
            self.engine()?.start().await
        }
    }

    /// Metadata `close`, then the MQTT disconnect.
    ///
    /// # Errors
    ///
    /// [`TransportError`] with [`crate::MQTT_NOT_LINKED`] when feature `mqtt`
    /// is off, or when metadata `close` exceeds the operation timeout. A
    /// second close of a finished session returns `Ok(())`.
    pub async fn close(&self) -> Result<(), TransportError> {
        #[cfg(not(feature = "mqtt"))]
        {
            let _ = self;
            return Err(TransportError::new(crate::MQTT_NOT_LINKED));
        }
        #[cfg(feature = "mqtt")]
        {
            self.engine()?.close().await
        }
    }

    #[cfg(feature = "mqtt")]
    fn engine(&self) -> Result<&Arc<Engine>, TransportError> {
        self.engine
            .as_ref()
            .ok_or_else(|| TransportError::new("broker connection lost"))
    }

    #[cfg(test)]
    fn preview(config: MqttConfig) -> Self {
        Self {
            config,
            #[cfg(feature = "mqtt")]
            engine: None,
        }
    }
}

impl WebSocketMqttClientTransport {
    /// Connect a `ws-mqtt` client.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`MqttClientTransport::connect`].
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with_config(MqttConfig::for_address(address)).await
    }

    /// Connect a `ws-mqtt` client.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as
    /// [`MqttClientTransport::connect_with_config`]. The MQTT body is one
    /// `WSU2` frame after connect succeeds.
    pub async fn connect_with_config(config: MqttConfig) -> Result<Self, TransportError> {
        Ok(Self {
            inner: MqttClientTransport::connect_kind(config, true, false).await?,
        })
    }

    /// Connect a `ws-mqtt` client at MQTT 5.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`MqttClientTransport::connect_v5`].
    /// The MQTT body is one `WSU2` frame. The CONNECT protocol level is `0x05`.
    pub async fn connect_v5(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_v5_with_config(MqttConfig::for_address(address)).await
    }

    /// Connect a `ws-mqtt` client at MQTT 5 with an explicit [`MqttConfig`].
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as
    /// [`MqttClientTransport::connect_v5_with_config`]. The MQTT body is one
    /// `WSU2` frame. The CONNECT protocol level is `0x05`.
    /// [`Self::connect_with_config`] stays level `0x04`.
    pub async fn connect_v5_with_config(config: MqttConfig) -> Result<Self, TransportError> {
        Ok(Self {
            inner: MqttClientTransport::connect_kind(config, true, true).await?,
        })
    }

    /// Decoded text or binary push payload.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as
    /// [`MqttClientTransport::receive_push`].
    pub async fn receive_push(&self) -> Result<Bytes, TransportError> {
        self.inner.receive_push().await
    }

    /// New reply topic. In-flight exchanges end.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`MqttClientTransport::reconnect`].
    pub async fn reconnect(&self) -> Result<(), TransportError> {
        self.inner.reconnect().await
    }

    /// Metadata `close`, then the MQTT disconnect.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`MqttClientTransport::close`].
    pub async fn close(&self) -> Result<(), TransportError> {
        self.inner.close().await
    }
}

impl std::fmt::Debug for MqttClientTransport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MqttClientTransport")
            .field("broker_url", &"<redacted>")
            .field("request_topic", &self.config.request_topic)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for WebSocketMqttClientTransport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WebSocketMqttClientTransport")
            .field("broker_url", &"<redacted>")
            .field("request_topic", &self.inner.config.request_topic)
            .finish_non_exhaustive()
    }
}

impl RpcClientTransport for MqttClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        Box::pin(async move { self.send_document(message).await })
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
        Box::pin(async move { self.exchange(message, cancel, buffer).await })
    }

    fn supports_reconnect(&self) -> bool {
        true
    }

    fn reconnect<'a>(&'a self) -> ControlFuture<'a> {
        Box::pin(async move { MqttClientTransport::reconnect(self).await })
    }

    fn close<'a>(&'a self) -> ControlFuture<'a> {
        Box::pin(async move { MqttClientTransport::close(self).await })
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        #[cfg(feature = "mqtt")]
        if let Ok(engine) = self.engine() {
            engine.router.set_observer(observer);
        }
        #[cfg(not(feature = "mqtt"))]
        {
            let _ = observer;
        }
    }
}

impl RpcClientTransport for WebSocketMqttClientTransport {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        self.inner.send(message)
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
        self.inner.open_exchange(message, cancel, buffer)
    }

    fn supports_transport_ping(&self) -> bool {
        self.inner.supports_transport_ping()
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.transport_ping()
    }

    fn restore<'a>(&'a self) -> ControlFuture<'a> {
        self.inner.restore()
    }

    fn supports_reconnect(&self) -> bool {
        self.inner.supports_reconnect()
    }

    fn reconnect<'a>(&'a self) -> ControlFuture<'a> {
        RpcClientTransport::reconnect(&self.inner)
    }

    fn close<'a>(&'a self) -> ControlFuture<'a> {
        RpcClientTransport::close(&self.inner)
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        RpcClientTransport::set_session_observer(&self.inner, observer);
    }
}

impl MqttClientTransport {
    // `rpc.negotiate` calls `send` and reads one terminal document.
    // `request.cancel` has no id, so it stays a notification.
    async fn send_document(&self, message: Bytes) -> Result<Option<Bytes>, TransportError> {
        if !wire::expects_response(&message) {
            self.publish_user(message, false).await?;
            return Ok(None);
        }
        let mut frames = self.exchange(message, CancellationToken::new(), 8).await?;
        while let Some(item) = frames.recv().await {
            let bytes = item?;
            if wire::is_terminal(&bytes) {
                return Ok(Some(bytes));
            }
        }
        Ok(None)
    }

    async fn publish_user(&self, message: Bytes, register: bool) -> Result<(), TransportError> {
        #[cfg(not(feature = "mqtt"))]
        {
            let _ = (self, message, register);
            return Err(TransportError::new(crate::MQTT_NOT_LINKED));
        }
        #[cfg(feature = "mqtt")]
        {
            let _ = register;
            self.engine()?.publish_notification(message).await
        }
    }

    async fn exchange(
        &self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> Result<mpsc::Receiver<Result<Bytes, TransportError>>, TransportError> {
        #[cfg(not(feature = "mqtt"))]
        {
            let _ = (self, message, cancel, buffer);
            return Err(TransportError::new(crate::MQTT_NOT_LINKED));
        }
        #[cfg(feature = "mqtt")]
        {
            self.engine()?.open_exchange(message, cancel, buffer).await
        }
    }
}

pub(crate) fn validate(config: &MqttConfig) -> Result<(), TransportError> {
    nonzero(
        config.operation_timeout,
        "broker operation timeout must be nonzero",
    )?;
    nonzero(
        config.heartbeat_interval,
        "broker heartbeat interval must be nonzero",
    )?;
    if config.request_topic.is_empty() || config.request_topic.contains(['#', '+', '\0']) {
        return Err(TransportError::new(
            "MQTT RPC request topic must be a nonempty exact topic",
        ));
    }
    if !(config.broker_url.starts_with("mqtt://") || config.broker_url.starts_with("mqtts://")) {
        return Err(TransportError::new("MQTT URL must use mqtt:// or mqtts://"));
    }
    if config.ca_certificate.is_some() && !config.broker_url.starts_with("mqtts://") {
        return Err(TransportError::new("MQTT CA requires mqtts://"));
    }
    Ok(())
}

/// CONNECT protocol level. There is no [`Default`]: the caller names the level.
///
/// Will bytes live on [`Self::V5Will`]. [`Self::V311`], [`Self::V5`], and
/// [`Self::V5CleanStart0`] do not carry a will.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MqttConnectVersion<'a> {
    /// OASIS MQTT 3.1.1. The frame has no property section.
    V311,
    /// OASIS MQTT 5.0. The frame carries Session Expiry Interval `0x11`.
    /// Connect flags stay `0x02`: Clean Start is set, and bit 0 stays clear.
    V5 {
        /// Four-byte interval. `0` and `0xFFFFFFFF` are written as those bytes.
        session_expiry_secs: u32,
    },
    /// OASIS MQTT 5.0 with Clean Start clear. Connect flags are `0x00`.
    /// The rest of the frame matches [`Self::V5`].
    V5CleanStart0 {
        /// Four-byte Session Expiry Interval, property `0x11`.
        session_expiry_secs: u32,
    },
    /// OASIS MQTT 5.0 with Clean Start and Will Flag set.
    ///
    /// Connect properties stay Session Expiry Interval `0x11`. Will Delay
    /// Interval `0x18` is a will property after the client id. Username,
    /// password, and bit 0 stay clear.
    V5Will {
        /// Four-byte Session Expiry Interval, property `0x11`.
        session_expiry_secs: u32,
        /// Will QoS, bits 4–3. Only `0`, `1`, and `2` are written.
        qos: u8,
        /// Will Retain, bit 5.
        retain: bool,
        /// `None` writes a will property length of `0`. `Some` writes `0x18`
        /// and four bytes, including `Some(0)`.
        delay_secs: Option<u32>,
        /// Will topic. Empty and a zero byte are rejected.
        topic: &'a str,
        /// Will payload. Empty is written as length `0`.
        body: &'a [u8],
    },
    /// OASIS MQTT 5.0 with Clean Start and Receive Maximum `0x21`.
    ///
    /// Connect flags stay `0x02`. Session Expiry `0x11` is followed by
    /// Receive Maximum as two bytes. Will, username, password, and bit 0
    /// stay clear. `0` is rejected.
    V5ReceiveMaximum {
        /// Four-byte Session Expiry Interval, property `0x11`.
        session_expiry_secs: u32,
        /// Receive Maximum, property `0x21`. Only `1..=65535` are written.
        receive_maximum: u16,
    },
    /// OASIS MQTT 5.0 with Request Response Information `0x19` and Response
    /// Information `0x1A` written as one byte each on CONNECT.
    ///
    /// Connect flags stay `0x02`. Session Expiry `0x11` is followed by `0x19`
    /// and then `0x1A`. Each new value is one byte, `0` or `1`. Will,
    /// username, password, and bit 0 stay clear.
    V5RequestResponse {
        /// Four-byte Session Expiry Interval, property `0x11`.
        session_expiry_secs: u32,
        /// Request Response Information, property `0x19`. Only `0` and `1`.
        request_response: u8,
        /// Response Information, property `0x1A`, as one CONNECT byte.
        /// Only `0` and `1`.
        response_information: u8,
    },
}

/// Caller-held rows of one `u32` session expiry and, beside it, one filter.
///
/// The value owns the rows. Replacing or dropping it forgets them. There is
/// no process-wide store, file, or socket. [`Self::store`] keeps
/// `session_expiry_secs` for [`MqttConnectVersion::V5CleanStart0`] and forgets
/// the key for [`MqttConnectVersion::V5`]. [`Self::lookup`] does not remove a
/// row and returns only the number. A stored `0` stays `Some(0)`.
/// [`Self::store_subscription`] keeps one filter beside that number.
/// [`Self::lookup_subscription`] returns the filter only after that call.
#[derive(Clone, Debug)]
pub struct MqttSessionTable {
    rows: BTreeMap<String, SessionRow>,
}

#[derive(Clone, Debug)]
struct SessionRow {
    expiry: u32,
    filter: Option<String>,
}

impl MqttSessionTable {
    /// Empty table.
    pub fn new() -> Self {
        Self {
            rows: BTreeMap::new(),
        }
    }

    /// Store or forget `session_expiry_secs` for `key`.
    ///
    /// [`MqttConnectVersion::V5CleanStart0`] inserts its interval and returns
    /// `Ok(Some(that value))`. A later call for the same key replaces the
    /// number. [`MqttConnectVersion::V5`] removes the key, does not insert its
    /// own interval, and returns `Ok(None)`. Any other variant is rejected and
    /// leaves the table unchanged.
    ///
    /// # Errors
    ///
    /// [`TransportError`] `MQTT session key is empty` when `key` is empty,
    /// `MQTT session key is rejected` when `key` contains a zero byte, and
    /// `MQTT session variant is rejected` for [`MqttConnectVersion::V311`],
    /// [`MqttConnectVersion::V5Will`], [`MqttConnectVersion::V5ReceiveMaximum`],
    /// and [`MqttConnectVersion::V5RequestResponse`]. The error text does not
    /// include the key.
    pub fn store(
        &mut self,
        key: &str,
        version: MqttConnectVersion<'_>,
    ) -> Result<Option<u32>, TransportError> {
        if key.is_empty() {
            return Err(TransportError::new("MQTT session key is empty"));
        }
        if key.as_bytes().contains(&0) {
            return Err(TransportError::new("MQTT session key is rejected"));
        }
        match version {
            MqttConnectVersion::V5CleanStart0 {
                session_expiry_secs,
            } => {
                self.rows
                    .entry(key.to_owned())
                    .and_modify(|row| row.expiry = session_expiry_secs)
                    .or_insert(SessionRow {
                        expiry: session_expiry_secs,
                        filter: None,
                    });
                Ok(Some(session_expiry_secs))
            }
            MqttConnectVersion::V5 { .. } => {
                self.rows.remove(key);
                Ok(None)
            }
            MqttConnectVersion::V311
            | MqttConnectVersion::V5Will { .. }
            | MqttConnectVersion::V5ReceiveMaximum { .. }
            | MqttConnectVersion::V5RequestResponse { .. } => {
                Err(TransportError::new("MQTT session variant is rejected"))
            }
        }
    }

    /// Read the stored expiry. The row stays. The filter is not returned.
    pub fn lookup(&self, key: &str) -> Option<u32> {
        self.rows.get(key).map(|row| row.expiry)
    }

    /// Store one filter beside `session_expiry_secs`, or drop the row.
    ///
    /// [`MqttConnectVersion::V5CleanStart0`] writes its interval and `filter`
    /// and returns that filter. [`MqttConnectVersion::V5`] removes the key,
    /// the interval, and the filter, and returns `Ok(None)`. Any other variant
    /// is rejected and leaves the table unchanged. A new table does not see
    /// another table's filter. There is no file.
    ///
    /// # Errors
    ///
    /// [`TransportError`] `MQTT session key is empty`, `MQTT session key is
    /// rejected`, and `MQTT session variant is rejected` match [`Self::store`].
    /// `MQTT session filter is empty` names an empty filter on Clean Start 0.
    /// `MQTT session filter is rejected` names a zero byte in that filter.
    /// The error text does not include the key or the filter.
    pub fn store_subscription(
        &mut self,
        key: &str,
        version: MqttConnectVersion<'_>,
        filter: &str,
    ) -> Result<Option<String>, TransportError> {
        if key.is_empty() {
            return Err(TransportError::new("MQTT session key is empty"));
        }
        if key.as_bytes().contains(&0) {
            return Err(TransportError::new("MQTT session key is rejected"));
        }
        match version {
            MqttConnectVersion::V5CleanStart0 {
                session_expiry_secs,
            } => {
                if filter.is_empty() {
                    return Err(TransportError::new("MQTT session filter is empty"));
                }
                if filter.as_bytes().contains(&0) {
                    return Err(TransportError::new("MQTT session filter is rejected"));
                }
                self.rows.insert(
                    key.to_owned(),
                    SessionRow {
                        expiry: session_expiry_secs,
                        filter: Some(filter.to_owned()),
                    },
                );
                Ok(Some(filter.to_owned()))
            }
            MqttConnectVersion::V5 { .. } => {
                self.rows.remove(key);
                Ok(None)
            }
            MqttConnectVersion::V311
            | MqttConnectVersion::V5Will { .. }
            | MqttConnectVersion::V5ReceiveMaximum { .. }
            | MqttConnectVersion::V5RequestResponse { .. } => {
                Err(TransportError::new("MQTT session variant is rejected"))
            }
        }
    }

    /// Read the stored filter. `None` before [`Self::store_subscription`].
    pub fn lookup_subscription(&self, key: &str) -> Option<&str> {
        self.rows
            .get(key)
            .and_then(|row| row.filter.as_deref())
    }
}

/// Write one CONNECT frame.
///
/// Level 3.1.1 is `0x04` and has no properties. Level 5 is `0x05`.
/// [`MqttConnectVersion::V5`] and [`MqttConnectVersion::V5CleanStart0`] carry
/// exactly Session Expiry Interval in the connect properties. Username,
/// password, and bit 0 stay clear. [`MqttConnectVersion::V5`] sets Clean Start
/// (bit 1). [`MqttConnectVersion::V5CleanStart0`] leaves that bit clear.
/// [`MqttConnectVersion::V5Will`] sets Clean Start and Will Flag, then writes
/// the will property length, the topic, and the body after the client id.
/// [`MqttConnectVersion::V5ReceiveMaximum`] keeps flags `0x02` and writes
/// Receive Maximum `0x21` as two bytes after Session Expiry. The property
/// length is then `0x08`. [`MqttConnectVersion::V5RequestResponse`] keeps
/// flags `0x02` and writes Request Response Information `0x19` then Response
/// Information `0x1A`, each as one byte `0` or `1`, after Session Expiry. The
/// property length is then `0x09`. An absent property on the other variants
/// is not replaced by byte `0`.
/// Remaining length is an MQTT variable byte integer of at most four bytes; a
/// length of `0..=127` is still one byte. The function does not open a socket
/// and does not write a `WSU2` envelope.
///
/// # Errors
///
/// [`TransportError`] `MQTT client id is empty` when `client_id` is empty,
/// `MQTT client id is rejected` when it contains a zero byte, and
/// `MQTT connect frame is too long` when the client id, will topic, or will
/// body length does not fit in a `u16` or the remaining length does not fit
/// in four bytes. `MQTT will topic is empty` and `MQTT will topic is rejected`
/// name an empty topic and a topic that contains a zero byte.
/// `MQTT will qos is rejected` names a QoS other than `0`, `1`, or `2`.
/// `MQTT receive maximum is rejected` names a Receive Maximum of `0`.
/// `MQTT request response is rejected` names a byte other than `0` or `1`.
/// The error text does not include the client id, the will topic, the will
/// body, the rejected maximum, or the rejected byte.
pub fn encode_connect_frame(
    version: MqttConnectVersion<'_>,
    client_id: &str,
    keep_alive_secs: u16,
) -> Result<Vec<u8>, TransportError> {
    if client_id.is_empty() {
        return Err(TransportError::new("MQTT client id is empty"));
    }
    if client_id.as_bytes().contains(&0) {
        return Err(TransportError::new("MQTT client id is rejected"));
    }
    let Ok(id_len) = u16::try_from(client_id.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    let (level, flags, expiry, receive_maximum, will, response_bytes) = match version {
        MqttConnectVersion::V311 => (0x04, 0x02, None, None, None, None),
        MqttConnectVersion::V5 {
            session_expiry_secs,
        } => (0x05, 0x02, Some(session_expiry_secs), None, None, None),
        MqttConnectVersion::V5CleanStart0 {
            session_expiry_secs,
        } => (0x05, 0x00, Some(session_expiry_secs), None, None, None),
        MqttConnectVersion::V5Will {
            session_expiry_secs,
            qos,
            retain,
            delay_secs,
            topic,
            body,
        } => (
            0x05,
            will_connect_flags(qos, retain)?,
            Some(session_expiry_secs),
            None,
            Some(WillTail {
                delay_secs,
                topic,
                body,
            }),
            None,
        ),
        MqttConnectVersion::V5ReceiveMaximum {
            session_expiry_secs,
            receive_maximum,
        } => {
            if receive_maximum == 0 {
                return Err(TransportError::new("MQTT receive maximum is rejected"));
            }
            (
                0x05,
                0x02,
                Some(session_expiry_secs),
                Some(receive_maximum),
                None,
                None,
            )
        }
        MqttConnectVersion::V5RequestResponse {
            session_expiry_secs,
            request_response,
            response_information,
        } => {
            if request_response > 1 || response_information > 1 {
                return Err(TransportError::new("MQTT request response is rejected"));
            }
            (
                0x05,
                0x02,
                Some(session_expiry_secs),
                None,
                None,
                Some((request_response, response_information)),
            )
        }
    };
    let mut variable = Vec::with_capacity(18 + client_id.len());
    variable.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T']);
    variable.push(level);
    variable.push(flags);
    variable.extend_from_slice(&keep_alive_secs.to_be_bytes());
    if let Some(session_expiry_secs) = expiry {
        if let Some((request_response, response_information)) = response_bytes {
            variable.push(0x09);
            variable.push(0x11);
            variable.extend_from_slice(&session_expiry_secs.to_be_bytes());
            variable.push(0x19);
            variable.push(request_response);
            variable.push(0x1a);
            variable.push(response_information);
        } else if let Some(receive_maximum) = receive_maximum {
            variable.push(0x08);
            variable.push(0x11);
            variable.extend_from_slice(&session_expiry_secs.to_be_bytes());
            variable.push(0x21);
            variable.extend_from_slice(&receive_maximum.to_be_bytes());
        } else {
            variable.push(5);
            variable.push(0x11);
            variable.extend_from_slice(&session_expiry_secs.to_be_bytes());
        }
    }
    variable.extend_from_slice(&id_len.to_be_bytes());
    variable.extend_from_slice(client_id.as_bytes());
    if let Some(will) = will {
        push_will(&mut variable, &will)?;
    }
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(0x10);
    push_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

/// Decrease one Receive Maximum quota.
///
/// `None` means the property is absent. The call returns `Ok(None)` and does
/// not substitute `65535`. `Some(0)` is rejected. `Some(n)` for `n >= 1`
/// returns `Ok(Some(n - 1))`. Every call is counted. The function does not
/// read QoS, restore a quota, or open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT receive quota is rejected` when the quota is zero.
/// The error text does not include the quota.
pub fn spend_receive_quota(quota: Option<u16>) -> Result<Option<u16>, TransportError> {
    match quota {
        None => Ok(None),
        Some(0) => Err(TransportError::new("MQTT receive quota is rejected")),
        Some(quota) => Ok(Some(quota - 1)),
    }
}

/// Write one MQTT 5.0 PUBLISH with Topic Alias `0x23`.
///
/// The fixed header is `0x30`: DUP, QoS, and RETAIN stay clear, so there is no
/// packet identifier. The only property is the two-byte alias. There is no
/// payload. An empty topic is written as length `0` and is the caller's second
/// frame; this function does not remember the pair. The function does not open
/// a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT topic alias is rejected` when `alias` is `0`,
/// `MQTT publish topic is rejected` when `topic` contains a zero byte, and
/// `MQTT publish frame is too long` when the topic length does not fit in a
/// `u16` or the remaining length does not fit in four bytes. The error text
/// does not include the topic or the alias.
pub fn encode_publish_topic_alias(topic: &str, alias: u16) -> Result<Vec<u8>, TransportError> {
    if alias == 0 {
        return Err(TransportError::new("MQTT topic alias is rejected"));
    }
    if topic.as_bytes().contains(&0) {
        return Err(TransportError::new("MQTT publish topic is rejected"));
    }
    let Ok(topic_len) = u16::try_from(topic.len()) else {
        return Err(TransportError::new("MQTT publish frame is too long"));
    };
    let mut variable = Vec::with_capacity(8 + topic.len());
    variable.extend_from_slice(&topic_len.to_be_bytes());
    variable.extend_from_slice(topic.as_bytes());
    variable.push(0x03);
    variable.push(0x23);
    variable.extend_from_slice(&alias.to_be_bytes());
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(0x30);
    push_publish_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

fn push_publish_remaining_length(frame: &mut Vec<u8>, mut remaining: usize) -> Result<(), TransportError> {
    if remaining > 268_435_455 {
        return Err(TransportError::new("MQTT publish frame is too long"));
    }
    loop {
        let mut encoded = (remaining % 128) as u8;
        remaining /= 128;
        if remaining > 0 {
            encoded |= 0x80;
        }
        frame.push(encoded);
        if remaining == 0 {
            return Ok(());
        }
    }
}

/// Write one MQTT 5.0 SUBSCRIBE.
///
/// The fixed header is `0x82`. A `$share/` filter carries one Subscription
/// Identifier `0x0B`. Any other filter carries a property length of `0`.
/// Subscription Options stay `0x00`. The frame holds one filter. The function
/// does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT subscribe packet id is rejected` when `packet_id`
/// is `0`, `MQTT subscribe filter is empty` when `filter` is empty,
/// `MQTT subscribe filter is rejected` when the filter contains a zero byte or
/// its ShareName is not accepted, and `MQTT subscribe frame is too long` when
/// the filter does not fit in a `u16`. `MQTT subscription identifier is
/// rejected` when the identifier is absent on `$share/`, present on another
/// filter, `0`, or above `268_435_455`. The error text does not include the
/// filter, the packet id, or the identifier.
pub fn encode_subscribe_frame(
    packet_id: u16,
    filter: &str,
    subscription_id: Option<u32>,
) -> Result<Vec<u8>, TransportError> {
    if packet_id == 0 {
        return Err(TransportError::new("MQTT subscribe packet id is rejected"));
    }
    let shared = shared_subscription_filter(filter)?;
    let identifier = match (shared, subscription_id) {
        (true, Some(identifier)) => Some(checked_subscription_identifier(identifier)?),
        (false, None) => None,
        _ => return Err(subscribe_identifier_rejected()),
    };
    let mut properties = Vec::new();
    if let Some(identifier) = identifier {
        properties.push(0x0b);
        push_variable_byte_integer(&mut properties, identifier);
    }
    let property_len = u8::try_from(properties.len())
        .map_err(|_| TransportError::new("MQTT subscribe frame is too long"))?;
    let filter_len = u16::try_from(filter.len())
        .map_err(|_| TransportError::new("MQTT subscribe frame is too long"))?;
    let mut variable = Vec::with_capacity(8 + filter.len());
    variable.extend_from_slice(&packet_id.to_be_bytes());
    variable.push(property_len);
    variable.extend_from_slice(&properties);
    variable.extend_from_slice(&filter_len.to_be_bytes());
    variable.extend_from_slice(filter.as_bytes());
    variable.push(0x00);
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(0x82);
    push_subscribe_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

/// Read the Subscription Identifier from one MQTT 5.0 SUBSCRIBE.
///
/// `Some` is the single `0x0B` value. `None` is an empty property block.
/// The function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT subscribe is empty` when `bytes` is empty.
/// `MQTT subscribe frame is too long` when the property-length byte is above
/// 127. `MQTT subscribe filter is empty` and `MQTT subscribe filter is
/// rejected` name the same filter failures as [`encode_subscribe_frame`].
/// `MQTT subscription identifier is rejected` when the property block is not
/// the one identifier the filter requires. `MQTT subscribe is rejected` names
/// a header, length, packet id, options byte, or trailing byte that is not one
/// SUBSCRIBE.
pub fn decode_subscribe_frame(bytes: &[u8]) -> Result<Option<u32>, TransportError> {
    if bytes.is_empty() {
        return Err(TransportError::new("MQTT subscribe is empty"));
    }
    if bytes[0] != 0x82 {
        return Err(subscribe_rejected());
    }
    let (remaining, length_bytes) = read_subscribe_remaining_length(&bytes[1..])?;
    let header = 1 + length_bytes;
    if bytes.len() < header || bytes.len() - header != remaining || remaining == 0 {
        return Err(subscribe_rejected());
    }
    let body = &bytes[header..];
    if body.len() < 3 {
        return Err(subscribe_rejected());
    }
    if u16::from_be_bytes([body[0], body[1]]) == 0 {
        return Err(subscribe_rejected());
    }
    let property_len = usize::from(body[2]);
    if property_len > 127 {
        return Err(TransportError::new("MQTT subscribe frame is too long"));
    }
    let properties_end = 3 + property_len;
    if body.len() < properties_end + 3 {
        return Err(subscribe_rejected());
    }
    let subscription_id = read_subscription_property(&body[3..properties_end])?;
    let rest = &body[properties_end..];
    let filter_len = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
    let filter_end = 2 + filter_len;
    if rest.len() != filter_end + 1 {
        return Err(subscribe_rejected());
    }
    if rest[filter_end] != 0x00 {
        return Err(subscribe_rejected());
    }
    let filter = std::str::from_utf8(&rest[2..filter_end]).map_err(|_| subscribe_filter_rejected())?;
    let shared = shared_subscription_filter(filter)?;
    match (shared, subscription_id) {
        (true, Some(identifier)) => Ok(Some(identifier)),
        (false, None) => Ok(None),
        _ => Err(subscribe_identifier_rejected()),
    }
}

fn subscribe_rejected() -> TransportError {
    TransportError::new("MQTT subscribe is rejected")
}

fn subscribe_identifier_rejected() -> TransportError {
    TransportError::new("MQTT subscription identifier is rejected")
}

fn subscribe_filter_rejected() -> TransportError {
    TransportError::new("MQTT subscribe filter is rejected")
}

fn checked_subscription_identifier(identifier: u32) -> Result<u32, TransportError> {
    if identifier == 0 || identifier > 268_435_455 {
        return Err(subscribe_identifier_rejected());
    }
    Ok(identifier)
}

/// `Ok(true)` is one accepted `$share/` filter. `Ok(false)` is any other filter.
fn shared_subscription_filter(filter: &str) -> Result<bool, TransportError> {
    if filter.is_empty() {
        return Err(TransportError::new("MQTT subscribe filter is empty"));
    }
    if filter.as_bytes().contains(&0) {
        return Err(subscribe_filter_rejected());
    }
    if u16::try_from(filter.len()).is_err() {
        return Err(TransportError::new("MQTT subscribe frame is too long"));
    }
    let prefix = b"$share/";
    if !filter.as_bytes().starts_with(prefix) {
        return Ok(false);
    }
    let Some((share_name, topic)) = filter[prefix.len()..].split_once('/') else {
        return Err(subscribe_filter_rejected());
    };
    if share_name.is_empty() || topic.is_empty() || share_name.contains('+') || share_name.contains('#')
    {
        return Err(subscribe_filter_rejected());
    }
    Ok(true)
}

fn read_subscription_property(properties: &[u8]) -> Result<Option<u32>, TransportError> {
    if properties.is_empty() {
        return Ok(None);
    }
    if properties[0] != 0x0b {
        return Err(subscribe_identifier_rejected());
    }
    let (value, used) = read_bounded_vbi(&properties[1..])?;
    if used + 1 != properties.len() {
        return Err(subscribe_identifier_rejected());
    }
    checked_subscription_identifier(value).map(Some)
}

fn push_variable_byte_integer(out: &mut Vec<u8>, mut value: u32) {
    loop {
        let mut encoded = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            encoded |= 0x80;
        }
        out.push(encoded);
        if value == 0 {
            return;
        }
    }
}

fn read_bounded_vbi(bytes: &[u8]) -> Result<(u32, usize), TransportError> {
    let mut value: u32 = 0;
    let mut multiplier: u32 = 1;
    for index in 0..4 {
        let Some(&byte) = bytes.get(index) else {
            return Err(subscribe_rejected());
        };
        let Some(part) = u32::from(byte & 0x7f).checked_mul(multiplier) else {
            return Err(subscribe_identifier_rejected());
        };
        let Some(sum) = value.checked_add(part) else {
            return Err(subscribe_identifier_rejected());
        };
        value = sum;
        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
        let Some(next) = multiplier.checked_mul(128) else {
            return Err(subscribe_rejected());
        };
        multiplier = next;
    }
    Err(subscribe_rejected())
}

fn push_subscribe_remaining_length(
    frame: &mut Vec<u8>,
    mut remaining: usize,
) -> Result<(), TransportError> {
    if remaining > 268_435_455 {
        return Err(TransportError::new("MQTT subscribe frame is too long"));
    }
    loop {
        let mut encoded = (remaining % 128) as u8;
        remaining /= 128;
        if remaining > 0 {
            encoded |= 0x80;
        }
        frame.push(encoded);
        if remaining == 0 {
            return Ok(());
        }
    }
}

fn read_subscribe_remaining_length(bytes: &[u8]) -> Result<(usize, usize), TransportError> {
    let mut value: usize = 0;
    let mut multiplier: usize = 1;
    for index in 0..4 {
        let Some(&byte) = bytes.get(index) else {
            return Err(subscribe_rejected());
        };
        value = value.saturating_add(usize::from(byte & 0x7f).saturating_mul(multiplier));
        if byte & 0x80 == 0 {
            if value > 268_435_455 {
                return Err(TransportError::new("MQTT subscribe frame is too long"));
            }
            return Ok((value, index + 1));
        }
        multiplier = multiplier.saturating_mul(128);
    }
    Err(subscribe_rejected())
}

/// Will QoS in bits 4–3 and Will Retain in bit 5. Clean Start and Will Flag stay set.
fn will_connect_flags(qos: u8, retain: bool) -> Result<u8, TransportError> {
    let qos_bits = match qos {
        0 => 0x00,
        1 => 0x08,
        2 => 0x10,
        _ => return Err(TransportError::new("MQTT will qos is rejected")),
    };
    let retain_bit = u8::from(retain) << 5;
    Ok(0x06 | qos_bits | retain_bit)
}

struct WillTail<'a> {
    delay_secs: Option<u32>,
    topic: &'a str,
    body: &'a [u8],
}

/// Will properties, topic, and body. The connect property `0x11` is already written.
fn push_will(variable: &mut Vec<u8>, will: &WillTail<'_>) -> Result<(), TransportError> {
    if will.topic.is_empty() {
        return Err(TransportError::new("MQTT will topic is empty"));
    }
    if will.topic.as_bytes().contains(&0) {
        return Err(TransportError::new("MQTT will topic is rejected"));
    }
    let Ok(topic_len) = u16::try_from(will.topic.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    let Ok(body_len) = u16::try_from(will.body.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    match will.delay_secs {
        None => variable.push(0x00),
        Some(delay_secs) => {
            variable.push(0x05);
            variable.push(0x18);
            variable.extend_from_slice(&delay_secs.to_be_bytes());
        }
    }
    variable.extend_from_slice(&topic_len.to_be_bytes());
    variable.extend_from_slice(will.topic.as_bytes());
    variable.extend_from_slice(&body_len.to_be_bytes());
    variable.extend_from_slice(will.body);
    Ok(())
}

/// MQTT remaining length, at most four bytes. Values `0..=127` stay one byte.
fn push_remaining_length(frame: &mut Vec<u8>, mut remaining: usize) -> Result<(), TransportError> {
    // 128^4 - 1 is the largest value four variable bytes can hold.
    if remaining > 268_435_455 {
        return Err(TransportError::new("MQTT connect frame is too long"));
    }
    loop {
        let mut encoded = (remaining % 128) as u8;
        remaining /= 128;
        if remaining > 0 {
            encoded |= 0x80;
        }
        frame.push(encoded);
        if remaining == 0 {
            return Ok(());
        }
    }
}

/// Read the reason code from one MQTT 5.0 CONNACK.
///
/// A non-zero reason code is returned as `Ok`. It is not a JSON-RPC document.
/// The property block is skipped. The function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT CONNACK is rejected` when the buffer is empty,
/// the header is not `0x20`, the remaining length is not one byte `0..=127`,
/// acknowledgement flags use a reserved bit, or the property length does not
/// consume the rest of the packet. A 3.1.1 CONNACK is rejected.
pub fn decode_connack_v5(bytes: &[u8]) -> Result<u8, TransportError> {
    let rejected = || TransportError::new("MQTT CONNACK is rejected");
    if bytes.first() != Some(&0x20) || bytes.len() < 5 {
        return Err(rejected());
    }
    let remaining = usize::from(bytes[1]);
    if bytes[1] > 127 || remaining + 2 != bytes.len() || remaining < 3 {
        return Err(rejected());
    }
    if bytes[2] & !0x01 != 0 {
        return Err(rejected());
    }
    let property_len = usize::from(bytes[4]);
    if property_len > 127 || property_len + 3 != remaining {
        return Err(rejected());
    }
    Ok(bytes[3])
}

/// Write one MQTT 5.0 AUTH frame.
///
/// The first byte is `0xF0`. The reason is `0x00`, `0x18`, or `0x19`. The only
/// property is Authentication Method `0x15` and its UTF-8 string. The property
/// length is one byte. There is no payload after the properties. The function
/// does not open a socket and does not send the frame.
///
/// # Errors
///
/// [`TransportError`] `MQTT AUTH is rejected` when `reason` is not one of the
/// three codes, `MQTT AUTH method is empty` when `method` is empty,
/// `MQTT AUTH method is rejected` when it contains a zero byte, and
/// `MQTT AUTH frame is too long` when the method does not fit in a `u16` or
/// the property block is longer than 127 bytes. The error text does not
/// include the method.
pub fn encode_auth_frame(reason: u8, method: &str) -> Result<Vec<u8>, TransportError> {
    if !is_auth_reason(reason) {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    if method.is_empty() {
        return Err(TransportError::new("MQTT AUTH method is empty"));
    }
    if method.as_bytes().contains(&0) {
        return Err(TransportError::new("MQTT AUTH method is rejected"));
    }
    let Ok(method_len) = u16::try_from(method.len()) else {
        return Err(TransportError::new("MQTT AUTH frame is too long"));
    };
    let block = 1 + 2 + method.len();
    if block > 127 {
        return Err(TransportError::new("MQTT AUTH frame is too long"));
    }
    let mut variable = Vec::with_capacity(block + 1);
    variable.push(reason);
    variable.push(u8::try_from(block).map_err(|_| TransportError::new("MQTT AUTH frame is too long"))?);
    variable.push(0x15);
    variable.extend_from_slice(&method_len.to_be_bytes());
    variable.extend_from_slice(method.as_bytes());
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(0xF0);
    push_auth_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

/// Read the reason code from one MQTT 5.0 AUTH frame.
///
/// `0x00`, `0x18`, and `0x19` are returned as `Ok`. The bytes `0xF0 0x00` are
/// Success with no reason byte and no property block and return `Ok(0x00)`.
/// The function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT AUTH is empty` when the buffer is empty or the
/// property length is zero. `MQTT AUTH frame
/// is too long` when the property block is longer than 127 bytes.
/// `MQTT AUTH method is empty` when the method string is empty.
/// `MQTT AUTH method is rejected` when the method contains a zero byte, is not
/// UTF-8, or the block is not exactly one Authentication Method `0x15`.
/// `MQTT AUTH is rejected` when the header, reason, or length does not match
/// one AUTH frame.
pub fn decode_auth_frame(bytes: &[u8]) -> Result<u8, TransportError> {
    if bytes.is_empty() {
        return Err(TransportError::new("MQTT AUTH is empty"));
    }
    if bytes[0] != 0xF0 {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    let (remaining, length_bytes) = read_auth_remaining_length(&bytes[1..])?;
    let header = 1 + length_bytes;
    if bytes.len() < header || bytes.len() - header != remaining {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    if remaining == 0 {
        if bytes.len() == 2 && bytes[1] == 0x00 {
            return Ok(0x00);
        }
        return Err(TransportError::new("MQTT AUTH is empty"));
    }
    let body = &bytes[header..];
    if body.len() < 2 {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    let reason = body[0];
    let property_len = usize::from(body[1]);
    if property_len == 0 {
        return Err(TransportError::new("MQTT AUTH is empty"));
    }
    if property_len > 127 {
        return Err(TransportError::new("MQTT AUTH frame is too long"));
    }
    if property_len + 2 != body.len() {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    if !is_auth_reason(reason) {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    read_auth_method(&body[2..])?;
    Ok(reason)
}

fn is_auth_reason(reason: u8) -> bool {
    matches!(reason, 0x00 | 0x18 | 0x19)
}

fn read_auth_method(properties: &[u8]) -> Result<(), TransportError> {
    if properties.len() < 3 {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    if properties[0] != 0x15 {
        return Err(TransportError::new("MQTT AUTH method is rejected"));
    }
    let method_len = usize::from(u16::from_be_bytes([properties[1], properties[2]]));
    let end = 3 + method_len;
    if end > properties.len() {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    if end != properties.len() {
        return Err(TransportError::new("MQTT AUTH method is rejected"));
    }
    let method = &properties[3..end];
    if method.is_empty() {
        return Err(TransportError::new("MQTT AUTH method is empty"));
    }
    if method.contains(&0) || std::str::from_utf8(method).is_err() {
        return Err(TransportError::new("MQTT AUTH method is rejected"));
    }
    Ok(())
}

fn push_auth_remaining_length(frame: &mut Vec<u8>, remaining: usize) -> Result<(), TransportError> {
    if remaining > 268_435_455 {
        return Err(TransportError::new("MQTT AUTH frame is too long"));
    }
    let mut value = remaining;
    loop {
        let mut encoded = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            encoded |= 0x80;
        }
        frame.push(encoded);
        if value == 0 {
            return Ok(());
        }
    }
}

fn read_auth_remaining_length(bytes: &[u8]) -> Result<(usize, usize), TransportError> {
    let mut value: usize = 0;
    let mut multiplier: usize = 1;
    for index in 0..4 {
        let Some(&byte) = bytes.get(index) else {
            return Err(TransportError::new("MQTT AUTH is rejected"));
        };
        value = value.saturating_add(usize::from(byte & 0x7f).saturating_mul(multiplier));
        if byte & 0x80 == 0 {
            if value > 268_435_455 {
                return Err(TransportError::new("MQTT AUTH frame is too long"));
            }
            return Ok((value, index + 1));
        }
        multiplier = multiplier.saturating_mul(128);
    }
    Err(TransportError::new("MQTT AUTH is rejected"))
}

/// AUTH Success with no method and no authentication data.
///
/// The bytes are exactly `0xF0 0x00`. [`encode_auth_frame`] is a different
/// frame and still writes Authentication Method `0x15`. This function does
/// not open a socket.
pub fn encode_auth_success() -> Vec<u8> {
    vec![0xF0, 0x00]
}

/// Write one AUTH frame that carries Authentication Method `0x15` and one
/// Authentication Data `0x16`.
///
/// `data` is binary. A zero byte in `data` is written. An empty `data` is
/// rejected. The function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] uses the same reason and method errors as
/// [`encode_auth_frame`]. `MQTT AUTH data is empty` names an empty `data`.
/// `MQTT AUTH frame is too long` names a block that does not fit. The error
/// text does not include the method or the data.
pub fn encode_auth_data(reason: u8, method: &str, data: &[u8]) -> Result<Vec<u8>, TransportError> {
    if !is_auth_reason(reason) {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    if method.is_empty() {
        return Err(TransportError::new("MQTT AUTH method is empty"));
    }
    if method.as_bytes().contains(&0) {
        return Err(TransportError::new("MQTT AUTH method is rejected"));
    }
    if data.is_empty() {
        return Err(TransportError::new("MQTT AUTH data is empty"));
    }
    let Ok(method_len) = u16::try_from(method.len()) else {
        return Err(TransportError::new("MQTT AUTH frame is too long"));
    };
    let Ok(data_len) = u16::try_from(data.len()) else {
        return Err(TransportError::new("MQTT AUTH frame is too long"));
    };
    let block = 1 + 2 + method.len() + 1 + 2 + data.len();
    if block > 127 {
        return Err(TransportError::new("MQTT AUTH frame is too long"));
    }
    let mut variable = Vec::with_capacity(block + 2);
    variable.push(reason);
    let Ok(property_len) = u8::try_from(block) else {
        return Err(TransportError::new("MQTT AUTH frame is too long"));
    };
    variable.push(property_len);
    variable.push(0x15);
    variable.extend_from_slice(&method_len.to_be_bytes());
    variable.extend_from_slice(method.as_bytes());
    variable.push(0x16);
    variable.extend_from_slice(&data_len.to_be_bytes());
    variable.extend_from_slice(data);
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(0xF0);
    push_auth_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

/// Read reason and Authentication Data from one AUTH frame.
///
/// The property block is Authentication Method `0x15` followed by one `0x16`.
/// A frame whose only property is `0x16` is rejected. The function does not
/// open a socket and does not compare the bytes with a secret.
///
/// # Errors
///
/// [`TransportError`] `MQTT AUTH data is empty` when the `0x16` length is 0.
/// `MQTT AUTH method is rejected` when `0x15` is absent or the method is not
/// one UTF-8 string. Other failures use the [`decode_auth_frame`] texts.
pub fn decode_auth_data(bytes: &[u8]) -> Result<(u8, Vec<u8>), TransportError> {
    let reason = decode_auth_frame_reason(bytes)?;
    let properties = auth_properties(bytes)?;
    if properties.first() != Some(&0x15) {
        return Err(TransportError::new("MQTT AUTH method is rejected"));
    }
    if properties.len() < 3 {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    let method_len = usize::from(u16::from_be_bytes([properties[1], properties[2]]));
    let method_end = 3 + method_len;
    if method_end > properties.len() {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    let method = &properties[3..method_end];
    if method.is_empty() {
        return Err(TransportError::new("MQTT AUTH method is empty"));
    }
    if method.contains(&0) || std::str::from_utf8(method).is_err() {
        return Err(TransportError::new("MQTT AUTH method is rejected"));
    }
    let rest = &properties[method_end..];
    if rest.first() != Some(&0x16) {
        return Err(TransportError::new("MQTT AUTH data is rejected"));
    }
    if rest.len() < 3 {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    let data_len = usize::from(u16::from_be_bytes([rest[1], rest[2]]));
    if data_len == 0 {
        return Err(TransportError::new("MQTT AUTH data is empty"));
    }
    if 3 + data_len != rest.len() {
        return Err(TransportError::new("MQTT AUTH data is rejected"));
    }
    Ok((reason, rest[3..].to_vec()))
}

/// Two AUTH frames for one challenge, without a socket and without a secret.
///
/// Both frames use reason `0x18`, the same method, and the caller's two
/// binary values. The second value is not derived from the first. Reason
/// `0x00` and `0x19` stay valid on [`encode_auth_data`] and are not this pair.
///
/// # Errors
///
/// [`TransportError`] `MQTT AUTH data is empty` when either value is empty,
/// and `MQTT AUTH data is rejected` when the two values are equal. Method
/// errors match [`encode_auth_data`].
pub fn encode_auth_challenge(
    method: &str,
    first: &[u8],
    second: &[u8],
) -> Result<(Vec<u8>, Vec<u8>), TransportError> {
    if first.is_empty() || second.is_empty() {
        return Err(TransportError::new("MQTT AUTH data is empty"));
    }
    if first == second {
        return Err(TransportError::new("MQTT AUTH data is rejected"));
    }
    let first_frame = encode_auth_data(0x18, method, first)?;
    let second_frame = encode_auth_data(0x18, method, second)?;
    Ok((first_frame, second_frame))
}

/// CONNECT with one Maximum Packet Size `0x27`.
///
/// Level `0x05`, flags `0x02`, and one four-byte integer from 1. Zero is
/// rejected. The property is not written as zero when it is absent: this
/// function is the only writer, and [`encode_connect_frame`] does not grow a
/// `0x27`. The function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT maximum packet size is rejected` when `maximum`
/// is `0`. Client-id errors match [`encode_connect_frame`].
pub fn encode_connect_maximum_packet_size(
    client_id: &str,
    keep_alive_secs: u16,
    maximum: u32,
) -> Result<Vec<u8>, TransportError> {
    if maximum == 0 {
        return Err(TransportError::new("MQTT maximum packet size is rejected"));
    }
    let mut properties = Vec::with_capacity(5);
    properties.push(0x27);
    properties.extend_from_slice(&maximum.to_be_bytes());
    finish_connect(connect_head(
        0x05,
        0x02,
        keep_alive_secs,
        &properties,
        client_id,
    )?)
}

/// CONNECT with one Topic Alias Maximum `0x22`.
///
/// The value is two bytes, `0..=65535`. Zero is written and means this CONNECT
/// does not accept an alias. An absent property is not replaced by zero.
/// [`encode_publish_topic_alias`] still rejects alias `0` and does not read
/// this maximum. The function does not open a socket.
pub fn encode_connect_topic_alias_maximum(
    client_id: &str,
    keep_alive_secs: u16,
    maximum: u16,
) -> Result<Vec<u8>, TransportError> {
    let mut properties = Vec::with_capacity(3);
    properties.push(0x22);
    properties.extend_from_slice(&maximum.to_be_bytes());
    finish_connect(connect_head(
        0x05,
        0x02,
        keep_alive_secs,
        &properties,
        client_id,
    )?)
}

/// CONNECT with Session Expiry `0x11`, Request Problem Information `0x17`,
/// and one User Property `0x26` in the CONNECT block.
///
/// Flags stay `0x02` and the level stays `0x05`. `0x17` is one byte, `0` or
/// `1`. The user property is one non-empty UTF-8 pair and is not a will
/// property. The function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT request problem is rejected` names a byte other
/// than `0` or `1`. `MQTT user property is empty` and `MQTT user property is
/// rejected` name an empty side and a zero byte. The error text does not
/// include the key or the value.
pub fn encode_connect_problem_information(
    client_id: &str,
    keep_alive_secs: u16,
    session_expiry_secs: u32,
    request_problem: u8,
    key: &str,
    value: &str,
) -> Result<Vec<u8>, TransportError> {
    if request_problem > 1 {
        return Err(TransportError::new("MQTT request problem is rejected"));
    }
    let mut properties = Vec::new();
    properties.push(0x11);
    properties.extend_from_slice(&session_expiry_secs.to_be_bytes());
    properties.push(0x17);
    properties.push(request_problem);
    properties.push(0x26);
    push_mqtt_utf8(
        &mut properties,
        key,
        "MQTT user property is empty",
        "MQTT user property is rejected",
    )?;
    push_mqtt_utf8(
        &mut properties,
        value,
        "MQTT user property is empty",
        "MQTT user property is rejected",
    )?;
    finish_connect(connect_head(
        0x05,
        0x02,
        keep_alive_secs,
        &properties,
        client_id,
    )?)
}

/// CONNECT will plus one User Property `0x26` on the will.
///
/// Connect properties stay Session Expiry `0x11`. The will block is the
/// optional Delay `0x18` and then one `0x26`. [`encode_connect_frame`] still
/// writes a will property length of `0` or one `0x18` when this function is
/// not used. The function does not open a socket.
pub fn encode_connect_will_user(
    session_expiry_secs: u32,
    qos: u8,
    retain: bool,
    delay_secs: Option<u32>,
    topic: &str,
    body: &[u8],
    client_id: &str,
    keep_alive_secs: u16,
    key: &str,
    value: &str,
) -> Result<Vec<u8>, TransportError> {
    let flags = will_connect_flags(qos, retain)?;
    let mut properties = Vec::with_capacity(5);
    properties.push(0x11);
    properties.extend_from_slice(&session_expiry_secs.to_be_bytes());
    let mut variable = connect_head(0x05, flags, keep_alive_secs, &properties, client_id)?;
    push_will_user(&mut variable, delay_secs, topic, body, key, value)?;
    finish_connect(variable)
}

/// Read one user-property pair.
///
/// An optional leading Will Delay `0x18` is skipped. The rest is exactly one
/// `0x26`. A second pair, an empty side, and a zero byte are rejected.
pub fn read_user_property(properties: &[u8]) -> Result<(String, String), TransportError> {
    let mut rest = properties;
    if rest.first() == Some(&0x18) {
        if rest.len() < 5 {
            return Err(TransportError::new("MQTT user property is rejected"));
        }
        rest = &rest[5..];
    }
    if rest.first() != Some(&0x26) {
        return Err(TransportError::new("MQTT user property is rejected"));
    }
    let (key, rest) = read_mqtt_utf8(&rest[1..])?;
    let (value, rest) = read_mqtt_utf8(rest)?;
    if !rest.is_empty() {
        return Err(TransportError::new("MQTT user property is rejected"));
    }
    Ok((key, value))
}

/// SUBSCRIBE with exactly two filters, in order, each with options `0x00`.
///
/// There is no `$share/` filter and no Subscription Identifier. Packet id `0`
/// is rejected. [`encode_subscribe_frame`] stays one filter. The function
/// does not open a socket.
pub fn encode_subscribe_two_filters(
    packet_id: u16,
    first: &str,
    second: &str,
) -> Result<Vec<u8>, TransportError> {
    if packet_id == 0 {
        return Err(TransportError::new("MQTT subscribe packet id is rejected"));
    }
    reject_plain_filter(first)?;
    reject_plain_filter(second)?;
    let mut variable = Vec::new();
    variable.extend_from_slice(&packet_id.to_be_bytes());
    variable.push(0x00);
    push_subscribe_filter(&mut variable, first, 0x00)?;
    push_subscribe_filter(&mut variable, second, 0x00)?;
    finish_subscribe(variable)
}

/// Read the two filters from [`encode_subscribe_two_filters`].
pub fn decode_subscribe_two_filters(bytes: &[u8]) -> Result<(String, String), TransportError> {
    let body = subscribe_body(bytes)?;
    if body.first() != Some(&0x00) {
        return Err(subscribe_rejected());
    }
    let (first, rest) = read_subscribe_filter(&body[1..], 0x00)?;
    let (second, rest) = read_subscribe_filter(rest, 0x00)?;
    if !rest.is_empty() {
        return Err(subscribe_rejected());
    }
    Ok((first, second))
}

/// SUBSCRIBE of one filter whose Subscription Options byte is `0x01`.
///
/// A byte with bit 6 or bit 7 set is rejected. Any other non-zero value is
/// not written. [`decode_subscribe_frame`] still rejects `0x01`. The function
/// does not open a socket.
pub fn encode_subscribe_options(
    packet_id: u16,
    filter: &str,
    options: u8,
) -> Result<Vec<u8>, TransportError> {
    if packet_id == 0 {
        return Err(TransportError::new("MQTT subscribe packet id is rejected"));
    }
    if options & 0x40 != 0 || options & 0x80 != 0 || options != 0x01 {
        return Err(TransportError::new("MQTT subscribe options are rejected"));
    }
    reject_plain_filter(filter)?;
    let mut variable = Vec::new();
    variable.extend_from_slice(&packet_id.to_be_bytes());
    variable.push(0x00);
    push_subscribe_filter(&mut variable, filter, options)?;
    finish_subscribe(variable)
}

/// Read the options byte written by [`encode_subscribe_options`].
pub fn decode_subscribe_options(bytes: &[u8]) -> Result<u8, TransportError> {
    let body = subscribe_body(bytes)?;
    if body.first() != Some(&0x00) {
        return Err(subscribe_rejected());
    }
    let (_filter, rest) = read_subscribe_filter(&body[1..], 0x01)?;
    if !rest.is_empty() {
        return Err(subscribe_rejected());
    }
    Ok(0x01)
}

/// PUBLISH QoS 0 that carries Subscription Identifier `0x0B`.
///
/// The identifier is a variable byte integer from 1. Zero is rejected.
/// [`encode_publish_topic_alias`] does not grow this property. The function
/// does not open a socket.
pub fn encode_publish_subscription_id(
    topic: &str,
    identifier: u32,
) -> Result<Vec<u8>, TransportError> {
    let identifier = checked_subscription_identifier(identifier)?;
    let topic_len = checked_publish_topic(topic, false)?;
    let mut properties = Vec::new();
    properties.push(0x0b);
    push_variable_byte_integer(&mut properties, identifier);
    let Ok(property_len) = u8::try_from(properties.len()) else {
        return Err(TransportError::new("MQTT publish frame is too long"));
    };
    let mut variable = Vec::new();
    variable.extend_from_slice(&topic_len.to_be_bytes());
    variable.extend_from_slice(topic.as_bytes());
    variable.push(property_len);
    variable.extend_from_slice(&properties);
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(0x30);
    push_publish_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

/// Read the Subscription Identifier from [`encode_publish_subscription_id`].
pub fn decode_publish_subscription_id(bytes: &[u8]) -> Result<u32, TransportError> {
    if bytes.first() != Some(&0x30) {
        return Err(TransportError::new("MQTT publish is rejected"));
    }
    let (remaining, length_bytes) = read_publish_remaining_length(&bytes[1..])?;
    let header = 1 + length_bytes;
    if bytes.len() < header || bytes.len() - header != remaining {
        return Err(TransportError::new("MQTT publish is rejected"));
    }
    let body = &bytes[header..];
    if body.len() < 4 {
        return Err(TransportError::new("MQTT publish is rejected"));
    }
    let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let topic_end = 2 + topic_len;
    if body.len() < topic_end + 2 {
        return Err(TransportError::new("MQTT publish is rejected"));
    }
    let property_len = usize::from(body[topic_end]);
    let properties = body
        .get(topic_end + 1..topic_end + 1 + property_len)
        .ok_or_else(|| TransportError::new("MQTT publish is rejected"))?;
    if properties.len() + topic_end + 1 != body.len() {
        return Err(TransportError::new("MQTT publish is rejected"));
    }
    if properties.first() != Some(&0x0b) {
        return Err(subscribe_identifier_rejected());
    }
    let (value, used) = read_bounded_vbi(&properties[1..])?;
    if used + 1 != properties.len() {
        return Err(subscribe_identifier_rejected());
    }
    checked_subscription_identifier(value)
}

/// PUBLISH QoS 1 (`0x32`) or QoS 2 (`0x34`) with a packet id and a body.
///
/// DUP and RETAIN stay clear. Packet id `0` and an empty body are rejected.
/// [`encode_publish_topic_alias`] stays `0x30` and has neither field. The
/// function does not open a socket.
pub fn encode_publish_qos(
    qos: u8,
    topic: &str,
    packet_id: u16,
    body: &[u8],
) -> Result<Vec<u8>, TransportError> {
    let header = match qos {
        1 => 0x32,
        2 => 0x34,
        _ => return Err(TransportError::new("MQTT publish qos is rejected")),
    };
    if packet_id == 0 {
        return Err(TransportError::new("MQTT publish packet id is rejected"));
    }
    if body.is_empty() {
        return Err(TransportError::new("MQTT publish body is empty"));
    }
    let topic_len = checked_publish_topic(topic, false)?;
    let mut variable = Vec::new();
    variable.extend_from_slice(&topic_len.to_be_bytes());
    variable.extend_from_slice(topic.as_bytes());
    variable.extend_from_slice(&packet_id.to_be_bytes());
    variable.push(0x00);
    variable.extend_from_slice(body);
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(header);
    push_publish_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

/// Quota that starts at `65535` when Receive Maximum is absent.
///
/// `Some(0)` is rejected. `Some(n)` starts at `n`. QoS 0 does not decrement.
/// QoS 1 decrements by one and a later confirm of that packet id returns one,
/// never above the start. [`spend_receive_quota`] does not read QoS and still
/// returns `None` for an absent quota. There is no broker and no socket.
#[derive(Clone, Debug)]
pub struct ServerReceiveQuota {
    start: u16,
    left: u16,
    outstanding: BTreeSet<u16>,
}

impl ServerReceiveQuota {
    /// `None` is an absent `0x21` and starts at `65535`.
    ///
    /// # Errors
    ///
    /// [`TransportError`] `MQTT receive quota is rejected` when the property
    /// is present and zero.
    pub fn start(maximum: Option<u16>) -> Result<Self, TransportError> {
        let start = match maximum {
            None => 65535,
            Some(0) => return Err(TransportError::new("MQTT receive quota is rejected")),
            Some(value) => value,
        };
        Ok(Self {
            start,
            left: start,
            outstanding: BTreeSet::new(),
        })
    }

    /// Bytes still available.
    pub fn left(&self) -> u16 {
        self.left
    }

    /// Count one publish. QoS 0 leaves the number. QoS 1 spends one.
    ///
    /// # Errors
    ///
    /// [`TransportError`] `MQTT publish qos is rejected` for a QoS other than
    /// `0` or `1`, `MQTT publish packet id is rejected` when a QoS 1 packet id
    /// is `0` or already outstanding, and `MQTT receive quota is rejected`
    /// when a QoS 1 publish finds zero.
    pub fn publish(&mut self, qos: u8, packet_id: u16) -> Result<(), TransportError> {
        match qos {
            0 => Ok(()),
            1 => {
                if packet_id == 0 || self.outstanding.contains(&packet_id) {
                    return Err(TransportError::new("MQTT publish packet id is rejected"));
                }
                if self.left == 0 {
                    return Err(TransportError::new("MQTT receive quota is rejected"));
                }
                self.left -= 1;
                self.outstanding.insert(packet_id);
                Ok(())
            }
            _ => Err(TransportError::new("MQTT publish qos is rejected")),
        }
    }

    /// Return one after a QoS 1 publish with this packet id.
    ///
    /// A second confirm of the same id, and an unknown id, do not increment.
    /// The number does not rise above the start.
    pub fn confirm(&mut self, packet_id: u16) {
        if !self.outstanding.remove(&packet_id) {
            return;
        }
        if self.left < self.start {
            self.left += 1;
        }
    }
}

/// Topic-alias memory owned by this value. There is no file and no socket.
///
/// The first call stores the topic and writes it with `0x23`. A later call
/// for the same alias writes an empty topic and `0x23`. [`Self::lookup`]
/// returns the stored topic. [`encode_publish_topic_alias`] has no memory.
#[derive(Clone, Debug)]
pub struct TopicAliasTable {
    maximum: u16,
    rows: BTreeMap<u16, String>,
}

impl TopicAliasTable {
    /// `maximum` is the Topic Alias Maximum from property `0x22`.
    pub fn new(maximum: u16) -> Self {
        Self {
            maximum,
            rows: BTreeMap::new(),
        }
    }

    /// Write the next PUBLISH for `alias`.
    ///
    /// # Errors
    ///
    /// [`TransportError`] `MQTT topic alias maximum is rejected` when the
    /// maximum is `0`. `MQTT topic alias is rejected` when `alias` is `0` or
    /// greater than the maximum. `MQTT publish topic is empty` on the first
    /// call with an empty topic. A zero byte in the topic is rejected. The
    /// error text does not include the topic or the alias.
    pub fn publish(&mut self, topic: &str, alias: u16) -> Result<Vec<u8>, TransportError> {
        if self.maximum == 0 {
            return Err(TransportError::new("MQTT topic alias maximum is rejected"));
        }
        if alias == 0 || alias > self.maximum {
            return Err(TransportError::new("MQTT topic alias is rejected"));
        }
        if topic.as_bytes().contains(&0) {
            return Err(TransportError::new("MQTT publish topic is rejected"));
        }
        if self.rows.contains_key(&alias) {
            return encode_publish_topic_alias("", alias);
        }
        if topic.is_empty() {
            return Err(TransportError::new("MQTT publish topic is empty"));
        }
        let frame = encode_publish_topic_alias(topic, alias)?;
        self.rows.insert(alias, topic.to_owned());
        Ok(frame)
    }

    /// Drop the stored topic. A new value does not see it.
    pub fn forget(&mut self, alias: u16) {
        self.rows.remove(&alias);
    }

    /// The topic stored for `alias`.
    pub fn lookup(&self, alias: u16) -> Option<&str> {
        self.rows.get(&alias).map(String::as_str)
    }
}

/// Read reason and the UTF-8 Response Information `0x1A` from one MQTT 5 CONNACK.
///
/// An absent `0x1A` returns the reason and `None`. A length of `0` returns an
/// empty string. [`decode_connack_v5`] still returns only the reason.
/// A 3.1.1 CONNACK is rejected. The function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT CONNACK is rejected` for a header or length that
/// is not one MQTT 5 CONNACK. `MQTT response information is rejected` when the
/// string contains a zero byte or the block is not one `0x1A`.
pub fn decode_connack_response_information(
    bytes: &[u8],
) -> Result<(u8, Option<String>), TransportError> {
    let rejected = || TransportError::new("MQTT CONNACK is rejected");
    if bytes.first() != Some(&0x20) || bytes.len() < 5 {
        return Err(rejected());
    }
    let remaining = usize::from(bytes[1]);
    if bytes[1] > 127 || remaining + 2 != bytes.len() || remaining < 3 {
        return Err(rejected());
    }
    if bytes[2] & !0x01 != 0 {
        return Err(rejected());
    }
    let property_len = usize::from(bytes[4]);
    if property_len > 127 || property_len + 3 != remaining {
        return Err(rejected());
    }
    let reason = bytes[3];
    let properties = &bytes[5..5 + property_len];
    if properties.is_empty() {
        return Ok((reason, None));
    }
    if properties[0] != 0x1a {
        return Err(TransportError::new("MQTT response information is rejected"));
    }
    if properties.len() < 3 {
        return Err(rejected());
    }
    let text_len = usize::from(u16::from_be_bytes([properties[1], properties[2]]));
    if 3 + text_len != properties.len() {
        return Err(rejected());
    }
    let text = &properties[3..];
    if text.contains(&0) {
        return Err(TransportError::new("MQTT response information is rejected"));
    }
    let value = std::str::from_utf8(text)
        .map_err(|_| TransportError::new("MQTT response information is rejected"))?;
    Ok((reason, Some(value.to_owned())))
}

fn decode_auth_frame_reason(bytes: &[u8]) -> Result<u8, TransportError> {
    if bytes.is_empty() {
        return Err(TransportError::new("MQTT AUTH is empty"));
    }
    if bytes[0] != 0xF0 {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    let (remaining, length_bytes) = read_auth_remaining_length(&bytes[1..])?;
    let header = 1 + length_bytes;
    if bytes.len() < header || bytes.len() - header != remaining || remaining < 2 {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    let reason = bytes[header];
    if !is_auth_reason(reason) {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    Ok(reason)
}

fn auth_properties(bytes: &[u8]) -> Result<&[u8], TransportError> {
    let (_remaining, length_bytes) = read_auth_remaining_length(&bytes[1..])?;
    let header = 1 + length_bytes;
    let body = &bytes[header..];
    if body.len() < 2 {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    let property_len = usize::from(body[1]);
    if property_len == 0 {
        return Err(TransportError::new("MQTT AUTH is empty"));
    }
    if property_len > 127 || property_len + 2 != body.len() {
        return Err(TransportError::new("MQTT AUTH is rejected"));
    }
    Ok(&body[2..])
}

fn connect_head(
    level: u8,
    flags: u8,
    keep_alive_secs: u16,
    properties: &[u8],
    client_id: &str,
) -> Result<Vec<u8>, TransportError> {
    if client_id.is_empty() {
        return Err(TransportError::new("MQTT client id is empty"));
    }
    if client_id.as_bytes().contains(&0) {
        return Err(TransportError::new("MQTT client id is rejected"));
    }
    let Ok(id_len) = u16::try_from(client_id.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    let Ok(property_len) = u8::try_from(properties.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    let mut variable = Vec::with_capacity(16 + properties.len() + client_id.len());
    variable.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T']);
    variable.push(level);
    variable.push(flags);
    variable.extend_from_slice(&keep_alive_secs.to_be_bytes());
    variable.push(property_len);
    variable.extend_from_slice(properties);
    variable.extend_from_slice(&id_len.to_be_bytes());
    variable.extend_from_slice(client_id.as_bytes());
    Ok(variable)
}

fn finish_connect(variable: Vec<u8>) -> Result<Vec<u8>, TransportError> {
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(0x10);
    push_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

fn push_mqtt_utf8(
    out: &mut Vec<u8>,
    text: &str,
    empty: &'static str,
    rejected: &'static str,
) -> Result<(), TransportError> {
    if text.is_empty() {
        return Err(TransportError::new(empty));
    }
    if text.as_bytes().contains(&0) {
        return Err(TransportError::new(rejected));
    }
    let Ok(len) = u16::try_from(text.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(text.as_bytes());
    Ok(())
}

fn read_mqtt_utf8(bytes: &[u8]) -> Result<(String, &[u8]), TransportError> {
    if bytes.len() < 2 {
        return Err(TransportError::new("MQTT user property is rejected"));
    }
    let len = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
    let end = 2 + len;
    if end > bytes.len() {
        return Err(TransportError::new("MQTT user property is rejected"));
    }
    let text = &bytes[2..end];
    if text.is_empty() {
        return Err(TransportError::new("MQTT user property is empty"));
    }
    if text.contains(&0) || std::str::from_utf8(text).is_err() {
        return Err(TransportError::new("MQTT user property is rejected"));
    }
    let value = std::str::from_utf8(text)
        .map_err(|_| TransportError::new("MQTT user property is rejected"))?
        .to_owned();
    Ok((value, &bytes[end..]))
}

fn push_will_user(
    variable: &mut Vec<u8>,
    delay_secs: Option<u32>,
    topic: &str,
    body: &[u8],
    key: &str,
    value: &str,
) -> Result<(), TransportError> {
    if topic.is_empty() {
        return Err(TransportError::new("MQTT will topic is empty"));
    }
    if topic.as_bytes().contains(&0) {
        return Err(TransportError::new("MQTT will topic is rejected"));
    }
    let Ok(topic_len) = u16::try_from(topic.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    let Ok(body_len) = u16::try_from(body.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    let mut properties = Vec::new();
    if let Some(delay_secs) = delay_secs {
        properties.push(0x18);
        properties.extend_from_slice(&delay_secs.to_be_bytes());
    }
    properties.push(0x26);
    push_mqtt_utf8(
        &mut properties,
        key,
        "MQTT user property is empty",
        "MQTT user property is rejected",
    )?;
    push_mqtt_utf8(
        &mut properties,
        value,
        "MQTT user property is empty",
        "MQTT user property is rejected",
    )?;
    let Ok(property_len) = u8::try_from(properties.len()) else {
        return Err(TransportError::new("MQTT connect frame is too long"));
    };
    variable.push(property_len);
    variable.extend_from_slice(&properties);
    variable.extend_from_slice(&topic_len.to_be_bytes());
    variable.extend_from_slice(topic.as_bytes());
    variable.extend_from_slice(&body_len.to_be_bytes());
    variable.extend_from_slice(body);
    Ok(())
}

fn reject_plain_filter(filter: &str) -> Result<(), TransportError> {
    if filter.is_empty() {
        return Err(TransportError::new("MQTT subscribe filter is empty"));
    }
    if filter.as_bytes().contains(&0) || filter.as_bytes().starts_with(b"$share/") {
        return Err(TransportError::new("MQTT subscribe filter is rejected"));
    }
    if u16::try_from(filter.len()).is_err() {
        return Err(TransportError::new("MQTT subscribe frame is too long"));
    }
    Ok(())
}

fn push_subscribe_filter(out: &mut Vec<u8>, filter: &str, options: u8) -> Result<(), TransportError> {
    let Ok(filter_len) = u16::try_from(filter.len()) else {
        return Err(TransportError::new("MQTT subscribe frame is too long"));
    };
    out.extend_from_slice(&filter_len.to_be_bytes());
    out.extend_from_slice(filter.as_bytes());
    out.push(options);
    Ok(())
}

fn finish_subscribe(variable: Vec<u8>) -> Result<Vec<u8>, TransportError> {
    let mut frame = Vec::with_capacity(5 + variable.len());
    frame.push(0x82);
    push_subscribe_remaining_length(&mut frame, variable.len())?;
    frame.extend(variable);
    Ok(frame)
}

fn subscribe_body(bytes: &[u8]) -> Result<&[u8], TransportError> {
    if bytes.is_empty() {
        return Err(TransportError::new("MQTT subscribe is empty"));
    }
    if bytes[0] != 0x82 {
        return Err(subscribe_rejected());
    }
    let (remaining, length_bytes) = read_subscribe_remaining_length(&bytes[1..])?;
    let header = 1 + length_bytes;
    if bytes.len() < header || bytes.len() - header != remaining || remaining < 3 {
        return Err(subscribe_rejected());
    }
    let body = &bytes[header..];
    if u16::from_be_bytes([body[0], body[1]]) == 0 {
        return Err(subscribe_rejected());
    }
    Ok(&body[2..])
}

fn read_subscribe_filter(bytes: &[u8], options: u8) -> Result<(String, &[u8]), TransportError> {
    if bytes.len() < 3 {
        return Err(subscribe_rejected());
    }
    let filter_len = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
    let end = 2 + filter_len;
    if bytes.len() < end + 1 {
        return Err(subscribe_rejected());
    }
    if bytes[end] != options {
        return Err(subscribe_rejected());
    }
    let filter = std::str::from_utf8(&bytes[2..end]).map_err(|_| subscribe_filter_rejected())?;
    reject_plain_filter(filter)?;
    Ok((filter.to_owned(), &bytes[end + 1..]))
}

fn checked_publish_topic(topic: &str, allow_empty: bool) -> Result<u16, TransportError> {
    if topic.is_empty() && !allow_empty {
        return Err(TransportError::new("MQTT publish topic is empty"));
    }
    if topic.as_bytes().contains(&0) {
        return Err(TransportError::new("MQTT publish topic is rejected"));
    }
    u16::try_from(topic.len()).map_err(|_| TransportError::new("MQTT publish frame is too long"))
}

fn read_publish_remaining_length(bytes: &[u8]) -> Result<(usize, usize), TransportError> {
    let mut value: usize = 0;
    let mut multiplier: usize = 1;
    for index in 0..4 {
        let Some(&byte) = bytes.get(index) else {
            return Err(TransportError::new("MQTT publish is rejected"));
        };
        value = value.saturating_add(usize::from(byte & 0x7f).saturating_mul(multiplier));
        if byte & 0x80 == 0 {
            if value > 268_435_455 {
                return Err(TransportError::new("MQTT publish frame is too long"));
            }
            return Ok((value, index + 1));
        }
        multiplier = multiplier.saturating_mul(128);
    }
    Err(TransportError::new("MQTT publish is rejected"))
}

/// `rumqttc` rejects a URL that omits `client_id`. Callers replace that id.
#[cfg(feature = "mqtt")]
pub(crate) fn mqtt_options(url: &str) -> Result<rumqttc::MqttOptions, TransportError> {
    let with_id = if url.contains("client_id=") {
        url.to_owned()
    } else if url.contains('?') {
        format!("{url}&client_id=rpc")
    } else {
        format!("{url}?client_id=rpc")
    };
    rumqttc::MqttOptions::parse_url(with_id)
        .map_err(|_| TransportError::new("invalid MQTT broker URL"))
}

/// MQTT 5 options. `rumqttc` rejects a URL that omits `client_id`.
#[cfg(feature = "mqtt")]
fn mqtt_options_v5(url: &str) -> Result<rumqttc::v5::MqttOptions, TransportError> {
    let with_id = if url.contains("client_id=") {
        url.to_owned()
    } else if url.contains('?') {
        format!("{url}&client_id=rpc")
    } else {
        format!("{url}?client_id=rpc")
    };
    rumqttc::v5::MqttOptions::parse_url(with_id)
        .map_err(|_| TransportError::new("invalid MQTT broker URL"))
}

#[cfg(feature = "mqtt")]
struct Engine {
    config: MqttConfig,
    websocket: bool,
    mqtt5: bool,
    router: Arc<Router>,
    state: RwLock<Option<Live>>,
}

#[cfg(feature = "mqtt")]
struct Live {
    meta: SessionMeta,
    reply_to: String,
    commands: mpsc::Sender<Cmd>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
    heartbeat_stop: CancellationToken,
    heartbeat: tokio::task::JoinHandle<()>,
}

#[cfg(feature = "mqtt")]
struct Cmd {
    topic: String,
    data: Vec<u8>,
    done: oneshot::Sender<Result<(), TransportError>>,
}

#[cfg(feature = "mqtt")]
pub(crate) fn encode_open(websocket: bool, meta: &SessionMeta) -> Result<Vec<u8>, TransportError> {
    let body = wire::prepare_body(b"", websocket)?;
    wire::encode_mqtt(&body, None, "", Kind::Open, meta)
}

#[cfg(feature = "mqtt")]
impl Engine {
    fn new(config: MqttConfig, websocket: bool, mqtt5: bool) -> Arc<Self> {
        Arc::new(Self {
            config,
            websocket,
            mqtt5,
            router: Router::new(),
            state: RwLock::new(None),
        })
    }

    async fn start(self: &Arc<Self>) -> Result<(), TransportError> {
        let old = self.state.write().await.take();
        if let Some(old) = old {
            let _ = self
                .send_encoded(
                    &old,
                    wire::encode_mqtt(b"", None, "", Kind::Close, &old.meta)?,
                )
                .await;
            self.finish_live(old).await;
        }
        self.router.fail_all().await;
        self.router.reopen_push().await;
        let client_id = new_id()?;
        let reply_to = format!("json-rpc/replies/{client_id}");
        let meta = SessionMeta {
            id: client_id.clone(),
            push_to: reply_to.clone(),
        };
        let heartbeat_stop = CancellationToken::new();
        let (commands, stop, task) = if self.mqtt5 {
            spawn_io_v5(
                &self.config,
                &client_id,
                &reply_to,
                Arc::clone(&self.router),
                self.websocket,
                heartbeat_stop.clone(),
            )
            .await?
        } else {
            spawn_io(
                &self.config,
                &client_id,
                &reply_to,
                Arc::clone(&self.router),
                self.websocket,
                heartbeat_stop.clone(),
            )
            .await?
        };
        let live = Live {
            meta,
            reply_to,
            commands,
            stop,
            task,
            heartbeat_stop: heartbeat_stop.clone(),
            heartbeat: tokio::spawn(async {}),
        };
        let open = encode_open(self.websocket, &live.meta)?;
        if let Err(error) = self.send_encoded(&live, open).await {
            self.finish_live(live).await;
            return Err(error);
        }
        let beat_commands = live.commands.clone();
        let beat_meta = live.meta.clone();
        let beat_topic = self.config.request_topic.clone();
        let beat_timeout = self.config.operation_timeout;
        let beat_every = self.config.heartbeat_interval;
        let heartbeat = tokio::spawn(async move {
            let mut interval = tokio::time::interval(beat_every);
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = heartbeat_stop.cancelled() => break,
                    _ = interval.tick() => {}
                }
                let Ok(encoded) = wire::encode_mqtt(b"", None, "", Kind::Heartbeat, &beat_meta)
                else {
                    break;
                };
                if send_command(&beat_commands, &beat_topic, encoded, beat_timeout)
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let live = Live { heartbeat, ..live };
        *self.state.write().await = Some(live);
        Ok(())
    }

    async fn close(&self) -> Result<(), TransportError> {
        let Some(live) = self.state.write().await.take() else {
            return Ok(());
        };
        let encoded = wire::encode_mqtt(b"", None, "", Kind::Close, &live.meta)?;
        let published = self.send_encoded(&live, encoded).await;
        self.finish_live(live).await;
        published
    }

    async fn finish_live(&self, mut live: Live) {
        live.heartbeat_stop.cancel();
        live.heartbeat.abort();
        live.stop.cancel();
        if tokio::time::timeout(self.config.operation_timeout, &mut live.task)
            .await
            .is_err()
        {
            live.task.abort();
        }
        self.router.fail_all().await;
        self.router.close_push().await;
    }

    async fn publish_notification(&self, document: Bytes) -> Result<(), TransportError> {
        self.router.retire_cancelled().await;
        self.write_document(&document, None).await
    }

    async fn open_exchange(
        &self,
        document: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> Result<mpsc::Receiver<Result<Bytes, TransportError>>, TransportError> {
        self.router.retire_cancelled().await;
        if !wire::expects_response(&document) {
            self.write_document(&document, None).await?;
            let (_tx, rx) = mpsc::channel(buffer.max(1));
            return Ok(rx);
        }
        let (id, rx) = self.router.open_slot(cancel, buffer).await?;
        if let Err(error) = self.write_document(&document, Some(id.clone())).await {
            self.router.retire(&id).await;
            return Err(error);
        }
        Ok(rx)
    }

    async fn write_document(
        &self,
        document: &[u8],
        correlation: Option<String>,
    ) -> Result<(), TransportError> {
        let body = wire::prepare_body(document, self.websocket)?;
        let state = self.state.read().await;
        let live = state
            .as_ref()
            .ok_or_else(|| TransportError::new("broker connection lost"))?;
        if live.task.is_finished() {
            return Err(TransportError::new("broker connection lost"));
        }
        let correlation = correlation.unwrap_or_default();
        let reply_to = if correlation.is_empty() {
            None
        } else {
            Some(live.reply_to.clone())
        };
        let encoded = wire::encode_mqtt(
            &body,
            reply_to.as_deref(),
            &correlation,
            Kind::Rpc,
            &live.meta,
        )?;
        let commands = live.commands.clone();
        let topic = self.config.request_topic.clone();
        let timeout = self.config.operation_timeout;
        drop(state);
        send_command(&commands, &topic, encoded, timeout).await
    }

    async fn send_encoded(&self, live: &Live, encoded: Vec<u8>) -> Result<(), TransportError> {
        send_command(
            &live.commands,
            &self.config.request_topic,
            encoded,
            self.config.operation_timeout,
        )
        .await
    }
}

#[cfg(feature = "mqtt")]
impl Drop for Engine {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.try_write()
            && let Some(live) = state.take()
        {
            live.heartbeat_stop.cancel();
            live.heartbeat.abort();
            live.stop.cancel();
            live.task.abort();
        }
    }
}

#[cfg(feature = "mqtt")]
async fn send_command(
    commands: &mpsc::Sender<Cmd>,
    topic: &str,
    data: Vec<u8>,
    timeout: Duration,
) -> Result<(), TransportError> {
    let (done, wait) = oneshot::channel();
    bounded(timeout, async {
        commands
            .send(Cmd {
                topic: topic.to_owned(),
                data,
                done,
            })
            .await
            .map_err(|_| TransportError::new("broker connection lost"))?;
        wait.await
            .map_err(|_| TransportError::new("broker connection lost"))?
    })
    .await
}

#[cfg(feature = "mqtt")]
async fn spawn_io(
    config: &MqttConfig,
    client_id: &str,
    reply_to: &str,
    router: Arc<Router>,
    websocket: bool,
    heartbeat_stop: CancellationToken,
) -> Result<
    (
        mpsc::Sender<Cmd>,
        CancellationToken,
        tokio::task::JoinHandle<()>,
    ),
    TransportError,
> {
    use std::collections::{HashMap, VecDeque};

    use json_rpc_core::MAX_MESSAGE_BYTES;
    use rumqttc::{AsyncClient, Event, Incoming, Outgoing, QoS, SubscribeReasonCode};

    if config.broker_url.starts_with("mqtts://") {
        crate::tls::install_ring();
    }
    let mut options = mqtt_options(&config.broker_url)?;
    options.set_client_id(format!("rpc-{client_id}"));
    options.set_clean_session(true);
    options.set_keep_alive(Duration::from_secs(15));
    let packet_limit = MAX_MESSAGE_BYTES.saturating_mul(4).saturating_add(65_536);
    options.set_max_packet_size(packet_limit, packet_limit);
    if let Some(ca) = &config.ca_certificate {
        options.set_transport(rumqttc::Transport::tls(ca.clone(), None, None));
    }
    let (client, mut eventloop) = AsyncClient::new(options, 256);
    let (commands, mut command_rx) = mpsc::channel::<Cmd>(64);
    let (ready_tx, ready_rx) = oneshot::channel();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let subscription = reply_to.to_owned();
    let task = tokio::spawn(async move {
        let mut ready = Some(ready_tx);
        let mut waiting = VecDeque::new();
        let mut published: HashMap<u16, oneshot::Sender<Result<(), TransportError>>> =
            HashMap::new();
        let fail = |ready: &mut Option<oneshot::Sender<Result<(), TransportError>>>| {
            if let Some(ready) = ready.take() {
                let _ = ready.send(Err(TransportError::new("MQTT connect or subscribe failed")));
            }
        };
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    let _ = client.disconnect().await;
                    break;
                }
                command = command_rx.recv() => {
                    let Some(command) = command else { break };
                    if client
                        .publish(command.topic, QoS::AtLeastOnce, false, command.data)
                        .await
                        .is_err()
                    {
                        let _ = command.done.send(Err(TransportError::new("MQTT publish failed")));
                        break;
                    }
                    waiting.push_back(command.done);
                }
                event = eventloop.poll() => match event {
                    Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                        if client.subscribe(subscription.clone(), QoS::AtLeastOnce).await.is_err() {
                            fail(&mut ready);
                            break;
                        }
                    }
                    Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                        let rejected = ack.return_codes.iter().any(|code| {
                            matches!(code, SubscribeReasonCode::Failure)
                        });
                        if rejected {
                            fail(&mut ready);
                            break;
                        }
                        if let Some(ready) = ready.take() {
                            let _ = ready.send(Ok(()));
                        }
                    }
                    Ok(Event::Outgoing(Outgoing::Publish(id))) => {
                        if id != 0
                            && let std::collections::hash_map::Entry::Vacant(entry) = published.entry(id)
                            && let Some(done) = waiting.pop_front()
                        {
                            entry.insert(done);
                        }
                    }
                    Ok(Event::Incoming(Incoming::PubAck(ack))) => {
                        if let Some(done) = published.remove(&ack.pkid) {
                            let _ = done.send(Ok(()));
                        }
                    }
                    Ok(Event::Incoming(Incoming::Publish(packet))) => {
                        route_publish(&router, websocket, &heartbeat_stop, packet.retain, &packet.payload).await;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        fail(&mut ready);
                        break;
                    }
                },
            }
        }
    });
    bounded(config.operation_timeout, async {
        ready_rx
            .await
            .map_err(|_| TransportError::new("MQTT connect or subscribe failed"))?
    })
    .await?;
    Ok((commands, stop, task))
}

/// MQTT 5 loop. `rumqttc` 0.25 consumes CONNACK inside `poll`, so subscribe is
/// queued before the loop and readiness is the SUBACK. Protocol level is `0x05`.
#[cfg(feature = "mqtt")]
async fn spawn_io_v5(
    config: &MqttConfig,
    client_id: &str,
    reply_to: &str,
    router: Arc<Router>,
    websocket: bool,
    heartbeat_stop: CancellationToken,
) -> Result<
    (
        mpsc::Sender<Cmd>,
        CancellationToken,
        tokio::task::JoinHandle<()>,
    ),
    TransportError,
> {
    use std::collections::{HashMap, VecDeque};

    use json_rpc_core::MAX_MESSAGE_BYTES;
    use rumqttc::v5::mqttbytes::v5::SubscribeReasonCode;
    use rumqttc::v5::mqttbytes::QoS;
    use rumqttc::v5::{AsyncClient, Event, Incoming};
    use rumqttc::Outgoing;

    if config.broker_url.starts_with("mqtts://") {
        crate::tls::install_ring();
    }
    let mut options = mqtt_options_v5(&config.broker_url)?;
    options.set_client_id(format!("rpc-{client_id}"));
    options.set_clean_start(true);
    options.set_keep_alive(Duration::from_secs(15));
    let packet_limit = u32::try_from(MAX_MESSAGE_BYTES.saturating_mul(4).saturating_add(65_536))
        .unwrap_or(u32::MAX);
    options.set_max_packet_size(Some(packet_limit));
    if let Some(ca) = &config.ca_certificate {
        options.set_transport(rumqttc::Transport::tls(ca.clone(), None, None));
    }
    let (client, mut eventloop) = AsyncClient::new(options, 256);
    let (commands, mut command_rx) = mpsc::channel::<Cmd>(64);
    let (ready_tx, ready_rx) = oneshot::channel();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let subscription = reply_to.to_owned();
    let task = tokio::spawn(async move {
        let mut ready = Some(ready_tx);
        let mut waiting = VecDeque::new();
        let mut published: HashMap<u16, oneshot::Sender<Result<(), TransportError>>> =
            HashMap::new();
        let fail = |ready: &mut Option<oneshot::Sender<Result<(), TransportError>>>| {
            if let Some(ready) = ready.take() {
                let _ = ready.send(Err(TransportError::new("MQTT connect or subscribe failed")));
            }
        };
        if client
            .subscribe(subscription, QoS::AtLeastOnce)
            .await
            .is_err()
        {
            fail(&mut ready);
            return;
        }
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    let _ = client.disconnect().await;
                    break;
                }
                command = command_rx.recv() => {
                    let Some(command) = command else { break };
                    if client
                        .publish(command.topic, QoS::AtLeastOnce, false, command.data)
                        .await
                        .is_err()
                    {
                        let _ = command.done.send(Err(TransportError::new("MQTT publish failed")));
                        break;
                    }
                    waiting.push_back(command.done);
                }
                event = eventloop.poll() => match event {
                    Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                        let rejected = ack.return_codes.iter().any(|code| {
                            matches!(code, SubscribeReasonCode::Failure)
                        });
                        if rejected {
                            fail(&mut ready);
                            break;
                        }
                        if let Some(ready) = ready.take() {
                            let _ = ready.send(Ok(()));
                        }
                    }
                    Ok(Event::Outgoing(Outgoing::Publish(id))) => {
                        if id != 0
                            && let std::collections::hash_map::Entry::Vacant(entry) = published.entry(id)
                            && let Some(done) = waiting.pop_front()
                        {
                            entry.insert(done);
                        }
                    }
                    Ok(Event::Incoming(Incoming::PubAck(ack))) => {
                        if let Some(done) = published.remove(&ack.pkid) {
                            let _ = done.send(Ok(()));
                        }
                    }
                    Ok(Event::Incoming(Incoming::Publish(packet))) => {
                        route_publish(&router, websocket, &heartbeat_stop, packet.retain, &packet.payload).await;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        fail(&mut ready);
                        break;
                    }
                },
            }
        }
    });
    bounded(config.operation_timeout, async {
        ready_rx
            .await
            .map_err(|_| TransportError::new("MQTT connect or subscribe failed"))?
    })
    .await?;
    Ok((commands, stop, task))
}

#[cfg(feature = "mqtt")]
async fn route_publish(
    router: &Arc<Router>,
    websocket: bool,
    heartbeat_stop: &CancellationToken,
    retain: bool,
    payload: &[u8],
) {
    if !router.ingress_open() {
        return;
    }
    let Some(message) = wire::accept_mqtt(retain, payload) else {
        return;
    };
    match wire::application_body(&message.payload, websocket) {
        wire::AppBody::Drop | wire::AppBody::Ignore => {}
        wire::AppBody::Close => stop_ingress(router, heartbeat_stop).await,
        wire::AppBody::Bytes(body) => match message.kind {
            Kind::Close => stop_ingress(router, heartbeat_stop).await,
            Kind::Open | Kind::Heartbeat => {}
            Kind::Push => {
                router.observe_notification(&body).await;
                let _ = router.push(body).await;
            }
            Kind::Rpc => {
                if message.correlation_id.is_empty() {
                    return;
                }
                let terminal = wire::is_terminal(&body);
                router
                    .deliver(&message.correlation_id, body, terminal)
                    .await;
            }
        },
    }
}

#[cfg(feature = "mqtt")]
async fn stop_ingress(router: &Router, heartbeat_stop: &CancellationToken) {
    heartbeat_stop.cancel();
    router.fail_all().await;
    router.close_push().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_the_url_and_the_password() {
        let config = MqttConfig {
            broker_url: "mqtt://user:s3cret@broker.example:1883".to_owned(),
            ..MqttConfig::default()
        };
        let text = format!("{config:?}");
        assert!(text.contains("<redacted>"));
        assert!(!text.contains("s3cret"));
        assert!(!text.contains("broker.example"));
        let client = MqttClientTransport::preview(config.clone());
        let text = format!("{client:?}");
        assert!(text.contains("<redacted>"));
        assert!(!text.contains("s3cret"));
        assert!(!text.contains("broker.example"));
        let socket = WebSocketMqttClientTransport { inner: client };
        let text = format!("{socket:?}");
        assert!(text.contains("<redacted>"));
        assert!(!text.contains("s3cret"));
        let error = TransportError::new("invalid MQTT broker URL");
        assert!(!error.to_string().contains("s3cret"));
        let _ = config;
    }

    #[test]
    fn mqtt5_connect_frame_matches_the_vectors() {
        let expiry_60 = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: 60,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert_eq!(
            expiry_60,
            [
                0x10, 0x17, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x02, 0x00, 0x0f, 0x05, 0x11,
                0x00, 0x00, 0x00, 0x3c, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61,
            ]
        );
        let expiry_zero = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: 0,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert_eq!(
            expiry_zero,
            [
                0x10, 0x17, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x02, 0x00, 0x0f, 0x05, 0x11,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61,
            ]
        );
        let expiry_forever = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: u32::MAX,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert_eq!(
            expiry_forever,
            [
                0x10, 0x17, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x02, 0x00, 0x0f, 0x05, 0x11,
                0xff, 0xff, 0xff, 0xff, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61,
            ]
        );
        let v311 = encode_connect_frame(MqttConnectVersion::V311, "rpc-a", 15).unwrap();
        assert_eq!(
            v311,
            [
                0x10, 0x11, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 0x0f, 0x00, 0x05,
                0x72, 0x70, 0x63, 0x2d, 0x61,
            ]
        );
        assert_eq!(v311[8], 0x04);
        assert_eq!(&v311[12..], b"\x00\x05rpc-a");
        let clean_start_0 = encode_connect_frame(
            MqttConnectVersion::V5CleanStart0 {
                session_expiry_secs: 60,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert_eq!(
            clean_start_0,
            [
                0x10, 0x17, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x00, 0x00, 0x0f, 0x05, 0x11,
                0x00, 0x00, 0x00, 0x3c, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61,
            ]
        );
        let long_id = "a".repeat(128);
        let long = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: 60,
            },
            &long_id,
            15,
        )
        .unwrap();
        let mut expected = vec![
            0x10, 0x92, 0x01, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x0f, 0x05,
            0x11, 0x00, 0x00, 0x00, 0x3c, 0x00, 0x80,
        ];
        expected.extend(std::iter::repeat_n(b'a', 128));
        assert_eq!(long, expected);
    }

    #[test]
    fn mqtt5_connack_returns_the_reason_code() {
        assert_eq!(
            decode_connack_v5(&[0x20, 0x03, 0x00, 0x00, 0x00]).unwrap(),
            0x00
        );
        assert_eq!(
            decode_connack_v5(&[0x20, 0x03, 0x01, 0x00, 0x00]).unwrap(),
            0x00
        );
        assert_eq!(
            decode_connack_v5(&[0x20, 0x03, 0x00, 0x84, 0x00]).unwrap(),
            0x84
        );
        assert_eq!(
            decode_connack_v5(&[0x20, 0x08, 0x01, 0x84, 0x05, 0x11, 0xff, 0xff, 0xff, 0xff])
                .unwrap(),
            0x84
        );
        for bytes in [
            &[0x20, 0x02, 0x00, 0x00][..],
            &[0x20, 0x03, 0x02, 0x00, 0x00][..],
            &[0x20, 0x04, 0x00, 0x00, 0x02, 0x11][..],
            &[],
        ] {
            let error = decode_connack_v5(bytes).unwrap_err();
            assert_eq!(error.to_string(), "MQTT CONNACK is rejected");
        }
    }

    #[test]
    fn mqtt5_client_id_and_overlong_frame_are_rejected() {
        let empty = encode_connect_frame(MqttConnectVersion::V311, "", 15).unwrap_err();
        assert_eq!(empty.to_string(), "MQTT client id is empty");
        let nul = encode_connect_frame(MqttConnectVersion::V5 { session_expiry_secs: 1 }, "a\0b", 15)
            .unwrap_err();
        assert_eq!(nul.to_string(), "MQTT client id is rejected");
        assert!(!nul.to_string().contains('\0'));
        let long_id = "a".repeat(usize::from(u16::MAX) + 1);
        let long = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: 60,
            },
            &long_id,
            15,
        )
        .unwrap_err();
        assert_eq!(long.to_string(), "MQTT connect frame is too long");
        assert!(!long.to_string().contains(&long_id));
    }

    fn will_frame(
        qos: u8,
        retain: bool,
        delay_secs: Option<u32>,
        topic: &str,
        body: &[u8],
        client_id: &str,
    ) -> Result<Vec<u8>, json_rpc_transport::TransportError> {
        encode_connect_frame(
            MqttConnectVersion::V5Will {
                session_expiry_secs: 60,
                qos,
                retain,
                delay_secs,
                topic,
                body,
            },
            client_id,
            15,
        )
    }

    #[test]
    fn mqtt5_will_frame_matches_the_vectors() {
        let plain = will_frame(0, false, None, "rpc/will", b"bye", "rpc-a").unwrap();
        assert_eq!(
            plain,
            [
                0x10, 0x27, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x06, 0x00, 0x0f, 0x05, 0x11,
                0x00, 0x00, 0x00, 0x3c, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61, 0x00, 0x00, 0x08,
                0x72, 0x70, 0x63, 0x2f, 0x77, 0x69, 0x6c, 0x6c, 0x00, 0x03, 0x62, 0x79, 0x65,
            ]
        );
        let delayed = will_frame(0, false, Some(60), "rpc/will", b"bye", "rpc-a").unwrap();
        assert_eq!(
            delayed,
            [
                0x10, 0x2c, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x06, 0x00, 0x0f, 0x05, 0x11,
                0x00, 0x00, 0x00, 0x3c, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61, 0x05, 0x18, 0x00,
                0x00, 0x00, 0x3c, 0x00, 0x08, 0x72, 0x70, 0x63, 0x2f, 0x77, 0x69, 0x6c, 0x6c, 0x00,
                0x03, 0x62, 0x79, 0x65,
            ]
        );
        let delay_zero = will_frame(0, false, Some(0), "rpc/will", b"bye", "rpc-a").unwrap();
        assert_eq!(
            delay_zero,
            [
                0x10, 0x2c, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x06, 0x00, 0x0f, 0x05, 0x11,
                0x00, 0x00, 0x00, 0x3c, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61, 0x05, 0x18, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x08, 0x72, 0x70, 0x63, 0x2f, 0x77, 0x69, 0x6c, 0x6c, 0x00,
                0x03, 0x62, 0x79, 0x65,
            ]
        );
        let empty_body = will_frame(0, false, None, "rpc/will", b"", "rpc-a").unwrap();
        assert_eq!(
            empty_body,
            [
                0x10, 0x24, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x06, 0x00, 0x0f, 0x05, 0x11,
                0x00, 0x00, 0x00, 0x3c, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61, 0x00, 0x00, 0x08,
                0x72, 0x70, 0x63, 0x2f, 0x77, 0x69, 0x6c, 0x6c, 0x00, 0x00,
            ]
        );
        for (qos, retain, flag) in [
            (0, false, 0x06u8),
            (1, false, 0x0e),
            (2, false, 0x16),
            (0, true, 0x26),
            (1, true, 0x2e),
            (2, true, 0x36),
        ] {
            let frame = will_frame(qos, retain, None, "rpc/will", b"bye", "rpc-a").unwrap();
            assert_eq!(frame[9], flag);
            assert_eq!(frame[9] & 0x01, 0);
        }
    }

    #[test]
    fn mqtt5_will_topic_qos_and_overlong_payload_are_rejected() {
        let qos = will_frame(3, false, None, "rpc/will", b"bye", "rpc-a").unwrap_err();
        assert_eq!(qos.to_string(), "MQTT will qos is rejected");

        let empty = will_frame(0, false, None, "", b"bye", "rpc-a").unwrap_err();
        assert_eq!(empty.to_string(), "MQTT will topic is empty");

        let topic = "zz\0yy";
        let nul = will_frame(0, false, None, topic, b"bye", "rpc-a").unwrap_err();
        assert_eq!(nul.to_string(), "MQTT will topic is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("zz"));
        assert!(!nul.to_string().contains("yy"));

        let long_topic = "t".repeat(usize::from(u16::MAX) + 1);
        let topic_err = will_frame(0, false, None, &long_topic, b"bye", "rpc-a").unwrap_err();
        assert_eq!(topic_err.to_string(), "MQTT connect frame is too long");
        assert!(!topic_err.to_string().contains(&long_topic));

        let long_body = vec![b'b'; usize::from(u16::MAX) + 1];
        let body_err = will_frame(0, false, None, "rpc/will", &long_body, "rpc-a").unwrap_err();
        assert_eq!(body_err.to_string(), "MQTT connect frame is too long");
        assert!(!body_err.to_string().contains("bbb"));

        let long_id = "a".repeat(usize::from(u16::MAX) + 1);
        let id_err = will_frame(0, false, None, "rpc/will", b"bye", &long_id).unwrap_err();
        assert_eq!(id_err.to_string(), "MQTT connect frame is too long");
        assert!(!id_err.to_string().contains(&long_id));
    }

    #[test]
    fn mqtt5_auth_frame_matches_the_vectors() {
        let continue_auth = encode_auth_frame(0x18, "json-rpc").unwrap();
        assert_eq!(
            continue_auth,
            [
                0xf0, 0x0d, 0x18, 0x0b, 0x15, 0x00, 0x08, 0x6a, 0x73, 0x6f, 0x6e, 0x2d, 0x72, 0x70,
                0x63,
            ]
        );
        let success = encode_auth_frame(0x00, "json-rpc").unwrap();
        assert_eq!(
            success,
            [
                0xf0, 0x0d, 0x00, 0x0b, 0x15, 0x00, 0x08, 0x6a, 0x73, 0x6f, 0x6e, 0x2d, 0x72, 0x70,
                0x63,
            ]
        );
        let reauthenticate = encode_auth_frame(0x19, "json-rpc").unwrap();
        assert_eq!(
            reauthenticate,
            [
                0xf0, 0x0d, 0x19, 0x0b, 0x15, 0x00, 0x08, 0x6a, 0x73, 0x6f, 0x6e, 0x2d, 0x72, 0x70,
                0x63,
            ]
        );
        assert_eq!(decode_auth_frame(&continue_auth).unwrap(), 0x18);
        assert_eq!(decode_auth_frame(&success).unwrap(), 0x00);
        assert_eq!(decode_auth_frame(&reauthenticate).unwrap(), 0x19);

        let method = "a".repeat(124);
        let long = encode_auth_frame(0x18, &method).unwrap();
        assert_eq!(&long[..8], &[0xf0, 0x81, 0x01, 0x18, 0x7f, 0x15, 0x00, 0x7c]);
        assert_eq!(&long[8..], method.as_bytes());
        assert_eq!(decode_auth_frame(&long).unwrap(), 0x18);
    }

    #[test]
    fn mqtt5_auth_method_and_truncated_frame_are_rejected() {
        assert_eq!(
            decode_auth_frame(&[]).unwrap_err().to_string(),
            "MQTT AUTH is empty"
        );
        assert_eq!(
            decode_auth_frame(&[0xf0, 0x00]).unwrap(),
            0x00
        );
        assert_eq!(
            decode_auth_frame(&[0xf0, 0x02, 0x00, 0x00])
                .unwrap_err()
                .to_string(),
            "MQTT AUTH is empty"
        );
        assert_eq!(
            decode_auth_frame(&[0xf0, 0x02, 0x18, 0x00])
                .unwrap_err()
                .to_string(),
            "MQTT AUTH is empty"
        );

        let other_reason = encode_auth_frame(0x01, "json-rpc").unwrap_err();
        assert_eq!(other_reason.to_string(), "MQTT AUTH is rejected");
        let mut bad_header = encode_auth_frame(0x18, "json-rpc").unwrap();
        bad_header[0] = 0xf1;
        assert_eq!(
            decode_auth_frame(&bad_header).unwrap_err().to_string(),
            "MQTT AUTH is rejected"
        );

        let empty = encode_auth_frame(0x18, "").unwrap_err();
        assert_eq!(empty.to_string(), "MQTT AUTH method is empty");
        assert_eq!(
            decode_auth_frame(&[0xf0, 0x05, 0x18, 0x03, 0x15, 0x00, 0x00])
                .unwrap_err()
                .to_string(),
            "MQTT AUTH method is empty"
        );

        let method = "zz\0yy";
        let nul = encode_auth_frame(0x18, method).unwrap_err();
        assert_eq!(nul.to_string(), "MQTT AUTH method is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("zz"));
        assert!(!nul.to_string().contains("yy"));

        let second = decode_auth_frame(&[
            0xf0, 0x0c, 0x18, 0x0a, 0x15, 0x00, 0x02, 0x61, 0x62, 0x15, 0x00, 0x02, 0x63, 0x64,
        ])
        .unwrap_err();
        assert_eq!(second.to_string(), "MQTT AUTH method is rejected");
        assert!(!second.to_string().contains("ab"));
        assert!(!second.to_string().contains("cd"));

        let data = decode_auth_frame(&[0xf0, 0x06, 0x18, 0x04, 0x16, 0x00, 0x01, 0x61]).unwrap_err();
        assert_eq!(data.to_string(), "MQTT AUTH method is rejected");
        assert!(!data.to_string().contains('a'));

        let long_method = "a".repeat(usize::from(u16::MAX) + 1);
        let too_long = encode_auth_frame(0x18, &long_method).unwrap_err();
        assert_eq!(too_long.to_string(), "MQTT AUTH frame is too long");
        assert!(!too_long.to_string().contains(&long_method));
        let block = "a".repeat(125);
        let block_err = encode_auth_frame(0x18, &block).unwrap_err();
        assert_eq!(block_err.to_string(), "MQTT AUTH frame is too long");
        assert!(!block_err.to_string().contains(&block));

        let golden = encode_auth_frame(0x18, "json-rpc").unwrap();
        assert_eq!(
            decode_auth_frame(&golden[..golden.len() - 1])
                .unwrap_err()
                .to_string(),
            "MQTT AUTH is rejected"
        );
        let mut extra = golden.clone();
        extra.push(0x00);
        assert_eq!(
            decode_auth_frame(&extra).unwrap_err().to_string(),
            "MQTT AUTH is rejected"
        );
        let mut padded = golden;
        padded[1] = 0x0e;
        padded.push(0x00);
        assert_eq!(
            decode_auth_frame(&padded).unwrap_err().to_string(),
            "MQTT AUTH is rejected"
        );
    }

    #[test]
    fn mqtt5_receive_maximum_frame_matches_the_vectors() {
        let maximum_2 = encode_connect_frame(
            MqttConnectVersion::V5ReceiveMaximum {
                session_expiry_secs: 60,
                receive_maximum: 2,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        let golden = [
            0x10, 0x1a, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x02, 0x00, 0x0f, 0x08, 0x11,
            0x00, 0x00, 0x00, 0x3c, 0x21, 0x00, 0x02, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61,
        ];
        assert_eq!(maximum_2, golden);
        for (value, hi, lo) in [(1u16, 0x00, 0x01), (65535, 0xff, 0xff), (256, 0x01, 0x00)] {
            let frame = encode_connect_frame(
                MqttConnectVersion::V5ReceiveMaximum {
                    session_expiry_secs: 60,
                    receive_maximum: value,
                },
                "rpc-a",
                15,
            )
            .unwrap();
            let mut expected = golden;
            expected[19] = hi;
            expected[20] = lo;
            assert_eq!(frame, expected);
        }
        let zero = encode_connect_frame(
            MqttConnectVersion::V5ReceiveMaximum {
                session_expiry_secs: 60,
                receive_maximum: 0,
            },
            "rpc-a",
            15,
        )
        .unwrap_err();
        assert_eq!(zero.to_string(), "MQTT receive maximum is rejected");
        assert!(!zero.to_string().contains('0'));
        let empty = encode_connect_frame(
            MqttConnectVersion::V5ReceiveMaximum {
                session_expiry_secs: 60,
                receive_maximum: 2,
            },
            "",
            15,
        )
        .unwrap_err();
        assert_eq!(empty.to_string(), "MQTT client id is empty");
        let nul = encode_connect_frame(
            MqttConnectVersion::V5ReceiveMaximum {
                session_expiry_secs: 60,
                receive_maximum: 2,
            },
            "a\0b",
            15,
        )
        .unwrap_err();
        assert_eq!(nul.to_string(), "MQTT client id is rejected");
        assert!(!nul.to_string().contains('\0'));
        let long_id = "a".repeat(usize::from(u16::MAX) + 1);
        let long = encode_connect_frame(
            MqttConnectVersion::V5ReceiveMaximum {
                session_expiry_secs: 60,
                receive_maximum: 2,
            },
            &long_id,
            15,
        )
        .unwrap_err();
        assert_eq!(long.to_string(), "MQTT connect frame is too long");
        assert!(!long.to_string().contains(&long_id));
    }

    #[test]
    fn mqtt5_receive_quota_counts_every_call() {
        assert_eq!(spend_receive_quota(None).unwrap(), None);
        let once = spend_receive_quota(Some(2)).unwrap();
        assert_eq!(once, Some(1));
        let twice = spend_receive_quota(once).unwrap();
        assert_eq!(twice, Some(0));
        let third = spend_receive_quota(twice).unwrap_err();
        assert_eq!(third.to_string(), "MQTT receive quota is rejected");
        assert!(!third.to_string().contains('0'));
        assert_eq!(spend_receive_quota(Some(1)).unwrap(), Some(0));
        assert_eq!(spend_receive_quota(Some(65535)).unwrap(), Some(65534));
    }

    #[test]
    fn mqtt5_alias_frame_matches_the_vectors() {
        let first = encode_publish_topic_alias("rpc/a", 1).unwrap();
        let golden = [
            0x30, 0x0b, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2f, 0x61, 0x03, 0x23, 0x00, 0x01,
        ];
        assert_eq!(first, golden);
        let second = encode_publish_topic_alias("", 1).unwrap();
        assert_eq!(second, [0x30, 0x06, 0x00, 0x00, 0x03, 0x23, 0x00, 0x01]);
        for (alias, hi, lo) in [(256u16, 0x01, 0x00), (65535, 0xff, 0xff)] {
            let frame = encode_publish_topic_alias("rpc/a", alias).unwrap();
            let mut expected = golden;
            expected[11] = hi;
            expected[12] = lo;
            assert_eq!(frame, expected);
        }
    }

    #[test]
    fn mqtt5_alias_topic_and_zero_are_rejected() {
        let zero = encode_publish_topic_alias("rpc/a", 0).unwrap_err();
        assert_eq!(zero.to_string(), "MQTT topic alias is rejected");
        assert!(!zero.to_string().contains('0'));
        let topic = "zz\0yy";
        let nul = encode_publish_topic_alias(topic, 1).unwrap_err();
        assert_eq!(nul.to_string(), "MQTT publish topic is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("zz"));
        assert!(!nul.to_string().contains("yy"));
        let long_topic = "t".repeat(usize::from(u16::MAX) + 1);
        let long = encode_publish_topic_alias(&long_topic, 1).unwrap_err();
        assert_eq!(long.to_string(), "MQTT publish frame is too long");
        assert!(!long.to_string().contains(&long_topic));
    }

    #[test]
    fn mqtt5_share_frame_matches_the_vectors() {
        let share = "$share/group/rpc";
        let identifier_1 = encode_subscribe_frame(1, share, Some(1)).unwrap();
        let golden = [
            0x82, 0x18, 0x00, 0x01, 0x02, 0x0b, 0x01, 0x00, 0x10, 0x24, 0x73, 0x68, 0x61, 0x72,
            0x65, 0x2f, 0x67, 0x72, 0x6f, 0x75, 0x70, 0x2f, 0x72, 0x70, 0x63, 0x00,
        ];
        assert_eq!(identifier_1, golden);
        assert_eq!(decode_subscribe_frame(&identifier_1).unwrap(), Some(1));
        let packet_2 = encode_subscribe_frame(2, share, Some(1)).unwrap();
        let mut expected_2 = golden;
        expected_2[2] = 0x00;
        expected_2[3] = 0x02;
        assert_eq!(packet_2, expected_2);

        let identifier_128 = encode_subscribe_frame(1, share, Some(128)).unwrap();
        assert_eq!(
            identifier_128,
            [
                0x82, 0x19, 0x00, 0x01, 0x03, 0x0b, 0x80, 0x01, 0x00, 0x10, 0x24, 0x73, 0x68, 0x61,
                0x72, 0x65, 0x2f, 0x67, 0x72, 0x6f, 0x75, 0x70, 0x2f, 0x72, 0x70, 0x63, 0x00,
            ]
        );
        assert_eq!(decode_subscribe_frame(&identifier_128).unwrap(), Some(128));

        let identifier_max = encode_subscribe_frame(1, share, Some(268_435_455)).unwrap();
        assert_eq!(
            identifier_max,
            [
                0x82, 0x1b, 0x00, 0x01, 0x05, 0x0b, 0xff, 0xff, 0xff, 0x7f, 0x00, 0x10, 0x24, 0x73,
                0x68, 0x61, 0x72, 0x65, 0x2f, 0x67, 0x72, 0x6f, 0x75, 0x70, 0x2f, 0x72, 0x70, 0x63,
                0x00,
            ]
        );
        assert_eq!(
            decode_subscribe_frame(&identifier_max).unwrap(),
            Some(268_435_455)
        );

        let plain = encode_subscribe_frame(1, "rpc/a", None).unwrap();
        assert_eq!(
            plain,
            [
                0x82, 0x0b, 0x00, 0x01, 0x00, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2f, 0x61, 0x00,
            ]
        );
        assert_eq!(decode_subscribe_frame(&plain).unwrap(), None);

        let nested = encode_subscribe_frame(1, "$share/gro/up/rpc", Some(1)).unwrap();
        assert_eq!(decode_subscribe_frame(&nested).unwrap(), Some(1));
        let wildcard_topic = encode_subscribe_frame(1, "$share/group/rpc/+", Some(1)).unwrap();
        assert_eq!(decode_subscribe_frame(&wildcard_topic).unwrap(), Some(1));
    }

    #[test]
    fn mqtt5_share_filter_and_identifier_are_rejected() {
        let share = "$share/group/rpc";
        let packet = encode_subscribe_frame(0, share, Some(1)).unwrap_err();
        assert_eq!(packet.to_string(), "MQTT subscribe packet id is rejected");
        assert!(!packet.to_string().contains('0'));

        let zero = encode_subscribe_frame(1, share, Some(0)).unwrap_err();
        assert_eq!(zero.to_string(), "MQTT subscription identifier is rejected");
        assert!(!zero.to_string().contains('0'));
        let above = encode_subscribe_frame(1, share, Some(268_435_456)).unwrap_err();
        assert_eq!(above.to_string(), "MQTT subscription identifier is rejected");
        assert!(!above.to_string().contains("268435456"));

        let missing = encode_subscribe_frame(1, share, None).unwrap_err();
        assert_eq!(
            missing.to_string(),
            "MQTT subscription identifier is rejected"
        );
        let present = encode_subscribe_frame(1, "rpc/a", Some(7)).unwrap_err();
        assert_eq!(
            present.to_string(),
            "MQTT subscription identifier is rejected"
        );
        assert!(!present.to_string().contains('7'));

        let empty = encode_subscribe_frame(1, "", None).unwrap_err();
        assert_eq!(empty.to_string(), "MQTT subscribe filter is empty");
        let nul_filter = "zz\0yy";
        let nul = encode_subscribe_frame(1, nul_filter, None).unwrap_err();
        assert_eq!(nul.to_string(), "MQTT subscribe filter is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("zz"));
        let long_filter = "t".repeat(usize::from(u16::MAX) + 1);
        let long = encode_subscribe_frame(1, &long_filter, None).unwrap_err();
        assert_eq!(long.to_string(), "MQTT subscribe frame is too long");
        assert!(!long.to_string().contains(&long_filter));

        for filter in [
            "$share/group",
            "$share//rpc",
            "$share/group/",
            "$share/+group/rpc",
            "$share/gro#up/rpc",
        ] {
            let error = encode_subscribe_frame(1, filter, Some(1)).unwrap_err();
            assert_eq!(error.to_string(), "MQTT subscribe filter is rejected");
            assert!(!error.to_string().contains(filter));
        }
        let other_case = encode_subscribe_frame(1, "$Share/group/rpc", None).unwrap();
        assert_eq!(decode_subscribe_frame(&other_case).unwrap(), None);

        let two = decode_subscribe_frame(&[
            0x82, 0x1a, 0x00, 0x01, 0x04, 0x0b, 0x01, 0x0b, 0x02, 0x00, 0x10, 0x24, 0x73, 0x68,
            0x61, 0x72, 0x65, 0x2f, 0x67, 0x72, 0x6f, 0x75, 0x70, 0x2f, 0x72, 0x70, 0x63, 0x00,
        ])
        .unwrap_err();
        assert_eq!(two.to_string(), "MQTT subscription identifier is rejected");
        assert!(!two.to_string().contains("01"));
        assert!(!two.to_string().contains("02"));

        assert_eq!(
            decode_subscribe_frame(&[]).unwrap_err().to_string(),
            "MQTT subscribe is empty"
        );
        assert_eq!(
            decode_subscribe_frame(&[0x82, 0x00]).unwrap_err().to_string(),
            "MQTT subscribe is rejected"
        );
        let mut other_header = encode_subscribe_frame(1, share, Some(1)).unwrap();
        other_header[0] = 0x80;
        assert_eq!(
            decode_subscribe_frame(&other_header).unwrap_err().to_string(),
            "MQTT subscribe is rejected"
        );
        let mut zero_packet = encode_subscribe_frame(1, share, Some(1)).unwrap();
        zero_packet[2] = 0x00;
        zero_packet[3] = 0x00;
        assert_eq!(
            decode_subscribe_frame(&zero_packet).unwrap_err().to_string(),
            "MQTT subscribe is rejected"
        );
        let golden = encode_subscribe_frame(1, share, Some(1)).unwrap();
        assert_eq!(
            decode_subscribe_frame(&golden[..golden.len() - 1])
                .unwrap_err()
                .to_string(),
            "MQTT subscribe is rejected"
        );
        let mut extra = golden.clone();
        extra.push(0x00);
        assert_eq!(
            decode_subscribe_frame(&extra).unwrap_err().to_string(),
            "MQTT subscribe is rejected"
        );
        let mut options = golden;
        let last = options.len() - 1;
        options[last] = 0x01;
        assert_eq!(
            decode_subscribe_frame(&options).unwrap_err().to_string(),
            "MQTT subscribe is rejected"
        );
        assert_eq!(
            decode_subscribe_frame(&[0x82, 0x03, 0x00, 0x01, 0x80])
                .unwrap_err()
                .to_string(),
            "MQTT subscribe frame is too long"
        );
    }

    #[test]
    fn mqtt5_session_frame_matches_the_vectors() {
        let both = encode_connect_frame(
            MqttConnectVersion::V5RequestResponse {
                session_expiry_secs: 60,
                request_response: 1,
                response_information: 1,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        let golden = [
            0x10, 0x1b, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x02, 0x00, 0x0f, 0x09, 0x11,
            0x00, 0x00, 0x00, 0x3c, 0x19, 0x01, 0x1a, 0x01, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d,
            0x61,
        ];
        assert_eq!(both, golden);
        for (request_response, response_information, request_byte, response_byte) in [
            (0u8, 0u8, 0x00, 0x00),
            (0, 1, 0x00, 0x01),
            (1, 0, 0x01, 0x00),
        ] {
            let frame = encode_connect_frame(
                MqttConnectVersion::V5RequestResponse {
                    session_expiry_secs: 60,
                    request_response,
                    response_information,
                },
                "rpc-a",
                15,
            )
            .unwrap();
            let mut expected = golden;
            expected[19] = request_byte;
            expected[21] = response_byte;
            assert_eq!(frame, expected);
        }
        let two = encode_connect_frame(
            MqttConnectVersion::V5RequestResponse {
                session_expiry_secs: 60,
                request_response: 2,
                response_information: 1,
            },
            "rpc-a",
            15,
        )
        .unwrap_err();
        assert_eq!(two.to_string(), "MQTT request response is rejected");
        assert!(!two.to_string().contains('2'));
        let high = encode_connect_frame(
            MqttConnectVersion::V5RequestResponse {
                session_expiry_secs: 60,
                request_response: 1,
                response_information: 255,
            },
            "rpc-a",
            15,
        )
        .unwrap_err();
        assert_eq!(high.to_string(), "MQTT request response is rejected");
        assert!(!high.to_string().contains("255"));
    }

    #[test]
    fn mqtt5_session_table_stores_clean_start_zero() {
        let mut table = MqttSessionTable::new();
        assert_eq!(table.lookup("rpc-a"), None);
        let stored = table
            .store(
                "rpc-a",
                MqttConnectVersion::V5CleanStart0 {
                    session_expiry_secs: 60,
                },
            )
            .unwrap();
        assert_eq!(stored, Some(60));
        assert_eq!(table.lookup("rpc-a"), Some(60));
        assert_eq!(table.lookup("rpc-a"), Some(60));
        let zero = table
            .store(
                "rpc-a",
                MqttConnectVersion::V5CleanStart0 {
                    session_expiry_secs: 0,
                },
            )
            .unwrap();
        assert_eq!(zero, Some(0));
        assert_eq!(table.lookup("rpc-a"), Some(0));
        let replaced = table
            .store(
                "rpc-a",
                MqttConnectVersion::V5CleanStart0 {
                    session_expiry_secs: 9,
                },
            )
            .unwrap();
        assert_eq!(replaced, Some(9));
        let other = table
            .store(
                "rpc-b",
                MqttConnectVersion::V5CleanStart0 {
                    session_expiry_secs: 4,
                },
            )
            .unwrap();
        assert_eq!(other, Some(4));
        let forgotten = table
            .store(
                "rpc-a",
                MqttConnectVersion::V5 {
                    session_expiry_secs: 99,
                },
            )
            .unwrap();
        assert_eq!(forgotten, None);
        assert_eq!(table.lookup("rpc-a"), None);
        assert_eq!(table.lookup("rpc-b"), Some(4));
        let absent = table
            .store(
                "rpc-c",
                MqttConnectVersion::V5 {
                    session_expiry_secs: 12,
                },
            )
            .unwrap();
        assert_eq!(absent, None);
        assert_eq!(table.lookup("rpc-c"), None);
        assert_eq!(table.lookup("rpc-b"), Some(4));

        let will = table
            .store(
                "rpc-b",
                MqttConnectVersion::V5Will {
                    session_expiry_secs: 60,
                    qos: 0,
                    retain: false,
                    delay_secs: None,
                    topic: "rpc/will",
                    body: b"body",
                },
            )
            .unwrap_err();
        assert_eq!(will.to_string(), "MQTT session variant is rejected");
        let maximum = table
            .store(
                "rpc-b",
                MqttConnectVersion::V5ReceiveMaximum {
                    session_expiry_secs: 60,
                    receive_maximum: 2,
                },
            )
            .unwrap_err();
        assert_eq!(maximum.to_string(), "MQTT session variant is rejected");
        let request = table
            .store(
                "rpc-b",
                MqttConnectVersion::V5RequestResponse {
                    session_expiry_secs: 60,
                    request_response: 1,
                    response_information: 1,
                },
            )
            .unwrap_err();
        assert_eq!(request.to_string(), "MQTT session variant is rejected");
        let v311 = table.store("rpc-b", MqttConnectVersion::V311).unwrap_err();
        assert_eq!(v311.to_string(), "MQTT session variant is rejected");
        assert_eq!(table.lookup("rpc-b"), Some(4));

        let empty = table
            .store(
                "",
                MqttConnectVersion::V5CleanStart0 {
                    session_expiry_secs: 3,
                },
            )
            .unwrap_err();
        assert_eq!(empty.to_string(), "MQTT session key is empty");
        assert_eq!(table.lookup("rpc-b"), Some(4));
        let key = "ab\0cd";
        let nul = table
            .store(
                key,
                MqttConnectVersion::V5CleanStart0 {
                    session_expiry_secs: 3,
                },
            )
            .unwrap_err();
        assert_eq!(nul.to_string(), "MQTT session key is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("ab"));
        assert!(!nul.to_string().contains("cd"));
        assert_eq!(table.lookup("rpc-b"), Some(4));
        assert_eq!(table.lookup(key), None);
    }

    #[tokio::test]
    #[cfg(not(feature = "mqtt"))]
    async fn connect_reports_the_missing_feature() {
        let error = MqttClientTransport::connect_with_config(MqttConfig::default())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
        let error = WebSocketMqttClientTransport::connect_with_config(MqttConfig::default())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
        let error = MqttClientTransport::connect_v5_with_config(MqttConfig::default())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
        let error = WebSocketMqttClientTransport::connect_v5_with_config(MqttConfig::default())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
    }

    #[tokio::test]
    #[cfg(not(feature = "mqtt"))]
    async fn trait_reconnect_and_close_report_the_missing_feature() {
        let client = MqttClientTransport::preview(MqttConfig::default());
        assert!(!client.supports_transport_ping());
        let error = RpcClientTransport::reconnect(&client).await.unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
        let error = RpcClientTransport::close(&client).await.unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
        let socket = WebSocketMqttClientTransport { inner: client };
        assert!(!socket.supports_transport_ping());
        let error = RpcClientTransport::reconnect(&socket).await.unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
        let error = RpcClientTransport::close(&socket).await.unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
    }

    #[tokio::test]
    #[cfg(feature = "mqtt")]
    async fn ws_mqtt_open_is_one_wsu2_frame_and_a_push_reaches_the_observer() {
        let meta = SessionMeta {
            id: "sess".to_owned(),
            push_to: "json-rpc/replies/sess".to_owned(),
        };
        let open = encode_open(true, &meta).unwrap();
        let decoded = wire::decode_mqtt(&open).unwrap();
        assert_eq!(decoded.kind, Kind::Open);
        assert!(decoded.payload.starts_with(b"WSU2"));
        assert_eq!(
            decoded
                .payload
                .windows(4)
                .filter(|window| *window == b"WSU2")
                .count(),
            1
        );
        let raw = wire::decode_mqtt(&encode_open(false, &meta).unwrap()).unwrap();
        assert!(raw.payload.is_empty());
        assert!(!raw.payload.starts_with(b"WSU2"));
        let beat =
            wire::decode_mqtt(&wire::encode_mqtt(b"", None, "", Kind::Heartbeat, &meta).unwrap())
                .unwrap();
        assert!(beat.payload.is_empty());

        let note = br#"{"jsonrpc":"2.0","method":"events.event","params":{"n":1}}"#;
        let router = Router::new();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        router.set_observer(SessionObserver::new(move |bytes| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(bytes).await;
            }
        }));
        let raw_push = wire::encode_mqtt(note, None, "", Kind::Push, &meta).unwrap();
        route_publish(&router, true, &CancellationToken::new(), false, &raw_push).await;
        assert!(rx.try_recv().is_err());
        let body = wire::prepare_body(note, decoded.payload.starts_with(b"WSU2")).unwrap();
        let push = wire::encode_mqtt(&body, None, "", Kind::Push, &meta).unwrap();
        route_publish(&router, true, &CancellationToken::new(), false, &push).await;
        let seen = rx.recv().await.unwrap();
        assert_eq!(seen.as_ref(), note);
        let queued = router.receive_push().await.unwrap();
        assert_eq!(queued.as_ref(), note);
    }

    #[test]
    fn mqtt5_maximum_packet_size_is_one_property() {
        let frame = encode_connect_maximum_packet_size("rpc-a", 15, 128).unwrap();
        assert_eq!(
            frame,
            [
                0x10, 0x17, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x02, 0x00, 0x0f, 0x05, 0x27,
                0x00, 0x00, 0x00, 0x80, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61,
            ]
        );
        let one = encode_connect_maximum_packet_size("rpc-a", 15, 1).unwrap();
        assert_eq!(&one[13..18], &[0x27, 0x00, 0x00, 0x00, 0x01]);
        let zero = encode_connect_maximum_packet_size("rpc-a", 15, 0).unwrap_err();
        assert_eq!(zero.to_string(), "MQTT maximum packet size is rejected");
        assert!(!zero.to_string().contains('0'));
        let existing = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: 60,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert!(!existing.contains(&0x27));
    }

    #[test]
    fn mqtt5_auth_success_is_two_bytes() {
        assert_eq!(encode_auth_success(), [0xf0, 0x00]);
        assert_eq!(decode_auth_frame(&[0xf0, 0x00]).unwrap(), 0x00);
        let with_method = encode_auth_frame(0x00, "json-rpc").unwrap();
        assert!(with_method.contains(&0x15));
        assert_ne!(with_method, [0xf0, 0x00]);
        assert_eq!(
            decode_auth_frame(&[]).unwrap_err().to_string(),
            "MQTT AUTH is empty"
        );
        assert_eq!(
            decode_auth_frame(&[0xf0, 0x02, 0x00, 0x00])
                .unwrap_err()
                .to_string(),
            "MQTT AUTH is empty"
        );
        assert_eq!(
            decode_auth_frame(&[0xf0, 0x02, 0x18, 0x00])
                .unwrap_err()
                .to_string(),
            "MQTT AUTH is empty"
        );
    }

    #[test]
    fn mqtt5_auth_data_follows_the_method() {
        let frame = encode_auth_data(0x18, "json-rpc", &[0x00, 0x61]).unwrap();
        assert_eq!(
            frame,
            [
                0xf0, 0x12, 0x18, 0x10, 0x15, 0x00, 0x08, 0x6a, 0x73, 0x6f, 0x6e, 0x2d, 0x72, 0x70,
                0x63, 0x16, 0x00, 0x02, 0x00, 0x61,
            ]
        );
        let (reason, data) = decode_auth_data(&frame).unwrap();
        assert_eq!(reason, 0x18);
        assert_eq!(data, [0x00, 0x61]);
        let empty = encode_auth_data(0x18, "json-rpc", &[]).unwrap_err();
        assert_eq!(empty.to_string(), "MQTT AUTH data is empty");
        let only_data = decode_auth_frame(&[0xf0, 0x06, 0x18, 0x04, 0x16, 0x00, 0x01, 0x61]).unwrap_err();
        assert_eq!(only_data.to_string(), "MQTT AUTH method is rejected");
        assert!(!only_data.to_string().contains('a'));
        let also = decode_auth_data(&[0xf0, 0x06, 0x18, 0x04, 0x16, 0x00, 0x01, 0x61]).unwrap_err();
        assert_eq!(also.to_string(), "MQTT AUTH method is rejected");
    }

    #[test]
    fn mqtt5_auth_challenge_is_one_pair() {
        let (first, second) = encode_auth_challenge("json-rpc", b"one", b"two").unwrap();
        let (reason, data) = decode_auth_data(&first).unwrap();
        assert_eq!(reason, 0x18);
        assert_eq!(data, b"one");
        let (reason, data) = decode_auth_data(&second).unwrap();
        assert_eq!(reason, 0x18);
        assert_eq!(data, b"two");
        assert_ne!(first, second);
        let same = encode_auth_challenge("json-rpc", b"one", b"one").unwrap_err();
        assert_eq!(same.to_string(), "MQTT AUTH data is rejected");
        assert!(!same.to_string().contains("one"));
        let success = encode_auth_data(0x00, "json-rpc", b"one").unwrap();
        assert_eq!(decode_auth_data(&success).unwrap().0, 0x00);
        let again = encode_auth_data(0x19, "json-rpc", b"two").unwrap();
        assert_eq!(decode_auth_data(&again).unwrap().0, 0x19);
    }

    #[test]
    fn mqtt5_will_user_property_is_one_pair() {
        let plain = encode_connect_frame(
            MqttConnectVersion::V5Will {
                session_expiry_secs: 60,
                qos: 0,
                retain: false,
                delay_secs: None,
                topic: "rpc/will",
                body: b"bye",
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert_eq!(plain[25], 0x00);
        let delayed = encode_connect_frame(
            MqttConnectVersion::V5Will {
                session_expiry_secs: 60,
                qos: 0,
                retain: false,
                delay_secs: Some(60),
                topic: "rpc/will",
                body: b"bye",
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert_eq!(delayed[25], 0x05);
        assert_eq!(delayed[26], 0x18);
        let frame = encode_connect_will_user(
            60,
            0,
            false,
            None,
            "rpc/will",
            b"bye",
            "rpc-a",
            15,
            "k",
            "v",
        )
        .unwrap();
        assert_eq!(frame[25], 0x07);
        assert_eq!(&frame[26..33], &[0x26, 0x00, 0x01, b'k', 0x00, 0x01, b'v']);
        let (key, value) = read_user_property(&frame[26..33]).unwrap();
        assert_eq!(key, "k");
        assert_eq!(value, "v");
        let with_delay = encode_connect_will_user(
            60,
            1,
            true,
            Some(60),
            "rpc/will",
            b"bye",
            "rpc-a",
            15,
            "k",
            "v",
        )
        .unwrap();
        assert_eq!(with_delay[9] & 0x04, 0x04);
        let (key, value) = read_user_property(&with_delay[26..26 + usize::from(with_delay[25])]).unwrap();
        assert_eq!((key, value), ("k".to_owned(), "v".to_owned()));
        let empty = encode_connect_will_user(
            60, 0, false, None, "rpc/will", b"bye", "rpc-a", 15, "", "v",
        )
        .unwrap_err();
        assert_eq!(empty.to_string(), "MQTT user property is empty");
        let nul = encode_connect_will_user(
            60, 0, false, None, "rpc/will", b"bye", "rpc-a", 15, "k", "a\0b",
        )
        .unwrap_err();
        assert_eq!(nul.to_string(), "MQTT user property is rejected");
        assert!(!nul.to_string().contains('\0'));
        let second = read_user_property(&[
            0x26, 0x00, 0x01, b'k', 0x00, 0x01, b'v', 0x26, 0x00, 0x01, b'q', 0x00, 0x01, b'z',
        ])
        .unwrap_err();
        assert_eq!(second.to_string(), "MQTT user property is rejected");
    }

    #[test]
    fn mqtt5_connack_response_information_is_a_string() {
        let absent = [0x20, 0x03, 0x00, 0x00, 0x00];
        assert_eq!(decode_connack_response_information(&absent).unwrap(), (0x00, None));
        assert_eq!(decode_connack_v5(&absent).unwrap(), 0x00);
        let empty = [0x20, 0x06, 0x00, 0x00, 0x03, 0x1a, 0x00, 0x00];
        assert_eq!(
            decode_connack_response_information(&empty).unwrap(),
            (0x00, Some(String::new()))
        );
        let text = [0x20, 0x09, 0x00, 0x00, 0x06, 0x1a, 0x00, 0x03, b'r', b'p', b'c'];
        assert_eq!(
            decode_connack_response_information(&text).unwrap(),
            (0x00, Some("rpc".to_owned()))
        );
        assert_eq!(decode_connack_v5(&text).unwrap(), 0x00);
        let nul = [0x20, 0x08, 0x00, 0x00, 0x05, 0x1a, 0x00, 0x02, 0x00, b'a'];
        let err = decode_connack_response_information(&nul).unwrap_err();
        assert_eq!(err.to_string(), "MQTT response information is rejected");
        assert!(!err.to_string().contains('\0'));
        let v311 = [0x20, 0x02, 0x00, 0x00];
        assert_eq!(
            decode_connack_v5(&v311).unwrap_err().to_string(),
            "MQTT CONNACK is rejected"
        );
        let connect = encode_connect_frame(
            MqttConnectVersion::V5RequestResponse {
                session_expiry_secs: 60,
                request_response: 0,
                response_information: 1,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert_eq!(&connect[18..22], &[0x19, 0x00, 0x1a, 0x01]);
    }

    #[test]
    fn mqtt5_request_problem_and_user_property_stay_on_connect() {
        let frame = encode_connect_problem_information("rpc-a", 15, 60, 1, "k", "v").unwrap();
        assert_eq!(frame[8], 0x05);
        assert_eq!(frame[9], 0x02);
        assert_eq!(frame[13], 0x11);
        let properties = &frame[13..13 + usize::from(frame[12])];
        assert_eq!(&properties[..7], &[0x11, 0x00, 0x00, 0x00, 0x3c, 0x17, 0x01]);
        assert_eq!(properties[7], 0x26);
        let (key, value) = read_user_property(&properties[7..]).unwrap();
        assert_eq!((key.as_str(), value.as_str()), ("k", "v"));
        let zero = encode_connect_problem_information("rpc-a", 15, 60, 0, "k", "v").unwrap();
        assert_eq!(zero[12 + 7], 0x00);
        let other = encode_connect_problem_information("rpc-a", 15, 60, 2, "k", "v").unwrap_err();
        assert_eq!(other.to_string(), "MQTT request problem is rejected");
        assert!(!other.to_string().contains('2'));
        let empty = encode_connect_problem_information("rpc-a", 15, 60, 1, "k", "").unwrap_err();
        assert_eq!(empty.to_string(), "MQTT user property is empty");
        let nul = encode_connect_problem_information("rpc-a", 15, 60, 1, "a\0b", "v").unwrap_err();
        assert_eq!(nul.to_string(), "MQTT user property is rejected");
        assert!(!nul.to_string().contains('\0'));
        let second = read_user_property(&[
            0x26, 0x00, 0x01, b'k', 0x00, 0x01, b'v', 0x26, 0x00, 0x01, b'q', 0x00, 0x01, b'z',
        ])
        .unwrap_err();
        assert_eq!(second.to_string(), "MQTT user property is rejected");
        let existing = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: 60,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert_eq!(existing[12], 0x05);
        assert_eq!(&existing[13..18], &[0x11, 0x00, 0x00, 0x00, 0x3c]);
    }

    #[test]
    fn mqtt5_subscribe_two_filters_keep_their_order() {
        let frame = encode_subscribe_two_filters(1, "rpc/a", "rpc/b").unwrap();
        assert_eq!(
            frame,
            [
                0x82, 0x13, 0x00, 0x01, 0x00, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2f, 0x61, 0x00, 0x00,
                0x05, 0x72, 0x70, 0x63, 0x2f, 0x62, 0x00,
            ]
        );
        assert_eq!(
            decode_subscribe_two_filters(&frame).unwrap(),
            ("rpc/a".to_owned(), "rpc/b".to_owned())
        );
        let one = encode_subscribe_frame(1, "rpc/a", None).unwrap();
        assert_eq!(
            one,
            [0x82, 0x0b, 0x00, 0x01, 0x00, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2f, 0x61, 0x00]
        );
        assert_eq!(decode_subscribe_frame(&one).unwrap(), None);
        let zero = encode_subscribe_two_filters(0, "rpc/a", "rpc/b").unwrap_err();
        assert_eq!(zero.to_string(), "MQTT subscribe packet id is rejected");
    }

    #[test]
    fn mqtt5_subscribe_options_byte_is_one() {
        let frame = encode_subscribe_options(1, "rpc/a", 0x01).unwrap();
        assert_eq!(
            frame,
            [0x82, 0x0b, 0x00, 0x01, 0x00, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2f, 0x61, 0x01]
        );
        assert_eq!(decode_subscribe_options(&frame).unwrap(), 0x01);
        assert_eq!(
            decode_subscribe_frame(&frame).unwrap_err().to_string(),
            "MQTT subscribe is rejected"
        );
        let bit6 = encode_subscribe_options(1, "rpc/a", 0x41).unwrap_err();
        assert_eq!(bit6.to_string(), "MQTT subscribe options are rejected");
        let bit7 = encode_subscribe_options(1, "rpc/a", 0x81).unwrap_err();
        assert_eq!(bit7.to_string(), "MQTT subscribe options are rejected");
        let other = encode_subscribe_options(1, "rpc/a", 0x02).unwrap_err();
        assert_eq!(other.to_string(), "MQTT subscribe options are rejected");
    }

    #[test]
    fn mqtt5_publish_carries_a_subscription_identifier() {
        let frame = encode_publish_subscription_id("rpc/a", 1).unwrap();
        assert_eq!(
            frame,
            [0x30, 0x0a, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2f, 0x61, 0x02, 0x0b, 0x01]
        );
        assert_eq!(decode_publish_subscription_id(&frame).unwrap(), 1);
        let wide = encode_publish_subscription_id("rpc/a", 128).unwrap();
        assert_eq!(decode_publish_subscription_id(&wide).unwrap(), 128);
        let zero = encode_publish_subscription_id("rpc/a", 0).unwrap_err();
        assert_eq!(zero.to_string(), "MQTT subscription identifier is rejected");
        assert!(!zero.to_string().contains('0'));
        let alias = encode_publish_topic_alias("rpc/a", 1).unwrap();
        assert_eq!(&alias[9..], &[0x03, 0x23, 0x00, 0x01]);
        let share = encode_subscribe_frame(1, "$share/group/rpc", Some(1)).unwrap();
        assert_eq!(decode_subscribe_frame(&share).unwrap(), Some(1));
    }

    #[test]
    fn mqtt5_topic_alias_maximum_is_two_bytes() {
        let zero = encode_connect_topic_alias_maximum("rpc-a", 15, 0).unwrap();
        assert_eq!(
            zero,
            [
                0x10, 0x15, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x02, 0x00, 0x0f, 0x03, 0x22,
                0x00, 0x00, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2d, 0x61,
            ]
        );
        let full = encode_connect_topic_alias_maximum("rpc-a", 15, 65535).unwrap();
        assert_eq!(&full[13..16], &[0x22, 0xff, 0xff]);
        let existing = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: 60,
            },
            "rpc-a",
            15,
        )
        .unwrap();
        assert!(!existing.contains(&0x22));
        let alias = encode_publish_topic_alias("rpc/a", 0).unwrap_err();
        assert_eq!(alias.to_string(), "MQTT topic alias is rejected");
    }

    #[test]
    fn mqtt5_topic_alias_memory_owns_the_string() {
        let mut table = TopicAliasTable::new(2);
        let first = table.publish("rpc/a", 1).unwrap();
        assert_eq!(first, encode_publish_topic_alias("rpc/a", 1).unwrap());
        assert_eq!(table.lookup(1), Some("rpc/a"));
        let second = table.publish("other", 1).unwrap();
        assert_eq!(second, encode_publish_topic_alias("", 1).unwrap());
        assert_eq!(table.lookup(1), Some("rpc/a"));
        table.forget(1);
        assert_eq!(table.lookup(1), None);
        let fresh = TopicAliasTable::new(2);
        assert_eq!(fresh.lookup(1), None);
        let alias = table.publish("rpc/a", 0).unwrap_err();
        assert_eq!(alias.to_string(), "MQTT topic alias is rejected");
        let above = table.publish("rpc/a", 3).unwrap_err();
        assert_eq!(above.to_string(), "MQTT topic alias is rejected");
        let blocked = TopicAliasTable::new(0).publish("rpc/a", 1).unwrap_err();
        assert_eq!(blocked.to_string(), "MQTT topic alias maximum is rejected");
        let again = encode_publish_topic_alias("", 1).unwrap();
        assert_eq!(again, [0x30, 0x06, 0x00, 0x00, 0x03, 0x23, 0x00, 0x01]);
    }

    #[test]
    fn mqtt5_publish_qos_carries_a_packet_id_and_a_body() {
        let qos1 = encode_publish_qos(1, "rpc/a", 7, b"hi").unwrap();
        assert_eq!(
            qos1,
            [0x32, 0x0c, 0x00, 0x05, 0x72, 0x70, 0x63, 0x2f, 0x61, 0x00, 0x07, 0x00, b'h', b'i']
        );
        assert_eq!(qos1[0] & 0x09, 0);
        let qos2 = encode_publish_qos(2, "rpc/a", 7, b"hi").unwrap();
        assert_eq!(qos2[0], 0x34);
        assert_eq!(qos2[0] & 0x09, 0);
        assert_eq!(&qos2[9..], &[0x00, 0x07, 0x00, b'h', b'i']);
        let zero = encode_publish_qos(1, "rpc/a", 0, b"hi").unwrap_err();
        assert_eq!(zero.to_string(), "MQTT publish packet id is rejected");
        let empty = encode_publish_qos(1, "rpc/a", 7, b"").unwrap_err();
        assert_eq!(empty.to_string(), "MQTT publish body is empty");
        let alias = encode_publish_topic_alias("rpc/a", 1).unwrap();
        assert_eq!(alias[0], 0x30);
        assert!(!alias.windows(2).any(|pair| pair == b"hi"));
    }

    #[test]
    fn mqtt5_absent_receive_maximum_starts_at_65535() {
        let quota = ServerReceiveQuota::start(None).unwrap();
        assert_eq!(quota.left(), 65535);
        let present = ServerReceiveQuota::start(Some(2)).unwrap();
        assert_eq!(present.left(), 2);
        let zero = ServerReceiveQuota::start(Some(0)).unwrap_err();
        assert_eq!(zero.to_string(), "MQTT receive quota is rejected");
        assert_eq!(spend_receive_quota(None).unwrap(), None);
        assert_eq!(spend_receive_quota(Some(2)).unwrap(), Some(1));
    }

    #[test]
    fn mqtt5_qos_zero_does_not_spend_the_quota() {
        let mut quota = ServerReceiveQuota::start(Some(2)).unwrap();
        quota.publish(0, 0).unwrap();
        assert_eq!(quota.left(), 2);
        quota.publish(1, 4).unwrap();
        assert_eq!(quota.left(), 1);
        let qos_two = quota.publish(2, 4).unwrap_err();
        assert_eq!(qos_two.to_string(), "MQTT publish qos is rejected");
        assert_eq!(quota.left(), 1);
        assert_eq!(spend_receive_quota(Some(2)).unwrap(), Some(1));
        assert_eq!(spend_receive_quota(None).unwrap(), None);
    }

    #[test]
    fn mqtt5_server_quota_returns_one_after_confirm() {
        let mut quota = ServerReceiveQuota::start(Some(1)).unwrap();
        assert_eq!(quota.left(), 1);
        quota.publish(0, 0).unwrap();
        assert_eq!(quota.left(), 1);
        quota.publish(1, 9).unwrap();
        assert_eq!(quota.left(), 0);
        let duplicate = quota.publish(1, 9).unwrap_err();
        assert_eq!(duplicate.to_string(), "MQTT publish packet id is rejected");
        assert!(!duplicate.to_string().contains('9'));
        assert_eq!(quota.left(), 0);
        let zero_id = quota.publish(1, 0).unwrap_err();
        assert_eq!(zero_id.to_string(), "MQTT publish packet id is rejected");
        assert!(!zero_id.to_string().contains('0'));
        assert_eq!(quota.left(), 0);
        let blocked = quota.publish(1, 10).unwrap_err();
        assert_eq!(blocked.to_string(), "MQTT receive quota is rejected");
        quota.confirm(9);
        assert_eq!(quota.left(), 1);
        quota.confirm(9);
        assert_eq!(quota.left(), 1);
        quota.confirm(3);
        assert_eq!(quota.left(), 1);
        quota.publish(0, 0).unwrap();
        assert_eq!(quota.left(), 1);
    }

    #[test]
    fn mqtt5_session_table_stores_one_filter() {
        let mut table = MqttSessionTable::new();
        table
            .store(
                "rpc-a",
                MqttConnectVersion::V5CleanStart0 {
                    session_expiry_secs: 60,
                },
            )
            .unwrap();
        assert_eq!(table.lookup("rpc-a"), Some(60));
        assert_eq!(table.lookup_subscription("rpc-a"), None);
        let stored = table
            .store_subscription(
                "rpc-a",
                MqttConnectVersion::V5CleanStart0 {
                    session_expiry_secs: 60,
                },
                "rpc/a",
            )
            .unwrap();
        assert_eq!(stored.as_deref(), Some("rpc/a"));
        assert_eq!(table.lookup("rpc-a"), Some(60));
        assert_eq!(table.lookup_subscription("rpc-a"), Some("rpc/a"));
        let forgotten = table
            .store_subscription(
                "rpc-a",
                MqttConnectVersion::V5 {
                    session_expiry_secs: 9,
                },
                "rpc/a",
            )
            .unwrap();
        assert_eq!(forgotten, None);
        assert_eq!(table.lookup("rpc-a"), None);
        assert_eq!(table.lookup_subscription("rpc-a"), None);
        let fresh = MqttSessionTable::new();
        assert_eq!(fresh.lookup_subscription("rpc-a"), None);
        assert_eq!(fresh.lookup("rpc-a"), None);
    }
}

#[cfg(all(test, feature = "mqtt"))]
mod live {
    use super::*;
    use serde_json::Value;

    #[tokio::test]
    #[ignore]
    async fn second_client_delivers_seq_frames_and_echo_ok() {
        let url = std::env::var("JSON_RPC_TEST_MQTT_URL").unwrap_or_else(|_| {
            panic!("JSON_RPC_TEST_MQTT_URL is required");
        });
        let outcome = tokio::time::timeout(Duration::from_secs(20), echo_round(&url)).await;
        assert!(outcome.is_ok(), "broker echo timed out");
        outcome.unwrap().unwrap();
    }

    async fn echo_round(url: &str) -> Result<(), TransportError> {
        let _peer = Echo::start(url).await?;
        let client = MqttClientTransport::connect_with_config(MqttConfig {
            broker_url: url.to_owned(),
            ..MqttConfig::default()
        })
        .await?;
        let request =
            Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["2.0"],"id":1}"#);
        let mut frames = client
            .open_exchange(request, CancellationToken::new(), 8)
            .await?;
        let first = next_frame(&mut frames).await?;
        let second = next_frame(&mut frames).await?;
        let terminal = next_frame(&mut frames).await?;
        let first: Value = serde_json::from_slice(&first)
            .map_err(|_| TransportError::new("echo frame rejected"))?;
        let second: Value = serde_json::from_slice(&second)
            .map_err(|_| TransportError::new("echo frame rejected"))?;
        let terminal: Value = serde_json::from_slice(&terminal)
            .map_err(|_| TransportError::new("echo frame rejected"))?;
        if first["stream"]["seq"] != 0 || second["stream"]["seq"] != 1 {
            return Err(TransportError::new("echo seq mismatch"));
        }
        if terminal["result"] != serde_json::json!(["ok"]) {
            return Err(TransportError::new("echo result mismatch"));
        }
        client.close().await
    }

    async fn next_frame(
        frames: &mut mpsc::Receiver<Result<Bytes, TransportError>>,
    ) -> Result<Bytes, TransportError> {
        frames
            .recv()
            .await
            .ok_or_else(|| TransportError::new("broker connection lost"))?
    }

    struct Echo {
        stop: CancellationToken,
        task: tokio::task::JoinHandle<()>,
    }

    impl Echo {
        async fn start(url: &str) -> Result<Self, TransportError> {
            let config = MqttConfig {
                broker_url: url.to_owned(),
                ..MqttConfig::default()
            };
            validate(&config)?;
            if config.broker_url.starts_with("mqtts://") {
                crate::tls::install_ring();
            }
            let mut options = rumqttc::MqttOptions::parse_url(&config.broker_url)
                .map_err(|_| TransportError::new("invalid MQTT broker URL"))?;
            let id = new_id()?;
            options.set_client_id(format!("rpc-echo-{id}"));
            options.set_clean_session(true);
            let (client, mut eventloop) = rumqttc::AsyncClient::new(options, 64);
            let (ready_tx, ready_rx) = oneshot::channel();
            let stop = CancellationToken::new();
            let cancel = stop.clone();
            let topic = config.request_topic.clone();
            let task = tokio::spawn(async move {
                let mut ready = Some(ready_tx);
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => {
                            let _ = client.disconnect().await;
                            break;
                        }
                        event = eventloop.poll() => match event {
                            Ok(rumqttc::Event::Incoming(rumqttc::Incoming::ConnAck(_))) => {
                                if client.subscribe(topic.clone(), rumqttc::QoS::AtLeastOnce).await.is_err() {
                                    if let Some(ready) = ready.take() {
                                        let _ = ready.send(false);
                                    }
                                    break;
                                }
                            }
                            Ok(rumqttc::Event::Incoming(rumqttc::Incoming::SubAck(_))) => {
                                if let Some(ready) = ready.take() {
                                    let _ = ready.send(true);
                                }
                            }
                            Ok(rumqttc::Event::Incoming(rumqttc::Incoming::Publish(packet))) => {
                                if packet.retain {
                                    continue;
                                }
                                let _ = reply_echo(&client, &packet.payload).await;
                            }
                            Ok(_) => {}
                            Err(_) => {
                                if let Some(ready) = ready.take() {
                                    let _ = ready.send(false);
                                }
                                break;
                            }
                        },
                    }
                }
            });
            let ready = bounded(config.operation_timeout, async {
                ready_rx
                    .await
                    .map_err(|_| TransportError::new("MQTT connect or subscribe failed"))
            })
            .await?;
            if !ready {
                stop.cancel();
                return Err(TransportError::new("MQTT connect or subscribe failed"));
            }
            Ok(Self { stop, task })
        }
    }

    impl Drop for Echo {
        fn drop(&mut self) {
            self.stop.cancel();
            self.task.abort();
        }
    }

    async fn reply_echo(client: &rumqttc::AsyncClient, payload: &[u8]) -> Result<(), ()> {
        let message = wire::decode_mqtt(payload).map_err(|_| ())?;
        if message.kind != Kind::Rpc {
            return Ok(());
        }
        let value: Value = serde_json::from_slice(&message.payload).map_err(|_| ())?;
        if value.get("method").and_then(Value::as_str) != Some("echo") {
            return Ok(());
        }
        let hit = match value.get("params") {
            Some(Value::Array(items)) => items.iter().any(|item| item.as_str() == Some("2.0")),
            _ => false,
        };
        if !hit {
            return Ok(());
        }
        let Some(reply_to) = message.reply_to else {
            return Ok(());
        };
        let id = value.get("id").cloned().unwrap_or(Value::Null);
        let meta = SessionMeta {
            id: "echo".to_owned(),
            push_to: reply_to.clone(),
        };
        let frames = [
            serde_json::json!({"jsonrpc":"2.0","stream":{"id":id,"seq":0,"data":"0"}}),
            serde_json::json!({"jsonrpc":"2.0","stream":{"id":id,"seq":1,"data":"1"}}),
            serde_json::json!({"jsonrpc":"2.0","result":["ok"],"id":id}),
        ];
        for frame in frames {
            let bytes = serde_json::to_vec(&frame).map_err(|_| ())?;
            let envelope =
                wire::encode_mqtt(&bytes, None, &message.correlation_id, Kind::Rpc, &meta)
                    .map_err(|_| ())?;
            client
                .publish(reply_to.clone(), rumqttc::QoS::AtLeastOnce, false, envelope)
                .await
                .map_err(|_| ())?;
        }
        Ok(())
    }

    /// Listener of this step. It accepts CONNECT level `0x05` and a 3.1.1
    /// client. [`crate::serve_mqtt`] stays a 3.1.1 client of an external broker.
    struct StepBroker {
        stop: CancellationToken,
        task: tokio::task::JoinHandle<()>,
        addr: std::net::SocketAddr,
        hub: Arc<Hub>,
    }

    struct Hub {
        next: std::sync::atomic::AtomicU64,
        subs: std::sync::Mutex<Vec<Sub>>,
        levels: std::sync::Mutex<Vec<u8>>,
        frames: std::sync::Mutex<Vec<bool>>,
    }

    struct Sub {
        conn: u64,
        topic: String,
        level: u8,
        qos: u8,
        pkid: std::sync::atomic::AtomicU16,
        tx: mpsc::Sender<Vec<u8>>,
    }

    impl StepBroker {
        async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let stop = CancellationToken::new();
            let cancel = stop.clone();
            let hub = Arc::new(Hub {
                next: std::sync::atomic::AtomicU64::new(1),
                subs: std::sync::Mutex::new(Vec::new()),
                levels: std::sync::Mutex::new(Vec::new()),
                frames: std::sync::Mutex::new(Vec::new()),
            });
            let accept_hub = Arc::clone(&hub);
            let task = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        accepted = listener.accept() => {
                            let Ok((socket, _)) = accepted else { break };
                            let hub = Arc::clone(&accept_hub);
                            tokio::spawn(async move {
                                serve_conn(socket, hub).await;
                            });
                        }
                    }
                }
            });
            Self { stop, task, addr, hub }
        }

        fn levels(&self) -> Vec<u8> {
            self.hub
                .levels
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .clone()
        }

        fn frames(&self) -> Vec<bool> {
            self.hub
                .frames
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .clone()
        }
    }

    impl Drop for StepBroker {
        fn drop(&mut self) {
            self.stop.cancel();
            self.task.abort();
        }
    }

    async fn serve_conn(socket: tokio::net::TcpStream, hub: Arc<Hub>) {
        use tokio::io::AsyncWriteExt;
        let (mut read, mut write) = socket.into_split();
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(32);
        let writer = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if write.write_all(&frame).await.is_err() || write.flush().await.is_err() {
                    break;
                }
            }
        });
        let conn = hub
            .next
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _ = read_conn(&mut read, &tx, &hub, conn).await;
        drop(tx);
        hub.forget(conn);
        let _ = writer.await;
    }

    async fn read_conn(
        read: &mut tokio::net::tcp::OwnedReadHalf,
        tx: &mpsc::Sender<Vec<u8>>,
        hub: &Hub,
        conn: u64,
    ) -> Result<(), ()> {
        let mut buf = Vec::new();
        let mut chunk = [0_u8; 2048];
        let first = next_packet(read, &mut buf, &mut chunk).await?;
        let level = parse_connect(&first).ok_or(())?;
        hub.note_level(level);
        tx.send(encode_connack(level)).await.map_err(|_| ())?;
        loop {
            let packet = next_packet(read, &mut buf, &mut chunk).await?;
            let kind = packet.first().copied().unwrap_or(0) & 0xF0;
            match kind {
                0x80 => {
                    let (pkid, filters) = parse_subscribe(level, &packet).ok_or(())?;
                    let mut codes = Vec::with_capacity(filters.len());
                    for (topic, qos) in filters {
                        let granted = if qos <= 1 { qos } else { 0x80 };
                        codes.push(granted);
                        if granted != 0x80 {
                            hub.insert(Sub {
                                conn,
                                topic,
                                level,
                                qos: granted,
                                pkid: std::sync::atomic::AtomicU16::new(1),
                                tx: tx.clone(),
                            });
                        }
                    }
                    tx.send(encode_suback(level, pkid, &codes))
                        .await
                        .map_err(|_| ())?;
                }
                0x30 => {
                    let (qos, pkid, payload) = parse_publish(level, &packet).ok_or(())?;
                    if qos == 1 {
                        tx.send(encode_puback(pkid)).await.map_err(|_| ())?;
                    }
                    if let Some((topic, envelope, framed)) = echo_envelope(&payload) {
                        hub.note_frame(framed);
                        hub.deliver(&topic, &envelope).await;
                    }
                }
                0xC0 => {
                    tx.send(vec![0xD0, 0x00]).await.map_err(|_| ())?;
                }
                0xE0 => return Ok(()),
                _ => {}
            }
        }
    }

    async fn next_packet(
        read: &mut tokio::net::tcp::OwnedReadHalf,
        buf: &mut Vec<u8>,
        chunk: &mut [u8],
    ) -> Result<Vec<u8>, ()> {
        use tokio::io::AsyncReadExt;
        loop {
            if let Some(packet) = take_packet(buf)? {
                return Ok(packet);
            }
            let read_n = read.read(chunk).await.map_err(|_| ())?;
            if read_n == 0 {
                return Err(());
            }
            buf.extend_from_slice(&chunk[..read_n]);
        }
    }

    fn take_packet(buf: &mut Vec<u8>) -> Result<Option<Vec<u8>>, ()> {
        match inspect(buf) {
            Inspect::More => Ok(None),
            Inspect::Bad => Err(()),
            Inspect::Ready(len) if buf.len() >= len => Ok(Some(buf.drain(..len).collect())),
            Inspect::Ready(_) => Ok(None),
        }
    }

    enum Inspect {
        More,
        Bad,
        Ready(usize),
    }

    fn inspect(buf: &[u8]) -> Inspect {
        if buf.is_empty() {
            return Inspect::More;
        }
        let mut value: usize = 0;
        let mut factor: usize = 1;
        for index in 1..5 {
            let Some(byte) = buf.get(index).copied() else {
                return Inspect::More;
            };
            value = value.saturating_add(usize::from(byte & 0x7f).saturating_mul(factor));
            if byte & 0x80 == 0 {
                if value > 65_536 {
                    return Inspect::Bad;
                }
                return Inspect::Ready(index.saturating_add(1).saturating_add(value));
            }
            factor = factor.saturating_mul(128);
        }
        Inspect::Bad
    }

    fn header_end(packet: &[u8]) -> Option<usize> {
        let mut offset = 1;
        for _ in 0..4 {
            let byte = packet.get(offset).copied()?;
            offset = offset.saturating_add(1);
            if byte & 0x80 == 0 {
                return Some(offset);
            }
        }
        None
    }

    fn read_varint(buf: &[u8], at: usize) -> Option<(usize, usize)> {
        let mut value: usize = 0;
        let mut factor: usize = 1;
        for step in 0..4 {
            let byte = buf.get(at.saturating_add(step)).copied()?;
            value = value.saturating_add(usize::from(byte & 0x7f).saturating_mul(factor));
            if byte & 0x80 == 0 {
                return Some((value, at.saturating_add(step).saturating_add(1)));
            }
            factor = factor.saturating_mul(128);
        }
        None
    }

    fn skip_props(buf: &[u8], at: usize) -> Option<usize> {
        let (len, next) = read_varint(buf, at)?;
        next.checked_add(len).filter(|end| *end <= buf.len())
    }

    fn mqtt_str(buf: &[u8], at: usize) -> Option<(String, usize)> {
        let hi = buf.get(at).copied()?;
        let lo = buf.get(at.saturating_add(1)).copied()?;
        let len = usize::from(u16::from_be_bytes([hi, lo]));
        let start = at.saturating_add(2);
        let end = start.saturating_add(len);
        let bytes = buf.get(start..end)?;
        let text = std::str::from_utf8(bytes).ok()?.to_owned();
        Some((text, end))
    }

    fn parse_connect(packet: &[u8]) -> Option<u8> {
        if packet.first().copied()? & 0xF0 != 0x10 {
            return None;
        }
        let mut at = header_end(packet)?;
        let (name, next) = mqtt_str(packet, at)?;
        if name != "MQTT" {
            return None;
        }
        at = next;
        let level = packet.get(at).copied()?;
        let flags = packet.get(at.saturating_add(1)).copied()?;
        if level != 4 && level != 5 {
            return None;
        }
        if flags & 0x01 != 0 || flags & 0b1111_1100 != 0 {
            return None;
        }
        at = at.saturating_add(4);
        if level == 5 {
            at = skip_props(packet, at)?;
        }
        let (_id, _) = mqtt_str(packet, at)?;
        Some(level)
    }

    fn parse_subscribe(level: u8, packet: &[u8]) -> Option<(u16, Vec<(String, u8)>)> {
        let mut at = header_end(packet)?;
        let hi = packet.get(at).copied()?;
        let lo = packet.get(at.saturating_add(1)).copied()?;
        let pkid = u16::from_be_bytes([hi, lo]);
        at = at.saturating_add(2);
        if level == 5 {
            at = skip_props(packet, at)?;
        }
        let mut filters = Vec::new();
        while at < packet.len() {
            let (topic, next) = mqtt_str(packet, at)?;
            let qos = packet.get(next).copied()?;
            at = next.saturating_add(1);
            filters.push((topic, qos));
        }
        Some((pkid, filters))
    }

    fn parse_publish(level: u8, packet: &[u8]) -> Option<(u8, u16, Vec<u8>)> {
        let qos = (packet.first().copied()? >> 1) & 0x03;
        let mut at = header_end(packet)?;
        let (_topic, next) = mqtt_str(packet, at)?;
        at = next;
        let mut pkid = 0;
        if qos > 0 {
            let hi = packet.get(at).copied()?;
            let lo = packet.get(at.saturating_add(1)).copied()?;
            pkid = u16::from_be_bytes([hi, lo]);
            at = at.saturating_add(2);
        }
        if level == 5 {
            at = skip_props(packet, at)?;
        }
        Some((qos, pkid, packet.get(at..)?.to_vec()))
    }

    fn encode_connack(level: u8) -> Vec<u8> {
        if level == 5 {
            vec![0x20, 0x03, 0x00, 0x00, 0x00]
        } else {
            vec![0x20, 0x02, 0x00, 0x00]
        }
    }

    fn encode_suback(level: u8, pkid: u16, codes: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&pkid.to_be_bytes());
        if level == 5 {
            body.push(0);
        }
        body.extend_from_slice(codes);
        finish(0x90, body)
    }

    fn encode_puback(pkid: u16) -> Vec<u8> {
        vec![0x40, 0x02, (pkid >> 8) as u8, pkid as u8]
    }

    fn encode_publish(level: u8, topic: &str, payload: &[u8], qos: u8, pkid: u16) -> Vec<u8> {
        let mut body = Vec::new();
        push_str(&mut body, topic);
        if qos > 0 {
            body.extend_from_slice(&pkid.to_be_bytes());
        }
        if level == 5 {
            body.push(0);
        }
        body.extend_from_slice(payload);
        let flags = if qos == 1 { 0x32 } else { 0x30 };
        finish(flags, body)
    }

    fn finish(kind: u8, body: Vec<u8>) -> Vec<u8> {
        let mut frame = vec![kind];
        push_rem(&mut frame, body.len());
        frame.extend(body);
        frame
    }

    fn push_rem(buf: &mut Vec<u8>, mut len: usize) {
        loop {
            let mut byte = (len & 0x7f) as u8;
            len >>= 7;
            if len > 0 {
                byte |= 0x80;
            }
            buf.push(byte);
            if len == 0 {
                break;
            }
        }
    }

    fn push_str(buf: &mut Vec<u8>, text: &str) {
        let len = u16::try_from(text.len()).unwrap_or(u16::MAX);
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&text.as_bytes()[..usize::from(len).min(text.len())]);
    }

    fn echo_envelope(payload: &[u8]) -> Option<(String, Vec<u8>, bool)> {
        let message = wire::decode_mqtt(payload).ok()?;
        if message.kind != Kind::Rpc {
            return None;
        }
        let (document, framed) = rpc_document(&message.payload)?;
        let value: Value = serde_json::from_slice(&document).ok()?;
        if value.get("method").and_then(Value::as_str) != Some("echo") {
            return None;
        }
        let reply_to = message.reply_to?;
        let id = value.get("id").cloned().unwrap_or(Value::Null);
        let params = value.get("params").cloned().unwrap_or(Value::Null);
        let result = serde_json::json!({"jsonrpc":"2.0","result":params,"id":id});
        let mut bytes = serde_json::to_vec(&result).ok()?;
        if framed {
            bytes = crate::wsu2::encode_document(&bytes).ok()?;
        }
        let meta = SessionMeta {
            id: "echo".to_owned(),
            push_to: reply_to.clone(),
        };
        let envelope =
            wire::encode_mqtt(&bytes, None, &message.correlation_id, Kind::Rpc, &meta).ok()?;
        Some((reply_to, envelope, framed))
    }

    /// One `WSU2` frame, or the raw document. A second frame is not a document.
    fn rpc_document(payload: &[u8]) -> Option<(Vec<u8>, bool)> {
        if payload.starts_with(b"WSU2") {
            match crate::wsu2::decode_frame(payload) {
                Ok(crate::wsu2::Frame::Document(document)) => Some((document, true)),
                _ => None,
            }
        } else {
            Some((payload.to_vec(), false))
        }
    }

    impl Hub {
        fn note_level(&self, level: u8) {
            self.levels
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(level);
        }

        fn note_frame(&self, framed: bool) {
            self.frames
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(framed);
        }

        fn insert(&self, sub: Sub) {
            let mut subs = self.subs.lock().unwrap_or_else(|poison| poison.into_inner());
            subs.push(sub);
        }

        fn forget(&self, conn: u64) {
            let mut subs = self.subs.lock().unwrap_or_else(|poison| poison.into_inner());
            subs.retain(|sub| sub.conn != conn);
        }

        async fn deliver(&self, topic: &str, payload: &[u8]) {
            let frames: Vec<(mpsc::Sender<Vec<u8>>, Vec<u8>)> = {
                let subs = self.subs.lock().unwrap_or_else(|poison| poison.into_inner());
                subs.iter()
                    .filter(|sub| sub.topic == topic)
                    .map(|sub| {
                        let pkid = if sub.qos > 0 {
                            next_pkid(&sub.pkid)
                        } else {
                            0
                        };
                        (
                            sub.tx.clone(),
                            encode_publish(sub.level, topic, payload, sub.qos, pkid),
                        )
                    })
                    .collect()
            };
            for (tx, frame) in frames {
                let _ = tx.send(frame).await;
            }
        }
    }

    fn next_pkid(cell: &std::sync::atomic::AtomicU16) -> u16 {
        loop {
            let id = cell.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    #[tokio::test]
    async fn mqtt5_echo_returns_two_own_payloads_beside_v311() {
        let broker = StepBroker::start().await;
        let outcome = tokio::time::timeout(Duration::from_secs(10), mqtt5_two(broker.addr)).await;
        assert!(outcome.is_ok(), "mqtt5 echo timed out");
        let (first, second) = outcome.unwrap().unwrap();
        assert_eq!(first, serde_json::json!(["mqtt5-a"]));
        assert_eq!(second, serde_json::json!(["mqtt5-b"]));
        assert_ne!(first, second);

        let client = MqttClientTransport::connect_with_config(MqttConfig::for_address(broker.addr))
            .await
            .unwrap();
        let request = Bytes::from_static(
            br#"{"jsonrpc":"2.0","method":"echo","params":["mqtt311-a"],"id":3}"#,
        );
        let got = client.send(request).await.unwrap().unwrap();
        let value: Value = serde_json::from_slice(&got).unwrap();
        assert_eq!(value["result"], serde_json::json!(["mqtt311-a"]));
        assert_ne!(value["result"], serde_json::json!(["mqtt5-a"]));
        client.close().await.unwrap();
    }

    async fn mqtt5_two(addr: std::net::SocketAddr) -> Result<(Value, Value), TransportError> {
        use tokio::io::AsyncWriteExt;
        let mut socket = tokio::net::TcpStream::connect(addr)
            .await
            .map_err(|_| TransportError::new("MQTT connect failed"))?;
        let frame = encode_connect_frame(
            MqttConnectVersion::V5 {
                session_expiry_secs: 0,
            },
            "mqtt5-echo",
            15,
        )?;
        let marker = [0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02];
        if !frame.windows(marker.len()).any(|window| window == marker) {
            return Err(TransportError::new("MQTT connect frame is rejected"));
        }
        socket
            .write_all(&frame)
            .await
            .map_err(|_| TransportError::new("MQTT connect failed"))?;
        let mut buf = Vec::new();
        let mut chunk = [0_u8; 2048];
        let connack = read_client(&mut socket, &mut buf, &mut chunk).await?;
        let at = header_end(&connack).ok_or_else(|| TransportError::new("MQTT connack is rejected"))?;
        if connack.get(at.saturating_add(1)).copied() != Some(0) {
            return Err(TransportError::new("MQTT connack is rejected"));
        }
        let reply = "json-rpc/replies/mqtt5";
        socket
            .write_all(&encode_subscribe_v5(1, reply))
            .await
            .map_err(|_| TransportError::new("MQTT subscribe failed"))?;
        let suback = read_client(&mut socket, &mut buf, &mut chunk).await?;
        if suback.first().copied() != Some(0x90) || suback.last().copied() == Some(0x80) {
            return Err(TransportError::new("MQTT subscribe failed"));
        }
        let first = mqtt5_echo(&mut socket, &mut buf, &mut chunk, reply, MQTT5_A, "a").await?;
        let second = mqtt5_echo(&mut socket, &mut buf, &mut chunk, reply, MQTT5_B, "b").await?;
        Ok((first, second))
    }

    const MQTT5_A: &str = r#"{"jsonrpc":"2.0","method":"echo","params":["mqtt5-a"],"id":1}"#;
    const MQTT5_B: &str = r#"{"jsonrpc":"2.0","method":"echo","params":["mqtt5-b"],"id":2}"#;

    async fn mqtt5_echo(
        socket: &mut tokio::net::TcpStream,
        buf: &mut Vec<u8>,
        chunk: &mut [u8],
        reply: &str,
        document: &str,
        correlation: &str,
    ) -> Result<Value, TransportError> {
        use tokio::io::AsyncWriteExt;
        let meta = SessionMeta {
            id: "mqtt5-echo".to_owned(),
            push_to: reply.to_owned(),
        };
        let envelope = wire::encode_mqtt(
            document.as_bytes(),
            Some(reply),
            correlation,
            Kind::Rpc,
            &meta,
        )?;
        socket
            .write_all(&encode_publish(5, "json-rpc/requests", &envelope, 0, 0))
            .await
            .map_err(|_| TransportError::new("MQTT publish failed"))?;
        loop {
            let packet = read_client(socket, buf, chunk).await?;
            if packet.first().copied().unwrap_or(0) & 0xF0 != 0x30 {
                continue;
            }
            let (_qos, _pkid, payload) = parse_publish(5, &packet)
                .ok_or_else(|| TransportError::new("MQTT publish is rejected"))?;
            let message = wire::decode_mqtt(&payload)?;
            let value: Value = serde_json::from_slice(&message.payload)
                .map_err(|_| TransportError::new("echo frame rejected"))?;
            return Ok(value["result"].clone());
        }
    }

    fn encode_subscribe_v5(pkid: u16, topic: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&pkid.to_be_bytes());
        body.push(0);
        push_str(&mut body, topic);
        body.push(0);
        finish(0x82, body)
    }

    async fn read_client(
        socket: &mut tokio::net::TcpStream,
        buf: &mut Vec<u8>,
        chunk: &mut [u8],
    ) -> Result<Vec<u8>, TransportError> {
        use tokio::io::AsyncReadExt;
        loop {
            match take_packet(buf) {
                Ok(Some(packet)) => return Ok(packet),
                Ok(None) => {}
                Err(()) => return Err(TransportError::new("MQTT packet is rejected")),
            }
            let read_n = socket
                .read(chunk)
                .await
                .map_err(|_| TransportError::new("MQTT read failed"))?;
            if read_n == 0 {
                return Err(TransportError::new("MQTT read failed"));
            }
            buf.extend_from_slice(&chunk[..read_n]);
        }
    }

    #[tokio::test]
    async fn typical_mqtt_and_ws_mqtt_return_own_payloads_at_level_5() {
        let broker = StepBroker::start().await;
        let outcome = tokio::time::timeout(
            Duration::from_secs(15),
            typical_level_5(broker.addr),
        )
        .await;
        assert!(outcome.is_ok(), "typical mqtt5 echo timed out");
        outcome.unwrap().unwrap();
        assert_eq!(broker.levels(), vec![5, 5, 4, 4]);
        assert_eq!(
            broker.frames(),
            vec![false, false, true, true, false, true]
        );
    }

    async fn typical_level_5(addr: std::net::SocketAddr) -> Result<(), TransportError> {
        let mut config = MqttConfig::for_address(addr);
        config.operation_timeout = Duration::from_secs(3);
        let plain = MqttClientTransport::connect_v5_with_config(config.clone()).await?;
        let cli_a = own_result(
            &plain,
            r#"{"jsonrpc":"2.0","method":"echo","params":["cli5-a"],"id":1}"#,
        )
        .await?;
        let cli_b = own_result(
            &plain,
            r#"{"jsonrpc":"2.0","method":"echo","params":["cli5-b"],"id":2}"#,
        )
        .await?;
        plain.close().await?;

        let socket = WebSocketMqttClientTransport::connect_v5_with_config(config.clone()).await?;
        let ws_a = own_result(
            &socket,
            r#"{"jsonrpc":"2.0","method":"echo","params":["ws5-a"],"id":3}"#,
        )
        .await?;
        let ws_b = own_result(
            &socket,
            r#"{"jsonrpc":"2.0","method":"echo","params":["ws5-b"],"id":4}"#,
        )
        .await?;
        socket.close().await?;

        let explicit = MqttClientTransport::connect_with_config(config.clone()).await?;
        let old = own_result(
            &explicit,
            r#"{"jsonrpc":"2.0","method":"echo","params":["cli311"],"id":5}"#,
        )
        .await?;
        explicit.close().await?;

        let explicit_ws = WebSocketMqttClientTransport::connect_with_config(config).await?;
        let old_ws = own_result(
            &explicit_ws,
            r#"{"jsonrpc":"2.0","method":"echo","params":["ws311"],"id":6}"#,
        )
        .await?;
        explicit_ws.close().await?;

        let got = [cli_a, cli_b, ws_a, ws_b, old, old_ws];
        let expect = [
            serde_json::json!(["cli5-a"]),
            serde_json::json!(["cli5-b"]),
            serde_json::json!(["ws5-a"]),
            serde_json::json!(["ws5-b"]),
            serde_json::json!(["cli311"]),
            serde_json::json!(["ws311"]),
        ];
        assert_eq!(got, expect);
        Ok(())
    }

    async fn own_result(
        client: &impl RpcClientTransport,
        document: &'static str,
    ) -> Result<Value, TransportError> {
        let got = client
            .send(Bytes::from_static(document.as_bytes()))
            .await?
            .ok_or_else(|| TransportError::new("echo frame rejected"))?;
        let value: Value = serde_json::from_slice(&got)
            .map_err(|_| TransportError::new("echo frame rejected"))?;
        Ok(value["result"].clone())
    }
}
