//! MQTT 3.1.1 client. QoS 1, not retained. `ws-mqtt` puts one `WSU2` frame in `payload`.
//! [`encode_connect_frame`] writes the CONNECT the caller named, including an
//! MQTT 5 will on [`MqttConnectVersion::V5Will`]. [`encode_auth_frame`] writes
//! one AUTH frame. Neither function opens a socket.

use std::{collections::BTreeMap, net::SocketAddr, sync::Arc, time::Duration};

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

/// MQTT 3.1.1 JSON-RPC client.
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
        Self::connect_kind(config, false).await
    }

    async fn connect_kind(config: MqttConfig, websocket: bool) -> Result<Self, TransportError> {
        #[cfg(not(feature = "mqtt"))]
        {
            let _ = (config, websocket);
            return Err(TransportError::new(crate::MQTT_NOT_LINKED));
        }
        #[cfg(feature = "mqtt")]
        {
            validate(&config)?;
            let engine = Engine::new(config.clone(), websocket);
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
            inner: MqttClientTransport::connect_kind(config, true).await?,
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

/// Caller-held rows of one `u32` session expiry.
///
/// The value owns the rows. Replacing or dropping it forgets them. There is
/// no process-wide store, file, or socket. [`Self::store`] keeps
/// `session_expiry_secs` for [`MqttConnectVersion::V5CleanStart0`] and forgets
/// the key for [`MqttConnectVersion::V5`]. [`Self::lookup`] does not remove a
/// row. A stored `0` stays `Some(0)`.
#[derive(Clone, Debug)]
pub struct MqttSessionTable {
    rows: BTreeMap<String, u32>,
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
                self.rows.insert(key.to_owned(), session_expiry_secs);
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

    /// Read the stored expiry. The row stays.
    pub fn lookup(&self, key: &str) -> Option<u32> {
        self.rows.get(key).copied()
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
/// `0x00`, `0x18`, and `0x19` are returned as `Ok`. A frame with remaining
/// length zero is rejected. The function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `MQTT AUTH is empty` when the buffer is empty, the
/// remaining length is zero, or the property length is zero. `MQTT AUTH frame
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

#[cfg(feature = "mqtt")]
struct Engine {
    config: MqttConfig,
    websocket: bool,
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
    fn new(config: MqttConfig, websocket: bool) -> Arc<Self> {
        Arc::new(Self {
            config,
            websocket,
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
        let (commands, stop, task) = spawn_io(
            &self.config,
            &client_id,
            &reply_to,
            Arc::clone(&self.router),
            self.websocket,
            heartbeat_stop.clone(),
        )
        .await?;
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
            decode_auth_frame(&[0xf0, 0x00]).unwrap_err().to_string(),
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
}
