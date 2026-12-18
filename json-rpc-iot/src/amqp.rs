//! AMQP 0-9-1 client. The body is the document or one `WSU2` frame.
//! `connect_v1_with_config` writes header `AMQP` 0 1 0 0.
//! A peer header `AMQP` 0 0 9 1 or `AMQP` 3 1 0 0 continues on this 0-9-1 client.
//! A read that ends before eight bytes continues on this 0-9-1 client.
//! `connect_with_config` stays 0-9-1.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use bytes::Bytes;
use json_rpc_transport::{
    CancellationToken, ClientTransportFuture, ControlFuture, ExchangeFuture, MessageFlow,
    RpcClientTransport, SessionObserver, TransportError,
};
use tokio::sync::{RwLock, mpsc};

use crate::id::new_id;
use crate::limit::{bounded, nonzero};
use crate::route::Router;
use crate::wire::{self, Kind, SessionMeta};

const DEFAULT_URL: &str = "amqp://guest:guest@127.0.0.1:5672/%2f";

/// Broker settings for [`AmqpClientTransport`] and [`WebSocketAmqpClientTransport`].
#[derive(Clone, PartialEq, Eq)]
pub struct AmqpConfig {
    /// `amqp://` or `amqps://`. Printed as `<redacted>`.
    pub broker_url: String,
    /// Request queue on the default exchange. The default is `json-rpc.requests`.
    pub request_queue: String,
    /// Limit for connect, consume, publish confirmation, and close.
    pub operation_timeout: Duration,
    /// Metadata heartbeat interval.
    pub heartbeat_interval: Duration,
    /// `basic_qos` prefetch. The default is 64.
    pub prefetch: u16,
}

impl Default for AmqpConfig {
    fn default() -> Self {
        Self {
            broker_url: DEFAULT_URL.to_owned(),
            request_queue: "json-rpc.requests".to_owned(),
            operation_timeout: Duration::from_secs(10),
            heartbeat_interval: Duration::from_secs(10),
            prefetch: 64,
        }
    }
}

impl AmqpConfig {
    /// `amqp://` URL for a broker address.
    pub fn for_address(address: SocketAddr) -> Self {
        Self {
            broker_url: format!("amqp://{address}/%2f"),
            ..Self::default()
        }
    }
}

impl std::fmt::Debug for AmqpConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AmqpConfig")
            .field("broker_url", &"<redacted>")
            .field("request_queue", &self.request_queue)
            .field("operation_timeout", &self.operation_timeout)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("prefetch", &self.prefetch)
            .finish_non_exhaustive()
    }
}

/// AMQP 0-9-1 JSON-RPC client.
///
/// [`Self::connect`] and [`Self::connect_with_config`] speak AMQP 0-9-1.
/// [`Self::connect_v1`] and [`Self::connect_v1_with_config`] write header
/// `AMQP` 0 1 0 0. A peer header `AMQP` 0 0 9 1 or `AMQP` 3 1 0 0 continues as 0-9-1.
/// A read that ends before eight bytes continues as 0-9-1.
pub struct AmqpClientTransport {
    config: AmqpConfig,
    #[cfg(feature = "amqp")]
    engine: Option<Arc<Engine>>,
    #[cfg(feature = "amqp1")]
    amqp1: Option<crate::amqp1::Link>,
}

/// One `WSU2` frame as the AMQP body.
///
/// [`Self::connect_v1_with_config`] writes header `AMQP` 0 1 0 0.
/// A peer header `AMQP` 0 0 9 1 or `AMQP` 3 1 0 0 continues as 0-9-1.
/// A read that ends before eight bytes continues as 0-9-1.
/// [`Self::connect_with_config`] stays AMQP 0-9-1.
pub struct WebSocketAmqpClientTransport {
    inner: AmqpClientTransport,
}

impl AmqpClientTransport {
    /// Connect to `address` with the default queue and timeouts.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when the crate is built without feature `amqp`
    /// ([`crate::AMQP_NOT_LINKED`]), when the derived URL or queue is
    /// rejected, or when connect, consume, or metadata `open` fails inside
    /// the operation timeout.
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with_config(AmqpConfig::for_address(address)).await
    }

    /// Connect, consume the exclusive reply queue, and send metadata `open`.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when feature `amqp` is off
    /// ([`crate::AMQP_NOT_LINKED`]), when the URL is outside `amqp://` and
    /// `amqps://`, when the request queue is empty or starts with `amq.`,
    /// when prefetch is zero, when either timeout is zero, or when connect,
    /// consume, or metadata `open` fails inside the operation timeout.
    pub async fn connect_with_config(config: AmqpConfig) -> Result<Self, TransportError> {
        Self::connect_kind(config, false).await
    }

    /// Connect at AMQP 1.0 and write header `AMQP` 0 1 0 0.
    ///
    /// # Errors
    ///
    /// [`TransportError`] when feature `amqp1` is off
    /// ([`crate::AMQP1_NOT_LINKED`]), or the same URL and timeout failures as
    /// [`Self::connect_with_config`]. The first header is `AMQP` 0 1 0 0.
    /// A peer header `AMQP` 0 0 9 1 or `AMQP` 3 1 0 0 continues as 0-9-1.
    /// A read that ends before eight bytes continues as 0-9-1.
    /// [`Self::connect_with_config`] stays AMQP 0-9-1.
    pub async fn connect_v1(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_v1_with_config(AmqpConfig::for_address(address)).await
    }

    /// Connect at AMQP 1.0 with an explicit [`AmqpConfig`].
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`Self::connect_v1`].
    /// The first protocol header is `AMQP` 0 1 0 0. A peer header
    /// `AMQP` 0 0 9 1 or `AMQP` 3 1 0 0 continues as [`Self::connect_with_config`].
    /// A read that ends before eight bytes continues the same way.
    /// [`Self::connect_with_config`] stays AMQP 0-9-1.
    pub async fn connect_v1_with_config(config: AmqpConfig) -> Result<Self, TransportError> {
        Self::connect_v1_kind(config, false).await
    }

    async fn connect_v1_kind(config: AmqpConfig, websocket: bool) -> Result<Self, TransportError> {
        #[cfg(not(feature = "amqp1"))]
        {
            let _ = (config, websocket);
            return Err(TransportError::new(crate::AMQP1_NOT_LINKED));
        }
        #[cfg(feature = "amqp1")]
        {
            validate(&config)?;
            match crate::amqp1::Link::connect(&config, websocket).await {
                Ok(link) => Ok(Self {
                    config,
                    #[cfg(feature = "amqp")]
                    engine: None,
                    amqp1: Some(link),
                }),
                Err(error) if error.to_string() == "AMQP protocol is 0-9-1" => {
                    Self::connect_kind(config, websocket).await
                }
                Err(error) => Err(error),
            }
        }
    }

    async fn connect_kind(config: AmqpConfig, websocket: bool) -> Result<Self, TransportError> {
        #[cfg(not(feature = "amqp"))]
        {
            let _ = (config, websocket);
            return Err(TransportError::new(crate::AMQP_NOT_LINKED));
        }
        #[cfg(feature = "amqp")]
        {
            validate(&config)?;
            let engine = Engine::new(config.clone(), websocket);
            engine.start().await?;
            Ok(Self {
                config,
                engine: Some(engine),
                #[cfg(feature = "amqp1")]
                amqp1: None,
            })
        }
    }

    /// Unsolicited bytes. After the push queue overflows, this returns close.
    ///
    /// # Errors
    ///
    /// [`TransportError`] with [`crate::AMQP_NOT_LINKED`] when feature `amqp`
    /// is off, `push closed` after the queue overflows or the session ends,
    /// or `broker connection lost` when the session is already gone.
    pub async fn receive_push(&self) -> Result<Bytes, TransportError> {
        #[cfg(not(feature = "amqp"))]
        {
            let _ = self;
            return Err(TransportError::new(crate::AMQP_NOT_LINKED));
        }
        #[cfg(feature = "amqp")]
        {
            self.engine()?.router.receive_push().await
        }
    }

    /// New exclusive reply queue. In-flight exchanges end. Requests are not replayed.
    ///
    /// # Errors
    ///
    /// [`TransportError`] with [`crate::AMQP_NOT_LINKED`] when feature `amqp`
    /// is off, or the connect and consume failures of
    /// [`Self::connect_with_config`].
    pub async fn reconnect(&self) -> Result<(), TransportError> {
        #[cfg(feature = "amqp1")]
        if let Some(link) = &self.amqp1 {
            return link.reconnect().await;
        }
        #[cfg(not(feature = "amqp"))]
        {
            let _ = self;
            return Err(TransportError::new(crate::AMQP_NOT_LINKED));
        }
        #[cfg(feature = "amqp")]
        {
            self.engine()?.start().await
        }
    }

    /// Metadata `close`, then the AMQP connection close.
    ///
    /// # Errors
    ///
    /// [`TransportError`] with [`crate::AMQP_NOT_LINKED`] when feature `amqp`
    /// is off, or when metadata `close` exceeds the operation timeout. A
    /// second close of a finished session returns `Ok(())`.
    pub async fn close(&self) -> Result<(), TransportError> {
        #[cfg(feature = "amqp1")]
        if let Some(link) = &self.amqp1 {
            return link.close().await;
        }
        #[cfg(not(feature = "amqp"))]
        {
            let _ = self;
            return Err(TransportError::new(crate::AMQP_NOT_LINKED));
        }
        #[cfg(feature = "amqp")]
        {
            self.engine()?.close().await
        }
    }

    #[cfg(feature = "amqp")]
    fn engine(&self) -> Result<&Arc<Engine>, TransportError> {
        self.engine
            .as_ref()
            .ok_or_else(|| TransportError::new("broker connection lost"))
    }

    #[cfg(test)]
    fn preview(config: AmqpConfig) -> Self {
        Self {
            config,
            #[cfg(feature = "amqp")]
            engine: None,
            #[cfg(feature = "amqp1")]
            amqp1: None,
        }
    }
}

impl WebSocketAmqpClientTransport {
    /// Connect a `ws-amqp` client.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`AmqpClientTransport::connect`].
    pub async fn connect(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with_config(AmqpConfig::for_address(address)).await
    }

    /// Connect a `ws-amqp` client.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as
    /// [`AmqpClientTransport::connect_with_config`]. The AMQP body is one
    /// `WSU2` frame after connect succeeds.
    pub async fn connect_with_config(config: AmqpConfig) -> Result<Self, TransportError> {
        Ok(Self {
            inner: AmqpClientTransport::connect_kind(config, true).await?,
        })
    }

    /// Connect a `ws-amqp` client at AMQP 1.0.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`AmqpClientTransport::connect_v1`].
    /// The body is one `WSU2` frame. The first protocol header is `AMQP` 0 1 0 0.
    /// A peer header `AMQP` 0 0 9 1 or `AMQP` 3 1 0 0 keeps that one frame on AMQP 0-9-1.
    /// A read that ends before eight bytes keeps that one frame on AMQP 0-9-1.
    pub async fn connect_v1(address: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_v1_with_config(AmqpConfig::for_address(address)).await
    }

    /// Connect a `ws-amqp` client at AMQP 1.0 with an explicit [`AmqpConfig`].
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as
    /// [`AmqpClientTransport::connect_v1_with_config`]. The body is one
    /// `WSU2` frame. A peer header `AMQP` 0 0 9 1 or `AMQP` 3 1 0 0 keeps that one frame on
    /// AMQP 0-9-1. A read that ends before eight bytes keeps that one frame on AMQP 0-9-1.
    /// [`Self::connect_with_config`] stays AMQP 0-9-1.
    pub async fn connect_v1_with_config(config: AmqpConfig) -> Result<Self, TransportError> {
        Ok(Self {
            inner: AmqpClientTransport::connect_v1_kind(config, true).await?,
        })
    }

    /// Decoded text or binary push payload.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as
    /// [`AmqpClientTransport::receive_push`].
    pub async fn receive_push(&self) -> Result<Bytes, TransportError> {
        self.inner.receive_push().await
    }

    /// New exclusive reply queue. In-flight exchanges end.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`AmqpClientTransport::reconnect`].
    pub async fn reconnect(&self) -> Result<(), TransportError> {
        self.inner.reconnect().await
    }

    /// Metadata `close`, then the AMQP connection close.
    ///
    /// # Errors
    ///
    /// The same [`TransportError`] values as [`AmqpClientTransport::close`].
    pub async fn close(&self) -> Result<(), TransportError> {
        self.inner.close().await
    }
}

impl std::fmt::Debug for AmqpClientTransport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AmqpClientTransport")
            .field("broker_url", &"<redacted>")
            .field("request_queue", &self.config.request_queue)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for WebSocketAmqpClientTransport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WebSocketAmqpClientTransport")
            .field("broker_url", &"<redacted>")
            .field("request_queue", &self.inner.config.request_queue)
            .finish_non_exhaustive()
    }
}

impl RpcClientTransport for AmqpClientTransport {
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
        Box::pin(async move { AmqpClientTransport::reconnect(self).await })
    }

    fn close<'a>(&'a self) -> ControlFuture<'a> {
        Box::pin(async move { AmqpClientTransport::close(self).await })
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        #[cfg(feature = "amqp")]
        if let Ok(engine) = self.engine() {
            engine.router.set_observer(observer);
        }
        #[cfg(not(feature = "amqp"))]
        {
            let _ = observer;
        }
    }
}

impl RpcClientTransport for WebSocketAmqpClientTransport {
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

impl AmqpClientTransport {
    // `rpc.negotiate` calls `send` and reads one terminal document.
    // `request.cancel` has no id, so it stays a notification.
    async fn send_document(&self, message: Bytes) -> Result<Option<Bytes>, TransportError> {
        if !wire::expects_response(&message) {
            self.publish_user(message).await?;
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

    async fn publish_user(&self, message: Bytes) -> Result<(), TransportError> {
        #[cfg(feature = "amqp1")]
        if let Some(link) = &self.amqp1 {
            return link.write_only(&message).await;
        }
        #[cfg(not(feature = "amqp"))]
        {
            let _ = (self, message);
            return Err(TransportError::new(crate::AMQP_NOT_LINKED));
        }
        #[cfg(feature = "amqp")]
        {
            self.engine()?.publish_notification(message).await
        }
    }

    async fn exchange(
        &self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> Result<mpsc::Receiver<Result<Bytes, TransportError>>, TransportError> {
        #[cfg(feature = "amqp1")]
        if let Some(link) = &self.amqp1 {
            let _ = (cancel, buffer);
            return link.exchange(&message).await;
        }
        #[cfg(not(feature = "amqp"))]
        {
            let _ = (self, message, cancel, buffer);
            return Err(TransportError::new(crate::AMQP_NOT_LINKED));
        }
        #[cfg(feature = "amqp")]
        {
            self.engine()?.open_exchange(message, cancel, buffer).await
        }
    }
}

pub(crate) fn validate(config: &AmqpConfig) -> Result<(), TransportError> {
    nonzero(
        config.operation_timeout,
        "broker operation timeout must be nonzero",
    )?;
    nonzero(
        config.heartbeat_interval,
        "broker heartbeat interval must be nonzero",
    )?;
    if config.request_queue.is_empty() || config.request_queue.starts_with("amq.") {
        return Err(TransportError::new("invalid AMQP RPC queue"));
    }
    if config.prefetch == 0 {
        return Err(TransportError::new("invalid AMQP prefetch"));
    }
    if config.broker_url.trim().is_empty() {
        return Err(TransportError::new("AMQP URL is empty"));
    }
    let url = resolved_url(config);
    if !(url.starts_with("amqp://") || url.starts_with("amqps://")) {
        return Err(TransportError::new("AMQP URL must use amqp:// or amqps://"));
    }
    Ok(())
}

pub(crate) fn resolved_url(config: &AmqpConfig) -> String {
    config.broker_url.clone()
}

#[cfg(feature = "amqp")]
async fn settle_timed_out_io_loop() {
    // lapin 4.13 names its IO thread `lapin-io-loop` and sleeps 25ms on this
    // runtime until the attempt is Closing, Closed, or Error. Dropping the
    // timed-out connect leaves that sleep registered. Stay here for several
    // polls so the thread returns before the runtime ends.
    for _ in 0..8 {
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[cfg(feature = "amqp")]
struct Engine {
    config: AmqpConfig,
    websocket: bool,
    router: Arc<Router>,
    state: RwLock<Option<Live>>,
}

#[cfg(feature = "amqp")]
struct Live {
    meta: SessionMeta,
    reply_to: String,
    channel: lapin::Channel,
    connection: lapin::Connection,
    reader_stop: CancellationToken,
    reader: tokio::task::JoinHandle<()>,
    heartbeat_stop: CancellationToken,
    heartbeat: tokio::task::JoinHandle<()>,
}

#[cfg(feature = "amqp")]
impl Engine {
    fn new(config: AmqpConfig, websocket: bool) -> Arc<Self> {
        Arc::new(Self {
            config,
            websocket,
            router: Router::new(),
            state: RwLock::new(None),
        })
    }

    async fn start(self: &Arc<Self>) -> Result<(), TransportError> {
        validate(&self.config)?;
        let old = self.state.write().await.take();
        if let Some(old) = old {
            let _ = self.publish_kind(&old, Kind::Close).await;
            self.finish_live(old).await;
        }
        self.router.fail_all().await;
        self.router.reopen_push().await;
        let url = resolved_url(&self.config);
        if url.starts_with("amqps://") {
            crate::tls::install_ring();
        }
        let opened = match bounded(
            self.config.operation_timeout,
            open_broker(&self.config, &url),
        )
        .await
        {
            Ok(opened) => opened,
            Err(error) if error.to_string() == "broker operation timed out" => {
                settle_timed_out_io_loop().await;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let meta = SessionMeta {
            id: opened.client_id,
            push_to: opened.reply_to.clone(),
        };
        let heartbeat_stop = CancellationToken::new();
        let reader_stop = CancellationToken::new();
        let reader = spawn_reader(
            opened.consumer,
            Arc::clone(&self.router),
            self.websocket,
            self.config.operation_timeout,
            reader_stop.clone(),
            heartbeat_stop.clone(),
        );
        let live = Live {
            meta,
            reply_to: opened.reply_to,
            channel: opened.channel,
            connection: opened.connection,
            reader_stop,
            reader,
            heartbeat_stop: heartbeat_stop.clone(),
            heartbeat: tokio::spawn(async {}),
        };
        if let Err(error) = self.publish_kind(&live, Kind::Open).await {
            self.finish_live(live).await;
            return Err(error);
        }
        let beat_channel = live.channel.clone();
        let beat_queue = self.config.request_queue.clone();
        let beat_meta = live.meta.clone();
        let beat_timeout = self.config.operation_timeout;
        let beat_every = self.config.heartbeat_interval;
        let websocket = self.websocket;
        let heartbeat = tokio::spawn(async move {
            let mut interval = tokio::time::interval(beat_every);
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = heartbeat_stop.cancelled() => break,
                    _ = interval.tick() => {}
                }
                if bounded(
                    beat_timeout,
                    publish_kind_on(
                        &beat_channel,
                        &beat_queue,
                        &beat_meta,
                        Kind::Heartbeat,
                        websocket,
                    ),
                )
                .await
                .is_err()
                {
                    break;
                }
            }
        });
        *self.state.write().await = Some(Live { heartbeat, ..live });
        Ok(())
    }

    async fn close(&self) -> Result<(), TransportError> {
        let Some(live) = self.state.write().await.take() else {
            return Ok(());
        };
        let published = self.publish_kind(&live, Kind::Close).await;
        self.finish_live(live).await;
        published
    }

    async fn finish_live(&self, live: Live) {
        live.heartbeat_stop.cancel();
        live.heartbeat.abort();
        live.reader_stop.cancel();
        live.reader.abort();
        let timeout = self.config.operation_timeout;
        let connection = live.connection;
        let _ = bounded(timeout, async move {
            if connection.status().connected() {
                connection
                    .close(200, "RPC shutdown".into())
                    .await
                    .map_err(|_| TransportError::new("AMQP close failed"))?;
            }
            Ok(())
        })
        .await;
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
        let state = self.state.read().await;
        let live = state
            .as_ref()
            .ok_or_else(|| TransportError::new("broker connection lost"))?;
        let correlation = correlation.unwrap_or_default();
        let reply_to = if correlation.is_empty() {
            None
        } else {
            Some(live.reply_to.clone())
        };
        let publication = wire::amqp_publication(
            document,
            Kind::Rpc,
            &correlation,
            reply_to,
            self.websocket,
            &live.meta,
        )?;
        let channel = live.channel.clone();
        let queue = self.config.request_queue.clone();
        let timeout = self.config.operation_timeout;
        drop(state);
        bounded(timeout, publish_publication(&channel, &queue, publication)).await
    }

    async fn publish_kind(&self, live: &Live, kind: Kind) -> Result<(), TransportError> {
        let channel = live.channel.clone();
        let queue = self.config.request_queue.clone();
        let meta = live.meta.clone();
        let timeout = self.config.operation_timeout;
        let websocket = self.websocket;
        bounded(
            timeout,
            publish_kind_on(&channel, &queue, &meta, kind, websocket),
        )
        .await
    }
}

#[cfg(feature = "amqp")]
impl Drop for Engine {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.try_write()
            && let Some(live) = state.take()
        {
            live.heartbeat_stop.cancel();
            live.heartbeat.abort();
            live.reader_stop.cancel();
            live.reader.abort();
        }
    }
}

#[cfg(feature = "amqp")]
struct Opened {
    client_id: String,
    reply_to: String,
    channel: lapin::Channel,
    connection: lapin::Connection,
    consumer: lapin::Consumer,
}

#[cfg(feature = "amqp")]
async fn open_broker(config: &AmqpConfig, url: &str) -> Result<Opened, TransportError> {
    use lapin::{
        Connection, ConnectionProperties,
        options::{
            BasicConsumeOptions, BasicQosOptions, ConfirmSelectOptions, QueueDeclareOptions,
        },
        types::FieldTable,
    };

    let connection = Connection::connect(url, ConnectionProperties::default())
        .await
        .map_err(|_| TransportError::new("AMQP broker connection failed"))?;
    let channel = connection
        .create_channel()
        .await
        .map_err(|_| TransportError::new("AMQP channel creation failed"))?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .map_err(|_| TransportError::new("AMQP confirm setup failed"))?;
    channel
        .basic_qos(config.prefetch, BasicQosOptions::default())
        .await
        .map_err(|_| TransportError::new("AMQP QoS setup failed"))?;
    channel
        .queue_declare(
            config.request_queue.clone().into(),
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: false,
                auto_delete: false,
                nowait: false,
            },
            FieldTable::default(),
        )
        .await
        .map_err(|_| TransportError::new("AMQP request queue declaration failed"))?;
    let reply = channel
        .queue_declare(
            "".into(),
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: true,
                auto_delete: true,
                nowait: false,
            },
            FieldTable::default(),
        )
        .await
        .map_err(|_| TransportError::new("AMQP reply queue declaration failed"))?;
    let reply_to = reply.name().to_string();
    let client_id = new_id()?;
    let consumer = channel
        .basic_consume(
            reply_to.clone().into(),
            format!("rpc-{client_id}").into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await
        .map_err(|_| TransportError::new("AMQP consume failed"))?;
    Ok(Opened {
        client_id,
        reply_to,
        channel,
        connection,
        consumer,
    })
}

#[cfg(feature = "amqp")]
fn spawn_reader(
    mut consumer: lapin::Consumer,
    router: Arc<Router>,
    websocket: bool,
    timeout: Duration,
    stop: CancellationToken,
    heartbeat_stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    use futures_util::StreamExt;
    use lapin::options::BasicAckOptions;

    tokio::spawn(async move {
        loop {
            let delivery = tokio::select! {
                _ = stop.cancelled() => break,
                delivery = consumer.next() => delivery,
            };
            let Some(delivery) = delivery else { break };
            let Ok(delivery) = delivery else { break };
            if !router.ingress_open() {
                let _ = ack_delivery(delivery.acker.ack(BasicAckOptions::default()), timeout).await;
                break;
            }
            let kind = kind_from_headers(delivery.properties.headers().as_ref());
            let correlation = delivery
                .properties
                .correlation_id()
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default();
            let stop_reader = route_delivery(
                &router,
                websocket,
                &heartbeat_stop,
                kind,
                &correlation,
                &delivery.data,
            )
            .await;
            let _ = ack_delivery(delivery.acker.ack(BasicAckOptions::default()), timeout).await;
            if stop_reader {
                break;
            }
        }
    })
}

#[cfg(feature = "amqp")]
async fn route_delivery(
    router: &Arc<Router>,
    websocket: bool,
    heartbeat_stop: &CancellationToken,
    kind: Kind,
    correlation: &str,
    data: &[u8],
) -> bool {
    match wire::application_body(data, websocket) {
        wire::AppBody::Drop | wire::AppBody::Ignore => false,
        wire::AppBody::Close => {
            stop_ingress(router, heartbeat_stop).await;
            true
        }
        wire::AppBody::Bytes(body) => match kind {
            Kind::Close => {
                stop_ingress(router, heartbeat_stop).await;
                true
            }
            Kind::Open | Kind::Heartbeat => false,
            Kind::Push => {
                router.observe_notification(&body).await;
                router.push(body).await == crate::route::PushOffer::Closed
            }
            Kind::Rpc => {
                if !correlation.is_empty() {
                    let terminal = wire::is_terminal(&body);
                    router.deliver(correlation, body, terminal).await;
                }
                false
            }
        },
    }
}

#[cfg(feature = "amqp")]
async fn stop_ingress(router: &Router, heartbeat_stop: &CancellationToken) {
    heartbeat_stop.cancel();
    router.fail_all().await;
    router.close_push().await;
}

#[cfg(feature = "amqp")]
async fn ack_delivery(
    acker: impl std::future::Future<Output = lapin::Result<bool>> + Send,
    timeout: Duration,
) -> Result<(), TransportError> {
    bounded(timeout, async {
        acker
            .await
            .map(|_| ())
            .map_err(|_| TransportError::new("AMQP ack failed"))
    })
    .await
}

#[cfg(feature = "amqp")]
pub(crate) fn kind_from_headers(headers: Option<&lapin::types::FieldTable>) -> Kind {
    let Some(headers) = headers else {
        return Kind::Rpc;
    };
    let Some(value) = headers.inner().get("json-rpc-session") else {
        return Kind::Rpc;
    };
    let lapin::types::AMQPValue::LongString(text) = value else {
        return Kind::Rpc;
    };
    let Ok(json) = serde_json::from_slice::<serde_json::Value>(text.as_bytes()) else {
        return Kind::Rpc;
    };
    match json.get("kind").and_then(serde_json::Value::as_str) {
        Some("open") => Kind::Open,
        Some("heartbeat") => Kind::Heartbeat,
        Some("close") => Kind::Close,
        Some("push") => Kind::Push,
        _ => Kind::Rpc,
    }
}

#[cfg(feature = "amqp")]
pub(crate) fn open_publication(
    meta: &SessionMeta,
    kind: Kind,
    websocket: bool,
) -> Result<wire::AmqpPublication, TransportError> {
    let body = if kind == Kind::Open {
        wire::prepare_body(b"", websocket)?
    } else {
        Bytes::new()
    };
    wire::amqp_publication(&body, kind, "", None, false, meta)
}

#[cfg(feature = "amqp")]
async fn publish_kind_on(
    channel: &lapin::Channel,
    queue: &str,
    meta: &SessionMeta,
    kind: Kind,
    websocket: bool,
) -> Result<(), TransportError> {
    let publication = open_publication(meta, kind, websocket)?;
    publish_publication(channel, queue, publication).await
}

#[cfg(feature = "amqp")]
pub(crate) async fn publish_publication(
    channel: &lapin::Channel,
    queue: &str,
    publication: wire::AmqpPublication,
) -> Result<(), TransportError> {
    use lapin::{
        BasicProperties, Confirmation,
        options::BasicPublishOptions,
        types::{AMQPValue, FieldTable},
    };

    let mut properties = BasicProperties::default()
        .with_correlation_id(publication.correlation_id.into())
        .with_type(publication.message_type.into());
    if let Some(content_type) = publication.content_type {
        properties = properties.with_content_type(content_type.into());
    }
    if let Some(reply_to) = publication.reply_to.clone() {
        properties = properties.with_reply_to(reply_to.into());
    }
    let mut headers = FieldTable::default();
    headers.insert(
        "json-rpc-session".into(),
        AMQPValue::LongString(publication.session_json.into()),
    );
    properties = properties.with_headers(headers);
    let confirmation = channel
        .basic_publish(
            "".into(),
            queue.into(),
            BasicPublishOptions {
                mandatory: true,
                immediate: false,
            },
            &publication.body,
            properties,
        )
        .await
        .map_err(|_| TransportError::new("AMQP publish failed"))?
        .await
        .map_err(|_| TransportError::new("AMQP publisher confirmation failed"))?;
    match confirmation {
        Confirmation::Ack(None) => Ok(()),
        _ => Err(TransportError::new(
            "AMQP publication rejected or unroutable",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use json_rpc_transport::{
        Egress, JsonRpcProtocol, ProtocolFuture, SessionFuture, SessionProtocol, TransportContext,
    };

    use super::*;

    struct Quiet;

    impl JsonRpcProtocol for Quiet {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            Box::pin(async { None })
        }
    }

    impl SessionProtocol for Quiet {
        fn on_message<'a>(
            &'a self,
            _input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            Box::pin(async { Ok(None) })
        }
    }

    #[test]
    fn debug_redacts_the_url_and_the_password() {
        let config = AmqpConfig::default();
        let text = format!("{config:?}");
        assert!(text.contains("<redacted>"));
        assert!(!text.contains("guest"));
        assert!(!text.contains("127.0.0.1"));
        let secret = AmqpConfig {
            broker_url: "amqp://user:s3cret@broker.example:5672/%2f".to_owned(),
            ..AmqpConfig::default()
        };
        let client = AmqpClientTransport::preview(secret);
        let text = format!("{client:?}");
        assert!(text.contains("<redacted>"));
        assert!(!text.contains("s3cret"));
        assert!(!text.contains("broker.example"));
        let socket = WebSocketAmqpClientTransport { inner: client };
        let text = format!("{socket:?}");
        assert!(!text.contains("s3cret"));
        assert_eq!(
            TransportError::new("AMQP broker connection failed")
                .to_string()
                .contains("s3cret"),
            false
        );
    }

    #[tokio::test]
    async fn empty_amqp_url_does_not_become_guest() {
        for broker_url in ["", " ", "\t", " \n "] {
            let config = AmqpConfig {
                broker_url: broker_url.to_owned(),
                ..AmqpConfig::default()
            };
            let url = resolved_url(&config);
            assert!(!url.contains("guest"), "{url}");
            assert_ne!(url, DEFAULT_URL);
            let text = validate(&config).unwrap_err().to_string();
            assert_eq!(text, "AMQP URL is empty");
            assert!(!text.contains("guest"));
            let text = AmqpClientTransport::connect_with_config(config.clone())
                .await
                .unwrap_err()
                .to_string();
            assert!(
                text == "AMQP URL is empty" || text == crate::AMQP_NOT_LINKED,
                "{text}"
            );
            assert!(!text.contains("guest"));
            assert_ne!(text, "AMQP broker connection failed");
            let text = crate::serve_amqp(config, Arc::new(Quiet))
                .await
                .unwrap_err()
                .to_string();
            assert!(
                text == "AMQP URL is empty" || text == crate::AMQP_NOT_LINKED,
                "{text}"
            );
            assert!(!text.contains("guest"));
            assert_ne!(text, "AMQP broker connection failed");
        }
    }

    #[tokio::test]
    #[cfg(not(feature = "amqp"))]
    async fn connect_reports_the_missing_feature() {
        let error = AmqpClientTransport::connect_with_config(AmqpConfig::default())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), crate::AMQP_NOT_LINKED);
        let error = WebSocketAmqpClientTransport::connect_with_config(AmqpConfig::default())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), crate::AMQP_NOT_LINKED);
    }

    #[tokio::test]
    #[cfg(not(feature = "amqp"))]
    async fn trait_reconnect_and_close_report_the_missing_feature() {
        let client = AmqpClientTransport::preview(AmqpConfig::default());
        assert!(!client.supports_transport_ping());
        let error = RpcClientTransport::reconnect(&client).await.unwrap_err();
        assert_eq!(error.to_string(), crate::AMQP_NOT_LINKED);
        let error = RpcClientTransport::close(&client).await.unwrap_err();
        assert_eq!(error.to_string(), crate::AMQP_NOT_LINKED);
        let socket = WebSocketAmqpClientTransport { inner: client };
        assert!(!socket.supports_transport_ping());
        let error = RpcClientTransport::reconnect(&socket).await.unwrap_err();
        assert_eq!(error.to_string(), crate::AMQP_NOT_LINKED);
        let error = RpcClientTransport::close(&socket).await.unwrap_err();
        assert_eq!(error.to_string(), crate::AMQP_NOT_LINKED);
    }

    #[tokio::test]
    #[cfg(feature = "amqp")]
    async fn broker_operation_timeout_does_not_panic() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let config = AmqpConfig {
            broker_url: format!("amqp://{address}/%2f"),
            operation_timeout: Duration::from_millis(200),
            ..AmqpConfig::default()
        };
        let text = AmqpClientTransport::connect_with_config(config)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(text, "broker operation timed out");
        let accepted = tokio::time::timeout(Duration::from_secs(1), listener.accept())
            .await
            .expect("accept only after the timeout error");
        accepted.expect("queued socket");
    }

    #[tokio::test]
    #[cfg(feature = "amqp")]
    async fn refused_broker_stays_connection_failed() {
        // A port this process just closed stays silent on Windows until the
        // exclusive bind clears, and `bounded` then reports the operation
        // timeout. The refused sentence is the port the stack rejects.
        let Some(address) = loopback_port_refused() else {
            return;
        };
        let config = AmqpConfig {
            broker_url: format!("amqp://{address}/%2f"),
            operation_timeout: Duration::from_secs(2),
            ..AmqpConfig::default()
        };
        let text = AmqpClientTransport::connect_with_config(config)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(text, "AMQP broker connection failed");
    }

    #[cfg(feature = "amqp")]
    fn loopback_port_refused() -> Option<SocketAddr> {
        for candidate in ["127.0.0.1:1", "127.0.0.1:9"] {
            let address: SocketAddr = candidate.parse().expect("loopback port");
            match std::net::TcpStream::connect_timeout(&address, Duration::from_millis(200)) {
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => {
                    return Some(address);
                }
                _ => {}
            }
        }
        None
    }

    #[tokio::test]
    #[cfg(feature = "amqp")]
    async fn ws_amqp_open_is_one_wsu2_frame_and_a_push_reaches_the_observer() {
        let meta = SessionMeta {
            id: "sess".to_owned(),
            push_to: "json-rpc/replies/sess".to_owned(),
        };
        let open = open_publication(&meta, Kind::Open, true).unwrap();
        assert!(open.body.starts_with(b"WSU2"));
        assert_eq!(
            open.body
                .windows(4)
                .filter(|window| *window == b"WSU2")
                .count(),
            1
        );
        let raw = open_publication(&meta, Kind::Open, false).unwrap();
        assert!(raw.body.is_empty());
        assert!(!raw.body.starts_with(b"WSU2"));
        let beat = open_publication(&meta, Kind::Heartbeat, true).unwrap();
        assert!(beat.body.is_empty());
        let close = open_publication(&meta, Kind::Close, true).unwrap();
        assert!(close.body.is_empty());

        let note = br#"{"jsonrpc":"2.0","method":"events.event","params":{"n":1}}"#;
        let router = Router::new();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        router.set_observer(SessionObserver::new(move |bytes| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(bytes).await;
            }
        }));
        let stop = CancellationToken::new();
        let dropped = route_delivery(&router, true, &stop, Kind::Push, "", note).await;
        assert!(!dropped);
        assert!(rx.try_recv().is_err());
        let body = wire::prepare_body(note, open.body.starts_with(b"WSU2")).unwrap();
        let delivered = route_delivery(&router, true, &stop, Kind::Push, "", &body).await;
        assert!(!delivered);
        let seen = rx.recv().await.unwrap();
        assert_eq!(seen.as_ref(), note);
        let queued = router.receive_push().await.unwrap();
        assert_eq!(queued.as_ref(), note);
    }
}

#[cfg(all(test, feature = "amqp"))]
mod live {
    use super::*;
    use serde_json::Value;

    #[tokio::test]
    #[ignore]
    async fn second_client_delivers_seq_frames_and_echo_ok() {
        let url = std::env::var("JSON_RPC_TEST_AMQP_URL").unwrap_or_else(|_| {
            panic!("JSON_RPC_TEST_AMQP_URL is required");
        });
        let outcome = tokio::time::timeout(Duration::from_secs(20), echo_round(&url)).await;
        assert!(outcome.is_ok(), "broker echo timed out");
        outcome.unwrap().unwrap();
    }

    async fn echo_round(url: &str) -> Result<(), TransportError> {
        let _peer = Echo::start(url).await?;
        let client = AmqpClientTransport::connect_with_config(AmqpConfig {
            broker_url: url.to_owned(),
            ..AmqpConfig::default()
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

    impl Drop for Echo {
        fn drop(&mut self) {
            self.stop.cancel();
            self.task.abort();
        }
    }

    impl Echo {
        async fn start(url: &str) -> Result<Self, TransportError> {
            use futures_util::StreamExt;
            use lapin::{
                Connection, ConnectionProperties,
                options::{BasicConsumeOptions, BasicQosOptions, QueueDeclareOptions},
                types::FieldTable,
            };

            let config = AmqpConfig {
                broker_url: url.to_owned(),
                ..AmqpConfig::default()
            };
            validate(&config)?;
            let url = resolved_url(&config);
            if url.starts_with("amqps://") {
                crate::tls::install_ring();
            }
            let connection = bounded(config.operation_timeout, async {
                Connection::connect(&url, ConnectionProperties::default())
                    .await
                    .map_err(|_| TransportError::new("AMQP broker connection failed"))
            })
            .await?;
            let channel = connection
                .create_channel()
                .await
                .map_err(|_| TransportError::new("AMQP channel creation failed"))?;
            channel
                .basic_qos(config.prefetch, BasicQosOptions::default())
                .await
                .map_err(|_| TransportError::new("AMQP QoS setup failed"))?;
            channel
                .queue_declare(
                    config.request_queue.clone().into(),
                    QueueDeclareOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|_| TransportError::new("AMQP request queue declaration failed"))?;
            let mut consumer = channel
                .basic_consume(
                    config.request_queue.clone().into(),
                    format!("rpc-echo-{}", new_id()?).into(),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|_| TransportError::new("AMQP consume failed"))?;
            let stop = CancellationToken::new();
            let cancel = stop.clone();
            let queue = config.request_queue.clone();
            let task = tokio::spawn(async move {
                loop {
                    let delivery = tokio::select! {
                        _ = cancel.cancelled() => break,
                        delivery = consumer.next() => delivery,
                    };
                    let Some(Ok(delivery)) = delivery else { break };
                    let _ = reply_echo(&channel, &queue, &delivery).await;
                    let _ = delivery
                        .acker
                        .ack(lapin::options::BasicAckOptions::default())
                        .await;
                }
            });
            Ok(Self { stop, task })
        }
    }

    async fn reply_echo(
        channel: &lapin::Channel,
        _queue: &str,
        delivery: &lapin::message::Delivery,
    ) -> Result<(), ()> {
        let value: Value = serde_json::from_slice(&delivery.data).map_err(|_| ())?;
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
        let Some(reply_to) = delivery
            .properties
            .reply_to()
            .as_ref()
            .map(ToString::to_string)
        else {
            return Ok(());
        };
        let correlation = delivery
            .properties
            .correlation_id()
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default();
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
            let publication =
                wire::amqp_publication(&bytes, Kind::Rpc, &correlation, None, false, &meta)
                    .map_err(|_| ())?;
            publish_publication(channel, &reply_to, publication)
                .await
                .map_err(|_| ())?;
        }
        Ok(())
    }
}
