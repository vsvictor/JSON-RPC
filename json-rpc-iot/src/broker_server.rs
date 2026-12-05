//! MQTT and AMQP servers on the same libraries as the clients.
//!
//! The server reads `json-rpc/requests` or `json-rpc.requests`, calls the
//! session dispatcher, and publishes the reply where that client already
//! reads it. Open, heartbeat, and close do not get a dispatcher reply.

#[cfg(any(feature = "mqtt", feature = "amqp"))]
use std::collections::HashMap;
use std::sync::Arc;
#[cfg(any(feature = "mqtt", feature = "amqp"))]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(any(feature = "mqtt", feature = "amqp"))]
use json_rpc_transport::AssociationPermit;
#[cfg(any(feature = "mqtt", feature = "amqp"))]
use json_rpc_transport::STREAM_BUFFER;
use json_rpc_transport::{
    CancellationToken, Egress, JsonRpcProtocol, SessionProtocol, TransportContext, TransportError,
};
#[cfg(any(feature = "mqtt", feature = "amqp"))]
use tokio::sync::mpsc;

#[cfg(not(any(feature = "mqtt", feature = "amqp")))]
use crate::wire;
#[cfg(any(feature = "mqtt", feature = "amqp"))]
use crate::wire::SessionMeta;
#[cfg(any(feature = "mqtt", feature = "amqp"))]
use crate::wire::{self, Kind};
use crate::{AmqpConfig, MqttConfig};

/// Broker read loop. Dropping it stops the loop.
#[derive(Debug)]
pub struct RunningBroker {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for RunningBroker {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

/// Subscribes to [`MqttConfig::request_topic`] and answers with the existing client envelope.
///
/// # Errors
///
/// [`TransportError`] with [`crate::MQTT_NOT_LINKED`] when feature `mqtt` is
/// off. That return does not open a socket. With the feature on, the same
/// URL and topic checks as the client, then a connect or subscribe failure.
pub async fn serve_mqtt<P>(
    config: MqttConfig,
    protocol: Arc<P>,
) -> Result<RunningBroker, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    #[cfg(not(feature = "mqtt"))]
    {
        let _ = (config, protocol);
        Err(TransportError::new(crate::MQTT_NOT_LINKED))
    }
    #[cfg(feature = "mqtt")]
    {
        mqtt::serve(config, protocol).await
    }
}

/// Consumes [`AmqpConfig::request_queue`] and publishes the reply to `reply_to`.
///
/// # Errors
///
/// [`TransportError`] with [`crate::AMQP_NOT_LINKED`] when feature `amqp` is
/// off. That return does not open a socket. With the feature on, the same
/// URL and queue checks as the client, then a connect or consume failure.
pub async fn serve_amqp<P>(
    config: AmqpConfig,
    protocol: Arc<P>,
) -> Result<RunningBroker, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    #[cfg(not(feature = "amqp"))]
    {
        let _ = (config, protocol);
        Err(TransportError::new(crate::AMQP_NOT_LINKED))
    }
    #[cfg(feature = "amqp")]
    {
        amqp::serve(config, protocol).await
    }
}

fn context(transport: &str, session_id: &str) -> TransportContext {
    TransportContext {
        transport: transport.to_owned(),
        connection_id: if session_id.is_empty() {
            transport.to_owned()
        } else {
            session_id.to_owned()
        },
    }
}

async fn dispatch<P>(
    protocol: &P,
    transport: &str,
    session_id: &str,
    document: &[u8],
) -> Vec<Vec<u8>>
where
    P: SessionProtocol + JsonRpcProtocol,
{
    let context = context(transport, session_id);
    let (egress, mut inbound) = Egress::channel(8);
    let outcome = protocol.on_message(document, &egress, &context).await;
    let mut frames = Vec::new();
    while let Ok(frame) = inbound.try_recv() {
        frames.push(frame.to_vec());
    }
    if let Ok(Some(bytes)) = outcome {
        frames.push(bytes.to_vec());
    }
    frames
}

/// A plain document stays plain. A `WSU2` body is unwrapped and the reply uses the same frame.
fn opened_rpc(bytes: &[u8]) -> Option<(Vec<u8>, bool)> {
    let websocket = bytes.starts_with(b"WSU2");
    match wire::application_body(bytes, websocket) {
        wire::AppBody::Bytes(document) => Some((document.to_vec(), websocket)),
        wire::AppBody::Drop | wire::AppBody::Ignore | wire::AppBody::Close => None,
    }
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
struct LiveSession {
    context: TransportContext,
    permit: AssociationPermit,
    websocket: Arc<AtomicBool>,
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
struct NotifyJob {
    incoming: mpsc::Receiver<Vec<u8>>,
    push_to: String,
    websocket: Arc<AtomicBool>,
    session_id: String,
    /// Key `begin` inserted. The notify task sends it and does not close the map.
    key: String,
    failed: mpsc::UnboundedSender<String>,
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
impl NotifyJob {
    /// One id, not a document. Send does not wait. A gone owner is not a panic.
    fn fail(&self) {
        let _ = self.failed.send(self.key.clone());
    }
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
struct OpenSessions<P: JsonRpcProtocol> {
    protocol: Arc<P>,
    open: HashMap<String, LiveSession>,
    /// Kept so `failed_rx` stays open for the life of the broker task.
    failed: mpsc::UnboundedSender<String>,
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
impl<P: JsonRpcProtocol> OpenSessions<P> {
    fn new(protocol: Arc<P>) -> (Self, mpsc::UnboundedReceiver<String>) {
        let (failed, failed_rx) = mpsc::unbounded_channel();
        (
            Self {
                protocol,
                open: HashMap::new(),
                failed,
            },
            failed_rx,
        )
    }

    /// Admit `Kind::Open` once. The receiver is returned only for a new key.
    fn begin(
        &mut self,
        transport: &str,
        session_id: &str,
        push_to: String,
        websocket: bool,
    ) -> Option<NotifyJob> {
        let context = context(transport, session_id);
        let key = context.connection_id.clone();
        if self.open.contains_key(&key) {
            return None;
        }
        let permit = self.protocol.try_admit()?;
        self.protocol.session_opened(&context);
        let (tx, incoming) = mpsc::channel(STREAM_BUFFER);
        self.protocol.bind_notify(&context, tx);
        let flag = Arc::new(AtomicBool::new(websocket));
        let job_key = key.clone();
        self.open.insert(
            key,
            LiveSession {
                context,
                permit,
                websocket: Arc::clone(&flag),
            },
        );
        Some(NotifyJob {
            incoming,
            push_to,
            websocket: flag,
            session_id: if session_id.is_empty() {
                transport.to_owned()
            } else {
                session_id.to_owned()
            },
            key: job_key,
            failed: self.failed.clone(),
        })
    }

    fn mark_websocket(&self, transport: &str, session_id: &str) {
        let context = context(transport, session_id);
        if let Some(session) = self.open.get(&context.connection_id) {
            session.websocket.store(true, Ordering::Relaxed);
        }
    }

    fn close_key(&mut self, key: &str) {
        if let Some(session) = self.open.remove(key) {
            self.protocol.session_closed(&session.context);
            drop(session.permit);
        }
    }

    fn note(&mut self, kind: Kind, transport: &str, session_id: &str) {
        if kind != Kind::Close {
            return;
        }
        let context = context(transport, session_id);
        self.close_key(&context.connection_id);
    }
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
impl<P: JsonRpcProtocol> Drop for OpenSessions<P> {
    fn drop(&mut self) {
        for (_, session) in self.open.drain() {
            self.protocol.session_closed(&session.context);
            drop(session.permit);
        }
    }
}

/// One turn of a broker read loop.
///
/// `broker` is the same future across turns. The key arm does not drop it.
/// A finished future is not polled again: the caller arms the next `poll` or
/// `next` only after it has handled the packet.
#[cfg(any(feature = "mqtt", feature = "amqp"))]
enum BrokerWait<T> {
    Cancel,
    Packet(T),
    Key(String),
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
async fn broker_wait<T, F>(
    cancel: &CancellationToken,
    failed_rx: &mut mpsc::UnboundedReceiver<String>,
    broker: &mut std::pin::Pin<&mut F>,
) -> BrokerWait<T>
where
    F: std::future::Future<Output = T> + Send,
{
    tokio::select! {
        biased;
        _ = cancel.cancelled() => BrokerWait::Cancel,
        packet = broker.as_mut() => BrokerWait::Packet(packet),
        Some(key) = failed_rx.recv() => BrokerWait::Key(key),
    }
}

#[cfg(feature = "mqtt")]
mod mqtt {
    use std::time::Duration;

    use super::*;
    use crate::id::new_id;
    use crate::limit::bounded;
    use crate::mqtt::validate;

    pub(super) async fn serve<P>(
        config: MqttConfig,
        protocol: Arc<P>,
    ) -> Result<RunningBroker, TransportError>
    where
        P: SessionProtocol + JsonRpcProtocol + 'static,
    {
        use rumqttc::{AsyncClient, Event, Incoming, QoS};

        validate(&config)?;
        if config.broker_url.starts_with("mqtts://") {
            crate::tls::install_ring();
        }
        let mut options = crate::mqtt::mqtt_options(&config.broker_url)?;
        let client_id = new_id()?;
        options.set_client_id(format!("rpc-srv-{client_id}"));
        options.set_clean_session(true);
        options.set_keep_alive(Duration::from_secs(15));
        let (client, mut eventloop) = AsyncClient::new(options, 64);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        let topic = config.request_topic.clone();
        let task = tokio::spawn(async move {
            let (mut sessions, mut failed_rx) = OpenSessions::new(protocol);
            let mut ready = Some(ready_tx);
            'read: loop {
                let mut next = std::pin::pin!(eventloop.poll());
                loop {
                    match super::broker_wait(&cancel, &mut failed_rx, &mut next).await {
                        super::BrokerWait::Cancel => {
                            let _ = client.disconnect().await;
                            break 'read;
                        }
                        super::BrokerWait::Key(key) => sessions.close_key(&key),
                        super::BrokerWait::Packet(event) => {
                            let again = match event {
                                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                                    if client
                                        .subscribe(topic.clone(), QoS::AtLeastOnce)
                                        .await
                                        .is_err()
                                    {
                                        if let Some(ready) = ready.take() {
                                            let _ = ready.send(false);
                                        }
                                        false
                                    } else {
                                        true
                                    }
                                }
                                Ok(Event::Incoming(Incoming::SubAck(_))) => {
                                    if let Some(ready) = ready.take() {
                                        let _ = ready.send(true);
                                    }
                                    true
                                }
                                Ok(Event::Incoming(Incoming::Publish(packet))) => {
                                    if !packet.retain {
                                        let _ =
                                            answer(&client, &mut sessions, &packet.payload).await;
                                    }
                                    true
                                }
                                Ok(_) => true,
                                Err(_) => {
                                    if let Some(ready) = ready.take() {
                                        let _ = ready.send(false);
                                    }
                                    false
                                }
                            };
                            if !again {
                                break 'read;
                            }
                            break;
                        }
                    }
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
        Ok(RunningBroker { stop, task })
    }

    async fn answer<P>(
        client: &rumqttc::AsyncClient,
        sessions: &mut OpenSessions<P>,
        payload: &[u8],
    ) -> Result<(), TransportError>
    where
        P: SessionProtocol + JsonRpcProtocol,
    {
        use rumqttc::QoS;

        let message = wire::decode_mqtt(payload)?;
        let session_id = wire::mqtt_session_id(payload);
        if message.kind == Kind::Open {
            let push_to = wire::mqtt_push_to(payload);
            let websocket = message.payload.starts_with(b"WSU2");
            if let Some(job) = sessions.begin("mqtt", &session_id, push_to, websocket) {
                let client = client.clone();
                tokio::spawn(async move {
                    write_mqtt_notify(client, job).await;
                });
            }
            return Ok(());
        }
        if message.kind != Kind::Rpc {
            sessions.note(message.kind, "mqtt", &session_id);
            return Ok(());
        }
        let Some((document, websocket)) = opened_rpc(&message.payload) else {
            return Ok(());
        };
        if websocket {
            sessions.mark_websocket("mqtt", &session_id);
        }
        let Some(reply_to) = message.reply_to else {
            let _ = dispatch(sessions.protocol.as_ref(), "mqtt", &session_id, &document).await;
            return Ok(());
        };
        let meta = SessionMeta {
            id: if session_id.is_empty() {
                "mqtt".to_owned()
            } else {
                session_id.clone()
            },
            push_to: reply_to.clone(),
        };
        for frame in dispatch(sessions.protocol.as_ref(), "mqtt", &session_id, &document).await {
            let body = wire::prepare_body(&frame, websocket)?;
            let envelope =
                wire::encode_mqtt(&body, None, &message.correlation_id, Kind::Rpc, &meta)?;
            client
                .publish(reply_to.clone(), QoS::AtLeastOnce, false, envelope)
                .await
                .map_err(|_| TransportError::new("MQTT publish failed"))?;
        }
        Ok(())
    }

    pub(super) trait MqttNotifyPublish: Send {
        fn publish(
            &self,
            topic: String,
            qos: rumqttc::QoS,
            retain: bool,
            payload: Vec<u8>,
        ) -> impl std::future::Future<Output = Result<(), ()>> + Send;
    }

    impl MqttNotifyPublish for rumqttc::AsyncClient {
        fn publish(
            &self,
            topic: String,
            qos: rumqttc::QoS,
            retain: bool,
            payload: Vec<u8>,
        ) -> impl std::future::Future<Output = Result<(), ()>> + Send {
            let client = self.clone();
            async move {
                client
                    .publish(topic, qos, retain, payload)
                    .await
                    .map_err(|_| ())
            }
        }
    }

    pub(super) async fn write_mqtt_notify<C>(client: C, mut job: NotifyJob)
    where
        C: MqttNotifyPublish,
    {
        use rumqttc::QoS;

        while let Some(document) = job.incoming.recv().await {
            if job.push_to.is_empty() {
                continue;
            }
            let websocket = job.websocket.load(Ordering::Relaxed);
            let Ok(body) = wire::prepare_body(&document, websocket) else {
                job.fail();
                return;
            };
            let meta = SessionMeta {
                id: job.session_id.clone(),
                push_to: job.push_to.clone(),
            };
            let Ok(envelope) = wire::encode_mqtt(&body, None, "", Kind::Push, &meta) else {
                job.fail();
                return;
            };
            if client
                .publish(job.push_to.clone(), QoS::AtLeastOnce, false, envelope)
                .await
                .is_err()
            {
                job.fail();
                return;
            }
        }
    }
}

#[cfg(feature = "amqp")]
mod amqp {
    use super::*;
    use crate::amqp::{kind_from_headers, publish_publication, resolved_url, validate};
    use crate::id::new_id;
    use crate::limit::bounded;

    pub(super) async fn serve<P>(
        config: AmqpConfig,
        protocol: Arc<P>,
    ) -> Result<RunningBroker, TransportError>
    where
        P: SessionProtocol + JsonRpcProtocol + 'static,
    {
        use futures_util::StreamExt;
        use lapin::{
            Connection, ConnectionProperties,
            options::{
                BasicAckOptions, BasicConsumeOptions, BasicQosOptions, ConfirmSelectOptions,
                QueueDeclareOptions,
            },
            types::FieldTable,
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
        let consumer_tag = format!("rpc-srv-{}", new_id()?);
        let mut consumer = channel
            .basic_consume(
                config.request_queue.clone().into(),
                consumer_tag.into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await
            .map_err(|_| TransportError::new("AMQP consume failed"))?;
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        let task = tokio::spawn(async move {
            let (mut sessions, mut failed_rx) = OpenSessions::new(protocol);
            'read: loop {
                let mut next = std::pin::pin!(consumer.next());
                loop {
                    match super::broker_wait(&cancel, &mut failed_rx, &mut next).await {
                        super::BrokerWait::Cancel => break 'read,
                        super::BrokerWait::Key(key) => sessions.close_key(&key),
                        super::BrokerWait::Packet(delivery) => {
                            let again = if let Some(Ok(delivery)) = delivery {
                                let _ = answer(&channel, &mut sessions, &delivery).await;
                                let _ = delivery.acker.ack(BasicAckOptions::default()).await;
                                true
                            } else {
                                false
                            };
                            if !again {
                                break 'read;
                            }
                            break;
                        }
                    }
                }
            }
        });
        Ok(RunningBroker { stop, task })
    }

    async fn answer<P>(
        channel: &lapin::Channel,
        sessions: &mut OpenSessions<P>,
        delivery: &lapin::message::Delivery,
    ) -> Result<(), TransportError>
    where
        P: SessionProtocol + JsonRpcProtocol,
    {
        let metadata = metadata_bytes(delivery.properties.headers().as_ref());
        let kind = kind_from_headers(delivery.properties.headers().as_ref());
        let session_id = wire::metadata_session_id(&metadata);
        if kind == Kind::Open {
            let push_to = wire::metadata_push_to(&metadata);
            let websocket = delivery.data.starts_with(b"WSU2");
            if let Some(job) = sessions.begin("amqp", &session_id, push_to, websocket) {
                let channel = channel.clone();
                tokio::spawn(async move {
                    write_amqp_notify(channel, job).await;
                });
            }
            return Ok(());
        }
        if kind != Kind::Rpc {
            sessions.note(kind, "amqp", &session_id);
            return Ok(());
        }
        let Some((document, websocket)) = opened_rpc(&delivery.data) else {
            return Ok(());
        };
        if websocket {
            sessions.mark_websocket("amqp", &session_id);
        }
        let reply_to = delivery
            .properties
            .reply_to()
            .as_ref()
            .map(ToString::to_string);
        let correlation = delivery
            .properties
            .correlation_id()
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default();
        let Some(reply_to) = reply_to else {
            let _ = dispatch(sessions.protocol.as_ref(), "amqp", &session_id, &document).await;
            return Ok(());
        };
        let meta = SessionMeta {
            id: if session_id.is_empty() {
                "amqp".to_owned()
            } else {
                session_id.clone()
            },
            push_to: reply_to.clone(),
        };
        for frame in dispatch(sessions.protocol.as_ref(), "amqp", &session_id, &document).await {
            let publication =
                wire::amqp_publication(&frame, Kind::Rpc, &correlation, None, websocket, &meta)?;
            publish_publication(channel, &reply_to, publication).await?;
        }
        Ok(())
    }

    pub(super) trait AmqpNotifyPublish: Send {
        fn publish_publication(
            &self,
            routing_key: &str,
            publication: wire::AmqpPublication,
        ) -> impl std::future::Future<Output = Result<(), TransportError>> + Send;
    }

    impl AmqpNotifyPublish for lapin::Channel {
        fn publish_publication(
            &self,
            routing_key: &str,
            publication: wire::AmqpPublication,
        ) -> impl std::future::Future<Output = Result<(), TransportError>> + Send {
            let channel = self.clone();
            let routing_key = routing_key.to_owned();
            async move { crate::amqp::publish_publication(&channel, &routing_key, publication).await }
        }
    }

    pub(super) async fn write_amqp_notify<C>(channel: C, mut job: NotifyJob)
    where
        C: AmqpNotifyPublish,
    {
        while let Some(document) = job.incoming.recv().await {
            if job.push_to.is_empty() {
                continue;
            }
            let websocket = job.websocket.load(Ordering::Relaxed);
            let Ok(body) = wire::prepare_body(&document, websocket) else {
                job.fail();
                return;
            };
            let meta = SessionMeta {
                id: job.session_id.clone(),
                push_to: job.push_to.clone(),
            };
            let Ok(publication) = wire::amqp_publication(&body, Kind::Push, "", None, false, &meta)
            else {
                job.fail();
                return;
            };
            if channel
                .publish_publication(&job.push_to, publication)
                .await
                .is_err()
            {
                job.fail();
                return;
            }
        }
    }

    fn metadata_bytes(headers: Option<&lapin::types::FieldTable>) -> Vec<u8> {
        let Some(headers) = headers else {
            return Vec::new();
        };
        let Some(value) = headers.inner().get("json-rpc-session") else {
            return Vec::new();
        };
        let lapin::types::AMQPValue::LongString(text) = value else {
            return Vec::new();
        };
        text.as_bytes().to_vec()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use json_rpc_transport::{JsonRpcProtocol, ProtocolFuture, SessionFuture, SessionProtocol};

    use super::*;

    #[cfg(not(all(feature = "mqtt", feature = "amqp")))]
    struct Silent;

    #[cfg(not(all(feature = "mqtt", feature = "amqp")))]
    impl JsonRpcProtocol for Silent {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            Box::pin(async { None })
        }
    }

    #[cfg(not(all(feature = "mqtt", feature = "amqp")))]
    impl SessionProtocol for Silent {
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
    fn broker_reply_follows_the_request_frame() {
        let plain = br#"{"jsonrpc":"2.0","id":1}"#;
        let (document, websocket) = super::opened_rpc(plain).expect("plain");
        assert_eq!(document, plain);
        assert!(!websocket);
        let wrapped = crate::wire::prepare_body(plain, true).expect("wrap");
        let (document, websocket) = super::opened_rpc(&wrapped).expect("wsu2");
        assert_eq!(document, plain);
        assert!(websocket);
    }

    #[tokio::test]
    #[cfg(not(feature = "mqtt"))]
    async fn mqtt_server_stops_before_a_socket() {
        let error = serve_mqtt(MqttConfig::default(), Arc::new(Silent))
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), crate::MQTT_NOT_LINKED);
    }

    #[tokio::test]
    #[cfg(not(feature = "amqp"))]
    async fn amqp_server_stops_before_a_socket() {
        let error = serve_amqp(AmqpConfig::default(), Arc::new(Silent))
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), crate::AMQP_NOT_LINKED);
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    struct FlagProtocol;

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    impl JsonRpcProtocol for FlagProtocol {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            Box::pin(async { None })
        }
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    impl SessionProtocol for FlagProtocol {
        fn on_message<'a>(
            &'a self,
            _input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            Box::pin(async { Ok(None) })
        }
    }

    #[tokio::test]
    #[cfg(feature = "mqtt")]
    async fn ws_mqtt_open_sets_the_flag_before_the_first_rpc() {
        let meta = crate::wire::SessionMeta {
            id: "ws-mqtt".to_owned(),
            push_to: "json-rpc/replies/ws-mqtt".to_owned(),
        };
        let encoded = crate::mqtt::encode_open(true, &meta).unwrap();
        let message = wire::decode_mqtt(&encoded).unwrap();
        assert_eq!(message.kind, Kind::Open);
        assert!(message.payload.starts_with(b"WSU2"));
        let (mut sessions, _failed) = OpenSessions::new(Arc::new(FlagProtocol));
        let job = sessions
            .begin(
                "mqtt",
                &wire::mqtt_session_id(&encoded),
                wire::mqtt_push_to(&encoded),
                message.payload.starts_with(b"WSU2"),
            )
            .expect("open");
        assert!(job.websocket.load(Ordering::Relaxed));
        let note = br#"{"jsonrpc":"2.0","method":"events.event","params":{"n":1}}"#;
        let pushed = wire::prepare_body(note, job.websocket.load(Ordering::Relaxed)).unwrap();
        match wire::application_body(&pushed, true) {
            wire::AppBody::Bytes(body) => assert_eq!(body.as_ref(), note),
            wire::AppBody::Drop | wire::AppBody::Ignore | wire::AppBody::Close => {
                panic!("notification was not a document");
            }
        }

        let raw_meta = crate::wire::SessionMeta {
            id: "raw-mqtt".to_owned(),
            push_to: "json-rpc/replies/raw-mqtt".to_owned(),
        };
        let raw = wire::decode_mqtt(&crate::mqtt::encode_open(false, &raw_meta).unwrap()).unwrap();
        assert!(raw.payload.is_empty());
        let raw_job = sessions
            .begin(
                "mqtt",
                "raw-mqtt",
                raw_meta.push_to,
                raw.payload.starts_with(b"WSU2"),
            )
            .expect("raw open");
        assert!(!raw_job.websocket.load(Ordering::Relaxed));
        let plain = wire::prepare_body(note, raw_job.websocket.load(Ordering::Relaxed)).unwrap();
        assert!(plain.is_empty() || !plain.starts_with(b"WSU2"));
        assert_eq!(plain.as_ref(), note);
    }

    #[tokio::test]
    #[cfg(feature = "amqp")]
    async fn ws_amqp_open_sets_the_flag_before_the_first_rpc() {
        let meta = crate::wire::SessionMeta {
            id: "ws-amqp".to_owned(),
            push_to: "json-rpc/replies/ws-amqp".to_owned(),
        };
        let publication = crate::amqp::open_publication(&meta, Kind::Open, true).unwrap();
        assert!(publication.body.starts_with(b"WSU2"));
        assert_eq!(
            publication
                .body
                .windows(4)
                .filter(|window| *window == b"WSU2")
                .count(),
            1
        );
        let (mut sessions, _failed) = OpenSessions::new(Arc::new(FlagProtocol));
        let job = sessions
            .begin(
                "amqp",
                &wire::metadata_session_id(&publication.session_json),
                wire::metadata_push_to(&publication.session_json),
                publication.body.starts_with(b"WSU2"),
            )
            .expect("open");
        assert!(job.websocket.load(Ordering::Relaxed));
        let note = br#"{"jsonrpc":"2.0","method":"events.event","params":{"n":1}}"#;
        let pushed = wire::prepare_body(note, job.websocket.load(Ordering::Relaxed)).unwrap();
        match wire::application_body(&pushed, true) {
            wire::AppBody::Bytes(body) => assert_eq!(body.as_ref(), note),
            wire::AppBody::Drop | wire::AppBody::Ignore | wire::AppBody::Close => {
                panic!("notification was not a document");
            }
        }

        let raw_meta = crate::wire::SessionMeta {
            id: "raw-amqp".to_owned(),
            push_to: "json-rpc/replies/raw-amqp".to_owned(),
        };
        let raw = crate::amqp::open_publication(&raw_meta, Kind::Open, false).unwrap();
        assert!(raw.body.is_empty());
        let raw_job = sessions
            .begin(
                "amqp",
                &wire::metadata_session_id(&raw.session_json),
                wire::metadata_push_to(&raw.session_json),
                raw.body.starts_with(b"WSU2"),
            )
            .expect("raw open");
        assert!(!raw_job.websocket.load(Ordering::Relaxed));
        let plain = wire::prepare_body(note, false).unwrap();
        assert_eq!(plain.as_ref(), note);
        assert!(!plain.starts_with(b"WSU2"));
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    #[derive(Debug, PartialEq, Eq)]
    enum Probe {
        Missing,
        Full,
        Closed,
    }

    /// Keeps the notify sender the way `RpcServer` does. The trait default drops it.
    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    struct Held {
        closed: std::sync::Mutex<Vec<String>>,
        senders: std::sync::Mutex<std::collections::HashMap<String, mpsc::Sender<Vec<u8>>>>,
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    impl Held {
        fn new() -> Self {
            Self {
                closed: std::sync::Mutex::new(Vec::new()),
                senders: std::sync::Mutex::new(std::collections::HashMap::new()),
            }
        }

        fn try_notify(&self, id: &str, document: Vec<u8>) -> Result<(), Probe> {
            let senders = self.senders.lock().unwrap();
            let Some(sender) = senders.get(id) else {
                return Err(Probe::Missing);
            };
            match sender.try_send(document) {
                Ok(()) => Ok(()),
                Err(mpsc::error::TrySendError::Full(_)) => Err(Probe::Full),
                Err(mpsc::error::TrySendError::Closed(_)) => Err(Probe::Closed),
            }
        }

        fn closed_times(&self, id: &str) -> usize {
            self.closed
                .lock()
                .unwrap()
                .iter()
                .filter(|item| item.as_str() == id)
                .count()
        }

        fn clone_sender(&self, id: &str) -> mpsc::Sender<Vec<u8>> {
            self.senders.lock().unwrap().get(id).unwrap().clone()
        }

        fn take_sender(&self, id: &str) -> mpsc::Sender<Vec<u8>> {
            self.senders.lock().unwrap().remove(id).unwrap()
        }
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    impl JsonRpcProtocol for Held {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            Box::pin(async { None })
        }

        fn bind_notify(&self, context: &TransportContext, sender: mpsc::Sender<Vec<u8>>) {
            self.senders
                .lock()
                .unwrap()
                .insert(context.connection_id.clone(), sender);
        }

        fn session_closed(&self, context: &TransportContext) {
            self.closed
                .lock()
                .unwrap()
                .push(context.connection_id.clone());
            self.senders.lock().unwrap().remove(&context.connection_id);
        }
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    fn oversized() -> Vec<u8> {
        vec![b'{'; json_rpc_core::MAX_MESSAGE_BYTES + 1]
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    async fn yield_writer() {
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    async fn prove_notify_refusal<C, W, Fut>(
        transport: &str,
        mut publisher: impl FnMut(bool) -> (C, std::sync::Arc<std::sync::atomic::AtomicUsize>),
        write: W,
    ) where
        C: Send + 'static,
        W: Fn(C, NotifyJob) -> Fut + Copy,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        let held = Arc::new(Held::new());
        let (mut sessions, mut failed_rx) = OpenSessions::new(Arc::clone(&held));
        assert_eq!(STREAM_BUFFER, 32);

        let (full_push, full_calls) = publisher(false);
        let full_job = sessions
            .begin(transport, "full", format!("{transport}/full"), false)
            .expect("full");
        for index in 0..STREAM_BUFFER {
            held.try_notify("full", format!("{index}").into_bytes())
                .expect("queue accepts");
        }
        assert_eq!(
            held.try_notify("full", b"overflow".to_vec()),
            Err(Probe::Full)
        );
        let full_handle = tokio::spawn(write(full_push, full_job));
        yield_writer().await;
        assert_eq!(full_calls.load(Ordering::SeqCst), STREAM_BUFFER);
        assert_eq!(held.closed_times("full"), 0);
        assert!(!full_handle.is_finished());
        full_handle.abort();

        let (empty_push, empty_calls) = publisher(false);
        let empty_job = sessions
            .begin(transport, "empty", String::new(), false)
            .expect("empty");
        let empty_handle = tokio::spawn(write(empty_push, empty_job));
        assert_eq!(held.try_notify("empty", b"{}".to_vec()), Ok(()));
        yield_writer().await;
        assert_eq!(empty_calls.load(Ordering::SeqCst), 0);
        assert_eq!(held.closed_times("empty"), 0);
        assert!(sessions.open.contains_key("empty"));
        assert_eq!(held.try_notify("empty", b"{}".to_vec()), Ok(()));
        yield_writer().await;
        assert_eq!(empty_calls.load(Ordering::SeqCst), 0);
        assert!(!empty_handle.is_finished());
        empty_handle.abort();

        let (space_push, space_calls) = publisher(false);
        let space_job = sessions
            .begin(transport, "spaces", "   ".to_owned(), false)
            .expect("spaces");
        let space_handle = tokio::spawn(write(space_push, space_job));
        assert_eq!(held.try_notify("spaces", b"{}".to_vec()), Ok(()));
        yield_writer().await;
        assert_eq!(space_calls.load(Ordering::SeqCst), 1);
        assert_eq!(held.closed_times("spaces"), 0);
        assert!(!space_handle.is_finished());
        space_handle.abort();

        let (big_push, big_calls) = publisher(false);
        let (near_push, near_calls) = publisher(false);
        let big_job = sessions
            .begin(transport, "big", format!("{transport}/big"), false)
            .expect("big");
        let near_job = sessions
            .begin(
                transport,
                "neighbor-big",
                format!("{transport}/neighbor-big"),
                false,
            )
            .expect("neighbor");
        let stale = held.clone_sender("big");
        let big_handle = tokio::spawn(write(big_push, big_job));
        let near_handle = tokio::spawn(write(near_push, near_job));
        assert_eq!(held.try_notify("big", oversized()), Ok(()));
        assert_eq!(held.try_notify("big", b"{}".to_vec()), Ok(()));
        let key = failed_rx.recv().await.expect("prepare failure");
        assert_eq!(key, "big");
        sessions.close_key(&key);
        big_handle.await.expect("prepare loop ended");
        assert_eq!(big_calls.load(Ordering::SeqCst), 0);
        assert_eq!(held.closed_times("big"), 1);
        assert_eq!(held.try_notify("big", b"{}".to_vec()), Err(Probe::Missing));
        assert!(matches!(
            stale.try_send(b"{}".to_vec()),
            Err(mpsc::error::TrySendError::Closed(_))
        ));
        sessions.close_key("big");
        sessions.note(Kind::Close, transport, "big");
        assert_eq!(held.closed_times("big"), 1);
        assert!(matches!(
            failed_rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(sessions.open.contains_key("neighbor-big"));
        assert_eq!(held.try_notify("neighbor-big", b"{}".to_vec()), Ok(()));
        yield_writer().await;
        assert_eq!(near_calls.load(Ordering::SeqCst), 1);
        assert_eq!(held.closed_times("neighbor-big"), 0);
        near_handle.abort();

        let (err_push, err_calls) = publisher(true);
        let (err_near_push, err_near_calls) = publisher(false);
        let err_job = sessions
            .begin(transport, "pub-err", format!("{transport}/err"), false)
            .expect("publish error");
        let err_near_job = sessions
            .begin(
                transport,
                "neighbor-err",
                format!("{transport}/neighbor-err"),
                false,
            )
            .expect("publish neighbor");
        let err_handle = tokio::spawn(write(err_push, err_job));
        let err_near_handle = tokio::spawn(write(err_near_push, err_near_job));
        assert_eq!(held.try_notify("pub-err", b"{}".to_vec()), Ok(()));
        assert_eq!(held.try_notify("pub-err", b"{}".to_vec()), Ok(()));
        let key = failed_rx.recv().await.expect("publish failure");
        assert_eq!(key, "pub-err");
        sessions.close_key(&key);
        err_handle.await.expect("publish loop ended");
        assert_eq!(err_calls.load(Ordering::SeqCst), 1);
        assert_eq!(held.closed_times("pub-err"), 1);
        assert_eq!(
            held.try_notify("pub-err", b"{}".to_vec()),
            Err(Probe::Missing)
        );
        sessions.close_key("pub-err");
        assert_eq!(held.closed_times("pub-err"), 1);
        assert!(sessions.open.contains_key("neighbor-err"));
        assert_eq!(held.try_notify("neighbor-err", b"{}".to_vec()), Ok(()));
        yield_writer().await;
        assert_eq!(err_near_calls.load(Ordering::SeqCst), 1);
        assert_eq!(held.closed_times("neighbor-err"), 0);
        err_near_handle.abort();

        let (quiet_push, quiet_calls) = publisher(false);
        let quiet_job = sessions
            .begin(transport, "quiet", format!("{transport}/quiet"), false)
            .expect("quiet");
        let quiet_handle = tokio::spawn(write(quiet_push, quiet_job));
        drop(held.take_sender("quiet"));
        quiet_handle.await.expect("receiver end");
        assert_eq!(quiet_calls.load(Ordering::SeqCst), 0);
        assert_eq!(held.closed_times("quiet"), 0);
        assert!(sessions.open.contains_key("quiet"));
        assert!(matches!(
            failed_rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        drop(failed_rx);
        let (gone_push, _gone_calls) = publisher(false);
        let gone_job = sessions
            .begin(transport, "gone", format!("{transport}/gone"), false)
            .expect("gone");
        let stay_job = sessions
            .begin(transport, "stay", format!("{transport}/stay"), false)
            .expect("stay");
        let gone_handle = tokio::spawn(write(gone_push, gone_job));
        assert_eq!(held.try_notify("gone", oversized()), Ok(()));
        gone_handle.await.expect("missing owner");
        assert_eq!(held.try_notify("gone", b"{}".to_vec()), Err(Probe::Closed));
        assert_eq!(held.try_notify("stay", b"{}".to_vec()), Ok(()));
        assert_eq!(held.closed_times("gone"), 0);
        assert_eq!(held.closed_times("stay"), 0);
        assert!(sessions.open.contains_key("gone"));
        assert!(sessions.open.contains_key("stay"));
        drop(stay_job);
    }

    #[cfg(feature = "mqtt")]
    struct MqttPush {
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        fail: bool,
    }

    #[cfg(feature = "mqtt")]
    impl MqttPush {
        fn new(fail: bool) -> (Self, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
            let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            (
                Self {
                    calls: std::sync::Arc::clone(&calls),
                    fail,
                },
                calls,
            )
        }
    }

    #[cfg(feature = "mqtt")]
    impl mqtt::MqttNotifyPublish for MqttPush {
        fn publish(
            &self,
            topic: String,
            qos: rumqttc::QoS,
            retain: bool,
            payload: Vec<u8>,
        ) -> impl std::future::Future<Output = Result<(), ()>> + Send {
            let _ = (topic, qos, retain, payload);
            let calls = std::sync::Arc::clone(&self.calls);
            let fail = self.fail;
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if fail { Err(()) } else { Ok(()) }
            }
        }
    }

    #[tokio::test]
    #[cfg(feature = "mqtt")]
    async fn mqtt_notify_refusal_closes_that_session() {
        prove_notify_refusal("mqtt", MqttPush::new, |client, job| {
            mqtt::write_mqtt_notify(client, job)
        })
        .await;
    }

    #[cfg(feature = "amqp")]
    struct AmqpPush {
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        fail: bool,
    }

    #[cfg(feature = "amqp")]
    impl AmqpPush {
        fn new(fail: bool) -> (Self, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
            let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            (
                Self {
                    calls: std::sync::Arc::clone(&calls),
                    fail,
                },
                calls,
            )
        }
    }

    #[cfg(feature = "amqp")]
    impl amqp::AmqpNotifyPublish for AmqpPush {
        fn publish_publication(
            &self,
            routing_key: &str,
            publication: wire::AmqpPublication,
        ) -> impl std::future::Future<Output = Result<(), TransportError>> + Send {
            let _ = (routing_key, publication);
            let calls = std::sync::Arc::clone(&self.calls);
            let fail = self.fail;
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if fail {
                    Err(TransportError::new("AMQP publish failed"))
                } else {
                    Ok(())
                }
            }
        }
    }

    #[tokio::test]
    #[cfg(feature = "amqp")]
    async fn amqp_notify_refusal_closes_that_session() {
        prove_notify_refusal("amqp", AmqpPush::new, |channel, job| {
            amqp::write_amqp_notify(channel, job)
        })
        .await;
    }

    /// Takes the packet on the first poll, the way `EventLoop::poll` pops
    /// `state.events` and `Consumer::poll_next` takes a delivery.
    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    struct TakenPacket {
        slot: std::sync::Arc<std::sync::Mutex<Option<u8>>>,
        held: Option<u8>,
        started: bool,
        release: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    impl std::future::Future for TakenPacket {
        type Output = u8;

        fn poll(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<u8> {
            let this = self.get_mut();
            if !this.started {
                this.started = true;
                this.held = this.slot.lock().unwrap().take();
            }
            if this.release.load(std::sync::atomic::Ordering::SeqCst) {
                return std::task::Poll::Ready(this.held.take().expect("packet survived"));
            }
            std::task::Poll::Pending
        }
    }

    #[tokio::test]
    #[cfg(any(feature = "mqtt", feature = "amqp"))]
    async fn broker_wait_keeps_a_taken_packet() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};

        let held = Arc::new(Held::new());
        let (mut sessions, mut failed_rx) = OpenSessions::new(Arc::clone(&held));
        let _die = sessions
            .begin("mqtt", "die", "mqtt/die".to_owned(), false)
            .expect("die");
        let live = sessions
            .begin("mqtt", "live", "mqtt/live".to_owned(), false)
            .expect("live");
        let cancel = CancellationToken::new();
        let made = Arc::new(AtomicUsize::new(0));

        let slot = Arc::new(Mutex::new(Some(7u8)));
        let release = Arc::new(AtomicBool::new(false));
        made.fetch_add(1, Ordering::SeqCst);
        let mut broker = std::pin::pin!(TakenPacket {
            slot: Arc::clone(&slot),
            held: None,
            started: false,
            release: Arc::clone(&release),
        });
        sessions.failed.send("die".to_owned()).expect("key");
        let turn = broker_wait(&cancel, &mut failed_rx, &mut broker).await;
        assert!(matches!(turn, BrokerWait::Key(key) if key == "die"));
        sessions.close_key("die");
        assert_eq!(held.closed_times("die"), 1);
        assert!(slot.lock().unwrap().is_none());
        assert_eq!(made.load(Ordering::SeqCst), 1);
        release.store(true, Ordering::SeqCst);
        let turn = broker_wait(&cancel, &mut failed_rx, &mut broker).await;
        assert!(matches!(turn, BrokerWait::Packet(7)));
        assert_eq!(made.load(Ordering::SeqCst), 1);
        assert_eq!(held.closed_times("live"), 0);
        assert_eq!(held.try_notify("live", b"{}".to_vec()), Ok(()));
        assert!(sessions.open.contains_key("live"));
        drop(live);

        let _both = sessions
            .begin("mqtt", "both", "mqtt/both".to_owned(), false)
            .expect("both");
        let ready_slot = Arc::new(Mutex::new(Some(9u8)));
        let ready_release = Arc::new(AtomicBool::new(true));
        made.fetch_add(1, Ordering::SeqCst);
        let mut reads = Vec::new();
        {
            let mut broker = std::pin::pin!(TakenPacket {
                slot: Arc::clone(&ready_slot),
                held: None,
                started: false,
                release: ready_release,
            });
            sessions.failed.send("both".to_owned()).expect("key");
            let turn = broker_wait(&cancel, &mut failed_rx, &mut broker).await;
            match turn {
                BrokerWait::Packet(packet) => reads.push(packet),
                BrokerWait::Key(_) | BrokerWait::Cancel => panic!("ready packet was dropped"),
            }
        }
        assert!(ready_slot.lock().unwrap().is_none());
        let quiet = Arc::new(Mutex::new(None));
        made.fetch_add(1, Ordering::SeqCst);
        let mut broker = std::pin::pin!(TakenPacket {
            slot: quiet,
            held: None,
            started: false,
            release: Arc::new(AtomicBool::new(false)),
        });
        let turn = broker_wait(&cancel, &mut failed_rx, &mut broker).await;
        assert!(matches!(turn, BrokerWait::Key(key) if key == "both"));
        sessions.close_key("both");
        sessions.close_key("both");
        assert_eq!(reads, vec![9]);
        assert_eq!(held.closed_times("both"), 1);
        assert_eq!(made.load(Ordering::SeqCst), 3);
        assert!(sessions.open.contains_key("live"));
    }
}
