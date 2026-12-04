//! MQTT and AMQP servers on the same libraries as the clients.
//!
//! The server reads `json-rpc/requests` or `json-rpc.requests`, calls the
//! session dispatcher, and publishes the reply where that client already
//! reads it. Open, heartbeat, and close do not get a dispatcher reply.

#[cfg(any(feature = "mqtt", feature = "amqp"))]
use std::collections::HashMap;
use std::sync::Arc;

#[cfg(any(feature = "mqtt", feature = "amqp"))]
use json_rpc_transport::AssociationPermit;
use json_rpc_transport::{
    CancellationToken, Egress, JsonRpcProtocol, SessionProtocol, TransportContext, TransportError,
};

#[cfg(any(feature = "mqtt", feature = "amqp"))]
use crate::wire::SessionMeta;
#[cfg(any(feature = "mqtt", feature = "amqp"))]
use crate::wire::{self, Kind};
#[cfg(not(any(feature = "mqtt", feature = "amqp")))]
use crate::wire;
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
struct OpenSessions<P: JsonRpcProtocol> {
    protocol: Arc<P>,
    open: HashMap<String, (TransportContext, AssociationPermit)>,
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
impl<P: JsonRpcProtocol> OpenSessions<P> {
    fn new(protocol: Arc<P>) -> Self {
        Self {
            protocol,
            open: HashMap::new(),
        }
    }

    fn note(&mut self, kind: Kind, transport: &str, session_id: &str) {
        let context = context(transport, session_id);
        let key = context.connection_id.clone();
        match kind {
            Kind::Open => {
                if self.open.contains_key(&key) {
                    return;
                }
                let Some(permit) = self.protocol.try_admit() else {
                    return;
                };
                self.protocol.session_opened(&context);
                self.open.insert(key, (context, permit));
            }
            Kind::Close => {
                if let Some((context, permit)) = self.open.remove(&key) {
                    self.protocol.session_closed(&context);
                    drop(permit);
                }
            }
            Kind::Heartbeat | Kind::Push | Kind::Rpc => {}
        }
    }
}

#[cfg(any(feature = "mqtt", feature = "amqp"))]
impl<P: JsonRpcProtocol> Drop for OpenSessions<P> {
    fn drop(&mut self) {
        for (_, (context, permit)) in self.open.drain() {
            self.protocol.session_closed(&context);
            drop(permit);
        }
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
            let mut sessions = OpenSessions::new(protocol);
            let mut ready = Some(ready_tx);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => {
                        let _ = client.disconnect().await;
                        break;
                    }
                    event = eventloop.poll() => match event {
                        Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                            if client.subscribe(topic.clone(), QoS::AtLeastOnce).await.is_err() {
                                if let Some(ready) = ready.take() {
                                    let _ = ready.send(false);
                                }
                                break;
                            }
                        }
                        Ok(Event::Incoming(Incoming::SubAck(_))) => {
                            if let Some(ready) = ready.take() {
                                let _ = ready.send(true);
                            }
                        }
                        Ok(Event::Incoming(Incoming::Publish(packet))) => {
                            if packet.retain {
                                continue;
                            }
                            let _ = answer(&client, &mut sessions, &packet.payload).await;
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
        if message.kind != Kind::Rpc {
            sessions.note(message.kind, "mqtt", &session_id);
            return Ok(());
        }
        let Some((document, websocket)) = opened_rpc(&message.payload) else {
            return Ok(());
        };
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
            let mut sessions = OpenSessions::new(protocol);
            loop {
                let delivery = tokio::select! {
                    _ = cancel.cancelled() => break,
                    delivery = consumer.next() => delivery,
                };
                let Some(Ok(delivery)) = delivery else { break };
                let _ = answer(&channel, &mut sessions, &delivery).await;
                let _ = delivery.acker.ack(BasicAckOptions::default()).await;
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
        if kind != Kind::Rpc {
            sessions.note(kind, "amqp", &session_id);
            return Ok(());
        }
        let Some((document, websocket)) = opened_rpc(&delivery.data) else {
            return Ok(());
        };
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
}
