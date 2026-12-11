//! Live MQTT and AMQP brokers for dialects `"2.0"`, `"3.0"`, and `"4.0"`.
//!
//! Without features `mqtt` and `amqp` this file is empty, so a normal
//! `cargo test` does not start Docker. With those features the test publishes
//! loopback ports, starts `eclipse-mosquitto` and `rabbitmq`, and removes the
//! containers when it returns. A missing Docker engine does not fail the test.
//! An engine that reports no matching manifest for the pinned image does not
//! fail the test. The broker session runs where that image starts. A consumer
//! on the same `rumqttc` and `lapin` feeds one dialect [`RpcServer`] and
//! publishes the reply.

#![cfg(all(feature = "mqtt", feature = "amqp"))]

use std::{
    collections::HashMap,
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use futures_util::StreamExt;
use json_rpc::{
    CallEvent, CancellationToken, Dialect, DialectPreference, DialectSet, Egress, Feature,
    FeatureSet, JsonRpcProtocol, Message, MessageFlow, Options, RpcClient, RpcClientConfig,
    RpcClientTransport, RpcId, RpcServer, SessionProtocol, TransportContext, decode_message,
};
use json_rpc_iot::{
    AmqpClientTransport, AmqpConfig, MqttClientTransport, MqttConfig, WebSocketAmqpClientTransport,
    WebSocketMqttClientTransport,
};
use lapin::{
    BasicProperties, Confirmation, Connection, ConnectionProperties,
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions,
        ConfirmSelectOptions, QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
};
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS, SubscribeReasonCode};
use serde_json::{Value, json};
use tokio::{net::TcpStream, sync::mpsc, task::JoinHandle, time::Instant};

const FRAME_WAIT: Duration = Duration::from_secs(5);
const STREAM_BUFFER: usize = 32;
const REQUEST_TOPIC: &str = "json-rpc/requests";
const REQUEST_QUEUE: &str = "json-rpc.requests";
const V3_ONCE: &[u8] =
    br#"{"jsonrpc":"3.0","method":"once","params":{},"id":7,"options":{"stream":true}}"#;

#[tokio::test]
async fn broker_carriers_carry_2_0_3_0_and_4_0_on_one_connection() {
    if docker_engine_absent().await {
        return;
    }
    let mqtt_port = free_port();
    let amqp_port = free_port();
    let mqtt_name = format!("jsonrpc-mqtt-{}-{mqtt_port}", std::process::id());
    let amqp_name = format!("jsonrpc-amqp-{}-{amqp_port}", std::process::id());
    let Some(mqtt_box) = start_container(
        mqtt_name.clone(),
        vec![
            "-p".to_owned(),
            format!("127.0.0.1:{mqtt_port}:1883"),
            "eclipse-mosquitto:2.1.4-alpine".to_owned(),
            "mosquitto".to_owned(),
            "-c".to_owned(),
            "/mosquitto-no-auth.conf".to_owned(),
        ],
    )
    .await
    else {
        return;
    };
    let Some(amqp_box) = start_container(
        amqp_name.clone(),
        vec![
            "-p".to_owned(),
            format!("127.0.0.1:{amqp_port}:5672"),
            "-e".to_owned(),
            "RABBITMQ_DEFAULT_USER=rpc".to_owned(),
            "-e".to_owned(),
            "RABBITMQ_DEFAULT_PASS=rpc".to_owned(),
            "rabbitmq:3.13.7".to_owned(),
        ],
    )
    .await
    else {
        return;
    };
    wait_tcp(&mqtt_name, mqtt_port).await;
    wait_tcp(&amqp_name, amqp_port).await;
    let server = Arc::new(dialect_server());
    let mut mqtt_peer = mqtt_consumer(mqtt_port, Arc::clone(&server)).await;
    let mut amqp_peer = amqp_consumer(amqp_port, Arc::clone(&server)).await;
    let calls =
        tokio::time::timeout(Duration::from_secs(60), run_carriers(mqtt_port, amqp_port)).await;
    mqtt_peer.observe().await;
    amqp_peer.observe().await;
    calls.unwrap_or_else(|_| panic!("broker dialects timed out"));
    drop(mqtt_peer);
    drop(amqp_peer);
    drop(mqtt_box);
    drop(amqp_box);
}

async fn run_carriers(mqtt_port: u16, amqp_port: u16) {
    let mqtt_config = MqttConfig {
        // rumqttc rejects a URL that omits `client_id`. The library replaces that id.
        broker_url: format!("mqtt://127.0.0.1:{mqtt_port}?client_id=broker-test"),
        ..MqttConfig::default()
    };
    let mqtt = MqttClientTransport::connect_with_config(mqtt_config.clone())
        .await
        .unwrap_or_else(|error| panic!("mqtt: {error}"));
    three_calls("mqtt", mqtt).await;
    let websocket = WebSocketMqttClientTransport::connect_with_config(mqtt_config)
        .await
        .unwrap_or_else(|error| panic!("ws-mqtt: {error}"));
    three_calls("ws-mqtt", websocket).await;

    let amqp_config = AmqpConfig {
        broker_url: format!("amqp://rpc:rpc@127.0.0.1:{amqp_port}/%2f"),
        ..AmqpConfig::default()
    };
    let amqp = AmqpClientTransport::connect_with_config(amqp_config.clone())
        .await
        .unwrap_or_else(|error| panic!("amqp: {error}"));
    three_calls("amqp", amqp).await;
    let websocket = WebSocketAmqpClientTransport::connect_with_config(amqp_config)
        .await
        .unwrap_or_else(|error| panic!("ws-amqp: {error}"));
    three_calls("ws-amqp", websocket).await;
}

fn dialect_server() -> RpcServer {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build();
    server.enable_dialect_3();
    server.enable_dialect_4();
    server
        .register_stream("once", |_params, sink| async move {
            let out = sink.accept().await.expect("accept");
            out.ack().await.expect("ack");
            out.chunk(json!("one")).await.expect("chunk");
            out.finish(json!("done")).await.expect("finish");
        })
        .unwrap();
    server
        .register_stream("logs", |_params, sink| async move {
            let out = sink.accept().await.expect("accept");
            out.chunk(json!("Log entry 1")).await.expect("chunk 0");
            out.chunk(json!("Log entry 2")).await.expect("chunk 1");
            out.finish(json!("End of logs")).await.expect("finish");
        })
        .unwrap();
    server
}

fn offer_stream() -> DialectPreference {
    let mut dialects = DialectSet::v2_only();
    dialects.insert(Dialect::V3);
    dialects.insert(Dialect::V4);
    let mut features = FeatureSet::default();
    features.insert(Feature::Stream);
    features.insert(Feature::Ack);
    features.insert(Feature::Abort);
    DialectPreference::Offer { dialects, features }
}

fn client_config(dialect: DialectPreference) -> RpcClientConfig {
    RpcClientConfig {
        dialect,
        request_timeout: FRAME_WAIT,
        ..RpcClientConfig::default()
    }
}

async fn three_calls<T>(name: &str, transport: T)
where
    T: RpcClientTransport,
{
    let transport = Arc::new(transport);
    assert_eq!(
        transport.message_flow(),
        MessageFlow::OrderedDuplex,
        "{name}"
    );
    echo_v2(name, Arc::clone(&transport)).await;
    stream_v3(name, transport.as_ref()).await;
    stream_v4(name, transport).await;
}

async fn echo_v2<T>(name: &str, transport: Arc<T>)
where
    T: RpcClientTransport,
{
    let client = RpcClient::new_with_config(transport, client_config(DialectPreference::StayV2))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    let value = client
        .request_value("echo", Some(json!(["ok"])))
        .await
        .unwrap_or_else(|error| panic!("{name}: 2.0 echo: {error}"));
    assert_eq!(value, json!(["ok"]), "{name}");
}

async fn stream_v3<T>(name: &str, transport: &T)
where
    T: RpcClientTransport,
{
    let cancel = CancellationToken::new();
    let mut exchange = transport
        .open_exchange(Bytes::from_static(V3_ONCE), cancel.clone(), 8)
        .await
        .unwrap_or_else(|error| panic!("{name}: 3.0 exchange: {error}"));
    let mut frames = Vec::new();
    while frames.len() < 3 {
        let item = tokio::time::timeout(FRAME_WAIT, exchange.recv())
            .await
            .unwrap_or_else(|_| panic!("{name}: 3.0 frame timed out"));
        let Some(item) = item else {
            panic!("{name}: 3.0 exchange closed after {} frames", frames.len());
        };
        let bytes = item.unwrap_or_else(|error| panic!("{name}: 3.0 frame: {error}"));
        let message = decode_frame(name, &bytes);
        let terminal = matches!(
            message,
            Message::StreamEnd(_) | Message::Success(_) | Message::Failure(_)
        );
        frames.push(message);
        if terminal {
            break;
        }
    }
    assert_eq!(frames.len(), 3, "{name}: 3.0 frames: {frames:?}");
    match &frames[0] {
        Message::Ack(ack) => {
            assert_eq!(ack.dialect, Dialect::V3, "{name}");
            assert_eq!(ack.id, RpcId::number(7), "{name}");
            assert_eq!(json_text(ack.body.as_str()), json!({}), "{name}");
        }
        other => panic!("{name}: expected ack, got {other:?}"),
    }
    match &frames[1] {
        Message::StreamChunk(chunk) => {
            assert_eq!(chunk.dialect, Dialect::V3, "{name}");
            assert_eq!(chunk.id, RpcId::number(7), "{name}");
            assert!(chunk.seq.is_none(), "{name}: {chunk:?}");
            assert_eq!(json_text(chunk.data.as_str()), json!("one"), "{name}");
        }
        other => panic!("{name}: expected one stream frame, got {other:?}"),
    }
    match &frames[2] {
        Message::StreamEnd(end) => {
            assert_eq!(end.dialect, Dialect::V3, "{name}");
            assert_eq!(end.id, RpcId::number(7), "{name}");
            assert!(end.seq.is_none(), "{name}: {end:?}");
            assert!(end.error.is_none(), "{name}: {end:?}");
            let result = end
                .result
                .as_ref()
                .unwrap_or_else(|| panic!("{name}: missing result"));
            assert_eq!(json_text(result.as_str()), json!("done"), "{name}");
        }
        other => panic!("{name}: expected terminal result, got {other:?}"),
    }
    cancel.cancel();
}

async fn stream_v4<T>(name: &str, transport: Arc<T>)
where
    T: RpcClientTransport,
{
    let client = RpcClient::new_with_config(transport, client_config(offer_stream()))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    let mut events = client
        .request_observed("logs", Some(json!({})), Some(Options::open_stream()))
        .await
        .unwrap_or_else(|error| panic!("{name}: 4.0 stream: {error}"));
    assert_eq!(
        next_event(name, &mut events).await,
        CallEvent::Chunk {
            seq: Some(0),
            data: json!("Log entry 1"),
        },
        "{name}"
    );
    assert_eq!(
        next_event(name, &mut events).await,
        CallEvent::Chunk {
            seq: Some(1),
            data: json!("Log entry 2"),
        },
        "{name}"
    );
    assert_eq!(
        next_event(name, &mut events).await,
        CallEvent::Success(json!("End of logs")),
        "{name}"
    );
}

async fn next_event(name: &str, events: &mut mpsc::Receiver<CallEvent>) -> CallEvent {
    tokio::time::timeout(FRAME_WAIT, events.recv())
        .await
        .unwrap_or_else(|_| panic!("{name}: 4.0 event timed out"))
        .unwrap_or_else(|| panic!("{name}: 4.0 call closed"))
}

fn decode_frame(name: &str, bytes: &[u8]) -> Message<'static> {
    let text = std::str::from_utf8(bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
    let trimmed = text.trim();
    let mut allowed = DialectSet::v2_only();
    allowed.insert(Dialect::V3);
    allowed.insert(Dialect::V4);
    decode_message(trimmed.as_bytes(), allowed)
        .unwrap_or_else(|error| panic!("{name}: {error:?} body={trimmed}"))
        .into_owned()
}

fn json_text(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or_else(|error| panic!("{error}: {raw}"))
}

struct Sessions {
    server: Arc<RpcServer>,
    transport: &'static str,
    open: HashMap<String, TransportContext>,
}

impl Sessions {
    fn new(server: Arc<RpcServer>, transport: &'static str) -> Self {
        Self {
            server,
            transport,
            open: HashMap::new(),
        }
    }

    fn ensure(&mut self, session_id: &str) -> TransportContext {
        if let Some(context) = self.open.get(session_id) {
            return context.clone();
        }
        let context = TransportContext {
            transport: self.transport.to_owned(),
            connection_id: session_id.to_owned(),
        };
        self.server.session_opened(&context);
        self.open.insert(session_id.to_owned(), context.clone());
        context
    }

    fn close(&mut self, session_id: &str) {
        if let Some(context) = self.open.remove(session_id) {
            self.server.session_closed(&context);
        }
    }

    async fn documents(
        &mut self,
        session_id: &str,
        document: &[u8],
        correlation: &str,
    ) -> Vec<Bytes> {
        let context = self.ensure(session_id);
        if correlation.is_empty() {
            let _ = self
                .server
                .handle_message_with_context(document, &context)
                .await;
            return Vec::new();
        }
        response_frames(self.server.as_ref(), &context, document).await
    }
}

async fn response_frames(
    server: &RpcServer,
    context: &TransportContext,
    document: &[u8],
) -> Vec<Bytes> {
    if !request_is_stream(document) {
        return match server.handle_message_with_context(document, context).await {
            Some(body) => vec![body],
            None => Vec::new(),
        };
    }
    let (egress, mut incoming) = Egress::channel(STREAM_BUFFER);
    let pending = server.on_message(document, &egress, context);
    tokio::pin!(pending);
    let mut frames = Vec::new();
    let mut incoming_open = true;
    loop {
        tokio::select! {
            biased;
            frame = incoming.recv(), if incoming_open => {
                match frame {
                    Some(frame) => frames.push(frame),
                    None => incoming_open = false,
                }
            }
            result = &mut pending => {
                while let Ok(frame) = incoming.try_recv() {
                    frames.push(frame);
                }
                if let Ok(Some(body)) = result {
                    frames.push(body);
                }
                break;
            }
        }
    }
    frames
}

fn request_is_stream(body: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let Some(stream) = value
        .get("options")
        .and_then(|options| options.get("stream"))
    else {
        return false;
    };
    !matches!(stream, Value::Bool(false) | Value::Null)
}

struct Peer {
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl Peer {
    async fn observe(&mut self) {
        let Some(task) = self.task.as_ref() else {
            return;
        };
        if !task.is_finished() {
            return;
        }
        let Some(task) = self.task.take() else {
            return;
        };
        match task.await {
            Ok(()) => {}
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => panic!("broker consumer ended: {error}"),
        }
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn mqtt_consumer(port: u16, server: Arc<RpcServer>) -> Peer {
    let mut options = MqttOptions::new(
        format!("rpc-broker-{}", std::process::id()),
        "127.0.0.1",
        port,
    );
    options.set_clean_session(true);
    options.set_keep_alive(Duration::from_secs(15));
    let (client, mut eventloop) = AsyncClient::new(options, 64);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        let mut sessions = Sessions::new(server, "mqtt");
        let mut ready = Some(ready_tx);
        loop {
            let event = tokio::select! {
                _ = cancel.cancelled() => break,
                event = eventloop.poll() => event,
            };
            match event {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    client
                        .subscribe(REQUEST_TOPIC, QoS::AtLeastOnce)
                        .await
                        .unwrap_or_else(|error| panic!("mqtt subscribe: {error}"));
                }
                Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                    let rejected = ack
                        .return_codes
                        .iter()
                        .any(|code| matches!(code, SubscribeReasonCode::Failure));
                    assert!(!rejected, "mqtt subscribe rejected");
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(());
                    }
                }
                Ok(Event::Incoming(Incoming::Publish(packet))) => {
                    if packet.retain {
                        continue;
                    }
                    on_mqtt(&client, &mut sessions, &packet.payload).await;
                }
                Ok(_) => {}
                Err(error) => panic!("mqtt poll: {error}"),
            }
        }
    });
    let mut peer = Peer {
        stop,
        task: Some(task),
    };
    wait_ready(ready_rx, &mut peer, Duration::from_secs(15), "mqtt").await;
    peer
}

async fn on_mqtt(client: &AsyncClient, sessions: &mut Sessions, payload: &[u8]) {
    let Some(envelope) = decode_envelope(payload) else {
        return;
    };
    let replies = broker_replies(
        sessions,
        &envelope.kind,
        &envelope.session_id,
        &envelope.payload,
        &envelope.correlation_id,
    )
    .await;
    if replies.is_empty() {
        return;
    }
    let Some(reply_to) = envelope.reply_to else {
        panic!("mqtt rpc reply has no reply_to");
    };
    for (body, _websocket) in replies {
        let encoded = encode_mqtt_reply(
            &body,
            &envelope.correlation_id,
            &envelope.session_id,
            &reply_to,
        );
        client
            .publish(reply_to.clone(), QoS::AtLeastOnce, false, encoded)
            .await
            .unwrap_or_else(|error| panic!("mqtt publish: {error}"));
    }
}

async fn amqp_consumer(port: u16, server: Arc<RpcServer>) -> Peer {
    let url = format!("amqp://rpc:rpc@127.0.0.1:{port}/%2f");
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        let connection = connect_rabbit(&url, &cancel).await;
        let channel = connection
            .create_channel()
            .await
            .unwrap_or_else(|error| panic!("amqp channel: {error}"));
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await
            .unwrap_or_else(|error| panic!("amqp confirm: {error}"));
        channel
            .basic_qos(64, BasicQosOptions::default())
            .await
            .unwrap_or_else(|error| panic!("amqp qos: {error}"));
        channel
            .queue_declare(
                REQUEST_QUEUE.into(),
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
            .unwrap_or_else(|error| panic!("amqp queue: {error}"));
        let mut consumer = channel
            .basic_consume(
                REQUEST_QUEUE.into(),
                format!("rpc-broker-{}", std::process::id()).into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await
            .unwrap_or_else(|error| panic!("amqp consume: {error}"));
        let _ = ready_tx.send(());
        let mut sessions = Sessions::new(server, "amqp");
        loop {
            let delivery = tokio::select! {
                _ = cancel.cancelled() => break,
                delivery = consumer.next() => delivery,
            };
            let Some(delivery) = delivery else {
                break;
            };
            let delivery = delivery.unwrap_or_else(|error| panic!("amqp delivery: {error}"));
            on_amqp(&channel, &mut sessions, &delivery).await;
            delivery
                .acker
                .ack(BasicAckOptions::default())
                .await
                .unwrap_or_else(|error| panic!("amqp ack: {error}"));
        }
    });
    let mut peer = Peer {
        stop,
        task: Some(task),
    };
    wait_ready(ready_rx, &mut peer, Duration::from_secs(50), "amqp").await;
    peer
}

async fn connect_rabbit(url: &str, stop: &CancellationToken) -> Connection {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        if stop.is_cancelled() {
            panic!("amqp consumer stopped");
        }
        match Connection::connect(url, ConnectionProperties::default()).await {
            Ok(connection) => return connection,
            Err(error) => {
                if Instant::now() >= deadline {
                    panic!("amqp connect: {error}");
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }
}

async fn on_amqp(
    channel: &lapin::Channel,
    sessions: &mut Sessions,
    delivery: &lapin::message::Delivery,
) {
    let (kind, session_id) = amqp_meta(delivery.properties.headers().as_ref());
    let correlation = delivery
        .properties
        .correlation_id()
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    let replies = broker_replies(sessions, &kind, &session_id, &delivery.data, &correlation).await;
    if replies.is_empty() {
        return;
    }
    let Some(reply_to) = delivery
        .properties
        .reply_to()
        .as_ref()
        .map(ToString::to_string)
    else {
        panic!("amqp rpc reply has no reply_to");
    };
    for (body, websocket) in replies {
        publish_amqp(
            channel,
            &reply_to,
            &correlation,
            &session_id,
            &body,
            websocket,
        )
        .await;
    }
}

async fn broker_replies(
    sessions: &mut Sessions,
    kind: &str,
    session_id: &str,
    payload: &[u8],
    correlation: &str,
) -> Vec<(Vec<u8>, bool)> {
    match kind {
        "open" => {
            assert!(!session_id.is_empty(), "open without session.id");
            let _ = sessions.ensure(session_id);
            Vec::new()
        }
        "close" => {
            sessions.close(session_id);
            Vec::new()
        }
        "heartbeat" | "push" => Vec::new(),
        _ => {
            if session_id.is_empty() {
                panic!("broker rpc is missing session.id");
            }
            let (document, websocket) = unwrap_payload(payload);
            let frames = sessions.documents(session_id, &document, correlation).await;
            frames
                .into_iter()
                .map(|frame| {
                    let body = if websocket {
                        encode_wsu2(&frame)
                    } else {
                        frame.to_vec()
                    };
                    (body, websocket)
                })
                .collect()
        }
    }
}

fn unwrap_payload(payload: &[u8]) -> (Vec<u8>, bool) {
    if payload.starts_with(b"WSU2") {
        (decode_wsu2(payload), true)
    } else {
        (payload.to_vec(), false)
    }
}

fn encode_wsu2(document: &[u8]) -> Vec<u8> {
    let kind = if std::str::from_utf8(document).is_ok() {
        1
    } else {
        2
    };
    let len = u32::try_from(document.len()).unwrap_or_else(|_| panic!("WSU2 length"));
    let mut bytes = Vec::with_capacity(10 + document.len());
    bytes.extend_from_slice(b"WSU2");
    bytes.push(1);
    bytes.push(kind);
    bytes.extend_from_slice(&len.to_be_bytes());
    bytes.extend_from_slice(document);
    bytes
}

fn decode_wsu2(bytes: &[u8]) -> Vec<u8> {
    assert!(bytes.len() >= 10, "short WSU2");
    assert_eq!(&bytes[..4], b"WSU2");
    assert_eq!(bytes[4], 1, "WSU2 version");
    let kind = bytes[5];
    assert!(kind == 1 || kind == 2, "WSU2 kind {kind}");
    let len = u32::from_be_bytes(bytes[6..10].try_into().unwrap()) as usize;
    assert_eq!(bytes.len(), 10 + len, "WSU2 length");
    if kind == 1 {
        assert!(std::str::from_utf8(&bytes[10..]).is_ok(), "WSU2 text");
    }
    bytes[10..].to_vec()
}

fn encode_mqtt_reply(body: &[u8], correlation: &str, session_id: &str, push_to: &str) -> Vec<u8> {
    let mut object = serde_json::Map::new();
    object.insert(
        "payload".to_owned(),
        serde_json::to_value(body).unwrap_or_else(|error| panic!("mqtt payload: {error}")),
    );
    object.insert(
        "correlation_id".to_owned(),
        Value::String(correlation.to_owned()),
    );
    object.insert("control".to_owned(), Value::Bool(false));
    object.insert(
        "metadata".to_owned(),
        json!({
            "session": { "id": session_id, "push_to": push_to },
            "kind": "rpc",
        }),
    );
    serde_json::to_vec(&Value::Object(object))
        .unwrap_or_else(|error| panic!("mqtt envelope: {error}"))
}

struct Envelope {
    payload: Vec<u8>,
    reply_to: Option<String>,
    correlation_id: String,
    kind: String,
    session_id: String,
}

fn decode_envelope(bytes: &[u8]) -> Option<Envelope> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let payload = bytes_field(value.get("payload")?)?;
    let kind = value
        .pointer("/metadata/kind")
        .and_then(Value::as_str)
        .unwrap_or("rpc")
        .to_owned();
    let session_id = value
        .pointer("/metadata/session/id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let reply_to = value
        .get("reply_to")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let correlation_id = value
        .get("correlation_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    Some(Envelope {
        payload,
        reply_to,
        correlation_id,
        kind,
        session_id,
    })
}

fn bytes_field(value: &Value) -> Option<Vec<u8>> {
    let items = value.as_array()?;
    let mut payload = Vec::with_capacity(items.len());
    for item in items {
        payload.push(u8::try_from(item.as_u64()?).ok()?);
    }
    Some(payload)
}

fn amqp_meta(headers: Option<&FieldTable>) -> (String, String) {
    let Some(headers) = headers else {
        return ("rpc".to_owned(), String::new());
    };
    let Some(AMQPValue::LongString(text)) = headers.inner().get("json-rpc-session") else {
        return ("rpc".to_owned(), String::new());
    };
    let Ok(value) = serde_json::from_slice::<Value>(text.as_bytes()) else {
        return ("rpc".to_owned(), String::new());
    };
    let kind = value
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("rpc")
        .to_owned();
    let id = value
        .pointer("/session/id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    (kind, id)
}

async fn publish_amqp(
    channel: &lapin::Channel,
    reply_to: &str,
    correlation: &str,
    session_id: &str,
    body: &[u8],
    websocket: bool,
) {
    let session_json = serde_json::to_vec(&json!({
        "session": { "id": session_id, "push_to": reply_to },
        "kind": "rpc",
    }))
    .unwrap_or_else(|error| panic!("amqp meta: {error}"));
    let mut properties = BasicProperties::default()
        .with_correlation_id(correlation.to_owned().into())
        .with_type("json-rpc".into());
    if !websocket {
        properties = properties.with_content_type("application/json".into());
    }
    let mut headers = FieldTable::default();
    headers.insert(
        "json-rpc-session".into(),
        AMQPValue::LongString(session_json.into()),
    );
    properties = properties.with_headers(headers);
    let confirmation = channel
        .basic_publish(
            "".into(),
            reply_to.into(),
            BasicPublishOptions {
                mandatory: true,
                immediate: false,
            },
            body,
            properties,
        )
        .await
        .unwrap_or_else(|error| panic!("amqp publish: {error}"))
        .await
        .unwrap_or_else(|error| panic!("amqp confirm: {error}"));
    assert!(
        matches!(confirmation, Confirmation::Ack(None)),
        "amqp publication rejected: {confirmation:?}"
    );
}

async fn wait_ready(
    ready: tokio::sync::oneshot::Receiver<()>,
    peer: &mut Peer,
    limit: Duration,
    name: &str,
) {
    match tokio::time::timeout(limit, ready).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            peer.observe().await;
            panic!("{name} consumer ended before subscribe");
        }
        Err(_) => panic!("{name} consumer did not subscribe"),
    }
}

fn free_port() -> u16 {
    let listener =
        std::net::TcpListener::bind("127.0.0.1:0").unwrap_or_else(|error| panic!("bind: {error}"));
    listener
        .local_addr()
        .unwrap_or_else(|error| panic!("local addr: {error}"))
        .port()
}

struct Container {
    name: String,
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.name])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

async fn start_container(name: String, args: Vec<String>) -> Option<Container> {
    let mut command = vec![
        "run".to_owned(),
        "-d".to_owned(),
        "--name".to_owned(),
        name.clone(),
        "--rm".to_owned(),
    ];
    command.extend(args);
    let output = docker(command).await;
    if !output.status.success() {
        let text = output_text(&output);
        if text.contains("no matching manifest") {
            return None;
        }
        panic!("docker run {name} failed: {text}");
    }
    Some(Container { name })
}

async fn wait_tcp(name: &str, port: u16) {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        if !container_running(name).await {
            panic!("{name} exited\n{}", container_logs(name).await);
        }
        if Instant::now() >= deadline {
            panic!(
                "{name} did not accept 127.0.0.1:{port}\n{}",
                container_logs(name).await
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn container_running(name: &str) -> bool {
    let output = docker(vec![
        "inspect".to_owned(),
        "-f".to_owned(),
        "{{.State.Running}}".to_owned(),
        name.to_owned(),
    ])
    .await;
    output.status.success() && String::from_utf8_lossy(&output.stdout).trim() == "true"
}

async fn container_logs(name: &str) -> String {
    let output = docker(vec!["logs".to_owned(), name.to_owned()]).await;
    output_text(&output)
}

async fn docker_engine_absent() -> bool {
    let output = tokio::task::spawn_blocking(|| {
        Command::new("docker")
            .arg("info")
            .stdin(Stdio::null())
            .output()
    })
    .await
    .unwrap_or_else(|error| panic!("docker info task: {error}"));
    match output {
        Err(_) => true,
        Ok(output) if output.status.success() => false,
        Ok(output) => {
            let text = output_text(&output);
            text.contains("docker_engine")
                || text.contains("Cannot connect to the Docker daemon")
                || text.contains("Is the docker daemon running")
                || text.contains("error during connect")
        }
    }
}

async fn docker(args: Vec<String>) -> std::process::Output {
    let display = args.join(" ");
    tokio::task::spawn_blocking(move || {
        Command::new("docker")
            .args(&args)
            .output()
            .unwrap_or_else(|error| {
                panic!("docker {display}: {error}");
            })
    })
    .await
    .unwrap_or_else(|error| panic!("docker task: {error}"))
}

fn output_text(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stderr),
        String::from_utf8_lossy(&output.stdout)
    )
}
