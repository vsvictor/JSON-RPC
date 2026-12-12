//! External Mosquitto and RabbitMQ witnesses.
//!
//! Compiled only with feature `mqtt` or `amqp`. A missing broker URL fails
//! the test. On Windows the suite has no broker, so an unset URL returns.
//! This file does not start compose and does not print the URL.

#[cfg(any(feature = "mqtt", feature = "amqp"))]
mod witness {
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use json_rpc_transport::{
        Egress, JsonRpcProtocol, ProtocolFuture, SessionFuture, SessionProtocol, TransportContext,
    };
    use tokio::sync::{MutexGuard, Notify, mpsc};

    const OPERATION: Duration = Duration::from_secs(5);
    const HEARTBEAT: Duration = Duration::from_secs(60);
    const REPLY: &[u8] = br#"{"jsonrpc":"2.0","result":"ok","id":1}"#;
    const FOREIGN_PREFIX: &[u8] = b"json-rpc-2/replies/";

    async fn lock() -> MutexGuard<'static, ()> {
        static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        LOCK.lock().await
    }

    fn stamp() -> u64 {
        static N: AtomicU64 = AtomicU64::new(1);
        N.fetch_add(1, Ordering::Relaxed)
    }

    fn require_env(name: &str) -> Option<String> {
        // The CI step on Ubuntu reads the panic sentence. windows-latest runs
        // `cargo test` with no broker URL, and that absence is not a failure.
        match std::env::var(name) {
            Ok(value) if !value.trim().is_empty() => Some(value),
            Ok(_) => panic!("{name} is not set"),
            Err(_) if cfg!(windows) => None,
            Err(_) => panic!("{name} is not set"),
        }
    }

    fn replace_password(url: &str, schemes: &[&str]) -> String {
        let Some(scheme) = schemes
            .iter()
            .copied()
            .find(|scheme| url.starts_with(scheme))
        else {
            panic!("broker URL scheme is not accepted");
        };
        let rest = &url[scheme.len()..];
        let Some(at) = rest.rfind('@') else {
            panic!("broker URL has no user");
        };
        let userinfo = &rest[..at];
        let Some(colon) = userinfo.find(':') else {
            panic!("broker URL has no user");
        };
        let user = &userinfo[..colon];
        if user.is_empty() {
            panic!("broker URL has no user");
        }
        format!("{scheme}{user}:wrong-password{}", &rest[at..])
    }

    fn forbid_foreign(bytes: &[u8]) {
        let found = bytes
            .windows(FOREIGN_PREFIX.len())
            .any(|window| window == FOREIGN_PREFIX);
        assert!(!found, "wire carries json-rpc-2/replies/");
    }

    fn request(method: &str) -> Vec<u8> {
        format!(r#"{{"jsonrpc":"2.0","method":"{method}","id":1}}"#).into_bytes()
    }

    fn assert_redacted(text: &str, schemes: &[&str]) {
        assert!(text.contains("<redacted>"), "Debug redacts the broker URL");
        assert!(
            !text.contains("wrong-password"),
            "Debug redacts the password"
        );
        for scheme in schemes {
            assert!(!text.contains(scheme), "Debug redacts the broker URL");
        }
    }

    struct Count {
        calls: AtomicUsize,
        opened: AtomicUsize,
        block_first: bool,
        release: Notify,
    }

    impl Count {
        fn watching() -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                opened: AtomicUsize::new(0),
                block_first: false,
                release: Notify::new(),
            })
        }

        fn hanging() -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                opened: AtomicUsize::new(0),
                block_first: true,
                release: Notify::new(),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn opened(&self) -> usize {
            self.opened.load(Ordering::SeqCst)
        }
    }

    impl JsonRpcProtocol for Count {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            Box::pin(async { None })
        }

        fn session_opened(&self, _context: &TransportContext) {
            self.opened.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl SessionProtocol for Count {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            egress: &'a Egress,
            context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            let _ = (input, egress, context);
            Box::pin(async move {
                let previous = self.calls.fetch_add(1, Ordering::SeqCst);
                if self.block_first && previous == 0 {
                    self.release.notified().await;
                }
                Ok(Some(Bytes::from_static(REPLY)))
            })
        }
    }

    async fn wait_calls(gate: &Count, want: usize) {
        let deadline = tokio::time::Instant::now() + OPERATION;
        loop {
            if gate.calls() >= want {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("handler count stayed below the expected call");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn assert_waiter_closed(
        mut rx: mpsc::Receiver<Result<Bytes, json_rpc_transport::TransportError>>,
    ) {
        match tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
            Ok(None) | Ok(Some(Err(_))) => {}
            Ok(Some(Ok(_))) => panic!("hung request returned a body"),
            Err(_) => panic!("hung request is still waiting"),
        }
    }

    async fn read_terminal(
        mut rx: mpsc::Receiver<Result<Bytes, json_rpc_transport::TransportError>>,
    ) -> Bytes {
        let body = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match rx.recv().await {
                    Some(Ok(bytes)) => {
                        let parsed = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
                        if parsed
                            .as_ref()
                            .and_then(|value| value.get("result"))
                            .is_some()
                        {
                            return bytes;
                        }
                    }
                    Some(Err(_)) | None => panic!("second request ended without a result"),
                }
            }
        })
        .await;
        match body {
            Ok(bytes) => bytes,
            Err(_) => panic!("second request timed out"),
        }
    }

    #[test]
    fn compose_pins_explicit_broker_images() {
        let compose = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/brokers/compose.yaml");
        let text = std::fs::read_to_string(&compose).expect("compose fixture is missing");
        let images: Vec<&str> = text
            .lines()
            .map(str::trim)
            .filter(|line| line.starts_with("image:"))
            .collect();
        assert_eq!(
            images,
            vec![
                "image: eclipse-mosquitto:2.1.4-alpine",
                "image: rabbitmq:3.13.7",
            ]
        );
    }

    fn compose_restart(service: &str) {
        let compose = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/brokers/compose.yaml");
        assert!(compose.is_file(), "compose fixture is missing");
        let status = Command::new("docker")
            .arg("compose")
            .arg("-f")
            .arg(&compose)
            .arg("restart")
            .arg(service)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        match status {
            Ok(status) if status.success() => {}
            Ok(_) => panic!("compose restart failed"),
            Err(_) => panic!("docker is missing"),
        }
    }

    #[cfg(feature = "mqtt")]
    mod mqtt_witness {
        use std::time::Duration;

        use bytes::Bytes;
        use json_rpc_iot::{
            MqttClientTransport, MqttConfig, WebSocketMqttClientTransport, serve_mqtt,
        };
        use json_rpc_transport::{CancellationToken, RpcClientTransport};
        use tokio::sync::mpsc;

        use super::{
            Count, HEARTBEAT, OPERATION, assert_redacted, assert_waiter_closed, compose_restart,
            forbid_foreign, lock, read_terminal, replace_password, request, require_env, stamp,
            wait_calls,
        };

        fn topic(label: &str) -> String {
            format!(
                "json-rpc/requests/{label}-{}-{}",
                std::process::id(),
                stamp()
            )
        }

        fn config(url: &str, topic: &str) -> MqttConfig {
            MqttConfig {
                broker_url: url.to_owned(),
                request_topic: topic.to_owned(),
                operation_timeout: OPERATION,
                heartbeat_interval: HEARTBEAT,
                ca_certificate: None,
            }
        }

        fn ensure_client_id(url: &str) -> String {
            if url.contains("client_id=") {
                url.to_owned()
            } else if url.contains('?') {
                format!("{url}&client_id=rpc")
            } else {
                format!("{url}?client_id=rpc")
            }
        }

        async fn sniff(url: &str, topic: &str) -> mpsc::Receiver<Vec<u8>> {
            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
            let (tx, rx) = mpsc::channel(32);
            let topic = topic.to_owned();
            let mut options = match rumqttc::MqttOptions::parse_url(ensure_client_id(url)) {
                Ok(options) => options,
                Err(_) => panic!("invalid MQTT broker URL"),
            };
            options.set_client_id(format!("sniff-{}-{}", std::process::id(), stamp()));
            options.set_clean_session(true);
            options.set_keep_alive(Duration::from_secs(15));
            let (client, mut eventloop) = rumqttc::AsyncClient::new(options, 64);
            tokio::spawn(async move {
                let mut ready = Some(ready_tx);
                loop {
                    match eventloop.poll().await {
                        Ok(rumqttc::Event::Incoming(rumqttc::Incoming::ConnAck(_))) => {
                            if client
                                .subscribe(topic.clone(), rumqttc::QoS::AtLeastOnce)
                                .await
                                .is_err()
                            {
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
                            let _ = tx.send(packet.payload.to_vec()).await;
                        }
                        Ok(_) => {}
                        Err(_) => {
                            if let Some(ready) = ready.take() {
                                let _ = ready.send(false);
                            }
                            break;
                        }
                    }
                }
            });
            match tokio::time::timeout(OPERATION, ready_rx).await {
                Ok(Ok(true)) => rx,
                _ => panic!("MQTT connect or subscribe failed"),
            }
        }

        fn payload_bytes(value: &serde_json::Value) -> Vec<u8> {
            let Some(items) = value.get("payload").and_then(|item| item.as_array()) else {
                panic!("MQTT payload is not a byte array");
            };
            items
                .iter()
                .map(|item| {
                    let Some(byte) = item.as_u64() else {
                        panic!("MQTT payload is not a byte array");
                    };
                    if byte > 255 {
                        panic!("MQTT payload is not a byte array");
                    }
                    byte as u8
                })
                .collect()
        }

        fn assert_rpc_envelope(value: &serde_json::Value, payload: &[u8]) {
            assert_ne!(payload, b"", "MQTT rpc payload is empty");
            let reply_to = value
                .get("reply_to")
                .and_then(|item| item.as_str())
                .unwrap_or("");
            assert!(
                reply_to.starts_with("json-rpc/replies/"),
                "reply root is json-rpc/replies/"
            );
            assert!(!reply_to.contains("json-rpc-2/replies/"));
            let correlation = value
                .get("correlation_id")
                .and_then(|item| item.as_str())
                .unwrap_or("");
            assert!(!correlation.is_empty(), "correlation_id is set");
            assert_eq!(
                value.get("control").and_then(|item| item.as_bool()),
                Some(false)
            );
            let session_id = value
                .pointer("/metadata/session/id")
                .and_then(|item| item.as_str())
                .unwrap_or("");
            let push_to = value
                .pointer("/metadata/session/push_to")
                .and_then(|item| item.as_str())
                .unwrap_or("");
            let kind = value
                .pointer("/metadata/kind")
                .and_then(|item| item.as_str())
                .unwrap_or("");
            assert!(!session_id.is_empty(), "session.id is set");
            assert_eq!(push_to, reply_to);
            assert!(push_to.starts_with("json-rpc/replies/"));
            assert_eq!(kind, "rpc");
        }

        async fn capture(url: &str, topic: &str, document: &[u8], websocket: bool) -> Vec<u8> {
            let mut frames = sniff(url, topic).await;
            let settings = config(url, topic);
            let exchange = if websocket {
                let client = match WebSocketMqttClientTransport::connect_with_config(settings).await
                {
                    Ok(client) => client,
                    Err(_) => panic!("MQTT connect or subscribe failed"),
                };
                match RpcClientTransport::open_exchange(
                    &client,
                    Bytes::from(document.to_vec()),
                    CancellationToken::new(),
                    4,
                )
                .await
                {
                    Ok(rx) => rx,
                    Err(_) => panic!("broker operation failed"),
                }
            } else {
                let client = match MqttClientTransport::connect_with_config(settings).await {
                    Ok(client) => client,
                    Err(_) => panic!("MQTT connect or subscribe failed"),
                };
                match RpcClientTransport::open_exchange(
                    &client,
                    Bytes::from(document.to_vec()),
                    CancellationToken::new(),
                    4,
                )
                .await
                {
                    Ok(rx) => rx,
                    Err(_) => panic!("broker operation failed"),
                }
            };
            let deadline = tokio::time::Instant::now() + OPERATION;
            let payload = loop {
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                if left.is_zero() {
                    panic!("MQTT frame timed out");
                }
                let frame = match tokio::time::timeout(left, frames.recv()).await {
                    Ok(Some(frame)) => frame,
                    _ => panic!("MQTT frame timed out"),
                };
                forbid_foreign(&frame);
                let value: serde_json::Value = match serde_json::from_slice(&frame) {
                    Ok(value) => value,
                    Err(_) => panic!("MQTT body is not the envelope"),
                };
                let payload = payload_bytes(&value);
                let matched = if websocket {
                    payload.starts_with(b"WSU2")
                        && payload
                            .windows(document.len())
                            .any(|window| window == document)
                } else {
                    payload == document
                };
                if matched {
                    if websocket {
                        assert_ne!(payload, document, "ws-mqtt payload is the raw document");
                        assert!(
                            payload.starts_with(b"WSU2"),
                            "ws-mqtt payload starts with WSU2"
                        );
                    } else {
                        assert_eq!(payload, document, "MQTT payload is the document");
                    }
                    assert_rpc_envelope(&value, &payload);
                    break payload;
                }
            };
            drop(exchange);
            payload
        }

        async fn probe(url: &str) {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                let mut settings = config(url, &topic("probe"));
                settings.operation_timeout = Duration::from_secs(3);
                if MqttClientTransport::connect_with_config(settings)
                    .await
                    .is_ok()
                {
                    return;
                }
                if std::time::Instant::now() >= deadline {
                    panic!("broker did not accept a connection");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        #[tokio::test]
        async fn wrong_password_is_rejected() {
            let _guard = lock().await;
            let Some(url) = require_env("JSON_RPC_TEST_MQTT_URL") else {
                return;
            };
            let name = topic("auth");
            let gate = Count::watching();
            let server = match serve_mqtt(config(&url, &name), gate.clone()).await {
                Ok(server) => server,
                Err(_) => panic!("broker rejected the fixture credentials"),
            };
            let bad = config(&replace_password(&url, &["mqtt://", "mqtts://"]), &name);
            assert_redacted(&format!("{bad:?}"), &["mqtt://", "mqtts://"]);
            if MqttClientTransport::connect_with_config(bad).await.is_ok() {
                panic!("wrong password connected");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(gate.opened(), 0, "wrong password opened a session");
            assert_eq!(gate.calls(), 0, "wrong password called the handler");
            drop(server);
        }

        #[tokio::test]
        async fn raw_frame_uses_json_rpc_replies() {
            let _guard = lock().await;
            let Some(url) = require_env("JSON_RPC_TEST_MQTT_URL") else {
                return;
            };
            let document = request("frame");
            let payload = capture(&url, &topic("raw"), &document, false).await;
            assert_eq!(payload, document);
        }

        #[tokio::test]
        async fn websocket_frame_starts_with_wsu2() {
            let _guard = lock().await;
            let Some(url) = require_env("JSON_RPC_TEST_MQTT_URL") else {
                return;
            };
            let document = request("frame");
            let payload = capture(&url, &topic("ws"), &document, true).await;
            assert!(payload.starts_with(b"WSU2"));
            assert_ne!(payload, document);
        }

        #[tokio::test]
        async fn reconnect_does_not_rerun_a_hung_request() {
            let _guard = lock().await;
            let Some(url) = require_env("JSON_RPC_TEST_MQTT_URL") else {
                return;
            };
            let name = topic("again");
            let gate = Count::hanging();
            let server = match serve_mqtt(config(&url, &name), gate.clone()).await {
                Ok(server) => server,
                Err(_) => panic!("broker rejected the fixture credentials"),
            };
            let client = match MqttClientTransport::connect_with_config(config(&url, &name)).await {
                Ok(client) => client,
                Err(_) => panic!("MQTT connect or subscribe failed"),
            };
            let first = match RpcClientTransport::open_exchange(
                &client,
                Bytes::from(request("hold")),
                CancellationToken::new(),
                4,
            )
            .await
            {
                Ok(rx) => rx,
                Err(_) => panic!("broker operation failed"),
            };
            wait_calls(&gate, 1).await;
            drop(server);
            compose_restart("mosquitto");
            let _ = RpcClientTransport::reconnect(&client).await;
            assert_waiter_closed(first).await;
            assert_eq!(gate.calls(), 1, "hung request was dispatched again");
            probe(&url).await;
            let server = match serve_mqtt(config(&url, &name), gate.clone()).await {
                Ok(server) => server,
                Err(_) => panic!("broker rejected the fixture credentials"),
            };
            if RpcClientTransport::reconnect(&client).await.is_err() {
                panic!("reconnect failed");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(gate.calls(), 1, "hung request was dispatched again");
            let second = match RpcClientTransport::open_exchange(
                &client,
                Bytes::from(request("again")),
                CancellationToken::new(),
                4,
            )
            .await
            {
                Ok(rx) => rx,
                Err(_) => panic!("broker operation failed"),
            };
            let _ = read_terminal(second).await;
            assert_eq!(gate.calls(), 2, "the new request was not a new call");
            drop(server);
        }
    }

    #[cfg(feature = "amqp")]
    mod amqp_witness {
        use std::time::Duration;

        use bytes::Bytes;
        use futures_util::StreamExt;
        use json_rpc_iot::{
            AmqpClientTransport, AmqpConfig, WebSocketAmqpClientTransport, serve_amqp,
        };
        use json_rpc_transport::{CancellationToken, RpcClientTransport};
        use lapin::options::{BasicConsumeOptions, QueueDeclareOptions};
        use lapin::types::FieldTable;
        use lapin::{Connection, ConnectionProperties};
        use tokio::sync::mpsc;

        use super::{
            Count, HEARTBEAT, OPERATION, assert_redacted, assert_waiter_closed, compose_restart,
            forbid_foreign, lock, read_terminal, replace_password, request, require_env, stamp,
            wait_calls,
        };

        fn queue(label: &str) -> String {
            format!(
                "json-rpc.requests.{label}.{}.{}",
                std::process::id(),
                stamp()
            )
        }

        fn config(url: &str, queue: &str) -> AmqpConfig {
            AmqpConfig {
                broker_url: url.to_owned(),
                request_queue: queue.to_owned(),
                operation_timeout: OPERATION,
                heartbeat_interval: HEARTBEAT,
                prefetch: 16,
            }
        }

        fn owned(value: &Option<impl ToString>) -> String {
            value.as_ref().map(ToString::to_string).unwrap_or_default()
        }

        fn session_header(headers: &lapin::types::FieldTable) -> Vec<u8> {
            let Some(value) = headers.inner().get("json-rpc-session") else {
                return Vec::new();
            };
            let lapin::types::AMQPValue::LongString(text) = value else {
                return Vec::new();
            };
            text.as_bytes().to_vec()
        }

        async fn sniff(url: &str, queue: &str) -> mpsc::Receiver<lapin::message::Delivery> {
            let connection = match Connection::connect(url, ConnectionProperties::default()).await {
                Ok(connection) => connection,
                Err(_) => panic!("AMQP broker connection failed"),
            };
            let channel = match connection.create_channel().await {
                Ok(channel) => channel,
                Err(_) => panic!("AMQP channel creation failed"),
            };
            if channel
                .queue_declare(
                    queue.to_owned().into(),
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
                .is_err()
            {
                panic!("AMQP request queue declaration failed");
            }
            let consumer = match channel
                .basic_consume(
                    queue.to_owned().into(),
                    format!("sniff-{}-{}", std::process::id(), stamp()).into(),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await
            {
                Ok(consumer) => consumer,
                Err(_) => panic!("AMQP consume failed"),
            };
            let (tx, rx) = mpsc::channel(32);
            tokio::spawn(async move {
                let mut consumer = consumer;
                while let Some(delivery) = consumer.next().await {
                    let Ok(delivery) = delivery else { break };
                    if tx.send(delivery).await.is_err() {
                        break;
                    }
                }
            });
            rx
        }

        fn matches_body(body: &[u8], document: &[u8], websocket: bool) -> bool {
            if websocket {
                body.starts_with(b"WSU2")
                    && body
                        .windows(document.len())
                        .any(|window| window == document)
            } else {
                body == document
            }
        }

        fn assert_rpc(delivery: &lapin::message::Delivery, document: &[u8], websocket: bool) {
            forbid_foreign(&delivery.data);
            if websocket {
                assert!(
                    delivery.data.starts_with(b"WSU2"),
                    "ws-amqp body starts with WSU2"
                );
                assert_ne!(
                    delivery.data.as_slice(),
                    document,
                    "ws-amqp body is the raw document"
                );
            } else {
                assert_eq!(
                    delivery.data.as_slice(),
                    document,
                    "AMQP body is the document"
                );
                let value: serde_json::Value = match serde_json::from_slice(&delivery.data) {
                    Ok(value) => value,
                    Err(_) => panic!("AMQP body is not the document"),
                };
                assert!(
                    value.get("payload").is_none(),
                    "AMQP body is an MQTT envelope"
                );
                assert!(
                    value.get("control").is_none(),
                    "AMQP body is an MQTT envelope"
                );
                assert_eq!(
                    owned(delivery.properties.content_type()),
                    "application/json"
                );
            }
            assert!(
                !owned(delivery.properties.correlation_id()).is_empty(),
                "correlation_id is set"
            );
            let reply_to = owned(delivery.properties.reply_to());
            assert!(!reply_to.is_empty(), "reply_to is set");
            assert_eq!(owned(delivery.properties.kind()), "json-rpc");
            let headers = match delivery.properties.headers().as_ref() {
                Some(headers) => headers,
                None => panic!("AMQP delivery has no json-rpc-session header"),
            };
            let raw = session_header(headers);
            if raw.is_empty() {
                panic!("AMQP delivery has no json-rpc-session header");
            }
            forbid_foreign(&raw);
            let meta: serde_json::Value = match serde_json::from_slice(&raw) {
                Ok(meta) => meta,
                Err(_) => panic!("AMQP session header is not JSON"),
            };
            assert_eq!(meta.get("kind").and_then(|item| item.as_str()), Some("rpc"));
            let session_id = meta
                .pointer("/session/id")
                .and_then(|item| item.as_str())
                .unwrap_or("");
            let push_to = meta
                .pointer("/session/push_to")
                .and_then(|item| item.as_str())
                .unwrap_or("");
            assert!(!session_id.is_empty(), "session.id is set");
            assert!(!push_to.is_empty(), "session.push_to is set");
            assert_eq!(push_to, reply_to);
        }

        async fn capture(url: &str, queue: &str, document: &[u8], websocket: bool) {
            let mut frames = sniff(url, queue).await;
            let settings = config(url, queue);
            let exchange = if websocket {
                let client = match WebSocketAmqpClientTransport::connect_with_config(settings).await
                {
                    Ok(client) => client,
                    Err(_) => panic!("AMQP broker connection failed"),
                };
                match RpcClientTransport::open_exchange(
                    &client,
                    Bytes::from(document.to_vec()),
                    CancellationToken::new(),
                    4,
                )
                .await
                {
                    Ok(rx) => rx,
                    Err(_) => panic!("broker operation failed"),
                }
            } else {
                let client = match AmqpClientTransport::connect_with_config(settings).await {
                    Ok(client) => client,
                    Err(_) => panic!("AMQP broker connection failed"),
                };
                match RpcClientTransport::open_exchange(
                    &client,
                    Bytes::from(document.to_vec()),
                    CancellationToken::new(),
                    4,
                )
                .await
                {
                    Ok(rx) => rx,
                    Err(_) => panic!("broker operation failed"),
                }
            };
            let deadline = tokio::time::Instant::now() + OPERATION;
            loop {
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                if left.is_zero() {
                    panic!("AMQP frame timed out");
                }
                let delivery = match tokio::time::timeout(left, frames.recv()).await {
                    Ok(Some(delivery)) => delivery,
                    _ => panic!("AMQP frame timed out"),
                };
                forbid_foreign(&delivery.data);
                if matches_body(&delivery.data, document, websocket) {
                    assert_rpc(&delivery, document, websocket);
                    break;
                }
            }
            drop(exchange);
        }

        async fn probe(url: &str) {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                let mut settings = config(url, &queue("probe"));
                settings.operation_timeout = Duration::from_secs(3);
                if AmqpClientTransport::connect_with_config(settings)
                    .await
                    .is_ok()
                {
                    return;
                }
                if std::time::Instant::now() >= deadline {
                    panic!("broker did not accept a connection");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        #[tokio::test]
        async fn wrong_password_is_rejected() {
            let _guard = lock().await;
            let Some(url) = require_env("JSON_RPC_TEST_AMQP_URL") else {
                return;
            };
            let name = queue("auth");
            let gate = Count::watching();
            let server = match serve_amqp(config(&url, &name), gate.clone()).await {
                Ok(server) => server,
                Err(_) => panic!("broker rejected the fixture credentials"),
            };
            let bad = config(&replace_password(&url, &["amqp://", "amqps://"]), &name);
            assert_redacted(&format!("{bad:?}"), &["amqp://", "amqps://"]);
            if AmqpClientTransport::connect_with_config(bad).await.is_ok() {
                panic!("wrong password connected");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(gate.opened(), 0, "wrong password opened a session");
            assert_eq!(gate.calls(), 0, "wrong password called the handler");
            drop(server);
        }

        #[tokio::test]
        async fn raw_body_keeps_correlation_on_properties() {
            let _guard = lock().await;
            let Some(url) = require_env("JSON_RPC_TEST_AMQP_URL") else {
                return;
            };
            capture(&url, &queue("raw"), &request("frame"), false).await;
        }

        #[tokio::test]
        async fn websocket_body_starts_with_wsu2() {
            let _guard = lock().await;
            let Some(url) = require_env("JSON_RPC_TEST_AMQP_URL") else {
                return;
            };
            capture(&url, &queue("ws"), &request("frame"), true).await;
        }

        #[tokio::test]
        async fn reconnect_does_not_rerun_a_hung_request() {
            let _guard = lock().await;
            let Some(url) = require_env("JSON_RPC_TEST_AMQP_URL") else {
                return;
            };
            let name = queue("again");
            let gate = Count::hanging();
            let server = match serve_amqp(config(&url, &name), gate.clone()).await {
                Ok(server) => server,
                Err(_) => panic!("broker rejected the fixture credentials"),
            };
            let client = match AmqpClientTransport::connect_with_config(config(&url, &name)).await {
                Ok(client) => client,
                Err(_) => panic!("AMQP broker connection failed"),
            };
            let first = match RpcClientTransport::open_exchange(
                &client,
                Bytes::from(request("hold")),
                CancellationToken::new(),
                4,
            )
            .await
            {
                Ok(rx) => rx,
                Err(_) => panic!("broker operation failed"),
            };
            wait_calls(&gate, 1).await;
            drop(server);
            compose_restart("rabbitmq");
            let _ = RpcClientTransport::reconnect(&client).await;
            assert_waiter_closed(first).await;
            assert_eq!(gate.calls(), 1, "hung request was dispatched again");
            probe(&url).await;
            let server = match serve_amqp(config(&url, &name), gate.clone()).await {
                Ok(server) => server,
                Err(_) => panic!("broker rejected the fixture credentials"),
            };
            if RpcClientTransport::reconnect(&client).await.is_err() {
                panic!("reconnect failed");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(gate.calls(), 1, "hung request was dispatched again");
            let second = match RpcClientTransport::open_exchange(
                &client,
                Bytes::from(request("again")),
                CancellationToken::new(),
                4,
            )
            .await
            {
                Ok(rx) => rx,
                Err(_) => panic!("broker operation failed"),
            };
            let _ = read_terminal(second).await;
            assert_eq!(gate.calls(), 2, "the new request was not a new call");
            drop(server);
        }
    }
}
