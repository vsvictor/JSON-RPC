//! Dialect `"2.0"`, `"3.0"`, and `"4.0"` on the sixteen ordered carriers.
//!
//! One connection serves echo `"2.0"`, then a `"3.0"` stream, then a `"4.0"`
//! stream. The `"3.0"` call does not send `rpc.negotiate`: a successful
//! negotiate narrows that session to the chosen dialect. The `"4.0"` client
//! negotiates after those two calls.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use bytes::Bytes;
use json_rpc::{
    CallEvent, CancellationToken, Dialect, DialectPreference, DialectSet, Feature, FeatureSet,
    Message, MessageFlow, Options, RpcClient, RpcClientConfig, RpcClientTransport, RpcId,
    RpcServer, decode_message,
};
use json_rpc_iot::{
    AMQP_NOT_LINKED, AmqpClientTransport, AmqpConfig, MQTT_NOT_LINKED, MqttClientTransport,
    MqttConfig, WebSocketAmqpClientTransport, WebSocketMqttClientTransport,
};
use json_rpc_quic::{
    H3_ALPN, QUIC_ALPN, QuicClientTransport, QuicProfile, WS_QUIC_ALPN, apply_quic_profile,
};
use json_rpc_tcp::{
    SctpListener, TLS_ALPN, TcpClientTransport, TlsClientTransport, sctp_unavailable, serve,
    serve_tls,
};
use json_rpc_websockets::{
    SctpClientTransport, WsHttp1ClientTransport, WsHttp3ClientTransport, WsQuicClientTransport,
    WsSctpClientTransport, WsTcpClientTransport, WsTlsClientTransport, serve_sctp, serve_ws_http1,
    serve_ws_http3, serve_ws_quic, serve_ws_sctp, serve_ws_tcp, serve_ws_tls,
};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};

const FRAME_WAIT: Duration = Duration::from_secs(5);
const V3_ONCE: &[u8] =
    br#"{"jsonrpc":"3.0","method":"once","params":{},"id":7,"options":{"stream":true}}"#;

#[tokio::test]
async fn ordered_carriers_carry_2_0_3_0_and_4_0_on_one_connection() {
    tokio::time::timeout(Duration::from_secs(60), async {
        tcp().await;
        tls().await;
        ws_tcp().await;
        ws_http1().await;
        ws_tls().await;
        quic().await;
        ws_quic().await;
        ws_http3().await;
        srt().await;
        sctp().await;
        mqtt().await;
        amqp().await;
    })
    .await
    .expect("dialects on one connection");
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

fn skip(name: &str, reason: &str) {
    assert!(!reason.contains("stream_unsupported"), "{name}: {reason}");
    assert!(!reason.contains("-32005"), "{name}: {reason}");
    eprintln!("skip: {name}: {reason}");
}

fn env_url(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

async fn tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = serve(listener, Arc::new(dialect_server())).unwrap();
    let transport = TcpClientTransport::connect(address).await.unwrap();
    three_calls("tcp", transport).await;
    running.shutdown().await;
}

async fn tls() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (acceptor, config) = tls_config();
    let running = serve_tls(listener, Arc::new(dialect_server()), acceptor).unwrap();
    let transport = TlsClientTransport::connect(address, "localhost", config)
        .await
        .unwrap();
    three_calls("tls", transport).await;
    running.shutdown().await;
}

async fn ws_tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = serve_ws_tcp(listener, Arc::new(dialect_server())).unwrap();
    let transport = WsTcpClientTransport::connect(address).await.unwrap();
    three_calls("ws-tcp", transport).await;
    running.shutdown().await;
}

async fn ws_http1() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = serve_ws_http1(listener, Arc::new(dialect_server())).unwrap();
    let transport = WsHttp1ClientTransport::connect(address).await.unwrap();
    three_calls("ws-http1", transport).await;
    running.shutdown().await;
}

async fn ws_tls() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (acceptor, config) = wss_config();
    let running = serve_ws_tls(listener, Arc::new(dialect_server()), acceptor).unwrap();
    let transport = WsTlsClientTransport::connect(address, "localhost", config)
        .await
        .unwrap();
    three_calls("ws-tls", transport).await;
    running.shutdown().await;
}

async fn quic() {
    let (server, client) = endpoints(QUIC_ALPN);
    let address = server.local_addr().unwrap();
    let running = json_rpc_quic::serve(server, Arc::new(dialect_server())).unwrap();
    let transport = QuicClientTransport::connect(client, address, "localhost")
        .await
        .unwrap();
    three_calls("quic", transport).await;
    running.shutdown().await;
}

async fn ws_quic() {
    let (server, client) = endpoints(WS_QUIC_ALPN);
    let address = server.local_addr().unwrap();
    let running = serve_ws_quic(server, Arc::new(dialect_server())).unwrap();
    let transport = WsQuicClientTransport::connect(&client, address, "localhost")
        .await
        .unwrap();
    three_calls("ws-quic", transport).await;
    running.shutdown().await;
}

async fn ws_http3() {
    let (server, client) = endpoints(H3_ALPN);
    let address = server.local_addr().unwrap();
    let running = serve_ws_http3(server, Arc::new(dialect_server())).unwrap();
    let transport = WsHttp3ClientTransport::connect(&client, address, "localhost")
        .await
        .unwrap();
    three_calls("ws-http3", transport).await;
    running.shutdown().await;
}

async fn srt() {
    if let Some(reason) = json_rpc_datagram::srt_unavailable() {
        skip("srt", &reason);
        skip("ws-srt", &reason);
        return;
    }
    #[cfg(feature = "srt")]
    srt_live().await;
}

#[cfg(feature = "srt")]
async fn srt_live() {
    const PASSPHRASE: &str = "json-rpc-srt-test";
    let listener = json_rpc_datagram::SrtListener::bind(loopback(), PASSPHRASE).unwrap();
    let address = listener.local_addr();
    let running = json_rpc_websockets::serve_srt(listener, Arc::new(dialect_server()));
    let transport = json_rpc_websockets::SrtClientTransport::connect(address, PASSPHRASE)
        .await
        .unwrap();
    three_calls("srt", transport).await;
    running.shutdown().await;

    let listener = json_rpc_datagram::SrtListener::bind(loopback(), PASSPHRASE).unwrap();
    let address = listener.local_addr();
    let running = json_rpc_websockets::serve_ws_srt(listener, Arc::new(dialect_server()));
    let transport = json_rpc_websockets::WsSrtClientTransport::connect(address, PASSPHRASE)
        .await
        .unwrap();
    three_calls("ws-srt", transport).await;
    running.shutdown().await;
}

async fn sctp() {
    if let Some(reason) = sctp_unavailable() {
        skip("sctp", reason);
        skip("ws-sctp", reason);
        return;
    }
    let listener = SctpListener::bind(loopback()).unwrap();
    let address = listener.local_addr();
    let running = serve_sctp(listener, Arc::new(dialect_server()));
    let transport = SctpClientTransport::connect(address).await.unwrap();
    three_calls("sctp", transport).await;
    running.shutdown().await;

    let listener = SctpListener::bind(loopback()).unwrap();
    let address = listener.local_addr();
    let running = serve_ws_sctp(listener, Arc::new(dialect_server()));
    let transport = WsSctpClientTransport::connect(address).await.unwrap();
    three_calls("ws-sctp", transport).await;
    running.shutdown().await;
}

async fn mqtt() {
    let Some(url) = env_url("JSON_RPC_TEST_MQTT_URL") else {
        skip("mqtt", "JSON_RPC_TEST_MQTT_URL is unset");
        skip("ws-mqtt", "JSON_RPC_TEST_MQTT_URL is unset");
        return;
    };
    let config = MqttConfig {
        broker_url: url,
        ..MqttConfig::default()
    };
    match MqttClientTransport::connect_with_config(config.clone()).await {
        Ok(transport) => three_calls("mqtt", transport).await,
        Err(error) if error.to_string() == MQTT_NOT_LINKED => skip("mqtt", MQTT_NOT_LINKED),
        Err(error) => panic!("mqtt: {error}"),
    }
    match WebSocketMqttClientTransport::connect_with_config(config).await {
        Ok(transport) => three_calls("ws-mqtt", transport).await,
        Err(error) if error.to_string() == MQTT_NOT_LINKED => skip("ws-mqtt", MQTT_NOT_LINKED),
        Err(error) => panic!("ws-mqtt: {error}"),
    }
}

async fn amqp() {
    let Some(url) = env_url("JSON_RPC_TEST_AMQP_URL") else {
        skip("amqp", "JSON_RPC_TEST_AMQP_URL is unset");
        skip("ws-amqp", "JSON_RPC_TEST_AMQP_URL is unset");
        return;
    };
    let config = AmqpConfig {
        broker_url: url,
        ..AmqpConfig::default()
    };
    match AmqpClientTransport::connect_with_config(config.clone()).await {
        Ok(transport) => three_calls("amqp", transport).await,
        Err(error) if error.to_string() == AMQP_NOT_LINKED => skip("amqp", AMQP_NOT_LINKED),
        Err(error) => panic!("amqp: {error}"),
    }
    match WebSocketAmqpClientTransport::connect_with_config(config).await {
        Ok(transport) => three_calls("ws-amqp", transport).await,
        Err(error) if error.to_string() == AMQP_NOT_LINKED => skip("ws-amqp", AMQP_NOT_LINKED),
        Err(error) => panic!("ws-amqp: {error}"),
    }
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn tls_config() -> (tokio_rustls::TlsAcceptor, Arc<rustls::ClientConfig>) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(identity.key_pair.serialize_der().into());
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let versions: &[&rustls::SupportedProtocolVersion] =
        &[&rustls::version::TLS12, &rustls::version::TLS13];
    let mut server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(versions)
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    server.alpn_protocols = vec![TLS_ALPN.to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut client = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.alpn_protocols = vec![TLS_ALPN.to_vec()];
    (acceptor, Arc::new(client))
}

fn wss_config() -> (tokio_rustls::TlsAcceptor, Arc<rustls::ClientConfig>) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(identity.key_pair.serialize_der().into());
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let versions: &[&rustls::SupportedProtocolVersion] =
        &[&rustls::version::TLS12, &rustls::version::TLS13];
    let mut server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(versions)
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    server.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut client = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.alpn_protocols = vec![b"http/1.1".to_vec()];
    (acceptor, Arc::new(client))
}

fn endpoints(alpn: &[u8]) -> (quinn::Endpoint, quinn::Endpoint) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(identity.key_pair.serialize_der().into());
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert.clone()], key)
    .unwrap();
    tls.alpn_protocols = vec![alpn.to_vec()];
    let mut server_endpoint = quinn::EndpointConfig::default();
    let mut client_endpoint = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    let profile = QuicProfile::default();
    apply_quic_profile(&mut server_endpoint, &mut transport, &profile).expect("quic profile");
    apply_quic_profile(&mut client_endpoint, &mut transport, &profile).expect("quic profile");
    let transport = Arc::new(transport);
    let mut server_config =
        quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls).unwrap()));
    server_config.transport_config(Arc::clone(&transport));
    let runtime = quinn::default_runtime().expect("tokio runtime");
    let server = quinn::Endpoint::new(
        server_endpoint,
        Some(server_config),
        udp_socket(),
        Arc::clone(&runtime),
    )
    .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tls.alpn_protocols = vec![alpn.to_vec()];
    let mut client_config =
        quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls).unwrap()));
    client_config.transport_config(transport);
    let mut client = quinn::Endpoint::new(client_endpoint, None, udp_socket(), runtime).unwrap();
    client.set_default_client_config(client_config);
    (server, client)
}

fn udp_socket() -> std::net::UdpSocket {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    socket
}
