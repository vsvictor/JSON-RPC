//! Dialect `"2.0"`, `"3.0"`, and `"4.0"` on `http1` and `http3`.
//!
//! One connection serves echo `"2.0"`, then a `"3.0"` stream, then a `"4.0"`
//! stream. A unary body has no added newline. A stream frame ends with `\n`.
//! The `"3.0"` call does not send `rpc.negotiate`. The `"4.0"` client
//! negotiates after those calls, on the same keep-alive connection or the
//! same HTTP/3 connection.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use json_rpc::{
    CallEvent, CancellationToken, Dialect, DialectPreference, DialectSet, Feature, FeatureSet,
    Message, MessageFlow, Options, RpcClient, RpcClientConfig, RpcClientTransport, RpcId,
    RpcServer, decode_message,
};
use json_rpc_quic::{H3_ALPN, Http3ClientTransport, QuicProfile, apply_quic_profile, serve_http3};
use json_rpc_tcp::{Http1ClientTransport, serve_http1};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};

const FRAME_WAIT: Duration = Duration::from_secs(5);
const V3_ONCE: &[u8] =
    br#"{"jsonrpc":"3.0","method":"once","params":{},"id":7,"options":{"stream":true}}"#;
const V2_ECHO: &[u8] = br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":3}"#;
const V3_ECHO: &[u8] = br#"{"jsonrpc":"3.0","method":"echo","params":["ok"],"id":4}"#;

#[tokio::test]
async fn http_carriers_carry_2_0_3_0_and_4_0_on_one_connection() {
    tokio::time::timeout(Duration::from_secs(60), async {
        http1().await;
        http3().await;
    })
    .await
    .expect("dialects on http");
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
    unary_has_no_newline(name, transport.as_ref(), V2_ECHO).await;
    unary_has_no_newline(name, transport.as_ref(), V3_ECHO).await;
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

async fn unary_has_no_newline<T>(name: &str, transport: &T, body: &'static [u8])
where
    T: RpcClientTransport,
{
    let response = transport
        .send(Bytes::from_static(body))
        .await
        .unwrap_or_else(|error| panic!("{name}: unary: {error}"))
        .unwrap_or_else(|| panic!("{name}: empty unary body"));
    assert!(
        !response.contains(&b'\n'),
        "{name}: unary body gained a newline: {response:?}"
    );
    let value: Value = serde_json::from_slice(&response)
        .unwrap_or_else(|error| panic!("{name}: unary json: {error}"));
    assert_eq!(value["result"], json!(["ok"]), "{name}");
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
        assert!(bytes.ends_with(b"\n"), "{name}: stream frame: {bytes:?}");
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

async fn http1() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = serve_http1(listener, Arc::new(dialect_server())).unwrap();
    let transport = Http1ClientTransport::connect(server.local_addr())
        .await
        .unwrap();
    transport.ping().await.unwrap();
    three_calls("http1", transport).await;
    server.shutdown().await;
}

async fn http3() {
    let (endpoint, client) = endpoints();
    let server = serve_http3(endpoint, Arc::new(dialect_server())).unwrap();
    let transport = Http3ClientTransport::connect(&client, server.local_addr(), "localhost")
        .await
        .unwrap();
    transport.ping().await.unwrap();
    three_calls("http3", transport).await;
    drop(client);
    server.shutdown().await;
}

fn endpoints() -> (quinn::Endpoint, quinn::Endpoint) {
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
    tls.alpn_protocols = vec![H3_ALPN.to_vec()];
    let mut server_endpoint = quinn::EndpointConfig::default();
    let mut client_endpoint = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    let profile = QuicProfile::default();
    apply_quic_profile(&mut server_endpoint, &mut transport, &profile).expect("quic profile");
    apply_quic_profile(&mut client_endpoint, &mut transport, &profile).expect("quic profile");
    let transport = Arc::new(transport);
    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap(),
    ));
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
    tls.alpn_protocols = vec![H3_ALPN.to_vec()];
    let mut client_config = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
    ));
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
