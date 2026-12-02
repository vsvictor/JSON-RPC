//! Phase 6 step 3: `ws-quic` and `ws-http3` carry a stream on one connection.
//!
//! `ws-quic` puts each JSON document in a `WSU2` frame. `ws-http3` puts it in
//! an RFC 6455 frame after HTTP/3 extended CONNECT.

use std::{net::UdpSocket, sync::Arc, time::Duration};

use json_rpc::{
    CallEvent, Dialect, DialectPreference, DialectSet, Feature, FeatureSet, MessageFlow, Options,
    RpcClient, RpcClientConfig, RpcClientTransport, RpcServer,
};
use json_rpc_quic::{H3_ALPN, QuicProfile, WS_QUIC_ALPN, apply_quic_profile};
use json_rpc_websockets::{
    FramePrefix, WsHttp3ClientTransport, WsQuicClientTransport, serve_ws_http3, serve_ws_quic,
};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use serde_json::json;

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

fn stream_server() -> RpcServer {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build();
    server.enable_dialect_3();
    server.enable_dialect_4();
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

fn udp_socket() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    socket
}

fn client_on<T>(transport: T) -> RpcClient<T>
where
    T: RpcClientTransport,
{
    RpcClient::new_with_config(
        transport,
        RpcClientConfig {
            dialect: offer_stream(),
            ..RpcClientConfig::default()
        },
    )
    .unwrap()
}

async fn stream_then_echo<T>(client: &RpcClient<T>)
where
    T: RpcClientTransport,
{
    let mut events = client
        .request_observed("logs", Some(json!({})), Some(Options::open_stream()))
        .await
        .unwrap();
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Chunk {
            seq: Some(0),
            data: json!("Log entry 1"),
        })
    );
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Chunk {
            seq: Some(1),
            data: json!("Log entry 2"),
        })
    );
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Success(json!("End of logs")))
    );
    drop(events);
    assert_eq!(
        client
            .request_value("echo", Some(json!(["ok"])))
            .await
            .unwrap(),
        json!(["ok"])
    );
}

fn wsu2_payloads(bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut index = 0;
    let mut payloads = Vec::new();
    while index < bytes.len() {
        assert!(
            bytes[index..].starts_with(b"WSU2"),
            "JSON sits in a WSU2 frame"
        );
        assert!(index + 10 <= bytes.len());
        assert_eq!(bytes[index + 4], 1);
        let kind = bytes[index + 5];
        let len = u32::from_be_bytes(bytes[index + 6..index + 10].try_into().unwrap()) as usize;
        index += 10;
        assert!(index + len <= bytes.len());
        let payload = bytes[index..index + len].to_vec();
        index += len;
        if kind == 1 || kind == 2 {
            assert!(
                !payload.contains(&b'\n'),
                "a WSU2 payload is one JSON document"
            );
            payloads.push(payload);
        }
    }
    payloads
}

fn assert_wsu2_has(bytes: &[u8], needle: &[u8]) {
    let payloads = wsu2_payloads(bytes);
    assert!(
        payloads
            .iter()
            .any(|payload| payload.windows(needle.len()).any(|window| window == needle)),
        "missing {} in a WSU2 payload",
        String::from_utf8_lossy(needle)
    );
}

fn rfc6455_text(bytes: &[u8], masked: bool) -> Vec<Vec<u8>> {
    let mut index = 0;
    let mut payloads = Vec::new();
    while index < bytes.len() {
        assert!(index + 2 <= bytes.len(), "truncated RFC 6455 header");
        let opcode = bytes[index] & 0x0f;
        let fin = bytes[index] & 0x80 != 0;
        let mask_bit = bytes[index + 1] & 0x80 != 0;
        let mut len = (bytes[index + 1] & 0x7f) as u64;
        index += 2;
        assert_eq!(mask_bit, masked, "RFC 6455 mask bit");
        if len == 126 {
            assert!(index + 2 <= bytes.len());
            len = u16::from_be_bytes([bytes[index], bytes[index + 1]]) as u64;
            index += 2;
        } else if len == 127 {
            assert!(index + 8 <= bytes.len());
            len = u64::from_be_bytes(bytes[index..index + 8].try_into().unwrap());
            index += 8;
        }
        let mut mask = [0_u8; 4];
        if mask_bit {
            assert!(index + 4 <= bytes.len());
            mask.copy_from_slice(&bytes[index..index + 4]);
            index += 4;
        }
        let len = usize::try_from(len).unwrap();
        assert!(index + len <= bytes.len(), "truncated RFC 6455 payload");
        let mut payload = bytes[index..index + len].to_vec();
        index += len;
        if mask_bit {
            for (offset, byte) in payload.iter_mut().enumerate() {
                *byte ^= mask[offset % 4];
            }
        }
        if fin && opcode == 0x1 {
            assert!(
                !payload.contains(&b'\n'),
                "one WebSocket message is one JSON document"
            );
            payloads.push(payload);
        }
    }
    payloads
}

fn assert_rfc6455_has(bytes: &[u8], masked: bool, needle: &[u8]) {
    let payloads = rfc6455_text(bytes, masked);
    assert!(
        payloads
            .iter()
            .any(|payload| payload.windows(needle.len()).any(|window| window == needle)),
        "missing {} in an RFC 6455 text frame",
        String::from_utf8_lossy(needle)
    );
}

async fn exchange_quic(endpoint: &quinn::Endpoint, address: std::net::SocketAddr) {
    assert_eq!(address.ip().to_string(), "127.0.0.1");
    let transport = WsQuicClientTransport::connect(endpoint, address, "localhost")
        .await
        .unwrap();
    let frames = transport.frame_prefix();
    assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
    let client = client_on(transport);
    stream_then_echo(&client).await;
    assert_frames(&frames, assert_wsu2_has);
}

async fn exchange_http3(endpoint: &quinn::Endpoint, address: std::net::SocketAddr) {
    assert_eq!(address.ip().to_string(), "127.0.0.1");
    let transport = WsHttp3ClientTransport::connect(endpoint, address, "localhost")
        .await
        .unwrap();
    let frames = transport.frame_prefix();
    assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
    let client = client_on(transport);
    stream_then_echo(&client).await;
    assert_rfc6455_has(&frames.written(), true, b"\"method\":\"echo\"");
    assert_rfc6455_has(&frames.written(), true, b"\"params\":[\"ok\"]");
    assert_rfc6455_has(&frames.read(), false, b"Log entry 1");
    assert_rfc6455_has(&frames.read(), false, b"Log entry 2");
    assert_rfc6455_has(&frames.read(), false, b"End of logs");
    assert_rfc6455_has(&frames.read(), false, b"\"result\":[\"ok\"]");
}

fn assert_frames(frames: &FramePrefix, check: fn(&[u8], &[u8])) {
    check(&frames.written(), b"\"method\":\"echo\"");
    check(&frames.written(), b"\"params\":[\"ok\"]");
    check(&frames.read(), b"Log entry 1");
    check(&frames.read(), b"Log entry 2");
    check(&frames.read(), b"End of logs");
    check(&frames.read(), b"\"result\":[\"ok\"]");
}

#[tokio::test]
async fn ws_quic_and_ws_http3_carry_a_stream_on_one_connection() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (server, client) = endpoints(WS_QUIC_ALPN);
        let running = serve_ws_quic(server, Arc::new(stream_server())).unwrap();
        exchange_quic(&client, running.local_addr()).await;
        drop(client);
        running.shutdown().await;

        let (server, client) = endpoints(H3_ALPN);
        let running = serve_ws_http3(server, Arc::new(stream_server())).unwrap();
        exchange_http3(&client, running.local_addr()).await;
        drop(client);
        running.shutdown().await;
    })
    .await
    .expect("stream frames");
}
