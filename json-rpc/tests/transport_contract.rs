//! Phase 5 transport contract: raw QUIC streams and the HTTP/1 stream split.

use std::{
    net::{SocketAddr, UdpSocket},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use json_rpc::{
    CallEvent, CancellationToken, Dialect, DialectPreference, DialectSet, Egress, Feature,
    FeatureSet, Http1ClientTransport, JsonRpcProtocol, Options, Progress, ProtocolFuture,
    RpcClient, RpcClientConfig, RpcClientTransport, RpcServer, ServerLimits, SessionFuture,
    SessionProtocol, TransportContext,
};
use json_rpc_quic::{
    QuicClientTransport, QuicDatagramError, QuicExtension, QuicProfile, RunningQuic,
    apply_quic_profile, serve,
};
use json_rpc_tcp::serve_http1;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use serde_json::{Value, json};
use tokio::net::TcpListener;

const ALPN: &[u8] = b"json-rpc";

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

fn endpoints() -> (quinn::Endpoint, quinn::Endpoint) {
    let (server, client, _report) = endpoints_with(&QuicProfile::default());
    (server, client)
}

fn endpoints_with(
    profile: &QuicProfile,
) -> (
    quinn::Endpoint,
    quinn::Endpoint,
    json_rpc_quic::QuicEndpointReport,
) {
    endpoints_pair(profile, profile, false)
}

fn endpoints_pair(
    server_profile: &QuicProfile,
    client_profile: &QuicProfile,
    early_data: bool,
) -> (
    quinn::Endpoint,
    quinn::Endpoint,
    json_rpc_quic::QuicEndpointReport,
) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
    let key_der = identity.key_pair.serialize_der();
    let (server, report) = bind_server(cert.clone(), &key_der, server_profile, early_data);
    let client = bind_client(cert, client_profile, early_data);
    (server, client, report)
}

fn bind_server(
    cert: rustls::pki_types::CertificateDer<'static>,
    key_der: &[u8],
    profile: &QuicProfile,
    early_data: bool,
) -> (quinn::Endpoint, json_rpc_quic::QuicEndpointReport) {
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(key_der.to_vec().into());
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert], key)
    .unwrap();
    tls.alpn_protocols = vec![ALPN.to_vec()];
    if early_data {
        tls.max_early_data_size = u32::MAX;
    }
    let mut server_endpoint = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    let report =
        apply_quic_profile(&mut server_endpoint, &mut transport, profile).expect("quic profile");
    let transport = Arc::new(transport);
    let mut server_config =
        quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls).unwrap()));
    server_config.transport_config(Arc::clone(&transport));
    let runtime = quinn::default_runtime().expect("tokio runtime");
    let server =
        quinn::Endpoint::new(server_endpoint, Some(server_config), udp_socket(), runtime).unwrap();
    (server, report)
}

fn bind_client(
    cert: rustls::pki_types::CertificateDer<'static>,
    profile: &QuicProfile,
    early_data: bool,
) -> quinn::Endpoint {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tls.alpn_protocols = vec![ALPN.to_vec()];
    if early_data {
        tls.enable_early_data = true;
    }
    let mut client_endpoint = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    apply_quic_profile(&mut client_endpoint, &mut transport, profile).expect("quic profile");
    let mut client_config =
        quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls).unwrap()));
    client_config.transport_config(Arc::new(transport));
    let runtime = quinn::default_runtime().expect("tokio runtime");
    let mut client = quinn::Endpoint::new(client_endpoint, None, udp_socket(), runtime).unwrap();
    client.set_default_client_config(client_config);
    client
}

fn nine_names() -> [QuicExtension; 9] {
    [
        QuicExtension::Http3,
        QuicExtension::Qpack,
        QuicExtension::WebSocketOverHttp3,
        QuicExtension::DnsOverQuic,
        QuicExtension::HttpPriorities,
        QuicExtension::HttpDatagram,
        QuicExtension::ProxyUdp,
        QuicExtension::ProxyIp,
        QuicExtension::MultiplexScheme,
    ]
}

fn udp_socket() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    socket
}

fn stream_server() -> RpcServer {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build();
    server.enable_dialect_3();
    server.enable_dialect_4();
    server
}

fn echo_only_server() -> RpcServer {
    RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build()
}

async fn connect_client(
    endpoint: quinn::Endpoint,
    address: SocketAddr,
    config: RpcClientConfig,
) -> RpcClient<QuicClientTransport> {
    let transport = QuicClientTransport::connect(endpoint, address, "localhost")
        .await
        .unwrap();
    RpcClient::new_with_config(transport, config).unwrap()
}

async fn shutdown(running: RunningQuic) {
    tokio::time::timeout(Duration::from_secs(2), running.shutdown())
        .await
        .expect("QUIC server shutdown");
}

#[tokio::test]
async fn quic_stream_emits_two_chunks_and_a_terminal_result() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        server
            .register_stream("logs", |_params, sink| async move {
                let out = sink.accept().await.expect("accept");
                out.chunk(json!("Log entry 1")).await.expect("chunk 0");
                out.chunk(json!("Log entry 2")).await.expect("chunk 1");
                out.finish(json!("End of logs")).await.expect("finish");
            })
            .unwrap();
        let (endpoint, client_endpoint) = endpoints();
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let client = connect_client(
            client_endpoint,
            address,
            RpcClientConfig {
                dialect: offer_stream(),
                ..RpcClientConfig::default()
            },
        )
        .await;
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
        drop(client);
        shutdown(running).await;
    })
    .await
    .expect("stream frames");
}

#[tokio::test]
async fn quic_cancel_between_frames_is_32800_and_resets_the_stream() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        server
            .register_stream("logs", |_params, sink| async move {
                let out = sink.accept().await.expect("accept");
                out.chunk(json!("Log entry 1")).await.expect("chunk");
                out.cancellation().cancelled().await;
            })
            .unwrap();
        let (endpoint, client_endpoint) = endpoints();
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let client = connect_client(
            client_endpoint,
            address,
            RpcClientConfig {
                dialect: offer_stream(),
                ..RpcClientConfig::default()
            },
        )
        .await;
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
        let cancelled = client
            .request_value("request.cancel", Some(json!({ "id": 1 })))
            .await
            .unwrap();
        assert_eq!(cancelled, json!(null));
        match events.recv().await {
            Some(CallEvent::Failure(error)) => assert_eq!(error.code, -32800),
            other => panic!("expected -32800, got {other:?}"),
        }
        tokio::task::yield_now().await;
        assert!(events.try_recv().is_err(), "no further stream frames");
        let code = tokio::time::timeout(Duration::from_secs(2), running.reset_code())
            .await
            .expect("reset code")
            .expect("peer stop code");
        assert_eq!(code, 0x10c);
        drop(events);
        drop(client);
        shutdown(running).await;
    })
    .await
    .expect("cancel");
}

#[tokio::test]
async fn quic_seq_gap_is_32603_stream_gap() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (endpoint, client_endpoint) = endpoints();
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(RawFrames::Gap)).unwrap();
        let client = connect_client(
            client_endpoint,
            address,
            RpcClientConfig {
                dialect: offer_stream(),
                ..RpcClientConfig::default()
            },
        )
        .await;
        let mut events = client
            .request_observed("logs", None, Some(Options::open_stream()))
            .await
            .unwrap();
        assert_eq!(
            events.recv().await,
            Some(CallEvent::Chunk {
                seq: Some(0),
                data: json!("a"),
            })
        );
        match events.recv().await {
            Some(CallEvent::Failure(error)) => {
                assert_eq!(error.code, -32603);
                assert_eq!(error.data, Some(json!({ "reason": "stream_gap" })));
            }
            other => panic!("expected stream_gap, got {other:?}"),
        }
        drop(events);
        drop(client);
        shutdown(running).await;
    })
    .await
    .expect("gap");
}

#[tokio::test]
async fn quic_duplicate_seq_and_frame_after_terminal_are_ignored() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (endpoint, client_endpoint) = endpoints();
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(RawFrames::Duplicate)).unwrap();
        let client = connect_client(
            client_endpoint,
            address,
            RpcClientConfig {
                dialect: offer_stream(),
                ..RpcClientConfig::default()
            },
        )
        .await;
        let mut events = client
            .request_observed("logs", None, Some(Options::open_stream()))
            .await
            .unwrap();
        assert_eq!(
            events.recv().await,
            Some(CallEvent::Chunk {
                seq: Some(0),
                data: json!("a"),
            })
        );
        assert_eq!(
            events.recv().await,
            Some(CallEvent::Chunk {
                seq: Some(1),
                data: json!("b"),
            })
        );
        assert_eq!(events.recv().await, Some(CallEvent::Success(json!("done"))));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(events.try_recv().is_err());
        drop(events);
        drop(client);
        shutdown(running).await;
    })
    .await
    .expect("duplicate");
}

#[tokio::test]
async fn quic_dropped_client_future_cancels_the_server_token_and_frees_the_slot() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (token_tx, mut token_rx) = tokio::sync::mpsc::channel(1);
        let generation = Arc::new(AtomicUsize::new(0));
        let server = RpcServer::builder()
            .set_limits(ServerLimits {
                max_inflight_streams: 1,
                ..ServerLimits::default()
            })
            .register("echo", |params| async move { Ok(params) })
            .unwrap()
            .build();
        server.enable_dialect_3();
        server.enable_dialect_4();
        let generation_handler = Arc::clone(&generation);
        server
            .register_stream("logs", move |_params, sink| {
                let generation_handler = Arc::clone(&generation_handler);
                let token_tx = token_tx.clone();
                async move {
                    let n = generation_handler.fetch_add(1, Ordering::SeqCst);
                    let out = sink.accept().await.expect("accept");
                    if n == 0 {
                        let token = out.cancellation().clone();
                        let _ = token_tx.send(token).await;
                        out.chunk(json!("held")).await.expect("chunk");
                        out.cancellation().cancelled().await;
                    } else {
                        out.finish(json!("next")).await.expect("finish");
                    }
                }
            })
            .unwrap();
        let (endpoint, client_endpoint) = endpoints();
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let client = connect_client(
            client_endpoint,
            address,
            RpcClientConfig {
                dialect: offer_stream(),
                ..RpcClientConfig::default()
            },
        )
        .await;
        let mut events = client
            .request_observed("logs", Some(json!({})), Some(Options::open_stream()))
            .await
            .unwrap();
        let token = tokio::time::timeout(Duration::from_secs(2), token_rx.recv())
            .await
            .expect("server token")
            .expect("token");
        assert_eq!(
            events.recv().await,
            Some(CallEvent::Chunk {
                seq: Some(0),
                data: json!("held"),
            })
        );
        drop(events);
        tokio::time::timeout(Duration::from_secs(2), token.cancelled())
            .await
            .expect("server token cancelled");
        let code = tokio::time::timeout(Duration::from_secs(2), running.reset_code())
            .await
            .expect("reset code")
            .expect("peer stop code");
        assert_eq!(code, 0x10c);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let mut events = client
                    .request_observed("logs", Some(json!({})), Some(Options::open_stream()))
                    .await
                    .expect("second stream");
                match events.recv().await {
                    Some(CallEvent::Success(value)) => {
                        assert_eq!(value, json!("next"));
                        break;
                    }
                    Some(CallEvent::Failure(error))
                        if error.code == -32029 || error.code == -32004 =>
                    {
                        drop(events);
                        tokio::task::yield_now().await;
                    }
                    other => panic!("second stream: {other:?}"),
                }
            }
        })
        .await
        .expect("inflight slot released");
        drop(client);
        shutdown(running).await;
    })
    .await
    .expect("dropped future");
}

#[tokio::test]
async fn quic_ack_without_request_options_is_readable_and_returns_the_result() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        server
            .register_with_ack("work", |_params, sink| async move {
                sink.send(Some(Progress::new(1, Some(2))))
                    .await
                    .expect("ack");
                Ok(json!("done"))
            })
            .unwrap();
        let (endpoint, client_endpoint) = endpoints();
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let client = connect_client(
            client_endpoint,
            address,
            RpcClientConfig {
                dialect: offer_stream(),
                ..RpcClientConfig::default()
            },
        )
        .await;
        let mut events = client
            .request_observed("work", Some(json!({})), None)
            .await
            .unwrap();
        match events.recv().await {
            Some(CallEvent::Ack {
                progress: Some(progress),
            }) => {
                assert_eq!(progress.current(), 1);
                assert_eq!(progress.total(), Some(2));
            }
            other => panic!("expected ack, got {other:?}"),
        }
        assert_eq!(events.recv().await, Some(CallEvent::Success(json!("done"))));
        assert_eq!(
            client.request_value("work", Some(json!({}))).await.unwrap(),
            json!("done")
        );
        assert_eq!(running.metrics().snapshot().protocol_acks, 2);
        drop(events);
        drop(client);
        shutdown(running).await;
    })
    .await
    .expect("ack lines");
}

#[tokio::test]
async fn quic_unary_2_is_one_document_without_a_newline() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        let (endpoint, client_endpoint) = endpoints();
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let transport = QuicClientTransport::connect(client_endpoint, address, "localhost")
            .await
            .unwrap();
        let request =
            Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":[1],"id":7}"#);
        let response = transport.send(request).await.unwrap().unwrap();
        assert!(!response.contains(&b'\n'));
        let value: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(value["result"], json!([1]));
        assert_eq!(value["jsonrpc"], "2.0");
        let client = RpcClient::new(transport);
        assert_eq!(
            client
                .request_value("echo", Some(json!(["ok"])))
                .await
                .unwrap(),
            json!(["ok"])
        );
        drop(client);
        shutdown(running).await;
    })
    .await
    .expect("unary");
}

#[tokio::test]
async fn quic_datagram_round_trip_then_unary_echo() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        let (endpoint, client_endpoint, report) = endpoints_with(&QuicProfile::default());
        assert!(report.datagrams());
        assert!(report.grease_quic_bit());
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let early = running
            .send_datagram(Bytes::from_static(b"before-accept"))
            .unwrap_err();
        assert_eq!(early, QuicDatagramError::Closed);
        assert_eq!(running.metrics().snapshot().streams_opened, 0);

        let transport = QuicClientTransport::connect(client_endpoint, address, "localhost")
            .await
            .unwrap();
        let connection = transport.connection_report();
        assert!(connection.datagrams());
        assert_eq!(connection.version(), 0x6b33_43cf);
        assert_eq!(&connection.unsupported()[..9], nine_names().as_slice());
        assert!(!connection.unsupported().contains(&QuicExtension::Multipath));

        let payload = Bytes::from_static(b"rfc9221-datagram");
        let back = Bytes::from_static(b"rfc9221-reply");
        let request =
            Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}"#);
        assert_ne!(payload.as_ref(), request.as_ref());
        assert_ne!(back.as_ref(), request.as_ref());

        transport.send_datagram(payload.clone()).unwrap();
        assert_eq!(running.recv_datagram().await.unwrap(), payload);
        running.send_datagram(back.clone()).unwrap();
        assert_eq!(transport.recv_datagram().await.unwrap(), back);

        let response = transport.send(request).await.unwrap().unwrap();
        assert_ne!(response.as_ref(), payload.as_ref());
        assert!(!response.contains(&b'\n'));
        let value: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["result"], json!(["ok"]));
        drop(transport);
        shutdown(running).await;
    })
    .await
    .expect("datagram round trip");
}

#[tokio::test]
async fn quic_unread_datagram_does_not_break_the_echo() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        let (endpoint, client_endpoint) = endpoints();
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let transport = QuicClientTransport::connect(client_endpoint, address, "localhost")
            .await
            .unwrap();
        let payload = Bytes::from_static(b"unread-datagram");
        transport.send_datagram(payload.clone()).unwrap();
        let request =
            Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":2}"#);
        let response = transport.send(request).await.unwrap().unwrap();
        assert!(!response.contains(&b'\n'));
        let value: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(value["result"], json!(["ok"]));
        assert_eq!(running.recv_datagram().await.unwrap(), payload);
        drop(transport);
        shutdown(running).await;
    })
    .await
    .expect("unread datagram");
}

#[tokio::test]
async fn quic_datagrams_disabled_still_echoes() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        let profile = QuicProfile {
            datagrams: false,
            grease_quic_bit: true,
            ..QuicProfile::default()
        };
        let (endpoint, client_endpoint, report) = endpoints_with(&profile);
        assert!(!report.datagrams());
        assert!(report.unsupported().contains(&QuicExtension::Datagram));
        assert!(
            !report
                .unsupported()
                .contains(&QuicExtension::CompatibleVersionNegotiation)
        );
        assert!(!report.unsupported().contains(&QuicExtension::Version2));
        assert!(!report.unsupported().contains(&QuicExtension::Multipath));
        assert!(!report.unsupported().contains(&QuicExtension::ZeroRtt));
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let transport =
            QuicClientTransport::connect_with(client_endpoint, address, "localhost", &profile)
                .await
                .unwrap();
        assert!(!transport.attempted_early_data());
        let connection = transport.connection_report();
        assert!(!connection.datagrams());
        assert_eq!(connection.version(), 0x6b33_43cf);
        assert_eq!(&connection.unsupported()[..9], nine_names().as_slice());
        assert!(connection.unsupported().contains(&QuicExtension::Datagram));
        let request =
            Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":3}"#);
        let response = transport.send(request).await.unwrap().unwrap();
        let value: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["result"], json!(["ok"]));
        assert_eq!(
            transport
                .send_datagram(Bytes::from_static(b"disabled"))
                .unwrap_err(),
            QuicDatagramError::Disabled
        );
        assert_eq!(
            running
                .send_datagram(Bytes::from_static(b"disabled"))
                .unwrap_err(),
            QuicDatagramError::Disabled
        );
        assert_eq!(running.metrics().snapshot().streams_opened, 1);
        drop(transport);
        shutdown(running).await;
    })
    .await
    .expect("datagrams disabled");
}

#[tokio::test]
async fn quic_without_version_2_echoes_on_version_1() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        let profile = QuicProfile {
            version_2: false,
            ..QuicProfile::default()
        };
        let (endpoint, client_endpoint, report) = endpoints_with(&profile);
        assert!(report.unsupported().contains(&QuicExtension::Version2));
        assert!(!report.versions().contains(&0x6b33_43cf));
        assert!(report.versions().contains(&0x0000_0001));
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let transport =
            QuicClientTransport::connect_with(client_endpoint, address, "localhost", &profile)
                .await
                .unwrap();
        let connection = transport.connection_report();
        assert_eq!(connection.version(), 0x0000_0001);
        assert!(connection.unsupported().contains(&QuicExtension::Version2));
        assert_eq!(&connection.unsupported()[..9], nine_names().as_slice());
        let request =
            Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["v1"],"id":4}"#);
        let response = transport.send(request).await.unwrap().unwrap();
        let value: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["result"], json!(["v1"]));
        drop(transport);
        shutdown(running).await;
    })
    .await
    .expect("version 1");
}

#[tokio::test]
async fn quic_peer_without_path_id_echoes_on_one_path() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = stream_server();
        let server_profile = QuicProfile {
            multipath: false,
            ..QuicProfile::default()
        };
        let client_profile = QuicProfile::default();
        let (endpoint, client_endpoint, _) =
            endpoints_pair(&server_profile, &client_profile, false);
        let address = endpoint.local_addr().unwrap();
        let running = serve(endpoint, Arc::new(server)).unwrap();
        let transport = QuicClientTransport::connect_with(
            client_endpoint,
            address,
            "localhost",
            &client_profile,
        )
        .await
        .unwrap();
        let connection = transport.connection_report();
        assert!(connection.unsupported().contains(&QuicExtension::Multipath));
        assert_eq!(connection.version(), 0x6b33_43cf);
        let request =
            Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["path0"],"id":5}"#);
        let response = transport.send(request).await.unwrap().unwrap();
        let value: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["result"], json!(["path0"]));
        assert_eq!(running.metrics().snapshot().streams_opened, 1);
        drop(transport);
        shutdown(running).await;
    })
    .await
    .expect("one path");
}

#[tokio::test]
async fn quic_rejected_early_data_is_one_repeated_document() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
        let key_der = identity.key_pair.serialize_der();
        let profile = QuicProfile::default();
        let (issuer, _) = bind_server(cert.clone(), &key_der, &profile, true);
        let client = bind_client(cert.clone(), &profile, true);
        let issuer_address = issuer.local_addr().unwrap();
        let running = serve(issuer, Arc::new(echo_only_server())).unwrap();
        let transport = QuicClientTransport::connect(client.clone(), issuer_address, "localhost")
            .await
            .unwrap();
        assert!(!transport.attempted_early_data());
        let request =
            Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["ticket"],"id":8}"#);
        let first = transport.send(request.clone()).await.unwrap().unwrap();
        let second = transport.send(request.clone()).await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&first).unwrap()["result"],
            json!(["ticket"])
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&second).unwrap()["result"],
            json!(["ticket"])
        );
        drop(transport);
        shutdown(running).await;

        let (rejector, _) = bind_server(cert, &key_der, &profile, false);
        let rejector_address = rejector.local_addr().unwrap();
        let running = serve(rejector, Arc::new(echo_only_server())).unwrap();
        let early = QuicProfile {
            zero_rtt: true,
            ..QuicProfile::default()
        };
        let transport =
            QuicClientTransport::connect_with(client, rejector_address, "localhost", &early)
                .await
                .unwrap();
        assert!(transport.attempted_early_data());
        let early_request = Bytes::from_static(
            br#"{"jsonrpc":"3.0","method":"echo","params":["ticket"],"id":9,"options":{"idempotencyKey":"retry-1"}}"#,
        );
        transport.send(early_request).await.unwrap().unwrap();
        assert_eq!(running.metrics().snapshot().streams_opened, 1);
        drop(transport);
        shutdown(running).await;
    })
    .await
    .expect("rejected early data");
}

#[tokio::test]
async fn stateless_stream_is_32005_and_the_next_unary_succeeds() {
    let server = RpcServer::new();
    server.enable_dialect_3();
    server
        .register("echo", |params| async move { Ok(params) })
        .unwrap();
    let first = json_body(
        &server,
        br#"{"jsonrpc":"3.0","method":"logs","params":{},"id":1,"options":{"stream":true}}"#,
    )
    .await;
    assert_eq!(first["error"]["code"], -32005);
    assert_eq!(first["error"]["data"]["reason"], "stream_unsupported");
    let second = json_body(
        &server,
        br#"{"jsonrpc":"2.0","method":"echo","params":[1],"id":2}"#,
    )
    .await;
    assert_eq!(second["result"], json!([1]));
}

#[tokio::test]
async fn http1_v2_stream_method_is_32005_and_the_next_request_succeeds() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = http_stream_server();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let running = serve_http1(listener, Arc::new(server)).unwrap();
        let transport = Http1ClientTransport::connect(running.local_addr())
            .await
            .unwrap();
        let first = send_json(
            &transport,
            br#"{"jsonrpc":"2.0","method":"logs","params":{},"id":1}"#,
        )
        .await;
        assert_eq!(first["error"]["code"], -32005);
        assert_eq!(first["error"]["data"]["reason"], "stream_unsupported");
        let second = send_json(
            &transport,
            br#"{"jsonrpc":"2.0","method":"echo","params":[1],"id":2}"#,
        )
        .await;
        assert_eq!(second["result"], json!([1]));
        running.shutdown().await;
    })
    .await
    .expect("http1 v2 stream method");
}

#[tokio::test]
async fn http1_session_carries_a_3_0_stream() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let running = serve_http1(listener, Arc::new(http_stream_server())).unwrap();
        let transport = Http1ClientTransport::connect(running.local_addr())
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let mut exchange = transport
            .open_exchange(
                Bytes::from_static(
                    br#"{"jsonrpc":"3.0","method":"logs","params":{},"id":7,"options":{"stream":true}}"#,
                ),
                cancel,
                8,
            )
            .await
            .unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(5), exchange.recv())
            .await
            .expect("frame wait")
            .expect("frame")
            .expect("frame bytes");
        let text = String::from_utf8(frame.to_vec()).expect("utf-8");
        assert!(
            !text.contains("stream_unsupported"),
            "session stream refused: {text}"
        );
        assert!(text.contains("\"stream\""), "{text}");
        running.shutdown().await;
    })
    .await
    .expect("http1 session stream");
}

fn http_stream_server() -> RpcServer {
    let server = stream_server();
    server
        .register_stream("logs", |_params, sink| async move {
            let out = sink.accept().await.expect("accept");
            out.chunk(json!("Log entry 1")).await.expect("chunk");
            out.finish(json!("End of logs")).await.expect("finish");
        })
        .unwrap();
    server
}

async fn json_body(server: &RpcServer, body: &[u8]) -> Value {
    let bytes = JsonRpcProtocol::handle_message(server, body)
        .await
        .expect("response");
    serde_json::from_slice(&bytes).expect("json")
}

async fn send_json(transport: &Http1ClientTransport, body: &'static [u8]) -> Value {
    let bytes = transport
        .send(Bytes::from_static(body))
        .await
        .expect("send")
        .expect("body");
    serde_json::from_slice(&bytes).expect("json")
}

enum RawFrames {
    Gap,
    Duplicate,
}

impl JsonRpcProtocol for RawFrames {
    fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
        Box::pin(async move { None })
    }
}

impl SessionProtocol for RawFrames {
    fn on_message<'a>(
        &'a self,
        input: &'a [u8],
        egress: &'a Egress,
        _context: &'a TransportContext,
    ) -> SessionFuture<'a> {
        let mode = match self {
            Self::Gap => true,
            Self::Duplicate => false,
        };
        Box::pin(async move {
            let value: Value = serde_json::from_slice(input).unwrap_or(Value::Null);
            if value.get("method").and_then(Value::as_str) == Some("rpc.negotiate") {
                let body = json!({
                    "jsonrpc": "2.0",
                    "result": {
                        "dialect": "4.0",
                        "features": ["stream"],
                        "maxMessageBytes": 16777216
                    },
                    "id": 0
                });
                let bytes = serde_json::to_vec(&body).unwrap_or_default();
                return Ok(Some(Bytes::from(bytes)));
            }
            let id = value.get("id").cloned().unwrap_or(json!(1));
            let frames = if mode {
                vec![chunk(&id, 0, "a"), chunk(&id, 2, "c")]
            } else {
                vec![
                    chunk(&id, 0, "a"),
                    chunk(&id, 0, "dup"),
                    chunk(&id, 1, "b"),
                    end_ok(&id, 2, "done"),
                    chunk(&id, 3, "after"),
                ]
            };
            for frame in frames {
                egress.send(Bytes::from(frame)).await?;
            }
            Ok(None)
        })
    }
}

fn chunk(id: &Value, seq: u64, data: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "jsonrpc": "4.0",
        "stream": { "id": id, "seq": seq, "data": data }
    }))
    .unwrap_or_default()
}

fn end_ok(id: &Value, seq: u64, result: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "jsonrpc": "4.0",
        "stream": { "id": id, "seq": seq },
        "result": result
    }))
    .unwrap_or_default()
}
