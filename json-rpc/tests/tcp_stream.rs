//! Phase 6 step 1: `tcp`, `tls`, and `ws-tcp` carry a stream on one connection.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use json_rpc::{
    CallEvent, Dialect, DialectPreference, DialectSet, Feature, FeatureSet, MessageFlow, Options,
    RpcClient, RpcClientConfig, RpcClientTransport, RpcServer, ServerLimits,
};
use json_rpc_tcp::{
    ConnectionFraming, Decode, Multipath, TLS_ALPN, TcpClientTransport, TcpCongestion,
    TcpExtension, TcpProfile, TcpSocketReport, TlsClientTransport, serve, serve_tls,
    tls_acceptor_from_pem_with_alpn,
};
use json_rpc_websockets::{EnvelopeCodec, WsTcpClientTransport, serve_ws_tcp};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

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

fn tls_config() -> (tokio_rustls::TlsAcceptor, Arc<rustls::ClientConfig>) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(identity.key_pair.serialize_der().into());
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let versions: &[&rustls::SupportedProtocolVersion] =
        &[&rustls::version::TLS13];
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

async fn exchange_stream<T>(transport: T)
where
    T: RpcClientTransport,
{
    assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
    let client = RpcClient::new_with_config(
        transport,
        RpcClientConfig {
            dialect: offer_stream(),
            ..RpcClientConfig::default()
        },
    )
    .unwrap();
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

async fn read_some(stream: &mut TcpStream, buf: &mut [u8]) -> usize {
    let n = tokio::time::timeout(Duration::from_secs(2), stream.read(buf))
        .await
        .expect("socket read")
        .unwrap();
    assert!(n > 0, "connection closed before a full frame");
    n
}

async fn assert_unary_line(address: SocketAddr) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .write_all(br#"{"jsonrpc":"2.0","id":1,"method":"echo","params":["ok"]}"#)
        .await
        .unwrap();
    stream.write_all(b"\n").await.unwrap();
    let mut body = Vec::new();
    let mut buf = [0_u8; 256];
    while !body.contains(&b'\n') {
        let n = read_some(&mut stream, &mut buf).await;
        body.extend_from_slice(&buf[..n]);
    }
    assert_eq!(body.iter().filter(|byte| **byte == b'\n').count(), 1);
    assert_eq!(body.last(), Some(&b'\n'));
    let value: Value = serde_json::from_slice(&body[..body.len() - 1]).unwrap();
    assert_eq!(value["jsonrpc"], "2.0");
    assert_eq!(value["id"], 1);
    assert_eq!(value["result"], json!(["ok"]));
}

async fn assert_unary_envelope(address: SocketAddr) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let codec = EnvelopeCodec;
    let frame = codec
        .encode_document(br#"{"jsonrpc":"2.0","id":1,"method":"echo","params":["ok"]}"#)
        .unwrap();
    assert!(frame.starts_with(b"WSU2"));
    stream.write_all(&frame).await.unwrap();
    let mut buffer = Vec::new();
    let mut buf = [0_u8; 256];
    let document = loop {
        match codec.decode(&mut buffer).unwrap() {
            Decode::Need => {
                let n = read_some(&mut stream, &mut buf).await;
                buffer.extend_from_slice(&buf[..n]);
            }
            Decode::Document(document) => break document,
            Decode::Ping(_) | Decode::Pong(_) | Decode::Close => {
                panic!("expected one JSON document");
            }
        }
    };
    assert!(!document.contains(&b'\n'));
    let value: Value = serde_json::from_slice(&document).unwrap();
    assert_eq!(value["jsonrpc"], "2.0");
    assert_eq!(value["id"], 1);
    assert_eq!(value["result"], json!(["ok"]));
}

#[tokio::test]
async fn tcp_tls_and_ws_tcp_carry_a_stream_on_one_connection() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = serve(listener, Arc::new(stream_server())).unwrap();
        exchange_stream(TcpClientTransport::connect(address).await.unwrap()).await;
        assert_unary_line(address).await;
        running.shutdown().await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (acceptor, config) = tls_config();
        let running = serve_tls(listener, Arc::new(stream_server()), acceptor).unwrap();
        exchange_stream(
            TlsClientTransport::connect(address, "localhost", config)
                .await
                .unwrap(),
        )
        .await;
        running.shutdown().await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = serve_ws_tcp(listener, Arc::new(stream_server())).unwrap();
        exchange_stream(WsTcpClientTransport::connect(address).await.unwrap()).await;
        assert_unary_envelope(address).await;
        running.shutdown().await;
    })
    .await
    .expect("stream frames");
}

#[tokio::test]
async fn tls12_only_client_stops_before_a_json_document() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert_pem = identity.cert.pem();
        let key_pem = identity.key_pair.serialize_pem();
        let acceptor = tls_acceptor_from_pem_with_alpn(
            cert_pem.as_bytes(),
            key_pem.as_bytes(),
            TLS_ALPN,
        )
        .unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&hits);
        let server = RpcServer::new();
        server
            .register("echo", move |params| {
                counter.fetch_add(1, Ordering::Relaxed);
                async move { Ok(params) }
            })
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = serve_tls(listener, Arc::new(server), acceptor).unwrap();
        let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut client = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS12])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        client.alpn_protocols = vec![TLS_ALPN.to_vec()];
        match TlsClientTransport::connect(address, "localhost", Arc::new(client)).await {
            Ok(_transport) => panic!("tls 1.2 client opened a session"),
            Err(error) => assert!(!error.to_string().contains("jsonrpc")),
        }
        assert_eq!(hits.load(Ordering::Relaxed), 0);
        running.shutdown().await;
    })
    .await
    .expect("tls 1.2 refused");
}

fn profile_with_user_timeout() -> TcpProfile {
    TcpProfile {
        user_timeout: Some(Duration::from_secs(30)),
        multipath: Multipath::Prefer,
        fast_open: true,
        congestion: TcpCongestion::Cubic,
        ..TcpProfile::default()
    }
}

fn assert_socket_report(report: &TcpSocketReport) {
    #[cfg(not(any(target_os = "redox", target_os = "wasi", target_os = "windows")))]
    assert!(report.mss().is_some());
    #[cfg(any(target_os = "redox", target_os = "wasi", target_os = "windows"))]
    assert!(report.mss().is_none());
    assert!(report.fast_open() || report.unsupported().contains(&TcpExtension::FastOpen));
    assert!(matches!(
        report.congestion(),
        TcpCongestion::Cubic | TcpCongestion::System
    ));
    assert!(!report.authentication());
    assert!(report.unsupported().contains(&TcpExtension::QuickStart));
    assert!(
        report
            .unsupported()
            .contains(&TcpExtension::EncryptionNegotiation)
    );
    #[cfg(any(
        target_os = "android",
        target_os = "fuchsia",
        target_os = "linux",
        target_os = "cygwin"
    ))]
    assert_eq!(report.user_timeout(), Some(Duration::from_secs(30)));
    #[cfg(not(any(
        target_os = "android",
        target_os = "fuchsia",
        target_os = "linux",
        target_os = "cygwin"
    )))]
    {
        assert!(report.user_timeout().is_none());
        assert!(report.unsupported().contains(&TcpExtension::UserTimeout));
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert!(!report.multipath());
        assert!(report.unsupported().contains(&TcpExtension::Multipath));
        assert!(report.kernel_options().is_none());
    }
    #[cfg(not(any(target_os = "linux", target_os = "freebsd")))]
    assert_eq!(report.congestion(), TcpCongestion::System);
    #[cfg(target_os = "linux")]
    {
        let bits = report.kernel_options().expect("TCP_INFO");
        assert!(bits.timestamps());
        assert!(bits.sack());
        assert!(bits.window_scale());
    }
}

async fn assert_echo<T>(transport: T)
where
    T: RpcClientTransport,
{
    let client = RpcClient::new_with_config(transport, RpcClientConfig::default()).unwrap();
    assert_eq!(
        client
            .request_value("echo", Some(json!(["ok"])))
            .await
            .unwrap(),
        json!(["ok"])
    );
}

#[tokio::test]
async fn tcp_profile_keeps_the_v2_echo() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let profile = profile_with_user_timeout();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = serve(listener, Arc::new(stream_server())).unwrap();
        let (transport, report) = TcpClientTransport::connect_with(address, &profile)
            .await
            .unwrap();
        assert_socket_report(&report);
        assert_echo(transport).await;
        running.shutdown().await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (acceptor, config) = tls_config();
        let running = serve_tls(listener, Arc::new(stream_server()), acceptor).unwrap();
        let (transport, report) =
            TlsClientTransport::connect_with(address, "localhost", config, &profile)
                .await
                .unwrap();
        assert_socket_report(&report);
        assert_echo(transport).await;
        running.shutdown().await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = serve_ws_tcp(listener, Arc::new(stream_server())).unwrap();
        let (transport, report) = WsTcpClientTransport::connect_with(address, &profile)
            .await
            .unwrap();
        assert_socket_report(&report);
        assert_echo(transport).await;
        running.shutdown().await;
    })
    .await
    .expect("profile echo");
}

#[tokio::test]
async fn tcp_dropped_observed_call_cancels_the_server_token_and_frees_the_slot() {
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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = serve(listener, Arc::new(server)).unwrap();
        let client = RpcClient::new_with_config(
            TcpClientTransport::connect(address).await.unwrap(),
            RpcClientConfig {
                dialect: offer_stream(),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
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
        running.shutdown().await;
    })
    .await
    .expect("dropped observed call");
}

#[tokio::test]
async fn tcp_request_timeout_sends_cancel_and_keeps_the_local_timeout() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (token_tx, mut token_rx) = tokio::sync::mpsc::channel(1);
        let server = RpcServer::builder()
            .register("echo", |params| async move { Ok(params) })
            .unwrap()
            .build();
        server.enable_dialect_3();
        server.enable_dialect_4();
        server
            .register_stream("logs", move |_params, sink| {
                let token_tx = token_tx.clone();
                async move {
                    let out = sink.accept().await.expect("accept");
                    let token = out.cancellation().clone();
                    let _ = token_tx.send(token).await;
                    out.chunk(json!("held")).await.expect("chunk");
                    out.cancellation().cancelled().await;
                }
            })
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = serve(listener, Arc::new(server)).unwrap();
        let client = RpcClient::new_with_config(
            TcpClientTransport::connect(address).await.unwrap(),
            RpcClientConfig {
                dialect: offer_stream(),
                request_timeout: Duration::from_millis(400),
                ..RpcClientConfig::default()
            },
        )
        .unwrap();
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
        match tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("local result")
        {
            Some(CallEvent::Failure(error)) => assert_eq!(error.code, -32008),
            other => panic!("expected timeout, got {other:?}"),
        }
        tokio::time::timeout(Duration::from_secs(2), token.cancelled())
            .await
            .expect("server token cancelled");
        drop(events);
        drop(client);
        running.shutdown().await;
    })
    .await
    .expect("request timeout");
}
