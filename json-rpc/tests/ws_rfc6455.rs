//! Phase 6 step 2: `ws-http1` and `ws-tls` carry a stream on one connection.

use std::{sync::Arc, time::Duration};

use json_rpc::{
    CallEvent, Dialect, DialectPreference, DialectSet, Feature, FeatureSet, MessageFlow, Options,
    RpcClient, RpcClientConfig, RpcClientTransport, RpcServer,
};
use json_rpc_websockets::{
    WsHttp1ClientTransport, WsTlsClientTransport, serve_ws_http1, serve_ws_tls,
};
use serde_json::json;
use tokio::net::TcpListener;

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

fn wss_config() -> (tokio_rustls::TlsAcceptor, Arc<rustls::ClientConfig>) {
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

#[tokio::test]
async fn ws_http1_and_ws_tls_carry_a_stream_on_one_connection() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = serve_ws_http1(listener, Arc::new(stream_server())).unwrap();
        exchange_stream(WsHttp1ClientTransport::connect(address).await.unwrap()).await;
        running.shutdown().await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (acceptor, config) = wss_config();
        let running = serve_ws_tls(listener, Arc::new(stream_server()), acceptor).unwrap();
        exchange_stream(
            WsTlsClientTransport::connect(address, "localhost", config)
                .await
                .unwrap(),
        )
        .await;
        running.shutdown().await;
    })
    .await
    .expect("stream frames");
}

/// iOS drives the client on a 512 KiB GCD thread. The debug handshake used
/// to overflow it and the kernel reported signal 10.
#[test]
fn ws_tls_echo_fits_a_half_megabyte_stack() {
    let (sender, receiver) = std::sync::mpsc::channel();
    let thread = std::thread::Builder::new()
        .name("ws-tls-half".into())
        .stack_size(512 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            let value = runtime.block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let (acceptor, config) = wss_config();
                let running = serve_ws_tls(listener, Arc::new(stream_server()), acceptor).unwrap();
                let transport = WsTlsClientTransport::connect(address, "localhost", config)
                    .await
                    .unwrap();
                let client = RpcClient::new_with_config(
                    transport,
                    RpcClientConfig {
                        dialect: offer_stream(),
                        ..RpcClientConfig::default()
                    },
                )
                .unwrap();
                let value = client
                    .request_value("echo", Some(json!(["qa-a"])))
                    .await
                    .unwrap();
                running.shutdown().await;
                value
            });
            sender.send(value).expect("send");
        })
        .expect("thread");
    thread.join().expect("join");
    assert_eq!(receiver.recv().expect("value"), json!(["qa-a"]));
}
