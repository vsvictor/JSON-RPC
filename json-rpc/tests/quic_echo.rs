//! One unary call on raw QUIC. ALPN is `json-rpc`. The certificate stays in memory.

use std::sync::Arc;

use json_rpc::{RpcClient, RpcClientConfig, RpcServer};
use json_rpc_quic::{QUIC_ALPN, QuicClientTransport, QuicProfile};
use serde_json::json;

#[tokio::test]
async fn quic_alpn_echo_returns_params() {
    let registry = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .expect("echo")
        .build();
    let (endpoint, client) = endpoints();
    let address = endpoint.local_addr().expect("quic address");
    let running = json_rpc_quic::serve(endpoint, Arc::new(registry)).expect("serve");
    let transport = QuicClientTransport::connect(client, address, "localhost")
        .await
        .expect("connect");
    let rpc = RpcClient::new_with_config(Arc::new(transport), RpcClientConfig::default())
        .expect("client");
    let value = rpc
        .request_value("echo", Some(json!(["ok"])))
        .await
        .expect("echo");
    assert_eq!(value, json!(["ok"]));
    running.shutdown().await;
}

fn endpoints() -> (json_rpc_quic::Endpoint, json_rpc_quic::Endpoint) {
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
    tls.alpn_protocols = vec![QUIC_ALPN.to_vec()];
    let profile = QuicProfile::default();
    let server = json_rpc_quic::quic_server_from_tls(
        std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
        tls,
        &profile,
    )
    .expect("server");
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tls.alpn_protocols = vec![QUIC_ALPN.to_vec()];
    let (client, _report) = json_rpc_quic::quic_client_from_tls(tls, &profile).expect("client");
    (server, client)
}
