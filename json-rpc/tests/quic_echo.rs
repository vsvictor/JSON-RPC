//! One unary call on raw QUIC. ALPN is `json-rpc`. The certificate stays in memory.

use std::sync::Arc;

use json_rpc::{RpcClient, RpcClientConfig, RpcServer};
use json_rpc_quic::{QUIC_ALPN, QuicClientTransport, QuicProfile, apply_quic_profile};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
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
    tls.alpn_protocols = vec![QUIC_ALPN.to_vec()];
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
    tls.alpn_protocols = vec![QUIC_ALPN.to_vec()];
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
