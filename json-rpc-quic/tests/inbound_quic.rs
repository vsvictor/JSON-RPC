//! Server-initiated request on an open QUIC connection.

use std::{net::UdpSocket, sync::Arc, time::Duration};

use json_rpc_client::{InboundDispatcher, RpcClient, RpcClientConfig};
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_quic::{QUIC_ALPN, QuicClientTransport, QuicProfile, apply_quic_profile};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use serde_json::{Value, json};

#[tokio::test]
async fn inbound_quic() {
    tokio::time::timeout(Duration::from_secs(10), exchange())
        .await
        .expect("inbound_quic");
}

async fn exchange() {
    let (server, client_endpoint, address) = endpoints();
    let accepted = tokio::spawn(async move {
        let incoming = server.accept().await.expect("connection");
        incoming.await.expect("handshake")
    });
    let transport = QuicClientTransport::connect(client_endpoint, address, "localhost")
        .await
        .expect("connect");
    let connection = accepted.await.expect("accept task");
    let background = connection.clone();
    let (held_tx, mut held_rx) = tokio::sync::mpsc::channel(4);
    tokio::spawn(async move {
        while let Ok((send, mut recv)) = background.accept_bi().await {
            let _ = recv.read_to_end(MAX_MESSAGE_BYTES).await;
            if held_tx.send(send).await.is_err() {
                return;
            }
        }
    });
    let client = RpcClient::new_with_config(
        transport,
        RpcClientConfig {
            inbound: InboundDispatcher::from_sync(|method, _params| {
                assert_eq!(method, "server.ping");
                Ok(json!({"pong": true}))
            }),
            ..RpcClientConfig::default()
        },
    )
    .expect("client");
    let caller = client.clone();
    let call = tokio::spawn(async move { caller.request_value("echo", None).await });
    let _held = held_rx.recv().await.expect("client stream");
    let (mut send, mut recv) = connection.open_bi().await.expect("open_bi");
    let request = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "method": "server.ping",
        "id": 1
    }))
    .expect("request");
    send.write_all(&request).await.expect("write");
    send.finish().expect("finish");
    let response = recv.read_to_end(MAX_MESSAGE_BYTES).await.expect("response");
    let value: Value = serde_json::from_slice(&response).expect("json");
    assert_eq!(value["jsonrpc"], "2.0");
    assert_eq!(value["id"], 1);
    assert_eq!(value["result"], json!({"pong": true}));
    let finished = tokio::time::timeout(Duration::from_millis(200), call).await;
    assert!(finished.is_err());
    drop(client);
    connection.close(quinn::VarInt::from_u32(0), b"done");
}

fn endpoints() -> (quinn::Endpoint, quinn::Endpoint, std::net::SocketAddr) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
    let key_der = identity.key_pair.serialize_der();
    let server = bind_server(cert.clone(), &key_der);
    let address = server.local_addr().unwrap();
    let client = bind_client(cert);
    (server, client, address)
}

fn bind_server(
    cert: rustls::pki_types::CertificateDer<'static>,
    key_der: &[u8],
) -> quinn::Endpoint {
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(key_der.to_vec().into());
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert], key)
    .unwrap();
    tls.alpn_protocols = vec![QUIC_ALPN.to_vec()];
    let profile = QuicProfile::default();
    let mut server_endpoint = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    apply_quic_profile(&mut server_endpoint, &mut transport, &profile).expect("profile");
    let mut server_config =
        quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls).unwrap()));
    server_config.transport_config(Arc::new(transport));
    let runtime = quinn::default_runtime().expect("runtime");
    quinn::Endpoint::new(server_endpoint, Some(server_config), udp_socket(), runtime).unwrap()
}

fn bind_client(cert: rustls::pki_types::CertificateDer<'static>) -> quinn::Endpoint {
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
    let profile = QuicProfile::default();
    let mut client_endpoint = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    apply_quic_profile(&mut client_endpoint, &mut transport, &profile).expect("profile");
    let mut client_config =
        quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls).unwrap()));
    client_config.transport_config(Arc::new(transport));
    let runtime = quinn::default_runtime().expect("runtime");
    let mut client = quinn::Endpoint::new(client_endpoint, None, udp_socket(), runtime).unwrap();
    client.set_default_client_config(client_config);
    client
}

fn udp_socket() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    socket
}
