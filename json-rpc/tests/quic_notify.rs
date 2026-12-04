//! A QUIC notification is one JSON line on the session's bidirectional stream.
//!
//! `recv_push` stays the unidirectional side channel. A later call still ends
//! with FIN on its own stream.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use json_rpc::{RpcClient, RpcServer};
use json_rpc_quic::{QUIC_ALPN, QuicClientTransport, QuicProfile, apply_quic_profile};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use serde_json::{Value, json};
use tokio::sync::Notify;

#[tokio::test]
async fn quic_notification_stays_off_recv_push_and_a_call_still_finishes() {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .expect("echo")
        .build();
    let server = Arc::new(server);
    let (endpoint, client) = endpoints();
    let address = endpoint.local_addr().expect("quic address");
    let running = json_rpc_quic::serve(endpoint, Arc::clone(&server)).expect("serve");
    let transport = Arc::new(
        QuicClientTransport::connect(client, address, "localhost")
            .await
            .expect("connect"),
    );
    let rpc = RpcClient::new(Arc::clone(&transport));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let ping = Arc::new(Notify::new());
    let seen_cb = Arc::clone(&seen);
    let ping_cb = Arc::clone(&ping);
    rpc.set_session_observer(move |bytes| {
        let seen_cb = Arc::clone(&seen_cb);
        let ping_cb = Arc::clone(&ping_cb);
        async move {
            seen_cb
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(bytes);
            ping_cb.notify_waiters();
        }
    });

    let id = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(id) = server
                .session_ids()
                .into_iter()
                .find(|id| id.starts_with("quic-"))
            {
                return id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("quic session");

    let document = br#"{"jsonrpc":"2.0","method":"note","params":{"k":"v"}}"#;
    server.try_notify(&id, document).expect("queued");
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let ready = seen
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .len()
                >= 1;
            if ready {
                return;
            }
            ping.notified().await;
        }
    })
    .await
    .expect("observer");

    let push = tokio::time::timeout(Duration::from_millis(200), transport.recv_push()).await;
    assert!(push.is_err());

    let document = seen
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .first()
        .cloned()
        .expect("document");
    let value: Value = serde_json::from_slice(&document).expect("notification json");
    assert!(value.get("id").is_none());
    assert_eq!(value["method"], "note");
    assert_eq!(value["params"], json!({"k": "v"}));

    let echoed = rpc
        .request_value("echo", Some(json!(["ok"])))
        .await
        .expect("echo");
    assert_eq!(echoed, json!(["ok"]));
    let notes = seen.lock().unwrap_or_else(|poison| poison.into_inner());
    assert_eq!(notes.len(), 1);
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
