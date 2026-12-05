use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use json_rpc_quic::{QuicClientTransport, QuicClientTrust, QuicProfile, H3_ALPN, QUIC_ALPN};
use json_rpc_server::RpcServer;
use json_rpc_transport::RpcClientTransport;

use crate::{ListenPlan, TransportKind, listen, prepare_pem};

struct Issued {
    ca_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
}

fn issued_material() -> Issued {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "json-rpc-ca");
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let server_key = rcgen::KeyPair::generate().unwrap();
    let mut server_params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    server_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    server_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    let server_cert = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .unwrap();

    let client_key = rcgen::KeyPair::generate().unwrap();
    let mut client_params = rcgen::CertificateParams::new(vec!["json-rpc-client".into()]).unwrap();
    client_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
    client_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    let client_cert = client_params
        .signed_by(&client_key, &ca_cert, &ca_key)
        .unwrap();

    Issued {
        ca_pem: ca_cert.pem(),
        server_cert_pem: server_cert.pem(),
        server_key_pem: server_key.serialize_pem(),
        client_cert_pem: client_cert.pem(),
        client_key_pem: client_key.serialize_pem(),
    }
}

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

fn plan(extras: Vec<(TransportKind, SocketAddr)>) -> ListenPlan {
    let address = loopback();
    ListenPlan {
        tcp: address,
        udp: address,
        tls: address,
        quic: address,
        extras,
        srt_passphrase: None,
        shutdown_deadline: Duration::from_secs(5),
        mqtt: None,
        amqp: None,
    }
}

fn server_crypto(material: &Issued) -> crate::PreparedCrypto {
    prepare_pem(
        material.server_cert_pem.as_bytes(),
        material.server_key_pem.as_bytes(),
    )
    .unwrap()
}

fn anonymous(material: &Issued) -> QuicClientTrust {
    let mut trust = QuicClientTrust::new();
    trust.replace_roots(material.ca_pem.as_bytes()).unwrap();
    trust
}

fn presenting(material: &Issued) -> QuicClientTrust {
    let mut trust = anonymous(material);
    trust
        .set_client_identity(
            material.client_cert_pem.as_bytes(),
            material.client_key_pem.as_bytes(),
        )
        .unwrap();
    trust
}

fn foreign_client(material: &Issued) -> QuicClientTrust {
    let other_key = rcgen::KeyPair::generate().unwrap();
    let mut other_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    other_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    other_params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let other_ca = other_params.self_signed(&other_key).unwrap();
    let client_key = rcgen::KeyPair::generate().unwrap();
    let mut client_params = rcgen::CertificateParams::new(vec!["other-client".into()]).unwrap();
    client_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
    client_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    let client_cert = client_params
        .signed_by(&client_key, &other_ca, &other_key)
        .unwrap();
    let mut trust = anonymous(material);
    trust
        .set_client_identity(client_cert.pem().as_bytes(), client_key.serialize_pem().as_bytes())
        .unwrap();
    trust
}

async fn open(
    trust: &QuicClientTrust,
    address: SocketAddr,
    alpn: &[u8],
) -> Result<QuicClientTransport, String> {
    let (endpoint, _report) = trust
        .endpoint(alpn, &QuicProfile::default())
        .map_err(|error| error.to_string())?;
    match tokio::time::timeout(
        Duration::from_secs(2),
        QuicClientTransport::connect(endpoint, address, "localhost"),
    )
    .await
    {
        Ok(Ok(transport)) => Ok(transport),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err("handshake timed out".to_owned()),
    }
}

/// The client finishes TLS 1.3 before the server checks the certificate.
/// A refusal is that session closing: `accept_uni` ends and the push reader stops.
/// A live HTTP/3 session delivers its control stream instead, so that is not a refusal.
async fn server_closed(transport: &QuicClientTransport) -> Result<(), String> {
    match tokio::time::timeout(Duration::from_secs(2), transport.recv_push()).await {
        Ok(Err(_)) => Ok(()),
        Ok(Ok(_)) => Err("server kept the session".to_owned()),
        Err(_) => Err("handshake timed out".to_owned()),
    }
}

async fn expect_refused(trust: &QuicClientTrust, address: SocketAddr, alpn: &[u8]) {
    match open(trust, address, alpn).await {
        Err(error) => assert_ne!(error, "handshake timed out", "{error}"),
        Ok(transport) => {
            let closed = server_closed(&transport).await;
            transport.close().await;
            assert!(closed.is_ok(), "{closed:?}");
        }
    }
}

async fn expect_accepted(
    trust: &QuicClientTrust,
    address: SocketAddr,
    alpn: &[u8],
) -> Result<(), String> {
    let transport = open(trust, address, alpn).await?;
    let ping = tokio::time::timeout(Duration::from_secs(2), transport.transport_ping()).await;
    let result = match ping {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err("handshake timed out".to_owned()),
    };
    transport.close().await;
    result
}

#[tokio::test]
async fn listen_without_roots_accepts_a_client_without_a_certificate() {
    let material = issued_material();
    let server = Arc::new(RpcServer::new());
    let handle = listen(server, plan(Vec::new()), server_crypto(&material))
        .await
        .unwrap();
    let opened = expect_accepted(&anonymous(&material), handle.quic_addr(), QUIC_ALPN).await;
    handle.close().await;
    assert!(opened.is_ok(), "{opened:?}");
}

#[tokio::test]
async fn empty_roots_slice_keeps_the_former_path() {
    let material = issued_material();
    let server = Arc::new(RpcServer::new());
    let handle = listen(
        server,
        plan(Vec::new()),
        server_crypto(&material).with_client_roots(&[]),
    )
    .await
    .unwrap();
    let opened = expect_accepted(&anonymous(&material), handle.quic_addr(), QUIC_ALPN).await;
    handle.close().await;
    assert!(opened.is_ok(), "{opened:?}");
}

#[tokio::test]
async fn listen_with_roots_checks_the_client_certificate() {
    let material = issued_material();
    let server = Arc::new(RpcServer::new());
    let handle = listen(
        server,
        plan(vec![(TransportKind::Http3, loopback())]),
        server_crypto(&material).with_client_roots(material.ca_pem.as_bytes()),
    )
    .await
    .unwrap();
    let quic = handle.quic_addr();
    let http3 = handle.listener_addr(TransportKind::Http3).unwrap();
    expect_refused(&anonymous(&material), quic, QUIC_ALPN).await;
    expect_refused(&foreign_client(&material), quic, QUIC_ALPN).await;
    let accepted = expect_accepted(&presenting(&material), quic, QUIC_ALPN).await;
    expect_refused(&anonymous(&material), http3, H3_ALPN).await;
    handle.close().await;
    assert!(accepted.is_ok(), "{accepted:?}");
}

#[tokio::test]
async fn a_bad_client_root_pem_returns_empty_pem_and_drops_the_listener() {
    let material = issued_material();
    let reserved = tokio::net::TcpListener::bind(loopback()).await.unwrap();
    let tcp = reserved.local_addr().unwrap();
    drop(reserved);
    let mut planned = plan(Vec::new());
    planned.tcp = tcp;
    let roots = b"not-a-certificate SECRET-ROOTS";
    let server = Arc::new(RpcServer::new());
    let started = listen(
        server,
        planned,
        server_crypto(&material).with_client_roots(roots),
    )
    .await;
    let error = match started {
        Ok(handle) => {
            handle.close().await;
            panic!("bad PEM kept the listeners");
        }
        Err(error) => error,
    };
    let text = error.to_string();
    assert_eq!(text, "empty PEM");
    assert!(!text.contains("SECRET-ROOTS"));
    tokio::net::TcpListener::bind(tcp)
        .await
        .unwrap_or_else(|error| panic!("listener stayed up: {error}"));
}
