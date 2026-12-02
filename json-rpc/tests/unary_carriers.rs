//! Phase 6 step 8, after dialect subtask 4.
//!
//! `http1`, `http3`, `coap`, and `ws-coap` are `OrderedDuplex`. A `"2.0"` echo
//! on each is `["ok"]`. HTTP ping and an empty CoAP ping do not call the
//! dispatcher. Dialect `"3.0"` and `"4.0"` streams are `dialects_on_http` and
//! `dialects_on_coap`.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use json_rpc::{
    DialectPreference, MessageFlow, RpcClient, RpcClientConfig, RpcClientTransport, RpcServer,
};
use json_rpc_iot::{CoapClientTransport, WebSocketCoapClientTransport, serve_coap, serve_ws_coap};
use json_rpc_quic::{H3_ALPN, Http3ClientTransport, QuicProfile, apply_quic_profile, serve_http3};
use json_rpc_tcp::{Http1ClientTransport, serve_http1};
use json_rpc_transport::{
    Egress, JsonRpcProtocol, ProtocolFuture, SessionFuture, SessionProtocol, TransportContext,
};
use serde_json::json;
use tokio::net::TcpListener;

struct Counted {
    inner: RpcServer,
    hits: Arc<AtomicUsize>,
}

impl JsonRpcProtocol for Counted {
    fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.inner.handle_message(input)
    }

    fn handle_message_with_context<'a>(
        &'a self,
        input: &'a [u8],
        context: &'a TransportContext,
    ) -> ProtocolFuture<'a> {
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.inner.handle_message_with_context(input, context)
    }

    fn session_opened(&self, context: &TransportContext) {
        self.inner.session_opened(context);
    }

    fn session_closed(&self, context: &TransportContext) {
        self.inner.session_closed(context);
    }
}

impl SessionProtocol for Counted {
    fn on_message<'a>(
        &'a self,
        input: &'a [u8],
        egress: &'a Egress,
        context: &'a TransportContext,
    ) -> SessionFuture<'a> {
        self.inner.on_message(input, egress, context)
    }
}

fn stream_server() -> RpcServer {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build();
    server.enable_dialect_3();
    server
}

fn counted() -> (Arc<Counted>, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let protocol = Arc::new(Counted {
        inner: stream_server(),
        hits: Arc::clone(&hits),
    });
    (protocol, hits)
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

async fn echo_v2<T>(transport: Arc<T>)
where
    T: RpcClientTransport,
{
    assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
    let stay = RpcClient::new_with_config(
        transport,
        RpcClientConfig {
            dialect: DialectPreference::StayV2,
            request_timeout: Duration::from_secs(5),
            ..RpcClientConfig::default()
        },
    )
    .unwrap();
    assert_eq!(
        stay.request_value("echo", Some(json!(["ok"])))
            .await
            .unwrap(),
        json!(["ok"])
    );
}

async fn exercise_http1() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (protocol, hits) = counted();
    let server = serve_http1(listener, protocol).unwrap();
    let transport = Http1ClientTransport::connect(server.local_addr())
        .await
        .unwrap();
    transport.ping().await.unwrap();
    assert_eq!(hits.load(Ordering::Relaxed), 0);
    echo_v2(Arc::new(transport)).await;
    server.shutdown().await;
}

async fn exercise_http3() {
    let (endpoint, client) = endpoints();
    let (protocol, hits) = counted();
    let server = serve_http3(endpoint, protocol).unwrap();
    let transport = Http3ClientTransport::connect(&client, server.local_addr(), "localhost")
        .await
        .unwrap();
    transport.ping().await.unwrap();
    assert_eq!(hits.load(Ordering::Relaxed), 0);
    echo_v2(Arc::new(transport)).await;
    drop(client);
    server.shutdown().await;
}

#[tokio::test]
async fn ordered_carriers_echo_2_0_and_a_ping_skips_the_dispatcher() {
    tokio::time::timeout(Duration::from_secs(30), async {
        exercise_http1().await;
        exercise_http3().await;

        let (protocol, hits) = counted();
        let server = serve_coap("127.0.0.1:0".parse().unwrap(), protocol)
            .await
            .unwrap();
        let transport = CoapClientTransport::connect(server.local_addr())
            .await
            .unwrap();
        transport.ping().await.unwrap();
        assert_eq!(hits.load(Ordering::Relaxed), 0);
        echo_v2(Arc::new(transport)).await;
        server.shutdown().await;

        let (protocol, hits) = counted();
        let server = serve_ws_coap("127.0.0.1:0".parse().unwrap(), protocol)
            .await
            .unwrap();
        let transport = WebSocketCoapClientTransport::connect(server.local_addr())
            .await
            .unwrap();
        transport.ping().await.unwrap();
        assert_eq!(hits.load(Ordering::Relaxed), 0);
        echo_v2(Arc::new(transport)).await;
        server.shutdown().await;
    })
    .await
    .expect("unary carriers");
}
