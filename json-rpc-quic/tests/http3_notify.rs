//! Standing `GET /.well-known/json-rpc/notify` on one HTTP/3 connection.
//!
//! The probe stores the sender the way `RpcServer::bind_notify` does. A full
//! queue and a closed sender refuse the same way `try_notify` does.

use std::{
    collections::HashMap,
    future::poll_fn,
    net::UdpSocket,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::{Buf, Bytes};
use http::{Method, Request, StatusCode, header};
use json_rpc_quic::{H3_ALPN, QuicProfile, RunningHttp3, apply_quic_profile, serve_http3};
use json_rpc_transport::{
    Egress, JsonRpcProtocol, ProtocolFuture, STREAM_BUFFER, SessionFuture, SessionProtocol,
    TransportContext,
};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};

const NOTIFY_PATH: &str = "/.well-known/json-rpc/notify";
const PING_PATH: &str = "/.well-known/json-rpc/ping";
const NOTE: &[u8] = br#"{"jsonrpc":"2.0","method":"note","params":{"k":1}}"#;
const NOTE_LINE: &[u8] = b"{\"jsonrpc\":\"2.0\",\"method\":\"note\",\"params\":{\"k\":1}}\n";
const ECHO: &[u8] = br#"{"jsonrpc":"2.0","method":"echo","id":1}"#;

type H3Send = h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>;
type H3Stream = h3::client::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeRefusal {
    Unbound,
    Full,
}

struct Probe {
    calls: AtomicUsize,
    state: Mutex<ProbeState>,
}

struct ProbeState {
    senders: HashMap<String, tokio::sync::mpsc::Sender<Vec<u8>>>,
    binds: usize,
}

impl Probe {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            state: Mutex::new(ProbeState {
                senders: HashMap::new(),
                binds: 0,
            }),
        }
    }

    fn try_notify(&self, id: &str, document: &[u8]) -> Result<(), ProbeRefusal> {
        let sender = match self.state.lock() {
            Ok(state) => state.senders.get(id).cloned(),
            Err(poison) => poison.into_inner().senders.get(id).cloned(),
        };
        let Some(sender) = sender else {
            return Err(ProbeRefusal::Unbound);
        };
        match sender.try_send(document.to_vec()) {
            Ok(()) => Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => Err(ProbeRefusal::Full),
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => Err(ProbeRefusal::Unbound),
        }
    }

    fn binds(&self) -> usize {
        match self.state.lock() {
            Ok(state) => state.binds,
            Err(poison) => poison.into_inner().binds,
        }
    }

    fn ids(&self) -> Vec<String> {
        match self.state.lock() {
            Ok(state) => state.senders.keys().cloned().collect(),
            Err(poison) => poison.into_inner().senders.keys().cloned().collect(),
        }
    }

    /// `true` when this connection has no live receiver. Does not enqueue.
    fn is_unbound(&self, id: &str) -> bool {
        let sender = match self.state.lock() {
            Ok(state) => state.senders.get(id).cloned(),
            Err(poison) => poison.into_inner().senders.get(id).cloned(),
        };
        match sender {
            None => true,
            Some(sender) => sender.is_closed(),
        }
    }
}

impl JsonRpcProtocol for Probe {
    fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Some(Bytes::from_static(b"{\"ok\":true}")) })
    }

    fn bind_notify(
        &self,
        context: &TransportContext,
        sender: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) {
        match self.state.lock() {
            Ok(mut state) => {
                state.binds = state.binds.saturating_add(1);
                state.senders.insert(context.connection_id.clone(), sender);
            }
            Err(poison) => {
                let mut state = poison.into_inner();
                state.binds = state.binds.saturating_add(1);
                state.senders.insert(context.connection_id.clone(), sender);
            }
        }
    }

    fn session_closed(&self, context: &TransportContext) {
        match self.state.lock() {
            Ok(mut state) => {
                state.senders.remove(&context.connection_id);
            }
            Err(poison) => {
                poison.into_inner().senders.remove(&context.connection_id);
            }
        }
    }
}

impl SessionProtocol for Probe {
    fn on_message<'a>(
        &'a self,
        _input: &'a [u8],
        _egress: &'a Egress,
        _context: &'a TransportContext,
    ) -> SessionFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(None) })
    }
}

struct Session {
    server: RunningHttp3,
    probe: Arc<Probe>,
    sender: tokio::sync::Mutex<H3Send>,
    driver: tokio::task::JoinHandle<h3::error::ConnectionError>,
    _client: quinn::Endpoint,
}

impl Session {
    async fn shutdown(self) {
        self.server.shutdown().await;
        self.driver.abort();
    }
}

#[tokio::test]
async fn notify_get_delivers_a_json_line_and_close_is_unbound() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let session = connect().await;
        let mut standing = open_get(&session.sender).await;
        assert_eq!(headers_of(&mut standing).await, StatusCode::OK);
        let id = bound_id(&session.probe).await;
        session.probe.try_notify(&id, NOTE).unwrap();
        assert_eq!(read_line(&mut standing).await, NOTE_LINE);
        let terminated = b"{\"b\":2}\n";
        session.probe.try_notify(&id, terminated).unwrap();
        assert_eq!(read_line(&mut standing).await, terminated);
        assert_eq!(session.probe.calls.load(Ordering::SeqCst), 0);
        standing.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
        wait_unbound(&session.probe, &id).await;
        let mut again = open_get(&session.sender).await;
        assert_eq!(headers_of(&mut again).await, StatusCode::OK);
        assert_eq!(session.probe.binds(), 2);
        let id = bound_id(&session.probe).await;
        session.probe.try_notify(&id, NOTE).unwrap();
        assert_eq!(read_line(&mut again).await, NOTE_LINE);
        session.shutdown().await;
    })
    .await
    .expect("http3 notify");
}

#[tokio::test(flavor = "current_thread")]
async fn unread_notify_queue_refuses_the_thirty_third() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let session = connect().await;
        let mut standing = open_get(&session.sender).await;
        assert_eq!(headers_of(&mut standing).await, StatusCode::OK);
        let id = bound_id(&session.probe).await;
        for n in 0..STREAM_BUFFER {
            session
                .probe
                .try_notify(&id, format!(r#"{{"n":{n}}}"#).as_bytes())
                .unwrap_or_else(|_| panic!("document {n}"));
        }
        assert_eq!(
            session.probe.try_notify(&id, br#"{"n":32}"#),
            Err(ProbeRefusal::Full)
        );
        for n in 0..STREAM_BUFFER {
            let line = read_line(&mut standing).await;
            assert_eq!(line, format!("{{\"n\":{n}}}\n").into_bytes());
        }
        session.probe.try_notify(&id, br#"{"n":32}"#).unwrap();
        assert_eq!(read_line(&mut standing).await, b"{\"n\":32}\n");
        session.shutdown().await;
    })
    .await
    .expect("http3 full queue");
}

#[tokio::test]
async fn post_stays_one_response_beside_an_open_get() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let session = connect().await;
        let mut standing = open_get(&session.sender).await;
        assert_eq!(headers_of(&mut standing).await, StatusCode::OK);
        let (status, body) = post(&session.sender, Bytes::from_static(ECHO)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), br#"{"ok":true}"#);
        assert_eq!(session.probe.calls.load(Ordering::SeqCst), 1);
        assert_eq!(session.probe.binds(), 1);
        let id = bound_id(&session.probe).await;
        session.probe.try_notify(&id, NOTE).unwrap();
        assert_eq!(read_line(&mut standing).await, NOTE_LINE);
        session.shutdown().await;
    })
    .await
    .expect("http3 post beside notify");
}

#[tokio::test]
async fn second_get_on_the_same_connection_is_409() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let session = connect().await;
        let mut first = open_get(&session.sender).await;
        let mut second = open_get(&session.sender).await;
        let first_status = headers_of(&mut first).await;
        let second_status = headers_of(&mut second).await;
        let (mut standing, mut rejected) = if first_status == StatusCode::OK {
            assert_eq!(second_status, StatusCode::CONFLICT);
            (first, second)
        } else {
            assert_eq!(first_status, StatusCode::CONFLICT);
            assert_eq!(second_status, StatusCode::OK);
            (second, first)
        };
        assert!(read_to_end(&mut rejected).await.is_empty());
        assert_eq!(session.probe.binds(), 1);
        assert_eq!(session.probe.calls.load(Ordering::SeqCst), 0);
        let id = bound_id(&session.probe).await;
        session.probe.try_notify(&id, NOTE).unwrap();
        assert_eq!(read_line(&mut standing).await, NOTE_LINE);
        session.shutdown().await;
    })
    .await
    .expect("http3 409");
}

#[tokio::test]
async fn ping_and_post_do_not_bind_notify() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let session = connect().await;
        let (status, body) = finished_get(&session.sender, PING_PATH).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), b"pong");
        let (status, body) = post(&session.sender, Bytes::from_static(ECHO)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), br#"{"ok":true}"#);
        assert_eq!(session.probe.binds(), 0);
        assert_eq!(session.probe.calls.load(Ordering::SeqCst), 1);
        session.shutdown().await;
    })
    .await
    .expect("http3 ping and post");
}

async fn connect() -> Session {
    let (endpoint, client) = endpoints();
    let probe = Arc::new(Probe::new());
    let server = serve_http3(endpoint, Arc::clone(&probe)).unwrap();
    let address = server.local_addr();
    let connection = client
        .connect(address, "localhost")
        .unwrap()
        .await
        .expect("handshake");
    let (mut driver, sender) = h3::client::builder()
        .build::<_, _, Bytes>(h3_quinn::Connection::new(connection))
        .await
        .expect("h3");
    let driver = tokio::spawn(async move { poll_fn(|cx| driver.poll_close(cx)).await });
    Session {
        server,
        probe,
        sender: tokio::sync::Mutex::new(sender),
        driver,
        _client: client,
    }
}

async fn open_get(sender: &tokio::sync::Mutex<H3Send>) -> H3Stream {
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("https://localhost{NOTIFY_PATH}"))
        .body(())
        .unwrap();
    let mut guard = sender.lock().await;
    guard.send_request(request).await.expect("notify get")
}

async fn finished_get(sender: &tokio::sync::Mutex<H3Send>, path: &str) -> (StatusCode, Bytes) {
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("https://localhost{path}"))
        .body(())
        .unwrap();
    let mut stream = {
        let mut guard = sender.lock().await;
        guard.send_request(request).await.expect("get")
    };
    stream.finish().await.expect("finish");
    let status = headers_of(&mut stream).await;
    (status, Bytes::from(read_to_end(&mut stream).await))
}

async fn post(sender: &tokio::sync::Mutex<H3Send>, body: Bytes) -> (StatusCode, Bytes) {
    let request = Request::builder()
        .method(Method::POST)
        .uri("https://localhost/")
        .header(header::CONTENT_TYPE, "application/json")
        .body(())
        .unwrap();
    let mut stream = {
        let mut guard = sender.lock().await;
        guard.send_request(request).await.expect("post")
    };
    stream.send_data(body).await.expect("post body");
    stream.finish().await.expect("post finish");
    let status = headers_of(&mut stream).await;
    (status, Bytes::from(read_to_end(&mut stream).await))
}

async fn headers_of(stream: &mut H3Stream) -> StatusCode {
    let response = tokio::time::timeout(Duration::from_secs(2), stream.recv_response())
        .await
        .expect("headers")
        .expect("response");
    if response.status() == StatusCode::OK && response.headers().get(header::CONTENT_TYPE).is_some()
    {
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
    }
    response.status()
}

async fn read_line(stream: &mut H3Stream) -> Vec<u8> {
    let mut body = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(pos) = body.iter().position(|byte| *byte == b'\n') {
                return body.drain(..=pos).collect();
            }
            match stream.recv_data().await.expect("notify data") {
                Some(mut chunk) => {
                    body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
                }
                None => panic!("standing body ended before a line"),
            }
        }
    })
    .await
    .expect("notify line")
}

async fn read_to_end(stream: &mut H3Stream) -> Vec<u8> {
    let mut body = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match stream.recv_data().await.expect("body") {
                Some(mut chunk) => {
                    body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
                }
                None => return body,
            }
        }
    })
    .await
    .expect("body end")
}

async fn bound_id(probe: &Probe) -> String {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(id) = probe.ids().into_iter().next() {
                return id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("notify bound")
}

async fn wait_unbound(probe: &Probe, id: &str) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if probe.is_unbound(id) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unbound");
    assert_eq!(probe.try_notify(id, NOTE), Err(ProbeRefusal::Unbound));
}

fn endpoints() -> (quinn::Endpoint, quinn::Endpoint) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
    let key_der = identity.key_pair.serialize_der();
    let server = bind_server(cert.clone(), &key_der);
    let client = bind_client(cert);
    (server, client)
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
    tls.alpn_protocols = vec![H3_ALPN.to_vec()];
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
    tls.alpn_protocols = vec![H3_ALPN.to_vec()];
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


