//! Idempotency cache, session cleanup, and debug redaction.

use std::{
    net::UdpSocket,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use json_rpc::{
    Egress, JsonRpcProtocol, RpcClientTransport, RpcServer, SessionProtocol, TransportContext,
};
use json_rpc_quic::{QUIC_ALPN, QuicClientTransport, QuicProfile, apply_quic_profile, serve};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use serde_json::{Value, json};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};

fn enter_dispatch() -> DispatchGuard {
    while dispatch_flag().swap(true, std::sync::atomic::Ordering::SeqCst) {
        std::thread::yield_now();
    }
    DispatchGuard
}

fn dispatch_flag() -> &'static std::sync::atomic::AtomicBool {
    static HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    &HELD
}

struct DispatchGuard;

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        dispatch_flag().store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

const SAME: &str = r#"{"jsonrpc":"3.0","method":"charge","params":{"a":1,"b":2},"id":1,"options":{"idempotencyKey":"retry-1"}}"#;
const AGAIN: &str = r#"{"jsonrpc":"3.0","method":"charge","params":{"a":1,"b":2},"id":2,"options":{"idempotencyKey":"retry-1"}}"#;
const OTHER: &str = r#"{"jsonrpc":"3.0","method":"charge","params":{"b":2,"a":1},"id":3,"options":{"idempotencyKey":"retry-1"}}"#;

#[tokio::test]
async fn quic_retry_reuses_the_terminal_bytes_and_a_different_body_conflicts() {
    let _dispatch = enter_dispatch();
    tokio::time::timeout(Duration::from_secs(10), async {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let server = RpcServer::new();
        server.enable_dialect_3();
        let recorded = Arc::clone(&calls);
        server
            .register("charge", move |_params| {
                let recorded = Arc::clone(&recorded);
                async move {
                    let n = recorded.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    Ok(json!({ "n": n }))
                }
            })
            .expect("register");
        let (endpoint, first_client, second_client, address) = endpoints();
        let running = serve(endpoint, Arc::new(server)).expect("serve");
        let transport = QuicClientTransport::connect(first_client, address, "localhost")
            .await
            .expect("connect");
        let first = round_trip(&transport, SAME).await;
        let second = round_trip(&transport, AGAIN).await;
        assert_eq!(first["result"]["n"], 1);
        assert_eq!(second, first);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let conflict = round_trip(&transport, OTHER).await;
        assert_eq!(conflict["error"]["code"], -32602);
        assert_eq!(conflict["error"]["data"]["reason"], "idempotency_conflict");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        transport.close().await;
        let transport = QuicClientTransport::connect(second_client, address, "localhost")
            .await
            .expect("second connect");
        let again = round_trip(&transport, SAME).await;
        assert_eq!(again["result"]["n"], 2);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        transport.close().await;
        tokio::time::timeout(Duration::from_secs(2), running.shutdown())
            .await
            .expect("shutdown");
    })
    .await
    .expect("quic retry");
}

#[tokio::test]
async fn session_closed_forgets_the_key() {
    let _dispatch = enter_dispatch();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server = RpcServer::new();
    server.enable_dialect_3();
    let recorded = Arc::clone(&calls);
    server
        .register("charge", move |_params| {
            let recorded = Arc::clone(&recorded);
            async move {
                recorded.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(json!("ok"))
            }
        })
        .expect("register");
    let context = TransportContext {
        transport: "quic".to_owned(),
        connection_id: "same-session".to_owned(),
    };
    server.session_opened(&context);
    let first = session_response(&server, &context, SAME.as_bytes()).await;
    let replay = session_response(&server, &context, AGAIN.as_bytes()).await;
    assert_eq!(first["result"], "ok");
    assert_eq!(replay, first);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    server.session_closed(&context);
    let after_close = session_response(&server, &context, SAME.as_bytes()).await;
    assert_eq!(after_close["result"], "ok");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    server.session_opened(&context);
    let next_session = session_response(&server, &context, SAME.as_bytes()).await;
    assert_eq!(next_session["result"], "ok");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
}

#[tokio::test(flavor = "current_thread")]
async fn debug_log_keeps_method_and_id_and_redacts_before_truncation() {
    let _dispatch = enter_dispatch();
    let password = "PWSECRET".repeat(80);
    let token = "TKSECRET".repeat(80);
    let note = "n".repeat(2000);
    let params = format!(r#"{{"password":"{password}","access_token":"{token}","note":"{note}"}}"#);
    let body = format!(
        r#"{{"jsonrpc":"3.0","method":"audit","params":{params},"id":11,"options":{{"traceId":"trace-9"}}}}"#
    );
    let server = RpcServer::new();
    server.enable_dialect_3();
    server
        .register("audit", |_params| async move { Ok(Value::Null) })
        .expect("register");
    let context = TransportContext {
        transport: "quic".to_owned(),
        connection_id: "log-session".to_owned(),
    };
    server.session_opened(&context);
    let lines = Arc::new(Mutex::new(Vec::new()));
    let capture = Capture {
        lines: Arc::clone(&lines),
    };
    let _guard = tracing::subscriber::set_default(capture);
    tracing_core::callsite::rebuild_interest_cache();
    let response = session_response(&server, &context, body.as_bytes()).await;
    drop(_guard);
    assert_eq!(response["result"], Value::Null);
    let stored = lines.lock().expect("lines").clone();
    let debug_lines: Vec<_> = stored
        .iter()
        .filter(|line| line.level == tracing::Level::DEBUG)
        .collect();
    assert!(!debug_lines.is_empty());
    let debug = &debug_lines[0];
    let debug_text = format!("{} {} {}", debug.message, debug.body, debug.fields);
    assert!(debug_text.contains("audit"), "{debug_text}");
    assert!(debug_text.contains("11"), "{debug_text}");
    assert!(debug_text.contains("<redacted>"), "{debug_text}");
    assert!(!debug_text.contains("PWSECRET"), "{debug_text}");
    assert!(!debug_text.contains("TKSECRET"), "{debug_text}");
    assert!(debug.body.len() < 1024, "body length {}", debug.body.len());
    let info_text = stored
        .iter()
        .filter(|line| line.level == tracing::Level::INFO)
        .map(|line| format!("{} {}", line.message, line.fields))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(info_text.contains("trace-9"), "{info_text}");
    assert!(info_text.contains("audit"), "{info_text}");
    assert!(!info_text.contains("PWSECRET"), "{info_text}");
    assert!(!info_text.contains("TKSECRET"), "{info_text}");
    assert!(!info_text.contains(&note[..64]), "{info_text}");
}

async fn session_response(server: &RpcServer, context: &TransportContext, body: &[u8]) -> Value {
    let (egress, _frames) = Egress::channel(4);
    let bytes = SessionProtocol::on_message(server, body, &egress, context)
        .await
        .expect("session")
        .expect("response");
    serde_json::from_slice(&bytes).expect("json")
}

async fn round_trip(transport: &QuicClientTransport, body: &str) -> Value {
    let response = transport
        .send(Bytes::from(body.to_owned()))
        .await
        .expect("send")
        .expect("response");
    serde_json::from_slice(&response).expect("json")
}

fn endpoints() -> (
    quinn::Endpoint,
    quinn::Endpoint,
    quinn::Endpoint,
    std::net::SocketAddr,
) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert: rustls::pki_types::CertificateDer<'static> = identity.cert.into();
    let key_der = identity.key_pair.serialize_der();
    let server = bind_server(cert.clone(), &key_der);
    let address = server.local_addr().unwrap();
    let first = bind_client(cert.clone());
    let second = bind_client(cert);
    (server, first, second, address)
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

struct Capture {
    lines: Arc<Mutex<Vec<Captured>>>,
}

#[derive(Clone)]
struct Captured {
    level: tracing::Level,
    message: String,
    body: String,
    fields: String,
}

#[derive(Default)]
struct Bag {
    message: String,
    body: String,
    fields: String,
}

impl Capture {
    fn push(&self, line: Captured) {
        self.lines.lock().expect("lines").push(line);
    }
}

impl Subscriber for Capture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::DEBUG
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut bag = Bag::default();
        event.record(&mut bag);
        self.push(Captured {
            level: *event.metadata().level(),
            message: bag.message,
            body: bag.body,
            fields: bag.fields,
        });
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

impl Visit for Bag {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.store(field.name(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.store(field.name(), value.to_owned());
    }
}

impl Bag {
    fn store(&mut self, name: &str, rendered: String) {
        let text = rendered.trim_matches('"').to_owned();
        if name == "message" {
            self.message = text;
        } else if name == "body" {
            self.body = text;
        } else {
            self.fields.push_str(name);
            self.fields.push('=');
            self.fields.push_str(&text);
            self.fields.push(' ');
        }
    }
}
