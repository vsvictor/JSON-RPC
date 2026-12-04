//! `events.event` uses the session queue. `session_closed` removes that id.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use json_rpc_ext::{AllowAllEvents, EventServer};
use json_rpc_runtime::{ListenPlan, listen_with_events, prepare_pem};
use json_rpc_server::RpcServer;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

#[tokio::test]
async fn session_closed_removes_the_event_recipient() {
    let server = Arc::new(RpcServer::new());
    let events = EventServer::with_default_capacity(Arc::new(AllowAllEvents));
    let publisher = events.connect();
    let handle = listen_with_events(Arc::clone(&server), plan(), crypto(), events.clone())
        .await
        .expect("listen");
    let mut stream = TcpStream::connect(handle.tcp_addr()).await.expect("tcp");
    let id = wait_session(&server).await;

    let first = publish(&events, publisher.client_id(), &id, 1);
    assert_eq!(first["result"]["recipients"], 1);
    let line = read_line(&mut stream).await;
    assert_eq!(line.matches("events.event").count(), 1);
    assert!(line.contains("\"event\":\"tick\"") || line.contains("\"event\": \"tick\""));
    assert!(line.contains("\"n\":1") || line.contains("\"n\": 1"));
    assert!(!line.contains("\"id\""));

    drop(stream);
    wait_until_closed(&server, &id).await;
    let second = publish(&events, publisher.client_id(), &id, 2);
    assert_eq!(second["result"]["recipients"], 0);
    drop(publisher);
    handle.close().await;
}

fn publish(events: &EventServer, publisher: &str, target: &str, n: i32) -> Value {
    events
        .handle_message(
            publisher,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "events.publish",
                "params": {
                    "event": "tick",
                    "target": {"clientId": target},
                    "data": {"n": n}
                }
            }),
        )
        .expect("publish response")
}

async fn read_line(stream: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut byte = [0_u8; 1];
    loop {
        let size = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut byte))
            .await
            .expect("line")
            .expect("read");
        assert_ne!(size, 0, "eof before the notification");
        buf.push(byte[0]);
        if byte[0] == b'\n' {
            break;
        }
    }
    String::from_utf8(buf).expect("utf-8")
}

async fn wait_session(server: &RpcServer) -> String {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(id) = server
                .session_ids()
                .into_iter()
                .find(|id| id.starts_with("tcp-"))
            {
                return id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("tcp session")
}

async fn wait_until_closed(server: &RpcServer, id: &str) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if !server.session_ids().iter().any(|open| open == id) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("session closed")
}

fn plan() -> ListenPlan {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    ListenPlan {
        tcp: address,
        udp: address,
        tls: address,
        quic: address,
        extras: Vec::new(),
        srt_passphrase: None,
        shutdown_deadline: Duration::from_secs(5),
        mqtt: None,
        amqp: None,
    }
}

fn crypto() -> json_rpc_runtime::PreparedCrypto {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    prepare_pem(
        identity.cert.pem().as_bytes(),
        identity.key_pair.serialize_pem().as_bytes(),
    )
    .unwrap()
}
