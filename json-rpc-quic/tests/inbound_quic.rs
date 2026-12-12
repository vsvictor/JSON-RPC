//! Server-initiated request on an open QUIC connection.

use std::time::Duration;

use json_rpc_client::{InboundDispatcher, RpcClient, RpcClientConfig};
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_quic::{
    Endpoint, QUIC_ALPN, QuicClientTransport, QuicClientTrust, QuicProfile, VarInt,
    quic_identity_from_pem,
};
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
        incoming.accept().expect("accept").await.expect("handshake")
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
    connection.close(VarInt::from_u32(0), b"done");
}

fn endpoints() -> (Endpoint, Endpoint, std::net::SocketAddr) {
    let issued = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let identity = quic_identity_from_pem(
        issued.cert.pem().as_bytes(),
        issued.key_pair.serialize_pem().as_bytes(),
    )
    .unwrap();
    let server = json_rpc_quic::quic_endpoint("127.0.0.1:0".parse().unwrap(), identity).unwrap();
    let address = server.local_addr().unwrap();
    let mut trust = QuicClientTrust::new();
    trust
        .replace_roots(issued.cert.pem().as_bytes())
        .unwrap();
    let (client, _) = trust
        .endpoint(QUIC_ALPN, &QuicProfile::default())
        .unwrap();
    (server, client, address)
}
