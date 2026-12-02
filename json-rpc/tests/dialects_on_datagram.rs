//! Dialect `"2.0"`, `"3.0"`, and `"4.0"` on the ten datagram carriers.
//!
//! One connection serves echo `"2.0"`, then a `"3.0"` stream, then a `"4.0"`
//! stream. The `"3.0"` call does not send `rpc.negotiate`: a successful
//! negotiate narrows that session to the chosen dialect. The `"4.0"` client
//! negotiates after those two calls. `UDP-Lite is not available` and
//! `DCCP is not available` skip a name only when the kernel refuses that socket.

use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use bytes::Bytes;
use json_rpc::{
    CallEvent, CancellationToken, Dialect, DialectPreference, DialectSet, Feature, FeatureSet,
    Message, MessageFlow, Options, RpcClient, RpcClientConfig, RpcClientTransport, RpcId,
    RpcServer, decode_message,
};
use json_rpc_datagram::{
    DCCP_UNAVAILABLE, DatagramServer, DccpClientTransport, RtpClientTransport, RudpClientTransport,
    UDP_LITE_UNAVAILABLE, UdpClientTransport, UdpLiteClientTransport, WsDccpClientTransport,
    WsRtpClientTransport, WsRudpClientTransport, WsUdpClientTransport, WsUdpLiteClientTransport,
    serve_dccp, serve_rtp, serve_rudp, serve_udp, serve_udplite, serve_ws_dccp, serve_ws_rtp,
    serve_ws_rudp, serve_ws_udp, serve_ws_udplite,
};
use json_rpc_transport::TransportError;
use serde_json::{Value, json};
use tokio::sync::mpsc;

const FRAME_WAIT: Duration = Duration::from_secs(5);
const V3_ONCE: &[u8] =
    br#"{"jsonrpc":"3.0","method":"once","params":{},"id":7,"options":{"stream":true}}"#;

#[tokio::test]
async fn datagram_carriers_carry_2_0_3_0_and_4_0_on_one_connection() {
    tokio::time::timeout(Duration::from_secs(60), async {
        carry("udp", UdpClientTransport::connect, serve_udp).await;
        carry("rtp", RtpClientTransport::connect, serve_rtp).await;
        carry("rudp", RudpClientTransport::connect, serve_rudp).await;
        carry("ws-udp", WsUdpClientTransport::connect, serve_ws_udp).await;
        carry("ws-rtp", WsRtpClientTransport::connect, serve_ws_rtp).await;
        carry("ws-rudp", WsRudpClientTransport::connect, serve_ws_rudp).await;
        carry("udplite", UdpLiteClientTransport::connect, serve_udplite).await;
        carry(
            "ws-udplite",
            WsUdpLiteClientTransport::connect,
            serve_ws_udplite,
        )
        .await;
        carry("dccp", DccpClientTransport::connect, serve_dccp).await;
        carry("ws-dccp", WsDccpClientTransport::connect, serve_ws_dccp).await;
    })
    .await
    .expect("dialects on one datagram connection");
}

fn dialect_server() -> RpcServer {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build();
    server.enable_dialect_3();
    server.enable_dialect_4();
    server
        .register_stream("once", |_params, sink| async move {
            let out = sink.accept().await.expect("accept");
            out.ack().await.expect("ack");
            out.chunk(json!("one")).await.expect("chunk");
            out.finish(json!("done")).await.expect("finish");
        })
        .unwrap();
    server
        .register_stream("logs", |_params, sink| async move {
            let out = sink.accept().await.expect("accept");
            out.chunk(json!("Log entry 1")).await.expect("chunk 0");
            out.chunk(json!("Log entry 2")).await.expect("chunk 1");
            out.finish(json!("End of logs")).await.expect("finish");
        })
        .unwrap();
    server
}

fn offer_stream() -> DialectPreference {
    let mut dialects = DialectSet::v2_only();
    dialects.insert(Dialect::V3);
    dialects.insert(Dialect::V4);
    let mut features = FeatureSet::default();
    features.insert(Feature::Stream);
    features.insert(Feature::Ack);
    features.insert(Feature::Abort);
    DialectPreference::Offer { dialects, features }
}

fn client_config(dialect: DialectPreference) -> RpcClientConfig {
    RpcClientConfig {
        dialect,
        request_timeout: FRAME_WAIT,
        ..RpcClientConfig::default()
    }
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn unavailable(error: &TransportError) -> bool {
    let reason = error.to_string();
    reason == UDP_LITE_UNAVAILABLE || reason == DCCP_UNAVAILABLE
}

async fn carry<T, C, S, FutC, FutS>(name: &str, connect: C, serve: S)
where
    T: RpcClientTransport,
    C: Fn(SocketAddr) -> FutC,
    FutC: Future<Output = Result<T, TransportError>>,
    S: Fn(SocketAddr, Arc<RpcServer>) -> FutS,
    FutS: Future<Output = Result<DatagramServer, TransportError>>,
{
    let started = serve(loopback(), Arc::new(dialect_server())).await;
    let server = match started {
        Ok(server) => server,
        Err(error) if unavailable(&error) => {
            skip(name, &error.to_string());
            return;
        }
        Err(error) => panic!("{name} failed to listen: {error}"),
    };
    let address = server.local_addr();
    let transport = match connect(address).await {
        Ok(transport) => transport,
        Err(error) if unavailable(&error) => {
            skip(name, &error.to_string());
            server.shutdown().await;
            return;
        }
        Err(error) => panic!("{name} failed to connect: {error}"),
    };
    three_calls(name, transport).await;
    server.shutdown().await;
}

async fn three_calls<T>(name: &str, transport: T)
where
    T: RpcClientTransport,
{
    let transport = Arc::new(transport);
    assert_eq!(
        transport.message_flow(),
        MessageFlow::UnorderedDuplex,
        "{name}"
    );
    echo_v2(name, Arc::clone(&transport)).await;
    stream_v3(name, transport.as_ref()).await;
    stream_v4(name, transport).await;
}

async fn echo_v2<T>(name: &str, transport: Arc<T>)
where
    T: RpcClientTransport,
{
    let client = RpcClient::new_with_config(transport, client_config(DialectPreference::StayV2))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    let value = client
        .request_value("echo", Some(json!(["ok"])))
        .await
        .unwrap_or_else(|error| panic!("{name}: 2.0 echo: {error}"));
    assert_eq!(value, json!(["ok"]), "{name}");
}

async fn stream_v3<T>(name: &str, transport: &T)
where
    T: RpcClientTransport,
{
    let cancel = CancellationToken::new();
    let mut exchange = transport
        .open_exchange(Bytes::from_static(V3_ONCE), cancel.clone(), 8)
        .await
        .unwrap_or_else(|error| panic!("{name}: 3.0 exchange: {error}"));
    let mut frames = Vec::new();
    while frames.len() < 3 {
        let item = tokio::time::timeout(FRAME_WAIT, exchange.recv())
            .await
            .unwrap_or_else(|_| panic!("{name}: 3.0 frame timed out"));
        let Some(item) = item else {
            panic!("{name}: 3.0 exchange closed after {} frames", frames.len());
        };
        let bytes = item.unwrap_or_else(|error| panic!("{name}: 3.0 frame: {error}"));
        let message = decode_frame(name, &bytes);
        let terminal = matches!(
            message,
            Message::StreamEnd(_) | Message::Success(_) | Message::Failure(_)
        );
        frames.push(message);
        if terminal {
            break;
        }
    }
    assert_eq!(frames.len(), 3, "{name}: 3.0 frames: {frames:?}");
    match &frames[0] {
        Message::Ack(ack) => {
            assert_eq!(ack.dialect, Dialect::V3, "{name}");
            assert_eq!(ack.id, RpcId::number(7), "{name}");
            assert_eq!(json_text(ack.body.as_str()), json!({}), "{name}");
        }
        other => panic!("{name}: expected ack, got {other:?}"),
    }
    match &frames[1] {
        Message::StreamChunk(chunk) => {
            assert_eq!(chunk.dialect, Dialect::V3, "{name}");
            assert_eq!(chunk.id, RpcId::number(7), "{name}");
            assert!(chunk.seq.is_none(), "{name}: {chunk:?}");
            assert_eq!(json_text(chunk.data.as_str()), json!("one"), "{name}");
        }
        other => panic!("{name}: expected one stream frame, got {other:?}"),
    }
    match &frames[2] {
        Message::StreamEnd(end) => {
            assert_eq!(end.dialect, Dialect::V3, "{name}");
            assert_eq!(end.id, RpcId::number(7), "{name}");
            assert!(end.seq.is_none(), "{name}: {end:?}");
            assert!(end.error.is_none(), "{name}: {end:?}");
            let result = end
                .result
                .as_ref()
                .unwrap_or_else(|| panic!("{name}: missing result"));
            assert_eq!(json_text(result.as_str()), json!("done"), "{name}");
        }
        other => panic!("{name}: expected terminal result, got {other:?}"),
    }
    cancel.cancel();
}

async fn stream_v4<T>(name: &str, transport: Arc<T>)
where
    T: RpcClientTransport,
{
    let client = RpcClient::new_with_config(transport, client_config(offer_stream()))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    let mut events = client
        .request_observed("logs", Some(json!({})), Some(Options::open_stream()))
        .await
        .unwrap_or_else(|error| panic!("{name}: 4.0 stream: {error}"));
    assert_eq!(
        next_event(name, &mut events).await,
        CallEvent::Chunk {
            seq: Some(0),
            data: json!("Log entry 1"),
        },
        "{name}"
    );
    assert_eq!(
        next_event(name, &mut events).await,
        CallEvent::Chunk {
            seq: Some(1),
            data: json!("Log entry 2"),
        },
        "{name}"
    );
    assert_eq!(
        next_event(name, &mut events).await,
        CallEvent::Success(json!("End of logs")),
        "{name}"
    );
}

async fn next_event(name: &str, events: &mut mpsc::Receiver<CallEvent>) -> CallEvent {
    tokio::time::timeout(FRAME_WAIT, events.recv())
        .await
        .unwrap_or_else(|_| panic!("{name}: 4.0 event timed out"))
        .unwrap_or_else(|| panic!("{name}: 4.0 call closed"))
}

fn decode_frame(name: &str, bytes: &[u8]) -> Message<'static> {
    let text = std::str::from_utf8(bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
    let trimmed = text.trim();
    let mut allowed = DialectSet::v2_only();
    allowed.insert(Dialect::V3);
    allowed.insert(Dialect::V4);
    decode_message(trimmed.as_bytes(), allowed)
        .unwrap_or_else(|error| panic!("{name}: {error:?} body={trimmed}"))
        .into_owned()
}

fn json_text(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or_else(|error| panic!("{error}: {raw}"))
}

fn skip(name: &str, reason: &str) {
    assert!(!reason.contains("stream_unsupported"), "{name}: {reason}");
    assert!(!reason.contains("-32005"), "{name}: {reason}");
    eprintln!("skip: {name}: {reason}");
}
