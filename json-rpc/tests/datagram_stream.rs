//! Phase 6 step 7: datagram carriers stream on dialect 4.0.
//!
//! A dialect 3.0 stream is delivered as frames. The pump does not turn it
//! into `-32005`. Unary `"2.0"` stays one document. UDP-Lite and DCCP print
//! the platform skip only when the kernel refuses that socket.

use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use json_rpc::{
    CallEvent, Dialect, DialectPreference, DialectSet, Feature, FeatureSet, MessageFlow, Options,
    RpcClient, RpcClientConfig, RpcClientTransport, RpcServer,
};
use json_rpc_datagram::{
    DCCP_UNAVAILABLE, DatagramServer, DccpClientTransport, RtpClientTransport, RudpClientTransport,
    UDP_LITE_UNAVAILABLE, UdpClientTransport, UdpLiteClientTransport, WsDccpClientTransport,
    WsRtpClientTransport, WsRudpClientTransport, WsUdpClientTransport, WsUdpLiteClientTransport,
    serve_dccp, serve_rtp, serve_rudp, serve_udp, serve_udplite, serve_ws_dccp, serve_ws_rtp,
    serve_ws_rudp, serve_ws_udp, serve_ws_udplite,
};
use json_rpc_transport::TransportError;
use serde_json::json;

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

fn offer_v3() -> DialectPreference {
    let mut dialects = DialectSet::empty();
    dialects.insert(Dialect::V3);
    let mut features = FeatureSet::default();
    features.insert(Feature::Stream);
    DialectPreference::Offer { dialects, features }
}

fn stream_server() -> RpcServer {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build();
    server.enable_dialect_3();
    server.enable_dialect_4();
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

fn client_on<T>(transport: T) -> RpcClient<T>
where
    T: RpcClientTransport,
{
    RpcClient::new_with_config(
        transport,
        RpcClientConfig {
            dialect: offer_stream(),
            request_timeout: Duration::from_secs(5),
            ..RpcClientConfig::default()
        },
    )
    .unwrap()
}

async fn stream_then_echo<T>(client: &RpcClient<T>)
where
    T: RpcClientTransport,
{
    let mut events = client
        .request_observed("logs", Some(json!({})), Some(Options::open_stream()))
        .await
        .unwrap();
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Chunk {
            seq: Some(0),
            data: json!("Log entry 1"),
        })
    );
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Chunk {
            seq: Some(1),
            data: json!("Log entry 2"),
        })
    );
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Success(json!("End of logs")))
    );
    drop(events);
    echo(client).await;
}

async fn echo<T>(client: &RpcClient<T>)
where
    T: RpcClientTransport,
{
    assert_eq!(
        client
            .request_value("echo", Some(json!(["ok"])))
            .await
            .unwrap(),
        json!(["ok"])
    );
}

async fn stream_v3<T>(client: &RpcClient<T>)
where
    T: RpcClientTransport,
{
    let mut events = client
        .request_observed("logs", Some(json!({})), Some(Options::open_stream()))
        .await
        .unwrap();
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Chunk {
            seq: None,
            data: json!("Log entry 1"),
        })
    );
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Chunk {
            seq: None,
            data: json!("Log entry 2"),
        })
    );
    assert_eq!(
        events.recv().await,
        Some(CallEvent::Success(json!("End of logs")))
    );
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

async fn exercise<T, C, S, FutC, FutS>(name: &str, connect: C, serve: S)
where
    T: RpcClientTransport,
    C: Fn(SocketAddr) -> FutC,
    FutC: Future<Output = Result<T, TransportError>>,
    S: Fn(SocketAddr, Arc<RpcServer>) -> FutS,
    FutS: Future<Output = Result<DatagramServer, TransportError>>,
{
    let started = serve(loopback(), Arc::new(stream_server())).await;
    let server = match started {
        Ok(server) => server,
        Err(error)
            if error.to_string() == UDP_LITE_UNAVAILABLE
                || error.to_string() == DCCP_UNAVAILABLE =>
        {
            println!("skip: {error}");
            return;
        }
        Err(error) => panic!("{name} failed to listen: {error}"),
    };
    let address = server.local_addr();

    let transport = connect(address).await.expect(name);
    assert_eq!(transport.message_flow(), MessageFlow::UnorderedDuplex);
    let client = client_on(transport);
    stream_then_echo(&client).await;
    drop(client);

    let stay = RpcClient::new_with_config(
        connect(address).await.expect(name),
        RpcClientConfig {
            dialect: DialectPreference::StayV2,
            request_timeout: Duration::from_secs(5),
            ..RpcClientConfig::default()
        },
    )
    .unwrap();
    echo(&stay).await;
    drop(stay);

    let v3 = RpcClient::new_with_config(
        connect(address).await.expect(name),
        RpcClientConfig {
            dialect: offer_v3(),
            request_timeout: Duration::from_secs(5),
            ..RpcClientConfig::default()
        },
    )
    .unwrap();
    stream_v3(&v3).await;
    drop(v3);
    server.shutdown().await;
}

#[tokio::test]
async fn datagram_streams_are_dialect_4_and_keep_unary_2() {
    tokio::time::timeout(Duration::from_secs(20), async {
        exercise("udp", UdpClientTransport::connect, serve_udp).await;
        exercise("rtp", RtpClientTransport::connect, serve_rtp).await;
        exercise("rudp", RudpClientTransport::connect, serve_rudp).await;
        exercise("ws-udp", WsUdpClientTransport::connect, serve_ws_udp).await;
        exercise("ws-rtp", WsRtpClientTransport::connect, serve_ws_rtp).await;
        exercise("ws-rudp", WsRudpClientTransport::connect, serve_ws_rudp).await;
        exercise("udplite", UdpLiteClientTransport::connect, serve_udplite).await;
        exercise(
            "ws-udplite",
            WsUdpLiteClientTransport::connect,
            serve_ws_udplite,
        )
        .await;
        exercise("dccp", DccpClientTransport::connect, serve_dccp).await;
        exercise("ws-dccp", WsDccpClientTransport::connect, serve_ws_dccp).await;
    })
    .await
    .expect("datagram stream");
}
