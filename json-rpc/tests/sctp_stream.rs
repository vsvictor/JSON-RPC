//! Phase 6 step 5: `sctp` and `ws-sctp` on one kernel association.
//!
//! Raw `sctp` puts one JSON document in one user record and does not add a
//! newline. `ws-sctp` puts that document in one `WSU2` frame. When the kernel
//! rejects `IPPROTO_SCTP`, `connect` returns `SCTP is not available` and this
//! test prints that reason. One-to-many without `SOCK_SEQPACKET` returns
//! `SCTP one-to-many is not available`. The PeelOff and Shared echo paths
//! run only when the kernel opens SCTP.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use json_rpc::{
    CallEvent, Dialect, DialectPreference, DialectSet, Feature, FeatureSet, MessageFlow, Options,
    RpcClient, RpcClientConfig, RpcClientTransport, RpcServer,
};
use json_rpc_tcp::{
    SctpAddressMode, SctpAuthKey, SctpExtension, SctpListener, SctpManyDelivery, SctpProfile,
    SctpReliability, SctpSocketReport, SctpSocketStyle, sctp_unavailable,
};
use json_rpc_websockets::{
    SctpClientTransport, WsSctpClientTransport, serve_sctp, serve_sctp_udp, serve_ws_sctp,
    serve_ws_sctp_udp,
};
use serde_json::{Value, json};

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
    assert_eq!(
        client
            .request_value("echo", Some(json!(["ok"])))
            .await
            .unwrap(),
        json!(["ok"])
    );
}

fn assert_raw_documents(read: &[u8], written: &[u8]) {
    assert!(!read.contains(&b'\n'), "raw sctp adds no newline");
    assert!(!written.contains(&b'\n'), "raw sctp adds no newline");
    assert!(
        !read.windows(4).any(|window| window == b"JRPC"),
        "raw sctp has no JRPC prefix"
    );
    assert!(
        !written.windows(4).any(|window| window == b"JRPC"),
        "raw sctp has no JRPC prefix"
    );
    let mut echo_seen = false;
    let mut rest = read;
    while !rest.is_empty() {
        assert!(
            rest.starts_with(br#"{"jsonrpc""#),
            "a raw record starts with the JSON document, got {}",
            String::from_utf8_lossy(&rest[..rest.len().min(80)])
        );
        let size = json_value_len(rest);
        let value: Value = serde_json::from_slice(&rest[..size]).expect("one JSON document");
        if value.get("result") == Some(&json!(["ok"])) {
            echo_seen = true;
        }
        rest = &rest[size..];
    }
    assert!(echo_seen, "the echo document was one record");
}

fn json_value_len(bytes: &[u8]) -> usize {
    let mut depth = 0_i32;
    let mut in_string = false;
    let mut escape = false;
    for (index, byte) in bytes.iter().enumerate() {
        if in_string {
            if escape {
                escape = false;
            } else if *byte == b'\\' {
                escape = true;
            } else if *byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' | b'[' => depth += 1,
            b'}' | b']' => {
                depth -= 1;
                if depth == 0 {
                    return index + 1;
                }
            }
            _ => {}
        }
    }
    bytes.len()
}

fn wsu2_payloads(bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut index = 0;
    let mut payloads = Vec::new();
    while index < bytes.len() {
        assert!(
            bytes[index..].starts_with(b"WSU2"),
            "JSON sits in a WSU2 frame"
        );
        assert!(index + 10 <= bytes.len());
        assert_eq!(bytes[index + 4], 1);
        let kind = bytes[index + 5];
        let len = u32::from_be_bytes(bytes[index + 6..index + 10].try_into().unwrap()) as usize;
        index += 10;
        assert!(index + len <= bytes.len());
        let payload = bytes[index..index + len].to_vec();
        index += len;
        if kind == 1 || kind == 2 {
            assert!(
                !payload.contains(&b'\n'),
                "a WSU2 document has no newline inside it"
            );
            payloads.push(payload);
        }
    }
    payloads
}

fn assert_wsu2_has(bytes: &[u8], needle: &[u8]) {
    let payloads = wsu2_payloads(bytes);
    assert!(
        payloads
            .iter()
            .any(|payload| payload.windows(needle.len()).any(|window| window == needle)),
        "missing {} in a WSU2 payload",
        String::from_utf8_lossy(needle)
    );
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

async fn live() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let listener = SctpListener::bind(loopback()).unwrap();
        let address = listener.local_addr();
        assert_eq!(address.ip().to_string(), "127.0.0.1");
        let running = serve_sctp(listener, Arc::new(stream_server()));
        let transport = SctpClientTransport::connect(address).await.unwrap();
        assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
        assert_default_report(transport.socket_report());
        let frames = transport.frame_prefix();
        let client = client_on(transport);
        stream_then_echo(&client).await;
        assert_raw_documents(&frames.read(), &frames.written());
        drop(client);
        running.shutdown().await;

        let listener = SctpListener::bind(loopback()).unwrap();
        let address = listener.local_addr();
        let running = serve_ws_sctp(listener, Arc::new(stream_server()));
        let transport = WsSctpClientTransport::connect(address).await.unwrap();
        assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
        assert_default_report(transport.socket_report());
        let frames = transport.frame_prefix();
        let client = client_on(transport);
        stream_then_echo(&client).await;
        assert_wsu2_has(&frames.written(), br#""jsonrpc":"2.0""#);
        assert_wsu2_has(&frames.written(), br#""method":"echo""#);
        assert_wsu2_has(&frames.written(), br#""params":["ok"]"#);
        assert_wsu2_has(&frames.read(), br#""jsonrpc":"2.0""#);
        assert_wsu2_has(&frames.read(), b"Log entry 1");
        assert_wsu2_has(&frames.read(), b"Log entry 2");
        assert_wsu2_has(&frames.read(), b"End of logs");
        assert_wsu2_has(&frames.read(), br#""result":["ok"]"#);
        drop(client);
        running.shutdown().await;

        let listener = SctpListener::bind(loopback()).unwrap();
        let address = listener.local_addr();
        let running = serve_sctp(listener, Arc::new(stream_server()));
        prefer_and_require(address).await;
        running.shutdown().await;

        many_echo(SctpManyDelivery::PeelOff).await;
        many_echo(SctpManyDelivery::Shared).await;
    })
    .await
    .expect("sctp stream");
}

fn assert_default_report(report: &SctpSocketReport) {
    assert!(report.no_delay());
    assert_eq!(report.outbound_streams(), 1);
    assert_eq!(report.inbound_streams(), 1);
    assert_eq!(report.reliability(), SctpReliability::Full);
    assert_eq!(report.addresses(), SctpAddressMode::Off);
    assert_eq!(report.style(), SctpSocketStyle::OneToOne);
    assert_eq!(report.delivery(), SctpManyDelivery::PeelOff);
    for name in [
        SctpExtension::TlsOverSctp,
        SctpExtension::DtlsForSctp,
        SctpExtension::DtlsEncapsulation,
        SctpExtension::SdpOfferAnswer,
        SctpExtension::ClueDataChannel,
        SctpExtension::Sigtran,
        SctpExtension::Gist,
        SctpExtension::Forces,
        SctpExtension::Sip,
        SctpExtension::DirectDataPlacement,
        SctpExtension::WebRtcDataChannel,
    ] {
        assert!(report.unsupported().contains(&name), "{name:?}");
    }
}

async fn prefer_and_require(address: SocketAddr) {
    let key = SctpAuthKey::new(b"phase6-sctp-auth");
    let second = SocketAddr::new(address.ip(), 9);
    let prefer = SctpProfile {
        addresses: SctpAddressMode::Prefer,
        ..SctpProfile::default()
    };
    let transport = SctpClientTransport::connect_with(&[address, second], &prefer, Some(&key))
        .await
        .expect("Prefer keeps the first address");
    if transport
        .socket_report()
        .unsupported()
        .contains(&SctpExtension::AddressReconfiguration)
    {
        assert_eq!(transport.socket_report().addresses(), SctpAddressMode::Off);
    }
    let client = client_on(transport);
    assert_eq!(
        client
            .request_value("echo", Some(json!(["ok"])))
            .await
            .unwrap(),
        json!(["ok"])
    );
    drop(client);

    let require = SctpProfile {
        addresses: SctpAddressMode::Require,
        ..SctpProfile::default()
    };
    match SctpClientTransport::connect_with(&[address, second], &require, Some(&key)).await {
        Ok(transport) => {
            assert!(
                !transport
                    .socket_report()
                    .unsupported()
                    .contains(&SctpExtension::AddressReconfiguration),
                "Require does not open when reconfiguration failed"
            );
        }
        Err(error) => {
            assert!(
                !error.to_string().contains("SCTP is not available"),
                "{error}"
            );
        }
    }
}

#[tokio::test]
async fn kernel_client_reaches_a_userspace_listener() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let server = Arc::new(stream_server());
        let running = serve_sctp_udp(loopback(), Arc::clone(&server))
            .await
            .expect("udp sctp");
        let address = running.local_addr();
        for payload in ["peer-a", "peer-b"] {
            let transport = SctpClientTransport::connect(address).await.expect("sctp");
            let client = client_on(transport);
            assert_eq!(
                client
                    .request_value("echo", Some(json!([payload])))
                    .await
                    .expect("echo"),
                json!([payload])
            );
            drop(client);
        }
        running.shutdown().await;

        let running = serve_ws_sctp_udp(loopback(), server)
            .await
            .expect("udp ws-sctp");
        let address = running.local_addr();
        for payload in ["ws-a", "ws-b"] {
            let transport = WsSctpClientTransport::connect(address)
                .await
                .expect("ws-sctp");
            let client = client_on(transport);
            assert_eq!(
                client
                    .request_value("echo", Some(json!([payload])))
                    .await
                    .expect("echo"),
                json!([payload])
            );
            drop(client);
        }
        running.shutdown().await;
    })
    .await
    .expect("userspace listener");
}

#[tokio::test]
async fn sctp_and_ws_sctp_carry_a_stream_on_one_connection() {
    if let Some(reason) = sctp_unavailable() {
        let address: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let raw = match SctpClientTransport::connect(address).await {
            Ok(_transport) => panic!("raw sctp connect opened without a kernel association"),
            Err(error) => error,
        };
        assert!(raw.to_string().contains("SCTP is not available"), "{raw}");
        eprintln!("{raw}");
        let framed = match WsSctpClientTransport::connect(address).await {
            Ok(_transport) => panic!("ws-sctp connect opened without a kernel association"),
            Err(error) => error,
        };
        assert!(
            framed.to_string().contains("SCTP is not available"),
            "{framed}"
        );
        eprintln!("{framed}");
        assert_eq!(reason, "SCTP is not available");
        let many = SctpProfile {
            style: SctpSocketStyle::OneToMany,
            ..SctpProfile::default()
        };
        let many_bind = SocketAddr::from(([127, 0, 0, 1], 0));
        match SctpListener::bind_with(&[many_bind], &many, None) {
            Ok(listener) => drop(listener),
            Err(error) => {
                assert_eq!(error.to_string(), "SCTP one-to-many is not available");
                assert_ne!(error.to_string(), "SCTP is not available");
                eprintln!("{error}");
            }
        }
        match SctpClientTransport::connect_with(&[address], &many, None).await {
            Ok(_transport) => {}
            Err(error) => {
                assert_eq!(error.to_string(), "SCTP one-to-many is not available");
                assert_ne!(error.to_string(), "SCTP is not available");
                eprintln!("{error}");
            }
        }
        return;
    }
    live().await;
}

async fn many_echo(delivery: SctpManyDelivery) {
    let profile = SctpProfile {
        style: SctpSocketStyle::OneToMany,
        delivery,
        ..SctpProfile::default()
    };
    let listener = SctpListener::bind_with(&[loopback()], &profile, None).unwrap();
    let address = listener.local_addr();
    let running = serve_sctp(listener, Arc::new(stream_server()));
    // Phase pair: this OneToMany listener and a one-to-one client.
    let transport = SctpClientTransport::connect(address).await.unwrap();
    assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
    let frames = transport.frame_prefix();
    let client = client_on(transport);
    stream_then_echo(&client).await;
    assert_raw_documents(&frames.read(), &frames.written());
    drop(client);
    running.shutdown().await;

    let listener = SctpListener::bind_with(&[loopback()], &profile, None).unwrap();
    let address = listener.local_addr();
    let running = serve_ws_sctp(listener, Arc::new(stream_server()));
    let transport = WsSctpClientTransport::connect(address).await.unwrap();
    assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
    let frames = transport.frame_prefix();
    let client = client_on(transport);
    stream_then_echo(&client).await;
    assert!(
        frames.written().starts_with(b"WSU2"),
        "ws-sctp starts with WSU2"
    );
    assert_wsu2_has(&frames.written(), br#""jsonrpc":"2.0""#);
    assert_wsu2_has(&frames.read(), br#""result":["ok"]"#);
    drop(client);
    running.shutdown().await;
}
