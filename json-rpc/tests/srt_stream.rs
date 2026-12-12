//! Phase 6 step 4: `srt` and `ws-srt` carry a stream on one connection.
//!
//! `ws-srt` puts each JSON document in a `WSU2` frame. That document has no
//! newline. Raw `srt` puts one JSON document in one libsrt message and does
//! not add a newline. When libsrt is not linked, the live loopback is skipped
//! and `connect` returns an error that names `libsrt is not linked`.

#[cfg(feature = "srt")]
mod live {
    use std::{io::ErrorKind, net::SocketAddr, sync::Arc, time::Duration};

    use json_rpc::{
        CallEvent, Dialect, DialectPreference, DialectSet, Feature, FeatureSet, MessageFlow,
        Options, RpcClient, RpcClientConfig, RpcClientTransport, RpcServer,
    };
    use json_rpc_datagram::{
        RAW_SRT_STREAM_ID, SrtCongestion, SrtGroupMode, SrtHandshakeExtension, SrtListener,
        SrtProfile, SrtSocketReport, SrtStream, WS_SRT_STREAM_ID,
    };
    use json_rpc_websockets::{SrtClientTransport, WsSrtClientTransport, serve_srt};
    use serde_json::{Value, json};

    const PASSPHRASE: &str = "json-rpc-srt-test";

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

    fn assert_live_report(report: &SrtSocketReport) {
        assert!(report.encrypted());
        assert_eq!(report.latency_ms(), 120);
        assert_eq!(report.congestion(), SrtCongestion::Live);
        assert!(!report.tlpktdrop());
    }

    fn assert_raw_documents(read: &[u8], written: &[u8]) {
        assert!(!read.contains(&b'\n'), "raw srt adds no newline");
        assert!(!written.contains(&b'\n'), "raw srt adds no newline");
        assert!(
            !read.windows(4).any(|window| window == b"JRPC"),
            "raw srt has no JRPC prefix"
        );
        assert!(
            !written.windows(4).any(|window| window == b"JRPC"),
            "raw srt has no JRPC prefix"
        );
        assert!(
            written
                .windows(15)
                .any(|window| window == br#""jsonrpc":"2.0""#)
        );
        assert!(
            written
                .windows(15)
                .any(|window| window == br#""method":"echo""#)
        );
        assert!(
            written
                .windows(15)
                .any(|window| window == br#""params":["ok"]"#)
        );
        let mut echo_seen = false;
        let mut rest = read;
        while !rest.is_empty() {
            assert!(
                rest.starts_with(br#"{"jsonrpc""#),
                "a raw message starts with the JSON document, got {}",
                String::from_utf8_lossy(&rest[..rest.len().min(80)])
            );
            let size = json_value_len(rest);
            let value: Value = serde_json::from_slice(&rest[..size]).expect("one JSON document");
            if value.get("result") == Some(&json!(["ok"])) {
                echo_seen = true;
            }
            rest = &rest[size..];
        }
        assert!(echo_seen, "the echo document was one message");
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

    pub async fn stream_on_one_listener() {
        tokio::time::timeout(Duration::from_secs(20), async {
            let listener = SrtListener::bind(loopback(), PASSPHRASE).unwrap();
            let address = listener.local_addr();
            assert_eq!(address.ip().to_string(), "127.0.0.1");
            let running = serve_srt(listener, Arc::new(stream_server()));

            let transport = SrtClientTransport::connect(address, PASSPHRASE)
                .await
                .unwrap();
            assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
            assert_live_report(transport.socket_report());
            assert_eq!(transport.socket_report().stream_id(), "");
            let frames = transport.frame_prefix();
            let client = client_on(transport);
            stream_then_echo(&client).await;
            assert_raw_documents(&frames.read(), &frames.written());
            drop(client);

            let transport = SrtClientTransport::connect_with(
                address,
                PASSPHRASE,
                &SrtProfile::default(),
                RAW_SRT_STREAM_ID,
            )
            .await
            .unwrap();
            assert_eq!(transport.socket_report().stream_id(), RAW_SRT_STREAM_ID);
            let client = client_on(transport);
            echo(&client).await;
            drop(client);

            let transport = WsSrtClientTransport::connect(address, PASSPHRASE)
                .await
                .unwrap();
            assert_eq!(transport.message_flow(), MessageFlow::OrderedDuplex);
            assert_eq!(transport.socket_report().stream_id(), WS_SRT_STREAM_ID);
            assert_live_report(transport.socket_report());
            let frames = transport.frame_prefix();
            let client = client_on(transport);
            stream_then_echo(&client).await;
            assert_wsu2_has(&frames.written(), b"\"jsonrpc\":\"2.0\"");
            assert_wsu2_has(&frames.written(), b"\"method\":\"echo\"");
            assert_wsu2_has(&frames.written(), b"\"params\":[\"ok\"]");
            assert_wsu2_has(&frames.read(), b"Log entry 1");
            assert_wsu2_has(&frames.read(), b"Log entry 2");
            assert_wsu2_has(&frames.read(), b"End of logs");
            assert_wsu2_has(&frames.read(), b"\"result\":[\"ok\"]");
            drop(client);

            match SrtClientTransport::connect_with(
                address,
                PASSPHRASE,
                &SrtProfile::default(),
                "not-a-profile",
            )
            .await
            {
                Ok(transport) => {
                    let client = RpcClient::new_with_config(
                        transport,
                        RpcClientConfig {
                            dialect: offer_stream(),
                            request_timeout: Duration::from_secs(2),
                            ..RpcClientConfig::default()
                        },
                    )
                    .unwrap();
                    assert!(
                        client
                            .request_value("echo", Some(json!(["ok"])))
                            .await
                            .is_err(),
                        "an unknown stream id closes only that socket"
                    );
                    drop(client);
                }
                Err(error) => {
                    let text = error.to_string();
                    assert!(
                        text.contains("libsrt handshake failed"),
                        "an unknown stream id closes only that socket: {text}"
                    );
                }
            }

            let transport = SrtClientTransport::connect(address, PASSPHRASE)
                .await
                .unwrap();
            let client = client_on(transport);
            echo(&client).await;
            drop(client);
            running.shutdown().await;
        })
        .await
        .expect("stream frames");
    }

    pub async fn profile_edges() {
        tokio::time::timeout(Duration::from_secs(40), async {
            let short = SrtProfile {
                group: SrtGroupMode::Prefer,
                ..SrtProfile::default()
            };
            match SrtStream::connect_members(
                &["127.0.0.1:9".parse().unwrap()],
                PASSPHRASE,
                &short,
                "",
            )
            .await
            {
                Err(error) => assert_eq!(error.kind(), ErrorKind::InvalidInput),
                Ok(_) => panic!("a group shorter than two addresses fails before connect"),
            }

            let listener = SrtListener::bind(loopback(), PASSPHRASE).unwrap();
            let address = listener.local_addr();
            let running = serve_srt(listener, Arc::new(stream_server()));

            let wrong = SrtClientTransport::connect(address, "other-passphrase-value").await;
            assert!(
                wrong.is_err(),
                "a different passphrase does not open a session"
            );

            let filtered = SrtProfile {
                packet_filter: Some("nope".to_owned()),
                ..SrtProfile::default()
            };
            let transport = SrtClientTransport::connect_with(address, PASSPHRASE, &filtered, "")
                .await
                .unwrap();
            assert!(
                transport
                    .socket_report()
                    .unsupported()
                    .contains(&SrtHandshakeExtension::PacketFilter)
            );
            assert!(!transport.socket_report().packet_filter());
            let client = client_on(transport);
            echo(&client).await;
            drop(client);

            let prefer = SrtProfile {
                group: SrtGroupMode::Prefer,
                ..SrtProfile::default()
            };
            let members = [address, "127.0.0.1:9".parse().unwrap()];
            let transport = SrtClientTransport::connect_members(&members, PASSPHRASE, &prefer, "")
                .await
                .unwrap();
            assert!(
                transport
                    .socket_report()
                    .unsupported()
                    .contains(&SrtHandshakeExtension::Group)
            );
            assert!(!transport.socket_report().group());
            let client = client_on(transport);
            echo(&client).await;
            drop(client);

            let require = SrtProfile {
                group: SrtGroupMode::Require,
                ..SrtProfile::default()
            };
            assert!(
                SrtClientTransport::connect_members(&members, PASSPHRASE, &require, "")
                    .await
                    .is_err(),
                "Require without bonding does not open a session"
            );

            running.shutdown().await;

            let file = SrtProfile {
                congestion: SrtCongestion::File,
                ..SrtProfile::default()
            };
            let listener = SrtListener::bind_with(loopback(), PASSPHRASE, &file).unwrap();
            let address = listener.local_addr();
            let running = serve_srt(listener, Arc::new(stream_server()));
            let transport = SrtClientTransport::connect_with(address, PASSPHRASE, &file, "")
                .await
                .unwrap();
            assert_eq!(transport.socket_report().congestion(), SrtCongestion::File);
            assert!(!transport.socket_report().tlpktdrop());
            let frames = transport.frame_prefix();
            let client = client_on(transport);
            echo(&client).await;
            assert_raw_documents(&frames.read(), &frames.written());
            drop(client);
            running.shutdown().await;
        })
        .await
        .expect("srt profile");
    }
}

#[tokio::test]
async fn srt_and_ws_srt_carry_a_stream_on_one_connection() {
    if let Some(reason) = json_rpc_datagram::srt_unavailable() {
        eprintln!("skip: {reason}");
        return;
    }
    #[cfg(feature = "srt")]
    live::stream_on_one_listener().await;
}

#[tokio::test]
async fn srt_profile_keeps_the_handshake_options() {
    if let Some(reason) = json_rpc_datagram::srt_unavailable() {
        eprintln!("skip: {reason}");
        return;
    }
    #[cfg(feature = "srt")]
    live::profile_edges().await;
}

/// Feature `srt` is off, so both `connect` calls name the missing link.
#[cfg(not(feature = "srt"))]
#[tokio::test]
async fn connect_without_srt_names_the_missing_link() {
    use std::net::SocketAddr;

    let address: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let raw = json_rpc_websockets::SrtClientTransport::connect(address, "json-rpc-srt-test")
        .await
        .expect_err("raw srt connect without libsrt");
    assert!(raw.to_string().contains("libsrt is not linked"), "{raw}");
    let framed = json_rpc_websockets::WsSrtClientTransport::connect(address, "json-rpc-srt-test")
        .await
        .expect_err("ws-srt connect without libsrt");
    assert!(
        framed.to_string().contains("libsrt is not linked"),
        "{framed}"
    );
}
