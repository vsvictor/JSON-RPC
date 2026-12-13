#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
    use std::time::Duration;

    use s2n_quic::path_witness::{self, Sent};

    const PRE: &[u8] = br#"{"jsonrpc":"4.0","id":1,"method":"pre"}"#;
    const SCAN: &[u8] = br#"{"jsonrpc":"4.0","id":0,"method":"scan"}"#;
    const RTT: &[u8] = br#"{"jsonrpc":"4.0","id":5,"method":"rtt"}"#;
    const MID: &[u8] = br#"{"jsonrpc":"4.0","id":2,"method":"mid"}"#;
    const PROBE: &[u8] = br#"{"jsonrpc":"4.0","id":6,"method":"probe"}"#;
    const NEXT: &[u8] = br#"{"jsonrpc":"4.0","id":3,"method":"next"}"#;
    const LAST: &[u8] = br#"{"jsonrpc":"4.0","id":4,"method":"last"}"#;

    struct ReleaseHold;

    impl Drop for ReleaseHold {
        fn drop(&mut self) {
            path_witness::release_hold();
        }
    }

    struct EngageGuard;

    impl Drop for EngageGuard {
        fn drop(&mut self) {
            path_witness::engage(false);
        }
    }

    fn engage_endpoints() -> EngageGuard {
        path_witness::engage(true);
        EngageGuard
    }

    fn certificate() -> (String, String) {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        (identity.cert.pem(), identity.key_pair.serialize_pem())
    }

    fn bind_path_one(path0: IpAddr) -> UdpSocket {
        if let Ok(sock) = UdpSocket::bind((Ipv4Addr::new(127, 0, 0, 2), 0)) {
            if sock.local_addr().expect("path 1 address").ip() != path0 {
                return sock;
            }
        }
        let ip = path_witness::second_host_v4(path0).expect("second local IP");
        assert_ne!(IpAddr::V4(ip), path0);
        UdpSocket::bind((ip, 0)).expect("path 1 socket")
    }

    fn client_sent(server: SocketAddr) -> Vec<Sent> {
        path_witness::sent()
            .into_iter()
            .filter(|sent| sent.remote == server)
            .collect()
    }

    /// Sender address of a short-header datagram whose DCID is `dcid`.
    fn wire_source_is(dcid: &[u8], ip: IpAddr) -> bool {
        path_witness::received().iter().any(|got| {
            let payload = got.payload.as_slice();
            payload.first().is_some_and(|byte| byte & 0x80 == 0)
                && payload.get(1..1 + dcid.len()) == Some(dcid)
                && got.remote.ip() == ip
        })
    }

    fn mark(label: &str) {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open("/tmp/path-progress.txt")
            .expect("progress");
        let _ = writeln!(file, "{label}");
    }

    async fn wait_until(label: &str, mut pred: impl FnMut() -> bool) {
        mark(label);
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            if pred() {
                return;
            }
            if std::time::Instant::now() > deadline {
                path_witness::release_hold();
                panic!(
                    "{label} timed out status={:?} offset_us={} holds={} received={:?} sent={:?} abandon={:02x?}",
                    path_witness::status(),
                    path_witness::clock_offset().as_micros(),
                    path_witness::hold_entries(),
                    path_witness::received()
                        .iter()
                        .map(|got| (got.remote, got.payload.first().copied(), got.payload.len()))
                        .collect::<Vec<_>>(),
                    path_witness::sent(),
                    path_witness::abandon_wire()
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn delay_held(micros: u64) {
        let done = tokio::task::spawn_blocking(move || {
            path_witness::wait_held();
            path_witness::add_clock_us(micros);
            path_witness::release_hold();
        });
        match tokio::time::timeout(Duration::from_secs(3), done).await {
            Ok(Ok(())) => {}
            other => {
                path_witness::release_hold();
                panic!("hold failed: {other:?}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn short_document_stays_on_path_0_when_path_1_rtt_is_smaller() {
        let _isolate = path_witness::isolate();
        let _release = ReleaseHold;
        let _ = std::fs::write("/tmp/path-progress.txt", "");
        let path0_sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("path 0 socket");
        let path0_addr = path0_sock.local_addr().expect("path 0 address");
        let path1_sock = bind_path_one(path0_addr.ip());
        let path1_addr = path1_sock.local_addr().expect("path 1 address");
        assert_ne!(path0_addr.ip(), path1_addr.ip());
        path0_sock
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        path1_sock
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        path0_sock.send_to(&[0x7e], path1_addr).unwrap();
        let mut poke = [0u8; 1];
        let (_, from) = path1_sock.recv_from(&mut poke).unwrap();
        assert_eq!(poke, [0x7e]);
        assert_eq!(from, path0_addr);
        drop(path0_sock);
        drop(path1_sock);

        path_witness::reset();
        path_witness::observe(true);
        path_witness::record(true);
        path_witness::set_defer_extra_sample(true);
        path_witness::set_withhold_local(true);
        path_witness::set_caller(Some(SocketAddr::new(path1_addr.ip(), 0)));

        let (cert_pem, key_pem) = certificate();
        let guard = engage_endpoints();
        let mut server = s2n_quic::Server::builder()
            .with_tls((cert_pem.as_str(), key_pem.as_str()))
            .expect("server tls")
            .with_io("127.0.0.1:0")
            .expect("server socket")
            .start()
            .expect("server");
        let server_addr = server.local_addr().expect("server address");
        tokio::spawn(async move {
            if let Some(conn) = server.accept().await {
                let _conn = conn;
                core::future::pending::<()>().await;
            }
        });

        let client = s2n_quic::Client::builder()
            .with_tls(cert_pem.as_str())
            .expect("client trust")
            .with_io("0.0.0.0:0")
            .expect("client socket")
            .start()
            .expect("client");
        drop(guard);
        let mut connection = tokio::time::timeout(
            Duration::from_secs(3),
            client.connect(s2n_quic::client::Connect::new(server_addr).with_server_name("localhost")),
        )
        .await
        .expect("connect timed out")
        .expect("connect");
        let mut stream = connection.open_send_stream().await.expect("one stream");

        wait_until("withhold", || {
            let status = path_witness::status();
            !status.opened && !status.local_known && !status.scanned
        })
        .await;

        path_witness::set_withhold_local(false);
        path_witness::set_caller(None);
        path_witness::set_scan_empty(true);
        mark("send-scan");
        stream.send(bytes::Bytes::from_static(SCAN)).await.expect("scan");
        wait_until("scan-empty", || {
            let status = path_witness::status();
            status.scanned && !status.opened && status.local_known
        })
        .await;

        let path0_ip = path_witness::status().path0_local.expect("path 0 local").ip();
        assert_ne!(path0_ip, path1_addr.ip());
        path_witness::set_scan_empty(false);
        path_witness::set_caller(Some(SocketAddr::new(path0_ip, 0)));
        path_witness::clear_sent();
        mark("send-pre");
        stream.send(bytes::Bytes::from_static(PRE)).await.expect("pre");
        // The stream is recorded at encode time. `refused_equal` is published
        // on a later pass, so the wait stays until that flag is visible.
        wait_until("pre", || {
            let status = path_witness::status();
            let stream = client_sent(server_addr).iter().any(|sent| {
                sent.has_stream && sent.path_id == 0 && sent.local.ip() != path1_addr.ip()
            });
            stream
                && status.refused_equal
                && !status.opened
                && !status.scanned
                && !status.server_opened
        })
        .await;
        let status = path_witness::status();
        assert!(!status.opened, "equal address does not open path 1");
        assert!(status.refused_equal);
        assert!(!status.scanned);
        assert!(!status.server_opened);

        path_witness::clear_sent();
        path_witness::set_pin_path0_rtt_us(Some(40_000));
        mark("send-rtt");
        stream.send(bytes::Bytes::from_static(RTT)).await.expect("rtt");
        wait_until("rtt-send", || {
            client_sent(server_addr)
                .iter()
                .any(|sent| sent.has_stream && sent.path_id == 0)
        })
        .await;
        wait_until("rtt-40ms", || path_witness::status().path0_rtt_us >= 40_000).await;

        path_witness::clear_sent();
        tokio::time::sleep(Duration::from_millis(30)).await;
        path_witness::arm_hold();
        // The challenge must leave after the hold is armed. Setting the caller
        // earlier lets the server answer before the clock offset is applied.
        path_witness::set_caller(Some(SocketAddr::new(path1_addr.ip(), 0)));
        mark("send-mid");
        stream.send(bytes::Bytes::from_static(MID)).await.expect("mid");
        wait_until("mid", || {
            let sent = client_sent(server_addr);
            let document = sent.iter().any(|pkt| pkt.has_stream && pkt.path_id == 0);
            let challenge = sent.iter().any(|pkt| {
                pkt.len >= 1200
                    && pkt.path_id == 1
                    && pkt.remote == server_addr
                    && wire_source_is(&pkt.dcid, path1_addr.ip())
            });
            document && challenge
        })
        .await;
        let status = path_witness::status();
        assert!(status.opened);
        assert!(!status.validated);
        assert_ne!(status.path0_cid, status.path1_cid);
        let path1_cid = status.path1_cid.clone();
        assert!(client_sent(server_addr).iter().any(|pkt| {
            pkt.len >= 1200 && pkt.path_id == 1 && pkt.dcid == path1_cid
        }));
        delay_held(1_000).await;
        wait_until("validated", || {
            let status = path_witness::status();
            status.validated && !status.server_opened && status.path1_rtt_us == 0
        })
        .await;

        path_witness::clear_sent();
        stream
            .send(bytes::Bytes::from_static(PROBE))
            .await
            .expect("probe");
        mark("sent-probe");
        wait_until("probe-send", || {
            client_sent(server_addr)
                .iter()
                .any(|sent| sent.has_stream && sent.path_id == 0)
        })
        .await;
        wait_until("probe-40ms", || path_witness::status().path0_rtt_us >= 40_000).await;

        path_witness::set_defer_extra_sample(false);
        path_witness::clear_sent();
        mark("send-next");
        stream.send(bytes::Bytes::from_static(NEXT)).await.expect("next");
        wait_until("next", || {
            let status = path_witness::status();
            let sent = client_sent(server_addr);
            // The next document fits in path 0's remaining capacity.
            status.path1_rtt_us > 0
                && status.path1_rtt_us < status.path0_rtt_us
                && sent.iter().any(|pkt| pkt.has_stream && pkt.path_id == 0)
                && !sent
                    .iter()
                    .any(|pkt| pkt.has_stream && pkt.path_id == 1)
        })
        .await;
        assert!(!path_witness::status().server_opened);

        path_witness::request_abandon();
        path_witness::clear_sent();
        mark("send-last");
        stream.send(bytes::Bytes::from_static(LAST)).await.expect("last");
        wait_until("abandon", || {
            let sent = client_sent(server_addr);
            sent.iter().any(|pkt| pkt.has_stream && pkt.path_id == 0)
                && !sent.iter().any(|pkt| pkt.has_stream && pkt.path_id == 1)
                && path_witness::abandon_wire()
                    .windows(2)
                    .any(|window| window == [0x7e, 0x75])
        })
        .await;
        assert!(path_witness::status().abandoned);
        assert!(!path_witness::status().server_opened);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn validated_paths_share_one_document_by_capacity() {
        let _isolate = path_witness::isolate();
        let _release = ReleaseHold;
        let _ = std::fs::write("/tmp/path-progress.txt", "");
        let path0_sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("path 0 socket");
        let path0_addr = path0_sock.local_addr().expect("path 0 address");
        let path1_sock = bind_path_one(path0_addr.ip());
        let path1_addr = path1_sock.local_addr().expect("path 1 address");
        assert_ne!(path0_addr.ip(), path1_addr.ip());
        path0_sock
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        path1_sock
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        path0_sock.send_to(&[0x7e], path1_addr).unwrap();
        let mut poke = [0u8; 1];
        let (_, from) = path1_sock.recv_from(&mut poke).unwrap();
        assert_eq!(poke, [0x7e]);
        assert_eq!(from, path0_addr);
        drop(path0_sock);
        drop(path1_sock);

        path_witness::reset();
        path_witness::observe(true);
        path_witness::record(true);
        path_witness::set_defer_extra_sample(true);
        path_witness::set_withhold_local(true);
        path_witness::set_caller(Some(SocketAddr::new(path1_addr.ip(), 0)));

        let (cert_pem, key_pem) = certificate();
        let guard = engage_endpoints();
        let mut server = s2n_quic::Server::builder()
            .with_tls((cert_pem.as_str(), key_pem.as_str()))
            .expect("server tls")
            .with_io("127.0.0.1:0")
            .expect("server socket")
            .start()
            .expect("server");
        let server_addr = server.local_addr().expect("server address");
        tokio::spawn(async move {
            if let Some(conn) = server.accept().await {
                let _conn = conn;
                core::future::pending::<()>().await;
            }
        });

        let client = s2n_quic::Client::builder()
            .with_tls(cert_pem.as_str())
            .expect("client trust")
            .with_io("0.0.0.0:0")
            .expect("client socket")
            .start()
            .expect("client");
        drop(guard);
        let mut connection = tokio::time::timeout(
            Duration::from_secs(3),
            client.connect(s2n_quic::client::Connect::new(server_addr).with_server_name("localhost")),
        )
        .await
        .expect("connect timed out")
        .expect("connect");
        let mut stream = connection.open_send_stream().await.expect("one stream");

        wait_until("capacity-withhold", || {
            let status = path_witness::status();
            !status.opened && !status.local_known && !status.scanned
        })
        .await;

        path_witness::set_withhold_local(false);
        path_witness::set_caller(None);
        path_witness::set_scan_empty(true);
        stream.send(bytes::Bytes::from_static(SCAN)).await.expect("scan");
        wait_until("capacity-scan-empty", || {
            let status = path_witness::status();
            status.scanned && !status.opened && status.local_known
        })
        .await;

        let path0_ip = path_witness::status().path0_local.expect("path 0 local").ip();
        assert_ne!(path0_ip, path1_addr.ip());
        path_witness::set_scan_empty(false);
        path_witness::set_caller(Some(SocketAddr::new(path0_ip, 0)));
        path_witness::clear_sent();
        stream.send(bytes::Bytes::from_static(PRE)).await.expect("pre");
        wait_until("capacity-pre", || {
            client_sent(server_addr).iter().any(|sent| {
                sent.has_stream && sent.path_id == 0 && sent.local.ip() != path1_addr.ip()
            })
        })
        .await;

        path_witness::clear_sent();
        path_witness::set_pin_path0_rtt_us(Some(40_000));
        stream.send(bytes::Bytes::from_static(RTT)).await.expect("rtt");
        wait_until("capacity-rtt", || {
            client_sent(server_addr)
                .iter()
                .any(|sent| sent.has_stream && sent.path_id == 0)
        })
        .await;
        wait_until("capacity-rtt-40ms", || path_witness::status().path0_rtt_us >= 40_000).await;

        path_witness::clear_sent();
        tokio::time::sleep(Duration::from_millis(30)).await;
        path_witness::arm_hold();
        path_witness::set_caller(Some(SocketAddr::new(path1_addr.ip(), 0)));
        stream.send(bytes::Bytes::from_static(MID)).await.expect("mid");
        wait_until("capacity-unvalidated", || {
            let sent = client_sent(server_addr);
            let document = sent.iter().any(|pkt| pkt.has_stream && pkt.path_id == 0);
            let challenge = sent.iter().any(|pkt| {
                pkt.len >= 1200
                    && !pkt.has_stream
                    && pkt.path_id == 1
                    && pkt.remote == server_addr
                    && wire_source_is(&pkt.dcid, path1_addr.ip())
            });
            let path1_document = sent.iter().any(|pkt| pkt.has_stream && pkt.path_id == 1);
            document && challenge && !path1_document
        })
        .await;
        assert!(!path_witness::status().validated);
        delay_held(1_000).await;
        wait_until("capacity-validated", || {
            let status = path_witness::status();
            status.validated && !status.server_opened && status.path1_rtt_us == 0
        })
        .await;

        let mut body = Vec::with_capacity(16_000);
        body.extend_from_slice(br#"{"jsonrpc":"4.0","id":9,"method":"sum","params":{"pad":""#);
        body.resize(16_000, b'a');
        body.extend_from_slice(br#""}}"#);
        path_witness::set_defer_extra_sample(false);
        path_witness::clear_sent();
        stream
            .send(bytes::Bytes::from(body))
            .await
            .expect("shared document");
        wait_until("capacity-both", || {
            let sent = client_sent(server_addr);
            let on_path0 = sent.iter().any(|pkt| {
                pkt.has_stream && pkt.path_id == 0 && wire_source_is(&pkt.dcid, path0_ip)
            });
            let on_path1 = sent.iter().any(|pkt| {
                pkt.has_stream
                    && pkt.path_id == 1
                    && wire_source_is(&pkt.dcid, path1_addr.ip())
            });
            on_path0 && on_path1
        })
        .await;
        println!("witness validated paths share one document by capacity; unvalidated path carries none");
    }
}
