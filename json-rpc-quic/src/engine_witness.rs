#[cfg(test)]
mod tests {
    use std::net::UdpSocket;
    use std::time::Duration;

    const VERSION_1: u32 = 0x0000_0001;
    const VERSION_2: u32 = 0x6b33_43cf;

    fn certificate() -> (String, String) {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        (identity.cert.pem(), identity.key_pair.serialize_pem())
    }

    fn client(cert_pem: &str) -> s2n_quic::Client {
        s2n_quic::Client::builder()
            .with_tls(cert_pem)
            .expect("client trust anchor")
            .with_io("127.0.0.1:0")
            .expect("client socket")
            .start()
            .expect("client")
    }

    fn read_varint(buf: &[u8]) -> Option<(u64, usize)> {
        if buf.is_empty() {
            return None;
        }
        let len = 1usize << (buf[0] >> 6);
        if buf.len() < len {
            return None;
        }
        let mut value = (buf[0] & 0x3f) as u64;
        for byte in &buf[1..len] {
            value = (value << 8) | u64::from(*byte);
        }
        Some((value, len))
    }

    fn opened_initial(packet: &[u8], version: rustls::quic::Version) -> Option<Vec<u8>> {
        if packet.len() < 7 || packet[0] & 0x80 == 0 {
            return None;
        }
        let dcid_len = packet[5] as usize;
        if packet.len() < 6 + dcid_len + 1 {
            return None;
        }
        let dcid = &packet[6..6 + dcid_len];
        let mut offset = 6 + dcid_len;
        let scid_len = packet[offset] as usize;
        offset += 1 + scid_len;
        let (token_len, token_len_size) = read_varint(&packet[offset..])?;
        offset += token_len_size + token_len as usize;
        let (payload_len, payload_len_size) = read_varint(&packet[offset..])?;
        offset += payload_len_size;
        let pn_offset = offset;
        let payload_end = pn_offset + payload_len as usize;
        if packet.len() < payload_end {
            return None;
        }
        let rustls::SupportedCipherSuite::Tls13(suite) =
            rustls::crypto::ring::cipher_suite::TLS13_AES_128_GCM_SHA256
        else {
            return None;
        };
        let quic = suite.quic?;
        let keys = rustls::quic::Keys::initial(version, suite, quic, dcid, rustls::Side::Server);
        let sample_len = keys.remote.header.sample_len();
        if pn_offset + 4 + sample_len > packet.len() {
            return None;
        }
        let sample = &packet[pn_offset + 4..pn_offset + 4 + sample_len];
        for pn_len in 1..=4 {
            let mut first = packet[0];
            let mut pn = packet[pn_offset..pn_offset + pn_len].to_vec();
            if keys
                .remote
                .header
                .decrypt_in_place(sample, &mut first, &mut pn)
                .is_err()
            {
                continue;
            }
            if (first & 0x03) as usize + 1 != pn_len {
                continue;
            }
            let mut header = packet[..pn_offset + pn_len].to_vec();
            header[0] = first;
            header[pn_offset..pn_offset + pn_len].copy_from_slice(&pn);
            let mut packet_number = 0u64;
            for byte in &pn {
                packet_number = (packet_number << 8) | u64::from(*byte);
            }
            let mut body = packet[pn_offset + pn_len..payload_end].to_vec();
            if let Ok(clear) =
                keys.remote
                    .packet
                    .decrypt_in_place(packet_number, &header, &mut body)
            {
                return Some(clear.to_vec());
            }
        }
        None
    }

    fn assert_version(flight: &[u8], version: u32, salt: rustls::quic::Version) {
        assert_ne!(flight[0] & 0x80, 0, "long header");
        assert_eq!(&flight[1..5], &version.to_be_bytes());
        assert!(
            opened_initial(flight, salt).is_some(),
            "matching salt opens the Initial"
        );
        let other = match salt {
            rustls::quic::Version::V2 => rustls::quic::Version::V1,
            _ => rustls::quic::Version::V2,
        };
        assert!(
            opened_initial(flight, other).is_none(),
            "the other salt does not open the Initial"
        );
    }

    #[tokio::test]
    async fn explicit_v2_start_and_v2_ticket_use_version_2_and_709a50c4_gets_negotiation() {
        let (cert_pem, key_pem) = certificate();
        let sink = UdpSocket::bind("127.0.0.1:0").expect("sink");
        let dest = sink.local_addr().expect("sink address");
        sink.set_read_timeout(Some(Duration::from_secs(3)))
            .expect("timeout");

        let explicit = client(&cert_pem);
        let attempt = explicit.connect(
            s2n_quic::client::Connect::new(dest)
                .with_server_name("localhost")
                .with_quic_version(VERSION_2),
        );
        let explicit_task = tokio::spawn(async move {
            let _ = attempt.await;
        });
        let explicit_flight = tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; 2048];
            let n = sink.recv(&mut buf).expect("explicit flight");
            buf[..n].to_vec()
        })
        .await
        .expect("explicit recv");
        explicit_task.abort();
        assert_version(&explicit_flight, VERSION_2, rustls::quic::Version::V2);
        let payload = opened_initial(&explicit_flight, rustls::quic::Version::V2).unwrap();
        let chosen = [
            0x11, 0x0c, 0x6b, 0x33, 0x43, 0xcf, 0x6b, 0x33, 0x43, 0xcf, 0x00, 0x00, 0x00, 0x01,
        ];
        assert!(
            payload.windows(chosen.len()).any(|window| window == chosen),
            "explicit version-2 Initial carries chosen 0x6b3343cf"
        );

        let sink = UdpSocket::bind("127.0.0.1:0").expect("ticket sink");
        let dest = sink.local_addr().expect("ticket address");
        sink.set_read_timeout(Some(Duration::from_secs(3)))
            .expect("timeout");
        let ticket = client(&cert_pem);
        ticket.note_ticket_version("localhost", VERSION_2);
        assert_eq!(ticket.ticket_version("localhost"), Some(VERSION_2));
        assert_eq!(ticket.ticket_version("localhost"), Some(VERSION_2));
        let attempt = ticket.connect(
            s2n_quic::client::Connect::new(dest).with_server_name("localhost"),
        );
        let ticket_task = tokio::spawn(async move {
            let _ = attempt.await;
        });
        let ticket_flight = tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; 2048];
            let n = sink.recv(&mut buf).expect("ticket flight");
            buf[..n].to_vec()
        })
        .await
        .expect("ticket recv");
        ticket_task.abort();
        assert_version(&ticket_flight, VERSION_2, rustls::quic::Version::V2);

        let sink = UdpSocket::bind("127.0.0.1:0").expect("compatible sink");
        let dest = sink.local_addr().expect("compatible address");
        sink.set_read_timeout(Some(Duration::from_secs(3)))
            .expect("timeout");
        let compatible = client(&cert_pem);
        let attempt = compatible.connect(
            s2n_quic::client::Connect::new(dest).with_server_name("localhost"),
        );
        let compatible_task = tokio::spawn(async move {
            let _ = attempt.await;
        });
        let compatible_flight = tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; 2048];
            let n = sink.recv(&mut buf).expect("compatible flight");
            buf[..n].to_vec()
        })
        .await
        .expect("compatible recv");
        compatible_task.abort();
        assert_version(&compatible_flight, VERSION_1, rustls::quic::Version::V1);

        let server = s2n_quic::Server::builder()
            .with_tls((cert_pem.as_str(), key_pem.as_str()))
            .expect("server tls")
            .with_io("127.0.0.1:0")
            .expect("server socket")
            .start()
            .expect("server");
        let server_addr = server.local_addr().expect("server address");
        let unknown = padded_unknown_initial();
        let sender = UdpSocket::bind("127.0.0.1:0").expect("sender");
        sender
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("timeout");
        sender.send_to(&unknown, server_addr).expect("send unknown");
        let response = tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; 2048];
            let n = sender.recv(&mut buf).expect("version negotiation");
            buf[..n].to_vec()
        })
        .await
        .expect("vn recv");
        assert_eq!(&response[1..5], &0u32.to_be_bytes());
        let listed = version_list(&response);
        assert!(listed.contains(&VERSION_1));
        assert!(listed.contains(&VERSION_2));
        assert!(!listed.contains(&0x709a_50c4));
        drop(server);

        s2n_quic::path_witness::set_server_offers_v2(false);
        let server = s2n_quic::Server::builder()
            .with_tls((cert_pem.as_str(), key_pem.as_str()))
            .expect("server tls")
            .with_io("127.0.0.1:0")
            .expect("server socket")
            .start()
            .expect("server");
        let server_addr = server.local_addr().expect("server address");
        let offered_v1 = padded_initial(VERSION_2);
        let sender = UdpSocket::bind("127.0.0.1:0").expect("sender");
        sender
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("timeout");
        sender
            .send_to(&offered_v1, server_addr)
            .expect("send version 2");
        let response = tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; 2048];
            let n = sender.recv(&mut buf).expect("version negotiation");
            buf[..n].to_vec()
        })
        .await
        .expect("vn recv");
        assert_eq!(&response[1..5], &0u32.to_be_bytes());
        let listed = version_list(&response);
        assert!(listed.contains(&VERSION_1));
        assert!(!listed.contains(&VERSION_2));
        drop(server);
    }

    fn padded_unknown_initial() -> Vec<u8> {
        padded_initial(0x709a_50c4)
    }

    fn padded_initial(version: u32) -> Vec<u8> {
        let mut packet = vec![0u8; 1200];
        // RFC 9369 rotates the long-header type bits. A version-2 Initial is
        // 0xd0; any other version in this witness uses the version-1 Initial 0xc0.
        packet[0] = if version == 0x6b33_43cf { 0xd0 } else { 0xc0 };
        packet[1..5].copy_from_slice(&version.to_be_bytes());
        packet[5] = 8;
        packet[6..14].copy_from_slice(b"unknown!");
        packet[14] = 0;
        packet[15] = 0;
        let rest = 1200 - 18;
        packet[16] = 0x40 | ((rest >> 8) as u8);
        packet[17] = (rest & 0xff) as u8;
        packet
    }

    fn version_list(datagram: &[u8]) -> Vec<u32> {
        assert!(datagram.len() > 7);
        let dcid_len = datagram[5] as usize;
        let mut offset = 6 + dcid_len;
        let scid_len = datagram[offset] as usize;
        offset += 1 + scid_len;
        let mut listed = Vec::new();
        while offset + 4 <= datagram.len() {
            let mut bytes = [0u8; 4];
            bytes.copy_from_slice(&datagram[offset..offset + 4]);
            listed.push(u32::from_be_bytes(bytes));
            offset += 4;
        }
        listed
    }
}
