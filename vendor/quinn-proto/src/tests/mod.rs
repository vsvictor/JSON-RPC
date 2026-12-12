use std::{
    convert::TryInto,
    iter, mem,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    sync::{Arc, Mutex},
};

use assert_matches::assert_matches;
#[cfg(all(feature = "aws-lc-rs", not(feature = "ring")))]
use aws_lc_rs::hmac;
use bytes::{BufMut, Bytes, BytesMut};
use hex_literal::hex;
use rand::Rng;
#[cfg(feature = "ring")]
use ring::hmac;
#[cfg(all(feature = "rustls-aws-lc-rs", not(feature = "rustls-ring")))]
use rustls::crypto::aws_lc_rs::default_provider;
#[cfg(feature = "rustls-ring")]
use rustls::crypto::ring::default_provider;
use rustls::{
    AlertDescription, RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
    server::WebPkiClientVerifier,
};
use tracing::info;

use super::*;
use crate::coding::BufMutExt;
use crate::{
    Duration, Instant,
    cid_generator::{ConnectionIdGenerator, RandomConnectionIdGenerator},
    crypto::rustls::QuicServerConfig,
    frame::FrameStruct,
    transport_parameters::TransportParameters,
};
mod util;
use util::*;

mod token;

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
use wasm_bindgen_test::wasm_bindgen_test as test;

// Enable this if you want to run these tests in the browser.
// Unfortunately it's either-or: Enable this and you can run in the browser, disable to run in nodejs.
// #[cfg(all(target_family = "wasm", target_os = "unknown"))]
// wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

#[test]
fn pending_incoming_survives_server_config_change() {
    let _guard = subscribe();
    let replacement = ServerConfig::with_crypto(Arc::new(server_crypto_with_alpn(vec![
        "replacement-only".into(),
    ])));
    for replacement in [None, Some(Arc::new(replacement))] {
        let mut pair = Pair::default();
        let client_ch = pair.begin_connect(client_config());
        pair.drive_client();
        let (received, ecn, data) = pair.server.inbound.pop_front().unwrap();
        let mut response = Vec::new();
        let Some(DatagramEvent::NewConnection(incoming)) = pair.server.handle(
            received,
            pair.client.addr,
            None,
            ecn,
            data.clone(),
            &mut response,
        ) else {
            panic!("expected an incoming connection");
        };

        pair.server.set_server_config(replacement);
        // Retransmitted Initials must still be buffered after the configuration changes.
        assert!(
            pair.server
                .handle(received, pair.client.addr, None, ecn, data, &mut response)
                .is_none()
        );
        let server_ch = pair.server.try_accept(incoming, pair.time).unwrap();
        pair.drive();
        for (endpoint, ch) in [(&mut pair.client, client_ch), (&mut pair.server, server_ch)] {
            let conn = endpoint.connections.get_mut(&ch).unwrap();
            assert!(
                std::iter::from_fn(|| conn.poll()).any(|event| matches!(event, Event::Connected))
            );
        }
    }
}

#[test]
fn pending_incoming_can_retry_after_disabling_server() {
    let _guard = subscribe();
    let config = server_config();
    let mut pair = Pair::new(Default::default(), config.clone());
    pair.server.handle_incoming = Box::new(|_| IncomingConnectionBehavior::Wait);
    let client_ch = pair.begin_connect(client_config());
    pair.drive_client();
    pair.server.drive_incoming(pair.time, pair.client.addr);
    let incoming = pair.server.waiting_incoming.pop().unwrap();

    pair.server.set_server_config(None);
    pair.server.retry(incoming);
    pair.server.set_server_config(Some(Arc::new(config)));
    pair.server.handle_incoming = Box::new(|incoming| {
        assert!(incoming.remote_address_validated());
        IncomingConnectionBehavior::Accept
    });
    pair.drive();
    pair.server.assert_accept();
    assert!(
        std::iter::from_fn(|| pair.client_conn_mut(client_ch).poll())
            .any(|event| matches!(event, Event::Connected))
    );
}

#[test]
fn version_negotiate_server() {
    let _guard = subscribe();
    let client_addr = "[::2]:7890".parse().unwrap();
    let mut server = Endpoint::new(
        Default::default(),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    let now = Instant::now();
    let mut buf = Vec::with_capacity(server.config().get_max_udp_payload_size() as usize);
    // Long-header packet with reserved version number
    let header = hex!("80 0a1a2a3a 04 00000000 04 00000000 00");

    // RFC 9000 §5.2.2: packets too small to initiate a connection are dropped
    let event = server.handle(now, client_addr, None, None, header[..].into(), &mut buf);
    assert!(event.is_none());
    assert!(buf.is_empty());

    let mut packet = header.to_vec();
    packet.resize(MIN_INITIAL_SIZE as usize, 0);
    let event = server.handle(now, client_addr, None, None, packet[..].into(), &mut buf);
    let Some(DatagramEvent::Response(Transmit { .. })) = event else {
        panic!("expected a response");
    };

    assert_ne!(buf[0] & 0x80, 0);
    assert_eq!(&buf[1..15], hex!("00000000 04 00000000 04 00000000"));
    assert!(buf[15..].chunks(4).any(|x| {
        DEFAULT_SUPPORTED_VERSIONS.contains(&u32::from_be_bytes(x.try_into().unwrap()))
    }));
}

#[test]
fn version_negotiate_client() {
    let _guard = subscribe();
    let server_addr = "[::2]:7890".parse().unwrap();
    // Empty local CIDs. The negotiation packet is built from the first flight so its
    // connection IDs are the ones this client actually chose.
    let cid_generator_factory: fn() -> Box<dyn ConnectionIdGenerator> =
        || Box::new(RandomConnectionIdGenerator::new(0));
    let mut client = Endpoint::new(
        Arc::new(EndpointConfig {
            connection_id_generator_factory: Arc::new(cid_generator_factory),
            ..Default::default()
        }),
        None,
        true,
        None,
    );
    let (_, mut client_ch) = client
        .connect(Instant::now(), client_config(), server_addr, "localhost")
        .unwrap();
    let now = Instant::now();
    let first = poll_flight(&mut client_ch, now);
    let (dcid, scid) = long_header_cids(&first);
    let packet = version_negotiation_packet(&scid, &dcid, &[0x0a1a_2a3a]);
    let mut buf = Vec::with_capacity(client.config().get_max_udp_payload_size() as usize);
    let opt_event = client.handle(
        now,
        server_addr,
        None,
        None,
        BytesMut::from(packet.as_slice()),
        &mut buf,
    );
    if let Some(DatagramEvent::ConnectionEvent(_, event)) = opt_event {
        client_ch.handle_event(event);
    }
    assert_matches!(
        client_ch.poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::VersionMismatch,
        })
    );
}

fn long_header_cids(datagram: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let dcid_len = datagram[5] as usize;
    let dcid = datagram[6..6 + dcid_len].to_vec();
    let scid_len = datagram[6 + dcid_len] as usize;
    let scid_at = 7 + dcid_len;
    let scid = datagram[scid_at..scid_at + scid_len].to_vec();
    (dcid, scid)
}

fn version_negotiation_packet(dst: &[u8], src: &[u8], versions: &[u32]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(0x80);
    buf.extend_from_slice(&0u32.to_be_bytes());
    buf.push(dst.len() as u8);
    buf.extend_from_slice(dst);
    buf.push(src.len() as u8);
    buf.extend_from_slice(src);
    for version in versions {
        buf.extend_from_slice(&version.to_be_bytes());
    }
    buf
}

fn version_negotiation_versions(datagram: &[u8]) -> Vec<u32> {
    let dcid_len = datagram[5] as usize;
    let scid_len_at = 6 + dcid_len;
    let scid_len = datagram[scid_len_at] as usize;
    let versions_at = scid_len_at + 1 + scid_len;
    datagram[versions_at..]
        .chunks(4)
        .filter_map(|chunk| <[u8; 4]>::try_from(chunk).ok().map(u32::from_be_bytes))
        .collect()
}

fn poll_flight(conn: &mut Connection, start: Instant) -> Vec<u8> {
    let mut at = start;
    for _ in 0..8 {
        let mut buf = Vec::new();
        if let Some(transmit) = conn.poll_transmit(at, 1, &mut buf) {
            return buf[..transmit.size].to_vec();
        }
        at += Duration::from_secs(1);
    }
    panic!("connection produced no datagram");
}

fn retransmit(conn: &mut Connection, start: Instant) -> Vec<u8> {
    let mut at = start;
    for _ in 0..8 {
        conn.handle_timeout(at);
        let mut buf = Vec::new();
        if let Some(transmit) = conn.poll_transmit(at, 1, &mut buf) {
            return buf[..transmit.size].to_vec();
        }
        at += Duration::from_secs(1);
    }
    panic!("connection produced no retransmission");
}

fn deliver(
    endpoint: &mut Endpoint,
    conn: &mut Connection,
    from: SocketAddr,
    packet: &[u8],
) -> Option<DatagramEvent> {
    let mut buf = Vec::new();
    let event = endpoint.handle(
        Instant::now(),
        from,
        None,
        None,
        BytesMut::from(packet),
        &mut buf,
    );
    if let Some(DatagramEvent::ConnectionEvent(_, connection_event)) = event {
        conn.handle_event(connection_event);
        None
    } else {
        event
    }
}

fn assert_still_open(conn: &mut Connection) {
    while let Some(event) = conn.poll() {
        assert!(
            !matches!(event, Event::ConnectionLost { .. }),
            "unexpected close: {event:?}"
        );
    }
}

const FLIGHT_SERVER: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 443);
const FLIGHT_CLIENT: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 9);

fn incompatible_client(acceptable: Vec<u32>) -> (Endpoint, Connection, Vec<u8>) {
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.acceptable_versions(acceptable);
    let mut endpoint = Endpoint::new(Arc::new(endpoint_config), None, true, None);
    let mut client = client_config();
    client.version(QUIC_VERSION_2);
    let (_, mut conn) = endpoint
        .connect(Instant::now(), client, FLIGHT_SERVER, "localhost")
        .expect("connect");
    let flight = poll_flight(&mut conn, Instant::now());
    assert_eq!(&flight[1..5], &QUIC_VERSION_2.to_be_bytes());
    (endpoint, conn, flight)
}

fn v1_server() -> Endpoint {
    let mut config = EndpointConfig::default();
    config.supported_versions(vec![QUIC_VERSION_1]);
    Endpoint::new(
        Arc::new(config),
        Some(Arc::new(server_config())),
        true,
        None,
    )
}

fn server_version_negotiation(server: &mut Endpoint, flight: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    let event = server.handle(
        Instant::now(),
        FLIGHT_CLIENT,
        None,
        None,
        BytesMut::from(flight),
        &mut buf,
    );
    let Some(DatagramEvent::Response(transmit)) = event else {
        panic!("expected a version negotiation response");
    };
    let datagram = buf[..transmit.size].to_vec();
    assert_eq!(&datagram[1..5], &0u32.to_be_bytes());
    datagram
}

#[test]
fn incompatible_negotiation_starts_a_second_first_flight() {
    let _guard = subscribe();
    let (mut client, mut conn, first) =
        incompatible_client(vec![QUIC_VERSION_2, QUIC_VERSION_1]);
    let (first_dcid, _) = long_header_cids(&first);
    let mut server = v1_server();
    let vn = server_version_negotiation(&mut server, &first);
    assert!(version_negotiation_versions(&vn).contains(&QUIC_VERSION_1));
    assert!(deliver(&mut client, &mut conn, FLIGHT_SERVER, &vn).is_none());
    assert_still_open(&mut conn);
    let second = poll_flight(&mut conn, Instant::now() + Duration::from_secs(1));
    assert_eq!(&second[1..5], &QUIC_VERSION_1.to_be_bytes());
    let (second_dcid, _) = long_header_cids(&second);
    assert_ne!(second_dcid, first_dcid);
    assert_eq!(conn.versions_for_test(), (QUIC_VERSION_2, QUIC_VERSION_1));
}

#[test]
fn version_negotiation_with_original_version_is_ignored() {
    let _guard = subscribe();
    let (mut client, mut conn, first) =
        incompatible_client(vec![QUIC_VERSION_2, QUIC_VERSION_1]);
    let (dcid, scid) = long_header_cids(&first);
    let vn = version_negotiation_packet(&scid, &dcid, &[QUIC_VERSION_2, QUIC_VERSION_1]);
    let mut buf = Vec::new();
    let event = client.handle(
        Instant::now(),
        FLIGHT_SERVER,
        None,
        None,
        BytesMut::from(vn.as_slice()),
        &mut buf,
    );
    let Some(DatagramEvent::ConnectionEvent(_, connection_event)) = event else {
        panic!("version negotiation with the original version must reach the connection");
    };
    conn.handle_event(connection_event);
    assert_still_open(&mut conn);
    assert_eq!(conn.versions_for_test(), (QUIC_VERSION_2, QUIC_VERSION_2));
    let again = retransmit(&mut conn, Instant::now() + Duration::from_secs(1));
    assert_eq!(&again[1..5], &QUIC_VERSION_2.to_be_bytes());
    assert_eq!(long_header_cids(&again).0, dcid);
}

#[test]
fn version_negotiation_with_wrong_cids_is_ignored() {
    let _guard = subscribe();
    let (mut client, mut conn, first) =
        incompatible_client(vec![QUIC_VERSION_2, QUIC_VERSION_1]);
    let (dcid, scid) = long_header_cids(&first);
    let mut wrong_src = dcid.clone();
    wrong_src[0] ^= 0xff;
    let vn = version_negotiation_packet(&scid, &wrong_src, &[QUIC_VERSION_1]);
    let mut buf = Vec::new();
    let event = client.handle(
        Instant::now(),
        FLIGHT_SERVER,
        None,
        None,
        BytesMut::from(vn.as_slice()),
        &mut buf,
    );
    let Some(DatagramEvent::ConnectionEvent(_, connection_event)) = event else {
        panic!("packet with the local CID must reach the connection");
    };
    conn.handle_event(connection_event);
    assert_still_open(&mut conn);
    assert_eq!(conn.versions_for_test(), (QUIC_VERSION_2, QUIC_VERSION_2));
    let again = retransmit(&mut conn, Instant::now() + Duration::from_secs(1));
    assert_eq!(long_header_cids(&again).0, dcid);
    assert_eq!(&again[1..5], &QUIC_VERSION_2.to_be_bytes());
}

#[test]
fn second_version_negotiation_is_ignored() {
    let _guard = subscribe();
    let preferred = 0x0000_000a;
    let (mut client, mut conn, first) =
        incompatible_client(vec![QUIC_VERSION_2, preferred, QUIC_VERSION_1]);
    let (_, scid) = long_header_cids(&first);
    let mut server = v1_server();
    let vn = server_version_negotiation(&mut server, &first);
    assert!(deliver(&mut client, &mut conn, FLIGHT_SERVER, &vn).is_none());
    assert_still_open(&mut conn);
    let second = poll_flight(&mut conn, Instant::now() + Duration::from_secs(1));
    assert_eq!(&second[1..5], &QUIC_VERSION_1.to_be_bytes());
    let (second_dcid, _) = long_header_cids(&second);
    let again = version_negotiation_packet(&scid, &second_dcid, &[preferred]);
    let mut buf = Vec::new();
    let event = client.handle(
        Instant::now(),
        FLIGHT_SERVER,
        None,
        None,
        BytesMut::from(again.as_slice()),
        &mut buf,
    );
    let Some(DatagramEvent::ConnectionEvent(_, connection_event)) = event else {
        panic!("second version negotiation must reach the connection");
    };
    conn.handle_event(connection_event);
    assert_still_open(&mut conn);
    assert_eq!(conn.versions_for_test(), (QUIC_VERSION_2, QUIC_VERSION_1));
    let third = retransmit(&mut conn, Instant::now() + Duration::from_secs(2));
    assert_eq!(&third[1..5], &QUIC_VERSION_1.to_be_bytes());
    assert_eq!(long_header_cids(&third).0, second_dcid);
}

#[test]
fn no_mutual_version_aborts() {
    let _guard = subscribe();
    let (mut client, mut conn, first) =
        incompatible_client(vec![QUIC_VERSION_2, QUIC_VERSION_1]);
    let (dcid, scid) = long_header_cids(&first);
    let vn = version_negotiation_packet(
        &scid,
        &dcid,
        &[0x0000_000b, 0x709a_50c4, 0x0a1a_2a3a],
    );
    assert!(deliver(&mut client, &mut conn, FLIGHT_SERVER, &vn).is_none());
    assert_matches!(
        conn.poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::VersionMismatch,
        })
    );
    assert_eq!(conn.versions_for_test(), (QUIC_VERSION_2, QUIC_VERSION_2));
}

#[test]
fn server_ignores_version_negotiation_packet() {
    let _guard = subscribe();
    let mut server = Endpoint::new(
        Default::default(),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    let packet = version_negotiation_packet(&[0, 0, 0, 0], &[1, 1, 1, 1], &[QUIC_VERSION_1]);
    let mut buf = Vec::new();
    let event = server.handle(
        Instant::now(),
        FLIGHT_CLIENT,
        None,
        None,
        BytesMut::from(packet.as_slice()),
        &mut buf,
    );
    assert!(event.is_none());
    assert!(buf.is_empty());
    assert_eq!(server.known_connections(), 0);
}

#[test]
fn downgrade_check_matches_the_rfc9368_example() {
    use crate::transport_parameters::VersionInformation;

    let _guard = subscribe();
    let preference = [14u32, 12, 10];
    assert_eq!(
        crate::connection::select_mutual_version(&preference, &[10, 13, 14]),
        Some(14)
    );
    assert!(!crate::connection::downgrade_rejected(
        &preference,
        &[13, 14],
        14
    ));
    assert_eq!(
        crate::connection::select_mutual_version(&preference, &[10, 13]),
        Some(10)
    );
    assert!(crate::connection::downgrade_rejected(
        &preference,
        &[10, 13, 14],
        10
    ));
    assert!(crate::connection::downgrade_rejected(&preference, &[], 14));

    let mut endpoint = Endpoint::new(Default::default(), None, false, None);
    let (_, mut conn) = endpoint
        .connect(
            Instant::now(),
            client_config(),
            FLIGHT_SERVER,
            "localhost",
        )
        .expect("connect");
    conn.note_incompatible_flight_for_test();

    let mut pass = TransportParameters::default();
    pass.version_information = Some(VersionInformation::for_witness(14, &[13, 14]));
    conn.negotiate_version_witness(None, false, &preference, 10, 14, &pass)
        .expect("fully deployed 13 and 14 keeps the choice 14");

    let mut forged = TransportParameters::default();
    forged.version_information = Some(VersionInformation::for_witness(10, &[10, 13, 14]));
    let rejected = conn
        .negotiate_version_witness(None, false, &preference, 10, 10, &forged)
        .expect_err("the full list would choose 14");
    assert_eq!(
        rejected.code,
        TransportErrorCode::VERSION_NEGOTIATION_ERROR
    );

    let missing = TransportParameters::default();
    let empty = conn
        .negotiate_version_witness(None, false, &preference, 10, 14, &missing)
        .expect_err("a reacted client treats a missing parameter as an empty deployment");
    assert_eq!(empty.code, TransportErrorCode::VERSION_NEGOTIATION_ERROR);
}

fn padded_unknown_initial(version: u32) -> Vec<u8> {
    let mut packet = vec![0x80];
    packet.extend_from_slice(&version.to_be_bytes());
    packet.extend_from_slice(&[0x04, 0, 0, 0, 0, 0x04, 0, 0, 0, 0, 0]);
    packet.resize(MIN_INITIAL_SIZE as usize, 0);
    packet
}

fn assert_flight_parsed(server: &mut Endpoint, packet: &[u8]) {
    let mut buf = Vec::new();
    let event = server.handle(
        Instant::now(),
        FLIGHT_CLIENT,
        None,
        None,
        BytesMut::from(packet),
        &mut buf,
    );
    match event {
        Some(DatagramEvent::NewConnection(incoming)) => server.ignore(incoming),
        Some(DatagramEvent::Response(_)) => {}
        None => {}
        Some(DatagramEvent::ConnectionEvent(_, _)) => {}
    }
    assert_eq!(server.known_connections(), 0);
    if buf.len() >= 5 {
        assert_ne!(
            &buf[1..5],
            &0u32.to_be_bytes(),
            "a parsed first flight must not draw version negotiation"
        );
    }
}

fn assert_negotiation_membership(server: &mut Endpoint, has: &[u32], lacks: &[u32]) {
    let unknown = padded_unknown_initial(0x0000_000b);
    let mut buf = Vec::new();
    let event = server.handle(
        Instant::now(),
        FLIGHT_CLIENT,
        None,
        None,
        BytesMut::from(unknown.as_slice()),
        &mut buf,
    );
    let Some(DatagramEvent::Response(transmit)) = event else {
        panic!("unknown version must draw version negotiation");
    };
    let datagram = &buf[..transmit.size];
    assert_eq!(&datagram[1..5], &0u32.to_be_bytes());
    let versions = version_negotiation_versions(datagram);
    for version in has {
        assert!(versions.contains(version), "{versions:08x?}");
    }
    for version in lacks {
        assert!(!versions.contains(version), "{versions:08x?}");
    }
}

#[test]
fn fleet_add_and_remove_version_2_in_three_steps() {
    use crate::transport_parameters::VersionInformation;

    let _guard = subscribe();
    let fresh = EndpointConfig::default();
    assert_eq!(fresh.supported_versions, fresh.acceptable_versions);
    assert_eq!(fresh.supported_versions, fresh.offered_versions);
    assert_eq!(fresh.supported_versions, fresh.fully_deployed_versions);
    assert_eq!(fresh.supported_versions, DEFAULT_SUPPORTED_VERSIONS);
    assert!(!fresh.acceptable_versions.contains(&QUIC_VERSION_2));
    assert!(!fresh.offered_versions.contains(&0x709a_50c4));
    assert!(!fresh.fully_deployed_versions.contains(&0x709a_50c4));
    assert!(!fresh.acceptable_versions.contains(&0x709a_50c4));

    let mut joined = EndpointConfig::default();
    joined.supported_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    assert_eq!(joined.acceptable_versions, joined.offered_versions);
    assert_eq!(joined.offered_versions, joined.fully_deployed_versions);

    let v2_flight = {
        let (_, _, flight) = incompatible_client(vec![QUIC_VERSION_2, QUIC_VERSION_1]);
        flight
    };

    let mut add1 = EndpointConfig::default();
    add1.acceptable_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    add1.offered_versions(vec![QUIC_VERSION_1]);
    add1.fully_deployed_versions(vec![QUIC_VERSION_1]);
    let mut server = Endpoint::new(
        Arc::new(add1),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    assert_flight_parsed(&mut server, &v2_flight);
    assert_negotiation_membership(&mut server, &[QUIC_VERSION_1], &[QUIC_VERSION_2]);

    let mut add2 = EndpointConfig::default();
    add2.acceptable_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    add2.offered_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    add2.fully_deployed_versions(vec![QUIC_VERSION_1]);
    assert!(
        VersionInformation::from_deployed(QUIC_VERSION_2, &add2.fully_deployed_versions).is_none()
    );
    let deployed = VersionInformation::from_deployed(QUIC_VERSION_1, &add2.fully_deployed_versions)
        .expect("v1 is fully deployed");
    assert!(!deployed.available_versions().contains(&QUIC_VERSION_2));
    let mut server = Endpoint::new(
        Arc::new(add2),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    assert_negotiation_membership(&mut server, &[QUIC_VERSION_1, QUIC_VERSION_2], &[]);

    let mut add3 = EndpointConfig::default();
    add3.acceptable_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    add3.offered_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    add3.fully_deployed_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    let deployed = VersionInformation::from_deployed(QUIC_VERSION_2, &add3.fully_deployed_versions)
        .expect("version 2 is fully deployed");
    assert!(deployed.available_versions().contains(&QUIC_VERSION_2));
    let mut server = Endpoint::new(
        Arc::new(add3),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    assert_negotiation_membership(&mut server, &[QUIC_VERSION_2], &[]);

    let mut remove_deployed = EndpointConfig::default();
    remove_deployed.acceptable_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    remove_deployed.offered_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    remove_deployed.fully_deployed_versions(vec![QUIC_VERSION_1]);
    assert!(
        VersionInformation::from_deployed(
            QUIC_VERSION_2,
            &remove_deployed.fully_deployed_versions
        )
        .is_none()
    );
    let mut server = Endpoint::new(
        Arc::new(remove_deployed),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    assert_negotiation_membership(&mut server, &[QUIC_VERSION_2], &[]);

    let mut remove_offered = EndpointConfig::default();
    remove_offered.acceptable_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    remove_offered.offered_versions(vec![QUIC_VERSION_1]);
    remove_offered.fully_deployed_versions(vec![QUIC_VERSION_1]);
    let mut server = Endpoint::new(
        Arc::new(remove_offered),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    assert_flight_parsed(&mut server, &v2_flight);
    assert_negotiation_membership(&mut server, &[QUIC_VERSION_1], &[QUIC_VERSION_2]);
}

fn server_available_after_accept(config: EndpointConfig) -> Vec<u32> {
    let mut transport = TransportConfig::default();
    transport.send_version_information(true);
    let mut server_cfg = server_config();
    server_cfg.transport = Arc::new(transport);
    let mut server = Endpoint::new(
        Arc::new(config),
        Some(Arc::new(server_cfg)),
        true,
        None,
    );
    let mut client_endpoint = Endpoint::new(Arc::new(EndpointConfig::default()), None, true, None);
    let (_, mut client) = client_endpoint
        .connect(Instant::now(), client_config(), FLIGHT_SERVER, "localhost")
        .expect("v1 client");
    let flight = poll_flight(&mut client, Instant::now());
    assert_eq!(&flight[1..5], &QUIC_VERSION_1.to_be_bytes());
    let mut buf = Vec::new();
    let event = server.handle(
        Instant::now(),
        FLIGHT_CLIENT,
        None,
        None,
        BytesMut::from(flight.as_slice()),
        &mut buf,
    );
    let Some(DatagramEvent::NewConnection(incoming)) = event else {
        panic!("version 1 first flight must be parsed");
    };
    let (_, conn) = server
        .accept(incoming, Instant::now(), &mut buf, None)
        .expect("accept");
    conn.sent_version_information_for_test()
        .map(|info| info.available_versions())
        .unwrap_or_default()
}

#[test]
fn available_versions_follow_fully_deployed_while_version_2_is_supported() {
    use crate::transport_parameters::VersionInformation;

    let _guard = subscribe();
    let mut config = EndpointConfig::default();
    config.supported_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    config.fully_deployed_versions(vec![QUIC_VERSION_1]);
    let mut server = {
        let mut transport = TransportConfig::default();
        transport.send_version_information(true);
        let mut server_cfg = server_config();
        server_cfg.transport = Arc::new(transport);
        Endpoint::new(Arc::new(config.clone()), Some(Arc::new(server_cfg)), true, None)
    };
    assert_negotiation_membership(&mut server, &[QUIC_VERSION_1, QUIC_VERSION_2], &[]);
    let narrowed = server_available_after_accept(config.clone());
    assert_eq!(narrowed, vec![QUIC_VERSION_1]);

    config.fully_deployed_versions(vec![QUIC_VERSION_1, QUIC_VERSION_2]);
    let restored = server_available_after_accept(config);
    assert_eq!(
        restored,
        VersionInformation::for_endpoint(true, &[QUIC_VERSION_1, QUIC_VERSION_2])
            .available_versions()
    );
    assert!(restored.contains(&QUIC_VERSION_2));
}

#[test]
fn lifecycle() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert!(pair.client_conn_mut(client_ch).using_ecn());
    assert!(pair.server_conn_mut(server_ch).using_ecn());

    const REASON: &[u8] = b"whee";
    info!("closing");
    pair.client.connections.get_mut(&client_ch).unwrap().close(
        pair.time,
        VarInt(42),
        REASON.into(),
    );
    pair.drive();
    assert_matches!(pair.server_conn_mut(server_ch).poll(),
                    Some(Event::ConnectionLost { reason: ConnectionError::ApplicationClosed(
                        ApplicationClose { error_code: VarInt(42), ref reason }
                    )}) if reason == REASON);
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert_eq!(pair.client.known_connections(), 0);
    assert_eq!(pair.client.known_cids(), 0);
    assert_eq!(pair.server.known_connections(), 0);
    assert_eq!(pair.server.known_cids(), 0);
}

#[test]
fn draft_version_compat() {
    let _guard = subscribe();

    let mut client_config = client_config();
    client_config.version(0xff00_0020);

    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect_with(client_config);

    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert!(pair.client_conn_mut(client_ch).using_ecn());
    assert!(pair.server_conn_mut(server_ch).using_ecn());

    const REASON: &[u8] = b"whee";
    info!("closing");
    pair.client.connections.get_mut(&client_ch).unwrap().close(
        pair.time,
        VarInt(42),
        REASON.into(),
    );
    pair.drive();
    assert_matches!(pair.server_conn_mut(server_ch).poll(),
                    Some(Event::ConnectionLost { reason: ConnectionError::ApplicationClosed(
                        ApplicationClose { error_code: VarInt(42), ref reason }
                    )}) if reason == REASON);
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert_eq!(pair.client.known_connections(), 0);
    assert_eq!(pair.client.known_cids(), 0);
    assert_eq!(pair.server.known_connections(), 0);
    assert_eq!(pair.server.known_cids(), 0);
}

#[test]
fn server_stateless_reset() {
    let _guard = subscribe();
    let mut key_material = vec![0; 64];
    let mut rng = rand::rng();
    rng.fill_bytes(&mut key_material);
    let reset_key = hmac::Key::new(hmac::HMAC_SHA256, &key_material);
    rng.fill_bytes(&mut key_material);

    let mut endpoint_config = EndpointConfig::new(Arc::new(reset_key));
    endpoint_config.cid_generator(move || Box::new(HashedConnectionIdGenerator::from_key(0)));
    let endpoint_config = Arc::new(endpoint_config);

    let mut pair = Pair::new(endpoint_config.clone(), server_config());
    let (client_ch, _) = pair.connect();
    pair.drive(); // Flush any post-handshake frames
    pair.server.endpoint =
        Endpoint::new(endpoint_config, Some(Arc::new(server_config())), true, None);
    // Force the server to generate the smallest possible stateless reset
    pair.client.connections.get_mut(&client_ch).unwrap().ping();
    info!("resetting");
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::Reset
        })
    );
}

#[test]
fn client_stateless_reset() {
    let _guard = subscribe();
    let mut key_material = vec![0; 64];
    let mut rng = rand::rng();
    rng.fill_bytes(&mut key_material);
    let reset_key = hmac::Key::new(hmac::HMAC_SHA256, &key_material);
    rng.fill_bytes(&mut key_material);

    let mut endpoint_config = EndpointConfig::new(Arc::new(reset_key));
    endpoint_config.cid_generator(move || Box::new(HashedConnectionIdGenerator::from_key(0)));
    let endpoint_config = Arc::new(endpoint_config);

    let mut pair = Pair::new(endpoint_config.clone(), server_config());
    let (_, server_ch) = pair.connect();
    pair.client.endpoint =
        Endpoint::new(endpoint_config, Some(Arc::new(server_config())), true, None);
    // Send something big enough to allow room for a smaller stateless reset.
    pair.server.connections.get_mut(&server_ch).unwrap().close(
        pair.time,
        VarInt(42),
        (&[0xab; 128][..]).into(),
    );
    info!("resetting");
    pair.drive();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::Reset
        })
    );
}

/// Verify that stateless resets are rate-limited
#[test]
fn stateless_reset_limit() {
    let _guard = subscribe();
    let remote = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 42);
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.cid_generator(move || Box::new(RandomConnectionIdGenerator::new(8)));
    let endpoint_config = Arc::new(endpoint_config);
    let mut endpoint = Endpoint::new(
        endpoint_config.clone(),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    let time = Instant::now();
    let mut buf = Vec::new();
    let event = endpoint.handle(time, remote, None, None, [0u8; 1024][..].into(), &mut buf);
    assert!(matches!(event, Some(DatagramEvent::Response(_))));
    let event = endpoint.handle(time, remote, None, None, [0u8; 1024][..].into(), &mut buf);
    assert!(event.is_none());
    let event = endpoint.handle(
        time + endpoint_config.min_reset_interval - Duration::from_nanos(1),
        remote,
        None,
        None,
        [0u8; 1024][..].into(),
        &mut buf,
    );
    assert!(event.is_none());
    let event = endpoint.handle(
        time + endpoint_config.min_reset_interval,
        remote,
        None,
        None,
        [0u8; 1024][..].into(),
        &mut buf,
    );
    assert!(matches!(event, Some(DatagramEvent::Response(_))));
}

#[test]
fn export_keying_material() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    const LABEL: &[u8] = b"test_label";
    const CONTEXT: &[u8] = b"test_context";

    // client keying material
    let mut client_buf = [0u8; 64];
    pair.client_conn_mut(client_ch)
        .crypto_session()
        .export_keying_material(&mut client_buf, LABEL, CONTEXT)
        .unwrap();

    // server keying material
    let mut server_buf = [0u8; 64];
    pair.server_conn_mut(server_ch)
        .crypto_session()
        .export_keying_material(&mut server_buf, LABEL, CONTEXT)
        .unwrap();

    assert_eq!(&client_buf[..], &server_buf[..]);
}

#[test]
fn finish_stream_simple() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();

    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    assert_eq!(pair.client_streams(client_ch).send_streams(), 1);
    pair.client_send(client_ch, s).finish().unwrap();
    pair.drive();

    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Stream(StreamEvent::Finished { id })) if id == s
    );
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert_eq!(pair.client_streams(client_ch).send_streams(), 0);
    assert_eq!(pair.server_conn_mut(client_ch).streams().send_streams(), 0);
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );
    // Receive-only streams do not get `StreamFinished` events
    assert_eq!(pair.server_conn_mut(client_ch).streams().send_streams(), 0);
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == MSG
    );
    assert_matches!(chunks.next(usize::MAX), Ok(None));
    let _ = chunks.finalize();
}

#[test]
fn reset_stream() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();

    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.drive();

    info!("resetting stream");
    const ERROR: VarInt = VarInt(42);
    pair.client_send(client_ch, s).reset(ERROR).unwrap();
    pair.drive();

    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(chunks.next(usize::MAX), Err(ReadError::Reset(ERROR)));
    let _ = chunks.finalize();
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
}

#[test]
fn stop_stream() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.drive();

    info!("stopping stream");
    const ERROR: VarInt = VarInt(42);
    pair.server_recv(server_ch, s).stop(ERROR).unwrap();
    pair.drive();

    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);

    assert_matches!(
        pair.client_send(client_ch, s).write(b"foo"),
        Err(WriteError::Stopped(ERROR))
    );
    assert_matches!(
        pair.client_send(client_ch, s).finish(),
        Err(FinishError::Stopped(ERROR))
    );
}

#[test]
fn reject_self_signed_server_cert() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    info!("connecting");

    // Create a self-signed certificate with a different distinguished name than the default one,
    // such that path building cannot confuse the default root the server is using and the one
    // the client is trusting (in which case we'd get a different error).
    let mut cert = rcgen::CertificateParams::new(["localhost".into()]).unwrap();
    let mut issuer = rcgen::DistinguishedName::new();
    issuer.push(
        rcgen::DnType::OrganizationName,
        "Crazy Quinn's House of Certificates",
    );
    cert.distinguished_name = issuer;
    let cert = cert
        .self_signed(&rcgen::KeyPair::generate().unwrap())
        .unwrap();
    let client_ch = pair.begin_connect(client_config_with_certs(vec![cert.into()]));

    pair.drive();

    assert_matches!(pair.client_conn_mut(client_ch).poll(),
                    Some(Event::ConnectionLost { reason: ConnectionError::TransportError(ref error)})
                    if error.code == TransportErrorCode::crypto(AlertDescription::UnknownCA.into()));
}

#[test]
fn reject_missing_client_cert() {
    let _guard = subscribe();

    let mut store = RootCertStore::empty();
    // `WebPkiClientVerifier` requires a non-empty store, so we stick our own certificate into it
    // because it's convenient.
    store.add(CERTIFIED_KEY.cert.der().clone()).unwrap();

    let key = PrivatePkcs8KeyDer::from(CERTIFIED_KEY.signing_key.serialize_der());
    let cert = CERTIFIED_KEY.cert.der().clone();

    let provider = Arc::new(default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_client_cert_verifier(
            WebPkiClientVerifier::builder_with_provider(Arc::new(store), provider)
                .build()
                .unwrap(),
        )
        .with_single_cert(vec![cert], PrivateKeyDer::from(key))
        .unwrap();
    let config = QuicServerConfig::try_from(config).unwrap();

    let mut pair = Pair::new(
        Default::default(),
        ServerConfig::with_crypto(Arc::new(config)),
    );

    info!("connecting");
    let client_ch = pair.begin_connect(client_config());
    pair.drive();

    // The client completes the connection, but finds it immediately closed
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Connected)
    );
    assert_matches!(pair.client_conn_mut(client_ch).poll(),
                    Some(Event::ConnectionLost { reason: ConnectionError::ConnectionClosed(ref close)})
                    if close.error_code == TransportErrorCode::crypto(AlertDescription::CertificateRequired.into()));

    // The server never completes the connection
    let server_ch = pair.server.assert_accept();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(pair.server_conn_mut(server_ch).poll(),
                    Some(Event::ConnectionLost { reason: ConnectionError::TransportError(ref error)})
                    if error.code == TransportErrorCode::crypto(AlertDescription::CertificateRequired.into()));
}

#[test]
fn congestion() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, _) = pair.connect();

    const TARGET: u64 = 2048;
    assert!(pair.client_conn_mut(client_ch).congestion_window() > TARGET);
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    // Send data without receiving ACKs until the congestion state falls below target
    while pair.client_conn_mut(client_ch).congestion_window() > TARGET {
        let n = pair.client_send(client_ch, s).write(&[42; 1024]).unwrap();
        assert_eq!(n, 1024);
        pair.drive_client();
    }
    // Ensure that the congestion state recovers after receiving the ACKs
    pair.drive();
    assert!(pair.client_conn_mut(client_ch).congestion_window() >= TARGET);
    pair.client_send(client_ch, s).write(&[42; 1024]).unwrap();
}

#[test]
fn high_latency_handshake() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    pair.latency = Duration::from_micros(200 * 1000);
    let (client_ch, server_ch) = pair.connect();
    assert_eq!(pair.client_conn_mut(client_ch).bytes_in_flight(), 0);
    assert_eq!(pair.server_conn_mut(server_ch).bytes_in_flight(), 0);
    assert!(pair.client_conn_mut(client_ch).using_ecn());
    assert!(pair.server_conn_mut(server_ch).using_ecn());
}

#[test]
fn zero_rtt_happypath() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    pair.server.handle_incoming = Box::new(validate_incoming);
    let config = client_config();

    // Establish normal connection
    let client_ch = pair.begin_connect(config.clone());
    pair.drive();
    pair.server.assert_accept();
    pair.client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .close(pair.time, VarInt(0), [][..].into());
    pair.drive();

    pair.client.addr = SocketAddr::new(
        Ipv6Addr::LOCALHOST.into(),
        CLIENT_PORTS.lock().unwrap().next().unwrap(),
    );
    info!("resuming session");
    let client_ch = pair.begin_connect(config);
    assert!(pair.client_conn_mut(client_ch).has_0rtt());
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    const MSG: &[u8] = b"Hello, 0-RTT!";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.drive();

    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Connected)
    );

    assert!(pair.client_conn_mut(client_ch).accepted_0rtt());
    let server_ch = pair.server.assert_accept();

    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    // We don't currently preserve stream event order wrt. connection events
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Connected)
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == MSG
    );
    let _ = chunks.finalize();
    assert_eq!(pair.client_conn_mut(client_ch).stats().path.lost_packets, 0);
}

#[test]
fn zero_rtt_rejection() {
    let _guard = subscribe();
    let server_config = ServerConfig::with_crypto(Arc::new(server_crypto_with_alpn(vec![
        "foo".into(),
        "bar".into(),
    ])));
    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let mut client_crypto = Arc::new(client_crypto_with_alpn(vec!["foo".into()]));
    let client_config = ClientConfig::new(client_crypto.clone());

    // Establish normal connection
    let client_ch = pair.begin_connect(client_config);
    pair.drive();
    let server_ch = pair.server.assert_accept();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Connected)
    );
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
    pair.client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .close(pair.time, VarInt(0), [][..].into());
    pair.drive();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::ConnectionLost { .. })
    );
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
    pair.client.connections.clear();
    pair.server.connections.clear();

    // We want to have a TLS client config with the existing session cache (so resumption could
    // happen), but with different ALPN protocols (so that the server must reject it). Reuse
    // the existing `ClientConfig` and change the ALPN protocols to make that happen.
    let this = Arc::get_mut(&mut client_crypto).expect("QuicClientConfig is shared");
    let inner = Arc::get_mut(&mut this.inner).expect("QuicClientConfig.inner is shared");
    inner.alpn_protocols = vec!["bar".into()];

    // Changing protocols invalidates 0-RTT
    let client_config = ClientConfig::new(client_crypto);
    info!("resuming session");
    let client_ch = pair.begin_connect(client_config);
    assert!(pair.client_conn_mut(client_ch).has_0rtt());
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    const MSG: &[u8] = b"Hello, 0-RTT!";
    pair.client_conn_mut(client_ch)
        .set_send_window(MSG.len() as u64);
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.drive();
    assert!(!pair.client_conn_mut(client_ch).accepted_0rtt());
    let server_ch = pair.server.assert_accept();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Connected)
    );
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
    let s2 = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    assert_eq!(s, s2);

    let mut recv = pair.server_recv(server_ch, s2);
    let mut chunks = recv.read(false).unwrap();
    assert_eq!(chunks.next(usize::MAX), Err(ReadError::Blocked));
    let _ = chunks.finalize();
    assert_eq!(pair.client_conn_mut(client_ch).stats().path.lost_packets, 0);

    // Rejecting early data must release the entire send window for 1-RTT traffic.
    assert_eq!(
        pair.client_send(client_ch, s2).write(MSG).unwrap(),
        MSG.len()
    );
    pair.client_send(client_ch, s2).finish().unwrap();
    pair.drive();
    let mut recv = pair.server_recv(server_ch, s2);
    let mut chunks = recv.read(false).unwrap();
    assert_eq!(chunks.next(usize::MAX).unwrap().unwrap().bytes, MSG);
    assert_eq!(chunks.next(usize::MAX).unwrap(), None);
    let _ = chunks.finalize();
}

fn test_zero_rtt_incoming_limit<F: FnOnce(&mut ServerConfig)>(configure_server: F) {
    // caller sets the server limit to 4000 bytes
    // the client writes 8000 bytes
    const CLIENT_WRITES: usize = 8000;
    // this gets split across 8 packets
    // the first packet is stored in the Incoming
    // the next three are incoming-buffered, bringing the incoming buffer size to 3600 bytes
    // the last four are dropped due to the buffering limit and must be retransmitted
    const EXPECTED_DROPPED: u64 = 4;

    let _guard = subscribe();
    let mut server_config = server_config();
    configure_server(&mut server_config);
    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let config = client_config();

    // Establish normal connection
    let client_ch = pair.begin_connect(config.clone());
    pair.drive();
    pair.server.assert_accept();
    pair.client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .close(pair.time, VarInt(0), [][..].into());
    pair.drive();

    pair.client.addr = SocketAddr::new(
        Ipv6Addr::LOCALHOST.into(),
        CLIENT_PORTS.lock().unwrap().next().unwrap(),
    );
    info!("resuming session");
    pair.server.handle_incoming = Box::new(|_| IncomingConnectionBehavior::Wait);
    let client_ch = pair.begin_connect(config);
    assert!(pair.client_conn_mut(client_ch).has_0rtt());
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    pair.client_send(client_ch, s)
        .write(&vec![0; CLIENT_WRITES])
        .unwrap();
    pair.drive();
    let incoming = pair.server.waiting_incoming.pop().unwrap();
    assert!(pair.server.waiting_incoming.is_empty());
    let _ = pair.server.try_accept(incoming, pair.time);
    pair.drive();

    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Connected)
    );

    assert!(pair.client_conn_mut(client_ch).accepted_0rtt());
    let server_ch = pair.server.assert_accept();

    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    // We don't currently preserve stream event order wrt. connection events
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Connected)
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    let mut offset = 0;
    loop {
        match chunks.next(usize::MAX) {
            Ok(Some(chunk)) => {
                assert_eq!(chunk.offset as usize, offset);
                offset += chunk.bytes.len();
            }
            Err(ReadError::Blocked) => break,
            Ok(None) => panic!("unexpected stream end"),
            Err(e) => panic!("{}", e),
        }
    }
    assert_eq!(offset, CLIENT_WRITES);
    let _ = chunks.finalize();
    assert_eq!(
        pair.client_conn_mut(client_ch).stats().path.lost_packets,
        EXPECTED_DROPPED
    );
}

#[test]
fn zero_rtt_incoming_buffer_size() {
    test_zero_rtt_incoming_limit(|config| {
        config.incoming_buffer_size(4000);
    });
}

#[test]
fn zero_rtt_incoming_buffer_size_total() {
    test_zero_rtt_incoming_limit(|config| {
        config.incoming_buffer_size_total(4000);
    });
}

#[test]
fn alpn_success() {
    let _guard = subscribe();
    let server_config = ServerConfig::with_crypto(Arc::new(server_crypto_with_alpn(vec![
        "foo".into(),
        "bar".into(),
        "baz".into(),
    ])));

    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let client_config = ClientConfig::new(Arc::new(client_crypto_with_alpn(vec![
        "bar".into(),
        "quux".into(),
        "corge".into(),
    ])));

    // Establish normal connection
    let client_ch = pair.begin_connect(client_config);
    pair.drive();
    let server_ch = pair.server.assert_accept();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Connected)
    );

    let hd = pair
        .client_conn_mut(client_ch)
        .crypto_session()
        .handshake_data()
        .unwrap()
        .downcast::<crate::crypto::rustls::HandshakeData>()
        .unwrap();
    assert_eq!(hd.protocol.unwrap(), &b"bar"[..]);
}

#[test]
fn server_alpn_unset() {
    let _guard = subscribe();
    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config());
    let client_config = ClientConfig::new(Arc::new(client_crypto_with_alpn(vec!["foo".into()])));

    let client_ch = pair.begin_connect(client_config);
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::ConnectionLost { reason: ConnectionError::ConnectionClosed(err) }) if err.error_code == TransportErrorCode::crypto(0x78)
    );
}

#[test]
fn client_alpn_unset() {
    let _guard = subscribe();
    let server_config = ServerConfig::with_crypto(Arc::new(server_crypto_with_alpn(vec![
        "foo".into(),
        "bar".into(),
        "baz".into(),
    ])));

    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let client_ch = pair.begin_connect(client_config());
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::ConnectionLost { reason: ConnectionError::ConnectionClosed(err) }) if err.error_code == TransportErrorCode::crypto(0x78)
    );
}

#[test]
fn alpn_mismatch() {
    let _guard = subscribe();
    let server_config = ServerConfig::with_crypto(Arc::new(server_crypto_with_alpn(vec![
        "foo".into(),
        "bar".into(),
        "baz".into(),
    ])));

    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let client_ch = pair.begin_connect(ClientConfig::new(Arc::new(client_crypto_with_alpn(vec![
        "quux".into(),
        "corge".into(),
    ]))));

    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::ConnectionLost { reason: ConnectionError::ConnectionClosed(err) }) if err.error_code == TransportErrorCode::crypto(0x78)
    );
}

#[test]
fn stream_id_limit() {
    let _guard = subscribe();
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            max_concurrent_uni_streams: 1u32.into(),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();

    let s = pair
        .client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .streams()
        .open(Dir::Uni)
        .expect("couldn't open first stream");
    assert_eq!(
        pair.client_streams(client_ch).open(Dir::Uni),
        None,
        "only one stream is permitted at a time"
    );
    // Generate some activity to allow the server to see the stream
    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.client_send(client_ch, s).finish().unwrap();
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Stream(StreamEvent::Finished { id })) if id == s
    );
    assert_eq!(
        pair.client_streams(client_ch).open(Dir::Uni),
        None,
        "server does not immediately grant additional credit"
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == MSG
    );
    assert_eq!(chunks.next(usize::MAX), Ok(None));
    let _ = chunks.finalize();

    // Server will only send MAX_STREAM_ID now that the application's been notified
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Stream(StreamEvent::Available { dir: Dir::Uni }))
    );
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);

    // Try opening the second stream again, now that we've made room
    let s = pair
        .client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .streams()
        .open(Dir::Uni)
        .expect("didn't get stream id budget");
    pair.client_send(client_ch, s).finish().unwrap();
    pair.drive();
    // Make sure the server actually processes data on the newly-available stream
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(chunks.next(usize::MAX), Ok(None));
    let _ = chunks.finalize();
}

#[test]
fn data_blocked() {
    let _guard = subscribe();
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            receive_window: 10u32.into(),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();

    // Fill the connection-level window, then run into the limit
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    assert_eq!(
        pair.client_send(client_ch, s)
            .write(b"0123456789ab")
            .unwrap(),
        10
    );
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );
    pair.drive();
    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .data_blocked,
        1
    );
    assert_eq!(
        pair.server_conn_mut(server_ch)
            .stats()
            .frame_rx
            .data_blocked,
        1
    );

    // Being refused again at the same limit does not repeat the frame
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );
    pair.drive();
    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .data_blocked,
        1
    );

    // Running into the raised limit is reported again
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(true).unwrap();
    assert_matches!(chunks.next(usize::MAX), Ok(Some(chunk)) if chunk.bytes.len() == 10);
    let _ = chunks.finalize();
    pair.drive();
    assert_eq!(
        pair.client_send(client_ch, s)
            .write(b"0123456789ab")
            .unwrap(),
        10
    );
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );
    pair.drive();
    let stats = pair.client_conn_mut(client_ch).stats();
    assert_eq!(stats.frame_tx.data_blocked, 2);
    assert_eq!(stats.frame_tx.stream_data_blocked, 0);
}

#[test]
fn stream_data_blocked() {
    let _guard = subscribe();
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            stream_receive_window: 10u32.into(),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();

    // Fill the stream-level window, then run into the limit
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    assert_eq!(
        pair.client_send(client_ch, s)
            .write(b"0123456789ab")
            .unwrap(),
        10
    );
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );
    pair.drive();
    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .stream_data_blocked,
        1
    );
    assert_eq!(
        pair.server_conn_mut(server_ch)
            .stats()
            .frame_rx
            .stream_data_blocked,
        1
    );

    // Being refused again at the same limit does not repeat the frame
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );
    pair.drive();
    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .stream_data_blocked,
        1
    );

    // Running into the raised limit is reported again
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(true).unwrap();
    assert_matches!(chunks.next(usize::MAX), Ok(Some(chunk)) if chunk.bytes.len() == 10);
    let _ = chunks.finalize();
    pair.drive();
    assert_eq!(
        pair.client_send(client_ch, s)
            .write(b"0123456789ab")
            .unwrap(),
        10
    );
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );
    pair.drive();
    let stats = pair.client_conn_mut(client_ch).stats();
    assert_eq!(stats.frame_tx.stream_data_blocked, 2);
    assert_eq!(stats.frame_tx.data_blocked, 0);
}

#[test]
fn data_blocked_not_sent_under_limit() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, _server_ch) = pair.connect();

    // Default windows are far larger than this write, so nothing is blocked
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    pair.client_send(client_ch, s).write(b"hi").unwrap();
    pair.drive();

    let stats = pair.client_conn_mut(client_ch).stats();
    assert_eq!(stats.frame_tx.data_blocked, 0);
    assert_eq!(stats.frame_tx.stream_data_blocked, 0);
}

#[test]
fn data_blocked_not_sent_for_local_send_window() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, _server_ch) = pair.connect();

    // Running out of our own send window is not the peer's flow control limit
    pair.client_conn_mut(client_ch).set_send_window(5);
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    assert_eq!(
        pair.client_send(client_ch, s).write(b"0123456789").unwrap(),
        5
    );
    assert_matches!(
        pair.client_send(client_ch, s).write(b"x"),
        Err(WriteError::Blocked)
    );
    pair.drive();

    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .data_blocked,
        0
    );
}

#[test]
fn data_blocked_dropped_when_limit_raised() {
    let _guard = subscribe();
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            receive_window: 10u32.into(),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    assert_eq!(
        pair.client_send(client_ch, s)
            .write(b"0123456789ab")
            .unwrap(),
        10
    );
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );

    // The peer raises the limit before the queued frame gets transmitted
    pair.server_conn_mut(server_ch)
        .set_receive_window(100u32.into());
    pair.drive_server();
    pair.drive();

    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .data_blocked,
        0
    );
}

#[test]
fn stream_data_blocked_not_sent_after_reset() {
    let _guard = subscribe();
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            stream_receive_window: 10u32.into(),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, _server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    assert_eq!(
        pair.client_send(client_ch, s)
            .write(b"0123456789ab")
            .unwrap(),
        10
    );
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );

    // Resetting the stream before the queued frame gets transmitted discards it
    pair.client_send(client_ch, s).reset(0u32.into()).unwrap();
    pair.drive();

    let stats = pair.client_conn_mut(client_ch).stats();
    assert_eq!(stats.frame_tx.stream_data_blocked, 0);
    assert_eq!(stats.frame_tx.reset_stream, 1);
}

#[test]
fn data_blocked_retransmit() {
    let _guard = subscribe();
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            receive_window: 10u32.into(),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    assert_eq!(
        pair.client_send(client_ch, s)
            .write(b"0123456789ab")
            .unwrap(),
        10
    );
    assert_matches!(
        pair.client_send(client_ch, s).write(b"c"),
        Err(WriteError::Blocked)
    );
    pair.drive_client();
    pair.server.inbound.clear(); // Lose the packet carrying the frame
    pair.drive();

    // Still blocked at the same limit, so the frame is sent again. A PTO may send several probes,
    // each carrying the frame, so only check that it was repeated and got through.
    assert!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .data_blocked
            > 1
    );
    assert!(
        pair.server_conn_mut(server_ch)
            .stats()
            .frame_rx
            .data_blocked
            > 0
    );
}

#[test]
fn key_update_simple() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();
    let s = pair
        .client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .streams()
        .open(Dir::Bi)
        .expect("couldn't open first stream");

    const MSG1: &[u8] = b"hello1";
    pair.client_send(client_ch, s).write(MSG1).unwrap();
    pair.drive();

    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Bi }))
    );
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Bi), Some(stream) if stream == s);
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == MSG1
    );
    let _ = chunks.finalize();

    info!("initiating key update");
    pair.client_conn_mut(client_ch).force_key_update();

    const MSG2: &[u8] = b"hello2";
    pair.client_send(client_ch, s).write(MSG2).unwrap();
    pair.drive();

    assert_matches!(pair.server_conn_mut(server_ch).poll(), Some(Event::Stream(StreamEvent::Readable { id })) if id == s);
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 6 && chunk.bytes == MSG2
    );
    let _ = chunks.finalize();

    assert_eq!(pair.client_conn_mut(client_ch).stats().path.lost_packets, 0);
    assert_eq!(pair.server_conn_mut(server_ch).stats().path.lost_packets, 0);
}

#[test]
fn key_update_reordered() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();
    let s = pair
        .client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .streams()
        .open(Dir::Bi)
        .expect("couldn't open first stream");

    const MSG1: &[u8] = b"1";
    pair.client_send(client_ch, s).write(MSG1).unwrap();
    pair.client.drive(pair.time, pair.server.addr);
    assert!(!pair.client.outbound.is_empty());
    pair.client.delay_outbound();

    pair.client_conn_mut(client_ch).force_key_update();
    info!("updated keys");

    const MSG2: &[u8] = b"two";
    pair.client_send(client_ch, s).write(MSG2).unwrap();
    pair.client.drive(pair.time, pair.server.addr);
    pair.client.finish_delay();
    pair.drive();

    assert_eq!(pair.client_conn_mut(client_ch).stats().path.lost_packets, 0);
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Bi }))
    );
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Bi), Some(stream) if stream == s);

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(true).unwrap();
    let buf1 = chunks.next(usize::MAX).unwrap().unwrap();
    assert_matches!(&*buf1.bytes, MSG1);
    let buf2 = chunks.next(usize::MAX).unwrap().unwrap();
    assert_eq!(buf2.bytes, MSG2);
    let _ = chunks.finalize();

    assert_eq!(pair.client_conn_mut(client_ch).stats().path.lost_packets, 0);
    assert_eq!(pair.server_conn_mut(server_ch).stats().path.lost_packets, 0);
}

#[test]
fn initial_retransmit() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let client_ch = pair.begin_connect(client_config());
    pair.client.drive(pair.time, pair.server.addr);
    pair.client.outbound.clear(); // Drop initial
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Connected)
    );
}

#[test]
fn instant_close_1() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    info!("connecting");
    let client_ch = pair.begin_connect(client_config());
    pair.client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .close(pair.time, VarInt(0), Bytes::new());
    pair.drive();
    let server_ch = pair.server.assert_accept();
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::ConnectionClosed(ConnectionClose {
                error_code: TransportErrorCode::APPLICATION_ERROR,
                ..
            }),
        })
    );
}

#[test]
fn instant_close_2() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    info!("connecting");
    let client_ch = pair.begin_connect(client_config());
    // Unlike `instant_close`, the server sees a valid Initial packet first.
    pair.drive_client();
    pair.client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .close(pair.time, VarInt(42), Bytes::new());
    pair.drive();
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    let server_ch = pair.server.assert_accept();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::ConnectionClosed(ConnectionClose {
                error_code: TransportErrorCode::APPLICATION_ERROR,
                ..
            }),
        })
    );
}

#[test]
fn instant_server_close() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    info!("connecting");
    pair.begin_connect(client_config());
    pair.drive_client();
    pair.server.drive_incoming(pair.time, pair.client.addr);
    let server_ch = pair.server.assert_accept();
    info!("closing");
    pair.server
        .connections
        .get_mut(&server_ch)
        .unwrap()
        .close(pair.time, VarInt(42), Bytes::new());
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(server_ch).poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::ConnectionClosed(ConnectionClose {
                error_code: TransportErrorCode::APPLICATION_ERROR,
                ..
            }),
        })
    );
}

#[test]
fn idle_timeout() {
    let _guard = subscribe();
    const IDLE_TIMEOUT: u64 = 100;
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            max_idle_timeout: Some(VarInt(IDLE_TIMEOUT)),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();
    pair.client_conn_mut(client_ch).ping();
    let start = pair.time;

    while !pair.client_conn_mut(client_ch).is_closed()
        || !pair.server_conn_mut(server_ch).is_closed()
    {
        if !pair.step() {
            if let Some(t) = min_opt(pair.client.next_wakeup(), pair.server.next_wakeup()) {
                pair.time = t;
            }
        }
        pair.client.inbound.clear(); // Simulate total S->C packet loss
    }

    assert!(pair.time - start < Duration::from_millis(2 * IDLE_TIMEOUT));
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::TimedOut,
        })
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::TimedOut,
        })
    );
}

#[test]
fn connection_close_sends_acks() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, _server_ch) = pair.connect();

    let client_acks = pair.client_conn_mut(client_ch).stats().frame_rx.acks;

    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    let time = pair.time;
    pair.server_conn_mut(client_ch)
        .close(time, VarInt(42), Bytes::new());

    pair.drive();

    let client_acks_2 = pair.client_conn_mut(client_ch).stats().frame_rx.acks;
    assert!(
        client_acks_2 > client_acks,
        "Connection close should send pending ACKs"
    );
}

#[test]
fn server_hs_retransmit() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let client_ch = pair.begin_connect(client_config());
    pair.step();
    assert!(!pair.client.inbound.is_empty()); // Initial + Handshakes
    pair.client.inbound.clear();
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Connected)
    );
}

#[test]
fn migration() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();
    pair.drive();

    let client_stats_after_connect = pair.client_conn_mut(client_ch).stats();

    pair.client.addr = SocketAddr::new(
        Ipv4Addr::new(127, 0, 0, 1).into(),
        CLIENT_PORTS.lock().unwrap().next().unwrap(),
    );
    pair.client_conn_mut(client_ch).ping();

    // Assert that just receiving the ping message is accounted into the servers
    // anti-amplification budget
    pair.drive_client();
    pair.drive_server();
    assert_ne!(pair.server_conn_mut(server_ch).total_recvd(), 0);

    pair.drive();
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert_eq!(
        pair.server_conn_mut(server_ch).remote_address(),
        pair.client.addr
    );

    // Assert that the client's response to the PATH_CHALLENGE was an IMMEDIATE_ACK, instead of a
    // second ping
    let client_stats_after_migrate = pair.client_conn_mut(client_ch).stats();
    assert_eq!(
        client_stats_after_migrate.frame_tx.ping - client_stats_after_connect.frame_tx.ping,
        1
    );
    assert_eq!(
        client_stats_after_migrate.frame_tx.immediate_ack
            - client_stats_after_connect.frame_tx.immediate_ack,
        1
    );
}

fn test_flow_control(config: TransportConfig, window_size: usize) {
    let _guard = subscribe();
    let mut pair = Pair::new(
        Default::default(),
        ServerConfig {
            transport: Arc::new(config),
            ..server_config()
        },
    );
    let (client_ch, server_ch) = pair.connect();
    let msg = vec![0xAB; window_size + 10];

    // Stream reset before read
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    info!("writing");
    assert_eq!(pair.client_send(client_ch, s).write(&msg), Ok(window_size));
    assert_eq!(
        pair.client_send(client_ch, s).write(&msg[window_size..]),
        Err(WriteError::Blocked)
    );
    pair.drive();
    info!("resetting");
    pair.client_send(client_ch, s).reset(VarInt(42)).unwrap();
    pair.drive();

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(true).unwrap();
    assert_eq!(
        chunks.next(usize::MAX).err(),
        Some(ReadError::Reset(VarInt(42)))
    );
    let _ = chunks.finalize();

    // Happy path
    info!("writing");
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    assert_eq!(pair.client_send(client_ch, s).write(&msg), Ok(window_size));
    assert_eq!(
        pair.client_send(client_ch, s).write(&msg[window_size..]),
        Err(WriteError::Blocked)
    );

    pair.drive();
    let mut cursor = 0;
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(true).unwrap();
    loop {
        match chunks.next(usize::MAX) {
            Ok(Some(chunk)) => {
                cursor += chunk.bytes.len();
            }
            Ok(None) => {
                panic!("end of stream");
            }
            Err(ReadError::Blocked) => {
                break;
            }
            Err(e) => {
                panic!("{}", e);
            }
        }
    }
    let _ = chunks.finalize();

    info!("finished reading");
    assert_eq!(cursor, window_size);
    pair.drive();
    info!("writing");
    assert_eq!(pair.client_send(client_ch, s).write(&msg), Ok(window_size));
    assert_eq!(
        pair.client_send(client_ch, s).write(&msg[window_size..]),
        Err(WriteError::Blocked)
    );

    pair.drive();
    let mut cursor = 0;
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(true).unwrap();
    loop {
        match chunks.next(usize::MAX) {
            Ok(Some(chunk)) => {
                cursor += chunk.bytes.len();
            }
            Ok(None) => {
                panic!("end of stream");
            }
            Err(ReadError::Blocked) => {
                break;
            }
            Err(e) => {
                panic!("{}", e);
            }
        }
    }
    assert_eq!(cursor, window_size);
    let _ = chunks.finalize();
    info!("finished reading");
}

#[test]
fn stream_flow_control() {
    test_flow_control(
        TransportConfig {
            stream_receive_window: 2000u32.into(),
            ..TransportConfig::default()
        },
        2000,
    );
}

#[test]
fn conn_flow_control() {
    test_flow_control(
        TransportConfig {
            receive_window: 2000u32.into(),
            ..TransportConfig::default()
        },
        2000,
    );
}

#[test]
fn stop_opens_bidi() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();
    assert_eq!(pair.client_streams(client_ch).send_streams(), 0);
    let s = pair.client_streams(client_ch).open(Dir::Bi).unwrap();
    assert_eq!(pair.client_streams(client_ch).send_streams(), 1);
    const ERROR: VarInt = VarInt(42);
    pair.client
        .connections
        .get_mut(&server_ch)
        .unwrap()
        .recv_stream(s)
        .stop(ERROR)
        .unwrap();
    pair.drive();

    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Bi }))
    );
    assert_eq!(pair.server_conn_mut(client_ch).streams().send_streams(), 0);
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Bi), Some(stream) if stream == s);
    assert_eq!(pair.server_conn_mut(client_ch).streams().send_streams(), 1);

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(chunks.next(usize::MAX), Err(ReadError::Blocked));
    let _ = chunks.finalize();

    assert_matches!(
        pair.server_send(server_ch, s).write(b"foo"),
        Err(WriteError::Stopped(ERROR))
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Stopped {
            id: _,
            error_code: ERROR
        }))
    );
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
}

#[test]
fn implicit_open() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();
    let s1 = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    let s2 = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    pair.client_send(client_ch, s2).write(b"hello").unwrap();
    pair.drive();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );
    assert_eq!(pair.server_streams(server_ch).accept(Dir::Uni), Some(s1));
    assert_eq!(pair.server_streams(server_ch).accept(Dir::Uni), Some(s2));
    assert_eq!(pair.server_streams(server_ch).accept(Dir::Uni), None);
}

#[test]
fn zero_length_cid() {
    let _guard = subscribe();
    let cid_generator_factory: fn() -> Box<dyn ConnectionIdGenerator> =
        || Box::new(RandomConnectionIdGenerator::new(0));
    let mut pair = Pair::new(
        Arc::new(EndpointConfig {
            connection_id_generator_factory: Arc::new(cid_generator_factory),
            ..EndpointConfig::default()
        }),
        server_config(),
    );
    let (client_ch, server_ch) = pair.connect();
    // Ensure we can reconnect after a previous connection is cleaned up
    info!("closing");
    pair.client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .close(pair.time, VarInt(42), Bytes::new());
    pair.drive();
    pair.server
        .connections
        .get_mut(&server_ch)
        .unwrap()
        .close(pair.time, VarInt(42), Bytes::new());
    pair.connect();
}

#[test]
fn keep_alive() {
    let _guard = subscribe();
    const IDLE_TIMEOUT: u64 = 10;
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            keep_alive_interval: Some(Duration::from_millis(IDLE_TIMEOUT / 2)),
            max_idle_timeout: Some(VarInt(IDLE_TIMEOUT)),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();
    // Run a good while longer than the idle timeout
    let end = pair.time + Duration::from_millis(20 * IDLE_TIMEOUT);
    while pair.time < end {
        if !pair.step() {
            if let Some(time) = min_opt(pair.client.next_wakeup(), pair.server.next_wakeup()) {
                pair.time = time;
            }
        }
        assert!(!pair.client_conn_mut(client_ch).is_closed());
        assert!(!pair.server_conn_mut(server_ch).is_closed());
    }
}

#[test]
fn cid_rotation() {
    let _guard = subscribe();
    const CID_TIMEOUT: Duration = Duration::from_secs(2);

    let cid_generator_factory: fn() -> Box<dyn ConnectionIdGenerator> =
        || Box::new(*RandomConnectionIdGenerator::new(8).set_lifetime(CID_TIMEOUT));

    // Only test cid rotation on server side to have a clear output trace
    let server = Endpoint::new(
        Arc::new(EndpointConfig {
            connection_id_generator_factory: Arc::new(cid_generator_factory),
            ..EndpointConfig::default()
        }),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    let client = Endpoint::new(Arc::new(EndpointConfig::default()), None, true, None);

    let mut pair = Pair::new_from_endpoint(client, server);
    let (_, server_ch) = pair.connect();

    let mut round: u64 = 1;
    let mut stop = pair.time;
    let end = pair.time + 5 * CID_TIMEOUT;

    use crate::LOC_CID_COUNT;
    use crate::cid_queue::CidQueue;
    let mut active_cid_num = CidQueue::LEN as u64 + 1;
    active_cid_num = active_cid_num.min(LOC_CID_COUNT);
    let mut left_bound = 0;
    let mut right_bound = active_cid_num - 1;

    while pair.time < end {
        stop += CID_TIMEOUT;
        // Run a while until PushNewCID timer fires
        while pair.time < stop {
            if !pair.step() {
                if let Some(time) = min_opt(pair.client.next_wakeup(), pair.server.next_wakeup()) {
                    pair.time = time;
                }
            }
        }
        info!(
            "Checking active cid sequence range before {:?} seconds",
            round * CID_TIMEOUT.as_secs()
        );
        let _bound = (left_bound, right_bound);
        assert_matches!(
            pair.server_conn_mut(server_ch).active_local_cid_seq(),
            _bound
        );
        round += 1;
        left_bound += active_cid_num;
        right_bound += active_cid_num;
        pair.drive_server();
    }
}

#[test]
fn cid_retirement() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    // Server retires current active remote CIDs
    pair.server_conn_mut(server_ch)
        .rotate_local_cid(1, Instant::now());
    pair.drive();
    // Any unexpected behavior may trigger TransportError::CONNECTION_ID_LIMIT_ERROR
    assert!(!pair.client_conn_mut(client_ch).is_closed());
    assert!(!pair.server_conn_mut(server_ch).is_closed());
    assert_matches!(pair.client_conn_mut(client_ch).active_rem_cid_seq(), 1);

    use crate::LOC_CID_COUNT;
    use crate::cid_queue::CidQueue;
    let mut active_cid_num = CidQueue::LEN as u64;
    active_cid_num = active_cid_num.min(LOC_CID_COUNT);

    let next_retire_prior_to = active_cid_num + 1;
    pair.client_conn_mut(client_ch).ping();
    // Server retires all valid remote CIDs
    pair.server_conn_mut(server_ch)
        .rotate_local_cid(next_retire_prior_to, Instant::now());
    pair.drive();
    assert!(!pair.client_conn_mut(client_ch).is_closed());
    assert!(!pair.server_conn_mut(server_ch).is_closed());

    assert_eq!(
        pair.client_conn_mut(client_ch).active_rem_cid_seq(),
        next_retire_prior_to,
    );
}

#[test]
fn finish_stream_flow_control_reordered() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();

    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.drive_client(); // Send stream data
    pair.server.drive(pair.time, pair.client.addr); // Receive

    // Issue flow control credit
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == MSG
    );
    let _ = chunks.finalize();

    pair.server.drive(pair.time, pair.client.addr);
    pair.server.delay_outbound(); // Delay it

    pair.client_send(client_ch, s).finish().unwrap();
    pair.drive_client(); // Send FIN
    pair.server.drive(pair.time, pair.client.addr); // Acknowledge
    pair.server.finish_delay(); // Add flow control packets after
    pair.drive();

    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Stream(StreamEvent::Finished { id })) if id == s
    );
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );
    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(chunks.next(usize::MAX), Ok(None));
    let _ = chunks.finalize();
}

#[test]
fn handshake_1rtt_handling() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let client_ch = pair.begin_connect(client_config());
    pair.drive_client();
    pair.drive_server();
    let server_ch = pair.server.assert_accept();
    // Server now has 1-RTT keys, but remains in Handshake state until the TLS CFIN has
    // authenticated the client. Delay the final client handshake flight so that doesn't happen yet.
    pair.client.drive(pair.time, pair.server.addr);
    pair.client.delay_outbound();

    // Send some 1-RTT data which will be received first.
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.client_send(client_ch, s).finish().unwrap();
    pair.client.drive(pair.time, pair.server.addr);

    // Add the handshake flight back on.
    pair.client.finish_delay();

    pair.drive();

    assert!(pair.client_conn_mut(client_ch).stats().path.lost_packets != 0);
    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == MSG
    );
    let _ = chunks.finalize();
}

#[test]
fn stop_before_finish() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.drive();

    info!("stopping stream");
    const ERROR: VarInt = VarInt(42);
    pair.server_recv(server_ch, s).stop(ERROR).unwrap();
    pair.drive();

    assert_matches!(
        pair.client_send(client_ch, s).finish(),
        Err(FinishError::Stopped(ERROR))
    );
}

#[test]
fn stop_during_finish() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.drive();

    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);
    info!("stopping and finishing stream");
    const ERROR: VarInt = VarInt(42);
    pair.server_recv(server_ch, s).stop(ERROR).unwrap();
    pair.drive_server();
    pair.client_send(client_ch, s).finish().unwrap();
    pair.drive_client();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Stream(StreamEvent::Stopped { id, error_code: ERROR })) if id == s
    );
}

// Ensure we can recover from loss of tail packets when the congestion window is full
#[test]
fn congested_tail_loss() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, _) = pair.connect();

    const TARGET: u64 = 2048;
    assert!(pair.client_conn_mut(client_ch).congestion_window() > TARGET);
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    // Send data without receiving ACKs until the congestion state falls below target
    while pair.client_conn_mut(client_ch).congestion_window() > TARGET {
        let n = pair.client_send(client_ch, s).write(&[42; 1024]).unwrap();
        assert_eq!(n, 1024);
        pair.drive_client();
    }
    assert!(!pair.server.inbound.is_empty());
    pair.server.inbound.clear();
    // Ensure that the congestion state recovers after retransmits occur and are ACKed
    info!("recovering");
    pair.drive();
    assert!(pair.client_conn_mut(client_ch).congestion_window() > TARGET);
    pair.client_send(client_ch, s).write(&[42; 1024]).unwrap();
}

// Send a tail-loss probe when GSO segment_size is less than INITIAL_MTU
#[test]
fn tail_loss_small_segment_size() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    // No datagrams frames received in the handshake.
    let server_stats = pair.server_conn_mut(server_ch).stats();
    assert_eq!(server_stats.frame_rx.datagram, 0);

    const DGRAM_LEN: usize = 1000; // Below INITIAL_MTU after packet overhead.
    const DGRAM_NUM: u64 = 5; // Enough to build a GSO batch.

    info!("Sending an ack-eliciting datagram");
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    // Drop these packets on the server side.
    assert!(!pair.server.inbound.is_empty());
    pair.server.inbound.clear();

    // Doing one step makes the client advance time to the PTO fire time.
    info!("stepping forward to PTO");
    pair.step();

    // Still no datagrams frames received by the server.
    let server_stats = pair.server_conn_mut(server_ch).stats();
    assert_eq!(server_stats.frame_rx.datagram, 0);

    // Now we can send another batch of datagrams, so the PTO can send them instead of
    // sending a ping.  These are small enough that the segment_size is less than the
    // INITIAL_MTU.
    info!("Sending datagram batch");
    for _ in 0..DGRAM_NUM {
        pair.client_datagrams(client_ch)
            .send(vec![0; DGRAM_LEN].into(), false)
            .unwrap();
    }

    // If this succeeds the datagrams are received by the server and the client did not
    // crash.
    pair.drive();

    // Finally the server should have received some datagrams.
    let server_stats = pair.server_conn_mut(server_ch).stats();
    assert_eq!(server_stats.frame_rx.datagram, DGRAM_NUM);
}

// Respect max_datagrams when TLP happens
#[test]
fn tail_loss_respect_max_datagrams() {
    let _guard = subscribe();
    let client_config = {
        let mut c_config = client_config();
        let mut t_config = TransportConfig::default();
        //Disabling GSO, so only a single segment should be sent per iops
        t_config.enable_segmentation_offload(false);
        c_config.transport_config(t_config.into());
        c_config
    };
    let mut pair = Pair::default();
    let (client_ch, _) = pair.connect_with(client_config);

    const DGRAM_LEN: usize = 1000; // High enough so GSO batch could be built
    const DGRAM_NUM: u64 = 5; // Enough to build a GSO batch.

    info!("Sending an ack-eliciting datagram");
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    // Drop these packets on the server side.
    assert!(!pair.server.inbound.is_empty());
    pair.server.inbound.clear();

    // Doing one step makes the client advance time to the PTO fire time.
    info!("stepping forward to PTO");
    pair.step();

    // start sending datagram batches but the first should be a TLP
    info!("Sending datagram batch");
    for _ in 0..DGRAM_NUM {
        pair.client_datagrams(client_ch)
            .send(vec![0; DGRAM_LEN].into(), false)
            .unwrap();
    }

    pair.drive();

    // Finally checking the number of sent udp datagrams match the number of iops
    let client_stats = pair.client_conn_mut(client_ch).stats();
    assert_eq!(client_stats.udp_tx.ios, client_stats.udp_tx.datagrams);
}

#[test]
fn datagram_send_recv() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
    assert_matches!(pair.client_datagrams(client_ch).max_size(), Some(x) if x > 0);

    const DATA: &[u8] = b"whee";
    pair.client_datagrams(client_ch)
        .send(DATA.into(), true)
        .unwrap();
    pair.drive();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::DatagramReceived)
    );
    assert_eq!(pair.server_datagrams(server_ch).recv().unwrap(), DATA);
    assert_matches!(pair.server_datagrams(server_ch).recv(), None);
}

#[test]
fn datagram_recv_buffer_overflow() {
    let _guard = subscribe();
    const PAYLOAD_WINDOW: usize = 100;
    const METADATA_WINDOW: usize = 2 * size_of::<Datagram>();
    const WINDOW: usize = PAYLOAD_WINDOW + METADATA_WINDOW;
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            // Account for exactly two datagrams of metadata space
            datagram_receive_buffer_size: Some(WINDOW),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
    assert_eq!(
        pair.client_conn_mut(client_ch).datagrams().max_size(),
        Some(WINDOW - Datagram::SIZE_BOUND)
    );

    const DATA1: &[u8] = &[0xAB; (PAYLOAD_WINDOW / 3) + 1];
    const DATA2: &[u8] = &[0xBC; (PAYLOAD_WINDOW / 3) + 1];
    const DATA3: &[u8] = &[0xCD; (PAYLOAD_WINDOW / 3) + 1];
    pair.client_datagrams(client_ch)
        .send(DATA1.into(), true)
        .unwrap();
    pair.client_datagrams(client_ch)
        .send(DATA2.into(), true)
        .unwrap();
    pair.client_datagrams(client_ch)
        .send(DATA3.into(), true)
        .unwrap();
    pair.drive();
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::DatagramReceived)
    );
    assert_eq!(pair.server_datagrams(server_ch).recv().unwrap(), DATA2);
    assert_eq!(pair.server_datagrams(server_ch).recv().unwrap(), DATA3);
    assert_matches!(pair.server_datagrams(server_ch).recv(), None);

    pair.client_datagrams(client_ch)
        .send(DATA1.into(), true)
        .unwrap();
    pair.drive();
    assert_eq!(pair.server_datagrams(server_ch).recv().unwrap(), DATA1);
    assert_matches!(pair.server_datagrams(server_ch).recv(), None);
}

#[test]
fn datagram_send_buffer_overflow() {
    let _guard = subscribe();
    const PAYLOAD_WINDOW: usize = 100;
    const METADATA_WINDOW: usize = 2 * size_of::<Datagram>();
    const WINDOW: usize = PAYLOAD_WINDOW + METADATA_WINDOW;
    let client_config = {
        let mut config = client_config();
        let mut transport = TransportConfig::default();
        transport.datagram_send_buffer_size(WINDOW);
        config.transport_config(transport.into());
        config
    };
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect_with(client_config);
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);

    // Keep the send buffer full so most sends evict the oldest queued datagram;
    // `payload_bytes` bookkeeping must survive sustained eviction
    const LEN: usize = (PAYLOAD_WINDOW / 3) + 1;
    for i in 0..10u8 {
        pair.client_datagrams(client_ch)
            .send(vec![i; LEN].into(), true)
            .unwrap();
    }
    pair.drive();

    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::DatagramReceived)
    );
    // The window holds two datagrams, including their metadata.
    for i in 8..10u8 {
        assert_eq!(
            pair.server_datagrams(server_ch).recv().unwrap(),
            vec![i; LEN]
        );
    }
    assert_matches!(pair.server_datagrams(server_ch).recv(), None);
}

#[test]
fn datagram_send_buffer_space_preserves_queued_datagrams() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let mut client_config = client_config();
    let mut transport_config = TransportConfig::default();
    transport_config.datagram_send_buffer_size(100 + 3 * size_of::<Datagram>());
    client_config.transport_config(transport_config.into());
    let (client_ch, server_ch) = pair.connect_with(client_config);

    let first = Bytes::from_static(&[1; 7]);
    let second = Bytes::from_static(&[2; 2]);
    for data in [&first, &second] {
        pair.client_datagrams(client_ch)
            .send(data.clone(), true)
            .unwrap();
    }
    let available = pair.client_datagrams(client_ch).send_buffer_space();
    assert!(available > 0);
    let third = Bytes::from(vec![3; available]);
    pair.client_datagrams(client_ch)
        .send(third.clone(), true)
        .unwrap();
    pair.drive();

    for data in [first, second, third] {
        assert_eq!(pair.server_datagrams(server_ch).recv(), Some(data));
    }
    assert_matches!(pair.server_datagrams(server_ch).recv(), None);
}

#[test]
fn datagram_larger_than_send_buffer_is_too_large() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let mut client_config = client_config();
    let mut transport_config = TransportConfig::default();
    transport_config.datagram_send_buffer_size(1 + size_of::<Datagram>());
    client_config.transport_config(transport_config.into());
    let (client_ch, _) = pair.connect_with(client_config);

    assert_matches!(
        pair.client_datagrams(client_ch)
            .send(Bytes::from_static(&[0; 2]), true),
        Err(SendDatagramError::TooLarge)
    );
    assert_matches!(
        pair.client_datagrams(client_ch)
            .send(Bytes::from_static(&[0; 2]), false),
        Err(SendDatagramError::TooLarge)
    );
}

#[test]
fn datagram_send_buffer_metadata_boundaries() {
    let _guard = subscribe();
    for window in [
        0,
        size_of::<Datagram>() - 1,
        size_of::<Datagram>(),
        size_of::<Datagram>() + 1,
    ] {
        for drop in [true, false] {
            let mut pair = Pair::default();
            let mut client_config = client_config();
            let mut transport_config = TransportConfig::default();
            transport_config.datagram_send_buffer_size(window);
            client_config.transport_config(transport_config.into());
            let (client_ch, server_ch) = pair.connect_with(client_config);

            let Some(payload_capacity) = window.checked_sub(size_of::<Datagram>()) else {
                assert_matches!(
                    pair.client_datagrams(client_ch).send(Bytes::new(), drop),
                    Err(SendDatagramError::TooLarge)
                );
                continue;
            };

            // An exact fit succeeds, and rejecting a larger datagram preserves the queued one.
            let data = Bytes::from(vec![0xAB; payload_capacity]);
            pair.client_datagrams(client_ch)
                .send(data.clone(), drop)
                .unwrap();
            assert_matches!(
                pair.client_datagrams(client_ch)
                    .send(vec![0; payload_capacity + 1].into(), drop),
                Err(SendDatagramError::TooLarge)
            );
            pair.drive();
            assert_eq!(pair.server_datagrams(server_ch).recv(), Some(data));
            assert_matches!(pair.server_datagrams(server_ch).recv(), None);
        }
    }
}

#[test]
fn datagram_send_buffer_blocks_until_drained() {
    let _guard = subscribe();
    const LEN: usize = 4;
    let mut pair = Pair::default();
    let mut client_config = client_config();
    let mut transport_config = TransportConfig::default();
    transport_config.datagram_send_buffer_size(2 * (LEN + size_of::<Datagram>()));
    client_config.transport_config(transport_config.into());
    let (client_ch, server_ch) = pair.connect_with(client_config);

    for i in 0..2u8 {
        pair.client_datagrams(client_ch)
            .send(vec![i; LEN].into(), false)
            .unwrap();
    }
    let data = Bytes::from_static(&[2; LEN]);
    assert_eq!(
        pair.client_datagrams(client_ch).send(data.clone(), false),
        Err(SendDatagramError::Blocked(data.clone()))
    );
    pair.drive();
    for i in 0..2u8 {
        assert_eq!(
            pair.server_datagrams(server_ch).recv().unwrap(),
            vec![i; LEN]
        );
    }
    assert_matches!(pair.server_datagrams(server_ch).recv(), None);

    pair.client_datagrams(client_ch)
        .send(data.clone(), false)
        .unwrap();
    pair.drive();
    assert_eq!(pair.server_datagrams(server_ch).recv(), Some(data));
    assert_matches!(pair.server_datagrams(server_ch).recv(), None);
}

#[test]
fn datagram_unsupported() {
    let _guard = subscribe();
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            datagram_receive_buffer_size: None,
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);
    assert_matches!(pair.client_datagrams(client_ch).max_size(), None);

    match pair.client_datagrams(client_ch).send(Bytes::new(), true) {
        Err(SendDatagramError::UnsupportedByPeer) => {}
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => panic!("unexpected success"),
    }
}

#[test]
fn large_initial() {
    let _guard = subscribe();
    let server_config =
        ServerConfig::with_crypto(Arc::new(server_crypto_with_alpn(vec![vec![0, 0, 0, 42]])));

    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let client_crypto =
        client_crypto_with_alpn((0..1000u32).map(|x| x.to_be_bytes().to_vec()).collect());
    let cfg = ClientConfig::new(Arc::new(client_crypto));
    let client_ch = pair.begin_connect(cfg);
    pair.drive();
    let server_ch = pair.server.assert_accept();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Connected)
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Connected)
    );
}

#[test]
/// Ensure that we don't yield a finish event before the actual FIN is acked so the peer isn't left
/// hanging
fn finish_acked() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();

    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    info!("client sends data to server");
    pair.drive_client(); // send data to server
    info!("server acknowledges data");
    pair.drive_server(); // process data and send data ack

    // Receive data
    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );
    assert_matches!(pair.server_conn_mut(server_ch).poll(), None);

    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == MSG
    );
    assert_matches!(chunks.next(usize::MAX), Err(ReadError::Blocked));
    let _ = chunks.finalize();

    // Finish before receiving data ack
    pair.client_send(client_ch, s).finish().unwrap();
    // Send FIN, receive data ack
    info!("client receives ACK, sends FIN");
    pair.drive_client();
    // Check for premature finish from data ack
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    // Process FIN ack
    info!("server ACKs FIN");
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Stream(StreamEvent::Finished { id })) if id == s
    );

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(chunks.next(usize::MAX), Ok(None));
    let _ = chunks.finalize();
}

#[test]
/// Ensure that we don't yield a finish event while there's still unacknowledged data
fn finish_retransmit() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();

    const MSG: &[u8] = b"hello";
    pair.client_send(client_ch, s).write(MSG).unwrap();
    pair.drive_client(); // send data to server
    pair.server.inbound.clear(); // Lose it

    // Send FIN
    pair.client_send(client_ch, s).finish().unwrap();
    pair.drive_client();
    // Process FIN
    pair.drive_server();
    // Receive FIN ack, but no data ack
    pair.drive_client();
    // Check for premature finish from FIN ack
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    // Recover
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Stream(StreamEvent::Finished { id })) if id == s
    );

    assert_matches!(
        pair.server_conn_mut(server_ch).poll(),
        Some(Event::Stream(StreamEvent::Opened { dir: Dir::Uni }))
    );

    assert_matches!(pair.server_streams(server_ch).accept(Dir::Uni), Some(stream) if stream == s);

    let mut recv = pair.server_recv(server_ch, s);
    let mut chunks = recv.read(false).unwrap();
    assert_matches!(
        chunks.next(usize::MAX),
        Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == MSG
    );
    assert_matches!(chunks.next(usize::MAX), Ok(None));
    let _ = chunks.finalize();
}

/// Ensures that exchanging data on a client-initiated bidirectional stream works past the initial
/// stream window.
#[test]
fn repeated_request_response() {
    let _guard = subscribe();
    let server = ServerConfig {
        transport: Arc::new(TransportConfig {
            max_concurrent_bidi_streams: 1u32.into(),
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server);
    let (client_ch, server_ch) = pair.connect();
    const REQUEST: &[u8] = b"hello";
    const RESPONSE: &[u8] = b"world";
    for _ in 0..3 {
        let s = pair.client_streams(client_ch).open(Dir::Bi).unwrap();

        pair.client_send(client_ch, s).write(REQUEST).unwrap();
        pair.client_send(client_ch, s).finish().unwrap();

        pair.drive();

        assert_eq!(pair.server_streams(server_ch).accept(Dir::Bi), Some(s));
        let mut recv = pair.server_recv(server_ch, s);
        let mut chunks = recv.read(false).unwrap();
        assert_matches!(
            chunks.next(usize::MAX),
            Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == REQUEST
        );

        assert_matches!(chunks.next(usize::MAX), Ok(None));
        let _ = chunks.finalize();
        pair.server_send(server_ch, s).write(RESPONSE).unwrap();
        pair.server_send(server_ch, s).finish().unwrap();

        pair.drive();

        let mut recv = pair.client_recv(client_ch, s);
        let mut chunks = recv.read(false).unwrap();
        assert_matches!(
            chunks.next(usize::MAX),
            Ok(Some(chunk)) if chunk.offset == 0 && chunk.bytes == RESPONSE
        );
        assert_matches!(chunks.next(usize::MAX), Ok(None));
        let _ = chunks.finalize();
    }
}

/// Ensures that the client sends an anti-deadlock probe after an incomplete server's first flight
#[test]
fn handshake_anti_deadlock_probe() {
    let _guard = subscribe();

    let (cert, key) = big_cert_and_key();
    let server = server_config_with_cert(cert.clone(), key);
    let client = client_config_with_certs(vec![cert]);
    let mut pair = Pair::new(Default::default(), server);

    let client_ch = pair.begin_connect(client);
    // Client sends initial
    pair.drive_client();
    // Server sends first flight, gets blocked on anti-amplification
    pair.drive_server();
    // Client acks...
    pair.drive_client();
    // ...but it's lost, so the server doesn't get anti-amplification credit from it
    pair.server.inbound.clear();
    // Client sends an anti-deadlock probe, and the handshake completes as usual.
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Connected)
    );
}

/// Ensures that the server can respond with 3 initial packets during the handshake
/// before the anti-amplification limit kicks in when MTUs are similar.
#[test]
fn server_can_send_3_inital_packets() {
    let _guard = subscribe();

    let (cert, key) = big_cert_and_key();
    let server = server_config_with_cert(cert.clone(), key);
    let client = client_config_with_certs(vec![cert]);
    let mut pair = Pair::new(Default::default(), server);

    let client_ch = pair.begin_connect(client);
    // Client sends initial
    pair.drive_client();
    // Server sends first flight, gets blocked on anti-amplification
    pair.drive_server();
    // Server should have queued 3 packets at this time
    assert_eq!(pair.client.inbound.len(), 3);

    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::HandshakeDataReady)
    );
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::Connected)
    );
}

/// Generate a big fat certificate that can't fit inside the initial anti-amplification limit
fn big_cert_and_key() -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let cert = rcgen::generate_simple_self_signed(
        Some("localhost".into())
            .into_iter()
            .chain((0..1000).map(|x| format!("foo_{x}")))
            .collect::<Vec<_>>(),
    )
    .unwrap();

    (
        cert.cert.into(),
        PrivateKeyDer::Pkcs8(cert.signing_key.serialize_der().into()),
    )
}

#[test]
fn malformed_token_len() {
    let _guard = subscribe();
    let client_addr = "[::2]:7890".parse().unwrap();
    let mut server = Endpoint::new(
        Default::default(),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    let mut buf = Vec::with_capacity(server.config().get_max_udp_payload_size() as usize);
    server.handle(
        Instant::now(),
        client_addr,
        None,
        None,
        hex!("8900 0000 0101 0000 1b1b 841b 0000 0000 3f00")[..].into(),
        &mut buf,
    );
}

#[test]
fn loss_probe_requests_immediate_ack() {
    let _guard = subscribe();
    let (mut pair, client_config) = pair_with_ack_frequency();
    let (client_ch, _) = pair.connect_with(client_config);
    pair.drive();

    let stats_after_connect = pair.client_conn_mut(client_ch).stats();

    // Lose a ping
    let default_mtu = mem::replace(&mut pair.mtu, 0);
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();
    pair.mtu = default_mtu;

    // Drive the connection further so a loss probe is sent
    pair.drive();

    // Assert that two IMMEDIATE_ACKs were sent (two loss probes)
    let stats_after_recovery = pair.client_conn_mut(client_ch).stats();
    assert_eq!(
        stats_after_recovery.frame_tx.immediate_ack - stats_after_connect.frame_tx.immediate_ack,
        2
    );
}

#[test]
/// This is mostly a sanity check to ensure our testing code is correctly dropping packets above the
/// pmtu
fn connect_too_low_mtu() {
    let _guard = subscribe();
    let mut pair = Pair::default();

    // The maximum payload size is lower than 1200, so no packages will get through!
    pair.mtu = 1000;

    pair.begin_connect(client_config());
    pair.drive();
    pair.server.assert_no_accept();
}

#[test]
fn connect_lost_mtu_probes_do_not_trigger_congestion_control() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    pair.mtu = 1200;

    let (client_ch, server_ch) = pair.connect();
    pair.drive();

    let client_stats = pair.client_conn_mut(client_ch).stats();
    let server_stats = pair.server_conn_mut(server_ch).stats();

    // Sanity check (all MTU probes should have been lost)
    assert_eq!(client_stats.path.sent_plpmtud_probes, 9);
    assert_eq!(client_stats.path.lost_plpmtud_probes, 9);
    assert_eq!(server_stats.path.sent_plpmtud_probes, 9);
    assert_eq!(server_stats.path.lost_plpmtud_probes, 9);

    // No congestion events
    assert_eq!(client_stats.path.congestion_events, 0);
    assert_eq!(server_stats.path.congestion_events, 0);
}

#[test]
fn connect_detects_mtu() {
    let _guard = subscribe();
    let max_udp_payload_and_expected_mtu = &[(1200, 1200), (1400, 1389), (1500, 1452)];

    for &(pair_max_udp, expected_mtu) in max_udp_payload_and_expected_mtu {
        let mut pair = Pair::default();
        pair.mtu = pair_max_udp;
        let (client_ch, server_ch) = pair.connect();
        pair.drive();

        assert_eq!(pair.client_conn_mut(client_ch).path_mtu(), expected_mtu);
        assert_eq!(pair.server_conn_mut(server_ch).path_mtu(), expected_mtu);
    }
}

#[test]
fn migrate_detects_new_mtu_and_respects_original_peer_max_udp_payload_size() {
    let _guard = subscribe();

    let client_max_udp_payload_size: u16 = 1400;

    // Set up a client with a max payload size of 1400 (and use the defaults for the server)
    let server_endpoint_config = EndpointConfig::default();
    let server = Endpoint::new(
        Arc::new(server_endpoint_config),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    let client_endpoint_config = EndpointConfig {
        max_udp_payload_size: VarInt::from(client_max_udp_payload_size),
        ..EndpointConfig::default()
    };
    let client = Endpoint::new(Arc::new(client_endpoint_config), None, true, None);
    let mut pair = Pair::new_from_endpoint(client, server);
    pair.mtu = 1300;

    // Connect
    let (client_ch, server_ch) = pair.connect();
    pair.drive();

    // Sanity check: MTUD ran to completion (the numbers differ because binary search stops when
    // changes are smaller than 20, otherwise both endpoints would converge at the same MTU of 1300)
    assert_eq!(pair.client_conn_mut(client_ch).path_mtu(), 1293);
    assert_eq!(pair.server_conn_mut(server_ch).path_mtu(), 1300);

    // Migrate client to a different port (and simulate a higher path MTU)
    pair.mtu = 1500;
    pair.client.addr = SocketAddr::new(
        Ipv4Addr::new(127, 0, 0, 1).into(),
        CLIENT_PORTS.lock().unwrap().next().unwrap(),
    );
    pair.client_conn_mut(client_ch).ping();
    pair.drive();

    // Sanity check: the server saw that the client address was updated
    assert_eq!(
        pair.server_conn_mut(server_ch).remote_address(),
        pair.client.addr
    );

    // MTU detection has successfully run after migrating
    assert_eq!(
        pair.server_conn_mut(server_ch).path_mtu(),
        client_max_udp_payload_size
    );

    // Sanity check: the client keeps the old MTU, because migration is triggered by incoming
    // packets from a different address
    assert_eq!(pair.client_conn_mut(client_ch).path_mtu(), 1293);
}

#[test]
fn connect_runs_mtud_again_after_600_seconds() {
    let _guard = subscribe();
    let mut server_config = server_config();
    let mut client_config = client_config();

    // Note: we use an infinite idle timeout to ensure we can wait 600 seconds without the
    // connection closing
    Arc::get_mut(&mut server_config.transport)
        .unwrap()
        .max_idle_timeout(None);
    Arc::get_mut(&mut client_config.transport)
        .unwrap()
        .max_idle_timeout(None);

    let mut pair = Pair::new(Default::default(), server_config);
    pair.mtu = 1400;
    let (client_ch, server_ch) = pair.connect_with(client_config);
    pair.drive();

    // Sanity check: the mtu has been discovered
    let client_conn = pair.client_conn_mut(client_ch);
    assert_eq!(client_conn.path_mtu(), 1389);
    assert_eq!(client_conn.stats().path.sent_plpmtud_probes, 5);
    assert_eq!(client_conn.stats().path.lost_plpmtud_probes, 3);
    let server_conn = pair.server_conn_mut(server_ch);
    assert_eq!(server_conn.path_mtu(), 1389);
    assert_eq!(server_conn.stats().path.sent_plpmtud_probes, 5);
    assert_eq!(server_conn.stats().path.lost_plpmtud_probes, 3);

    // Sanity check: the mtu does not change after the fact, even though the link now supports a
    // higher udp payload size
    pair.mtu = 1500;
    pair.drive();
    assert_eq!(pair.client_conn_mut(client_ch).path_mtu(), 1389);
    assert_eq!(pair.server_conn_mut(server_ch).path_mtu(), 1389);

    // The MTU changes after 600 seconds, because now MTUD runs for the second time
    pair.time += Duration::from_secs(600);
    pair.drive();
    assert!(!pair.client_conn_mut(client_ch).is_closed());
    assert!(!pair.server_conn_mut(client_ch).is_closed());
    assert_eq!(pair.client_conn_mut(client_ch).path_mtu(), 1452);
    assert_eq!(pair.server_conn_mut(server_ch).path_mtu(), 1452);
}

#[test]
fn blackhole_after_mtu_change_repairs_itself() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    pair.mtu = 1500;
    let (client_ch, server_ch) = pair.connect();
    pair.drive();

    // Sanity check
    assert_eq!(pair.client_conn_mut(client_ch).path_mtu(), 1452);
    assert_eq!(pair.server_conn_mut(server_ch).path_mtu(), 1452);

    // Back to the base MTU
    pair.mtu = 1200;

    // The payload will be sent in a single packet, because the detected MTU was 1444, but it will
    // be dropped because the link no longer supports that packet size!
    let payload = vec![42; 1300];
    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
    pair.client_send(client_ch, s).write(&payload).unwrap();
    let out_of_bounds = pair.drive_bounded();

    if out_of_bounds {
        panic!("Connections never reached an idle state");
    }

    let recv = pair.server_recv(server_ch, s);
    let buf = stream_chunks(recv);

    // The whole packet arrived in the end
    assert_eq!(buf.len(), 1300);

    // Sanity checks (black hole detected after 3 lost packets)
    let client_stats = pair.client_conn_mut(client_ch).stats();
    assert!(client_stats.path.lost_packets >= 3);
    assert!(client_stats.path.congestion_events >= 3);
    assert_eq!(client_stats.path.black_holes_detected, 1);
}

#[test]
fn mtud_probes_include_immediate_ack() {
    let _guard = subscribe();
    let (mut pair, client_config) = pair_with_ack_frequency();
    let (client_ch, _) = pair.connect_with(client_config);
    pair.drive();

    let stats = pair.client_conn_mut(client_ch).stats();
    assert_eq!(stats.path.sent_plpmtud_probes, 4);

    // Each probe contains a ping and an immediate ack
    assert_eq!(stats.frame_tx.ping, 4);
    assert_eq!(stats.frame_tx.immediate_ack, 4);
}

#[test]
fn packet_splitting_with_default_mtu() {
    let _guard = subscribe();

    // The payload needs to be split in 2 in order to be sent, because it is higher than the max MTU
    let payload = vec![42; 1300];

    let mut pair = Pair::default();
    pair.mtu = 1200;
    let (client_ch, _) = pair.connect();
    pair.drive();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();

    pair.client_send(client_ch, s).write(&payload).unwrap();
    pair.client.drive(pair.time, pair.server.addr);
    assert_eq!(pair.client.outbound.len(), 2);

    pair.drive_client();
    assert_eq!(pair.server.inbound.len(), 2);
}

#[test]
fn packet_splitting_not_necessary_after_higher_mtu_discovered() {
    let _guard = subscribe();
    let payload = vec![42; 1300];

    let mut pair = Pair::default();
    pair.mtu = 1500;

    let (client_ch, _) = pair.connect();
    pair.drive();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();

    pair.client_send(client_ch, s).write(&payload).unwrap();
    pair.client.drive(pair.time, pair.server.addr);
    assert_eq!(pair.client.outbound.len(), 1);

    pair.drive_client();
    assert_eq!(pair.server.inbound.len(), 1);
}

#[test]
fn single_ack_eliciting_packet_triggers_ack_after_delay() {
    let _guard = subscribe();
    let mut pair = Pair::default_with_deterministic_pns();
    let (client_ch, _) = pair.connect_with(client_config_with_deterministic_pns());
    pair.drive();

    let stats_after_connect = pair.client_conn_mut(client_ch).stats();

    let start = pair.time;
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client(); // Send ping
    pair.drive_server(); // Process ping
    pair.drive_client(); // Give the client a chance to process an ack, so our assertion can fail

    // Sanity check: the time hasn't advanced in the meantime)
    assert_eq!(pair.time, start);

    let stats_after_ping = pair.client_conn_mut(client_ch).stats();
    assert_eq!(
        stats_after_ping.frame_tx.ping - stats_after_connect.frame_tx.ping,
        1
    );
    assert_eq!(
        stats_after_ping.frame_rx.acks - stats_after_connect.frame_rx.acks,
        0
    );

    pair.client.capture_inbound_packets = true;
    pair.drive();
    let stats_after_drive = pair.client_conn_mut(client_ch).stats();
    assert_eq!(
        stats_after_drive.frame_rx.acks - stats_after_ping.frame_rx.acks,
        1
    );

    // The time is start + max_ack_delay
    let default_max_ack_delay_ms = TransportParameters::default().max_ack_delay.into_inner();
    assert_eq!(
        pair.time,
        start + Duration::from_millis(default_max_ack_delay_ms)
    );

    // The ACK delay is properly calculated
    assert_eq!(pair.client.captured_packets.len(), 1);
    let mut frames = frame::Iter::new(pair.client.captured_packets.remove(0).into())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(frames.len(), 1);
    if let Frame::Ack(ack) = frames.remove(0) {
        let ack_delay_exp = TransportParameters::default().ack_delay_exponent;
        let delay = ack.delay << ack_delay_exp.into_inner();
        assert_eq!(delay, default_max_ack_delay_ms * 1_000);
    } else {
        panic!("Expected ACK frame");
    }

    // Sanity check: no loss probe was sent, because the delayed ACK was received on time
    assert_eq!(
        stats_after_drive.frame_tx.ping - stats_after_connect.frame_tx.ping,
        1
    );
}

#[test]
fn immediate_ack_triggers_ack() {
    let _guard = subscribe();
    let mut client_config = client_config_with_deterministic_pns();
    Arc::get_mut(&mut client_config.transport)
        .unwrap()
        .ack_frequency_config(Some(AckFrequencyConfig::default()));
    let mut server_config = server_config();
    let mut server_transport = TransportConfig::default();
    server_transport
        .deterministic_packet_numbers(true)
        .ack_frequency_config(Some(AckFrequencyConfig::default()));
    server_config.transport = Arc::new(server_transport);
    let mut pair = Pair::new(Default::default(), server_config);
    let (client_ch, _) = pair.connect_with(client_config);
    pair.drive();

    let acks_after_connect = pair.client_conn_mut(client_ch).stats().frame_rx.acks;

    pair.client_conn_mut(client_ch).immediate_ack();
    pair.drive_client(); // Send immediate ack
    pair.drive_server(); // Process immediate ack
    pair.drive_client(); // Give the client a chance to process the ack

    let acks_after_ping = pair.client_conn_mut(client_ch).stats().frame_rx.acks;

    assert_eq!(acks_after_ping - acks_after_connect, 1);
}

#[test]
fn out_of_order_ack_eliciting_packet_triggers_ack() {
    let _guard = subscribe();
    let mut pair = Pair::default_with_deterministic_pns();
    let (client_ch, server_ch) = pair.connect_with(client_config_with_deterministic_pns());
    pair.drive();

    let default_mtu = pair.mtu;

    let client_stats_after_connect = pair.client_conn_mut(client_ch).stats();
    let server_stats_after_connect = pair.server_conn_mut(server_ch).stats();

    // Send a packet that won't arrive right away (it will be dropped and be re-sent later)
    pair.mtu = 0;
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    // Sanity check (ping sent, no ACK received)
    let client_stats_after_first_ping = pair.client_conn_mut(client_ch).stats();
    assert_eq!(
        client_stats_after_first_ping.frame_tx.ping - client_stats_after_connect.frame_tx.ping,
        1
    );
    assert_eq!(
        client_stats_after_first_ping.frame_rx.acks - client_stats_after_connect.frame_rx.acks,
        0
    );

    // Restore the default MTU and send another ping, which will arrive earlier than the dropped one
    pair.mtu = default_mtu;
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();
    pair.drive_server();
    pair.drive_client();

    // Client sanity check (ping sent, one ACK received)
    let client_stats_after_second_ping = pair.client_conn_mut(client_ch).stats();
    assert_eq!(
        client_stats_after_second_ping.frame_tx.ping - client_stats_after_connect.frame_tx.ping,
        2
    );
    assert_eq!(
        client_stats_after_second_ping.frame_rx.acks - client_stats_after_connect.frame_rx.acks,
        1
    );

    // Server checks (single ping received, ACK sent)
    let server_stats_after_second_ping = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after_second_ping.frame_rx.ping - server_stats_after_connect.frame_rx.ping,
        1
    );
    assert_eq!(
        server_stats_after_second_ping.frame_tx.acks - server_stats_after_connect.frame_tx.acks,
        1
    );
}

#[test]
fn single_ack_eliciting_packet_with_ce_bit_triggers_immediate_ack() {
    let _guard = subscribe();
    let mut pair = Pair::default_with_deterministic_pns();
    let (client_ch, _) = pair.connect_with(client_config_with_deterministic_pns());
    pair.drive();

    let stats_after_connect = pair.client_conn_mut(client_ch).stats();

    let start = pair.time;

    pair.client_conn_mut(client_ch).ping();

    pair.congestion_experienced = true;
    pair.drive_client(); // Send ping
    pair.congestion_experienced = false;

    pair.drive_server(); // Process ping, send ACK in response to congestion
    pair.drive_client(); // Process ACK

    // Sanity check: the time hasn't advanced in the meantime)
    assert_eq!(pair.time, start);

    let stats_after_ping = pair.client_conn_mut(client_ch).stats();
    assert_eq!(
        stats_after_ping.frame_tx.ping - stats_after_connect.frame_tx.ping,
        1
    );
    assert_eq!(
        stats_after_ping.frame_rx.acks - stats_after_connect.frame_rx.acks,
        1
    );
    assert_eq!(
        stats_after_ping.path.congestion_events - stats_after_connect.path.congestion_events,
        1
    );
}

const MIN_ACK_DELAY_ID: &[u8] = &[0xc0, 0x00, 0x00, 0x00, 0xff, 0x04, 0xde, 0x1b];
const MIN_ACK_DELAY_PARAM: &[u8] = &[
    0xc0, 0x00, 0x00, 0x00, 0xff, 0x04, 0xde, 0x1b, 0x02, 0x43, 0xe8,
];

fn contains_bytes(buf: &[u8], window: &[u8]) -> bool {
    buf.windows(window.len()).any(|part| part == window)
}

fn written_transport_parameters(config: &TransportConfig) -> Vec<u8> {
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    let endpoint = EndpointConfig::default();
    let cid_gen = RandomConnectionIdGenerator::new(8);
    let mut rng = StdRng::from_seed([7; 32]);
    let params = TransportParameters::new(
        config,
        &endpoint,
        &cid_gen,
        ConnectionId::new(&[1, 2, 3, 4]),
        None,
        &mut rng,
    );
    let mut buf = Vec::new();
    params.write(&mut buf);
    buf
}

fn pair_with_ack_frequency() -> (Pair, ClientConfig) {
    let mut server_config = server_config();
    Arc::get_mut(&mut server_config.transport)
        .unwrap()
        .ack_frequency_config(Some(AckFrequencyConfig::default()));
    let mut client_config = client_config();
    Arc::get_mut(&mut client_config.transport)
        .unwrap()
        .ack_frequency_config(Some(AckFrequencyConfig::default()));
    (
        Pair::new(Default::default(), server_config),
        client_config,
    )
}

#[test]
fn ack_frequency_draft14_parameter_bytes() {
    let absent = written_transport_parameters(&TransportConfig::default());
    assert!(
        !contains_bytes(&absent, MIN_ACK_DELAY_ID),
        "default parameters announce min_ack_delay"
    );

    let mut config = TransportConfig::default();
    config.ack_frequency_config(Some(AckFrequencyConfig::default()));
    let present = written_transport_parameters(&config);
    assert!(
        contains_bytes(&present, MIN_ACK_DELAY_PARAM),
        "configured parameters lack min_ack_delay"
    );
}

#[test]
fn ack_frequency_draft14_negotiated_pair_sends_the_frame() {
    let _guard = subscribe();
    let (mut pair, client_config) = pair_with_ack_frequency();
    pair.client.capture_outbound = true;
    let (client_ch, server_ch) = pair.connect_with(client_config);

    assert!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .ack_frequency
            >= 1
    );

    let mut saw = false;
    let datagrams = pair.client.captured_outbound.clone();
    for datagram in &datagrams {
        for payload in pair
            .server_conn_mut(server_ch)
            .decode_datagram_payloads(datagram)
        {
            let Ok(frames) = frame::Iter::with_extensions(
                Bytes::copy_from_slice(&payload),
                false,
                true,
            ) else {
                continue;
            };
            for frame in frames {
                let Ok(frame) = frame else {
                    continue;
                };
                if let Frame::AckFrequency(ack_frequency) = &frame {
                    assert_eq!(frame.ty(), crate::frame::FrameType::ACK_FREQUENCY);
                    assert_eq!(ack_frequency.ack_eliciting_threshold, VarInt(1));
                    assert_eq!(ack_frequency.reordering_threshold, VarInt(2));
                    if ack_frequency.sequence == VarInt(0) {
                        saw = true;
                    }
                }
            }
        }
    }
    assert!(saw, "1-RTT ACK_FREQUENCY was not in the client flight");
}

/// RFC 9287 clears the fixed bit on some packets. RFC 9312 puts the spin bit
/// on short headers. Both are visible without removing header protection.
#[test]
fn grease_and_spin_are_visible_on_the_wire() {
    let _guard = subscribe();
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.rng_seed(Some([0x28; 32]));
    let mut pair = Pair::new(Arc::new(endpoint_config), server_config());
    pair.client.capture_outbound = true;
    pair.server.capture_outbound = true;
    let (client_ch, _) = pair.connect();

    let stream = pair
        .client_streams(client_ch)
        .open(Dir::Uni)
        .expect("uni stream");
    pair.client_send(client_ch, stream)
        .write(b"spin")
        .expect("write");
    pair.drive();

    let mut packets = 0u32;
    let mut fixed_clear = 0u32;
    let mut short_spin_set = 0u32;
    let mut short_spin_clear = 0u32;
    for datagram in pair
        .client
        .captured_outbound
        .iter()
        .chain(pair.server.captured_outbound.iter())
    {
        let Some(&first) = datagram.first() else {
            continue;
        };
        packets += 1;
        if first & packet::FIXED_BIT == 0 {
            fixed_clear += 1;
        }
        if first & packet::LONG_HEADER_FORM == 0 {
            if first & packet::SPIN_BIT == 0 {
                short_spin_clear += 1;
            } else {
                short_spin_set += 1;
            }
        }
    }
    assert!(packets > 0, "handshake produced no datagrams");
    assert!(
        fixed_clear > 0,
        "fixed bit stayed set on {packets} datagrams"
    );
    assert!(
        short_spin_set > 0 && short_spin_clear > 0,
        "spin bit did not take both values: set={short_spin_set} clear={short_spin_clear}"
    );
    println!("witness grease: fixed bit clear on {fixed_clear} of {packets} datagrams");
    println!("witness spin: short set {short_spin_set}, short clear {short_spin_clear}");
}

#[test]
fn ack_frequency_draft14_peer_without_the_parameter_gets_no_frame() {
    let _guard = subscribe();
    let mut client_config = client_config();
    Arc::get_mut(&mut client_config.transport)
        .unwrap()
        .ack_frequency_config(Some(AckFrequencyConfig::default()));
    let mut pair = Pair::default();
    let (client_ch, _) = pair.connect_with(client_config);
    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .ack_frequency,
        0
    );
    println!("witness ack frequency: handshake finished, frames sent 0");
}

fn setup_ack_frequency_test(max_ack_delay: Duration) -> (Pair, ConnectionHandle, ConnectionHandle) {
    let mut client_config = client_config_with_deterministic_pns();
    let mut ack_freq_config = AckFrequencyConfig::default();
    ack_freq_config
        .ack_eliciting_threshold(10u32.into())
        .max_ack_delay(Some(max_ack_delay));
    Arc::get_mut(&mut client_config.transport)
        .unwrap()
        .ack_frequency_config(Some(ack_freq_config))
        .mtu_discovery_config(None); // To keep traffic cleaner

    // The server announces min_ack_delay and parses 0xaf. The client's threshold
    // and max_ack_delay stay on the client config above.
    let mut server_config = server_config();
    let mut server_transport = TransportConfig::default();
    server_transport.deterministic_packet_numbers(true);
    server_transport.ack_frequency_config(Some(AckFrequencyConfig::default()));
    server_config.transport = Arc::new(server_transport);

    let mut pair = Pair::new(Default::default(), server_config);
    pair.latency = Duration::from_millis(10); // Need latency to avoid an RTT = 0
    let (client_ch, server_ch) = pair.connect_with(client_config);
    pair.drive();

    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .frame_tx
            .ack_frequency,
        1
    );
    assert_eq!(pair.client_conn_mut(client_ch).stats().frame_tx.ping, 0);
    (pair, client_ch, server_ch)
}

/// Verify that max ACK delay is counted from the first ACK-eliciting packet
#[test]
fn ack_frequency_ack_delayed_from_first_of_flight() {
    let _guard = subscribe();
    let (mut pair, client_ch, server_ch) = setup_ack_frequency_test(Duration::from_millis(30));

    // The client sends the following frames:
    //
    // * 0 ms: ping
    // * 5 ms: ping x2
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    pair.time += Duration::from_millis(5);
    for _ in 0..2 {
        pair.client_conn_mut(client_ch).ping();
        pair.drive_client();
    }

    pair.time += Duration::from_millis(5);
    // Server: receive the first ping and send no ACK
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        1
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        0
    );

    // Server: receive the second and third pings and send no ACK
    pair.time += Duration::from_millis(10);
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        2
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        0
    );

    // Server: Send an ACK after ACK delay expires
    pair.time += Duration::from_millis(20);
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        1
    );
}

#[test]
fn ack_frequency_ack_sent_after_max_ack_delay() {
    let _guard = subscribe();
    let max_ack_delay = Duration::from_millis(30);
    let (mut pair, client_ch, server_ch) = setup_ack_frequency_test(max_ack_delay);

    // Client sends a ping
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    // Server: receive the ping, send no ACK
    pair.time += pair.latency;
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        1
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        0
    );

    // Server: send an ack after max_ack_delay has elapsed
    pair.time += max_ack_delay;
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        0
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        1
    );
}

#[test]
fn ack_frequency_ack_sent_after_packets_above_threshold() {
    let _guard = subscribe();
    let max_ack_delay = Duration::from_millis(30);
    let (mut pair, client_ch, server_ch) = setup_ack_frequency_test(max_ack_delay);

    // The client sends the following frames:
    //
    // * 0 ms: ping
    // * 5 ms: ping (11x)
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    pair.time += Duration::from_millis(5);
    for _ in 0..11 {
        pair.client_conn_mut(client_ch).ping();
        pair.drive_client();
    }

    // Server: receive the first ping, send no ACK
    pair.time += Duration::from_millis(5);
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        1
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        0
    );

    // Server: receive the remaining pings, send ACK
    pair.time += Duration::from_millis(5);
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        11
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        1
    );
}

#[test]
fn ack_frequency_ack_sent_after_reordered_packets_below_threshold() {
    let _guard = subscribe();
    let max_ack_delay = Duration::from_millis(30);
    let (mut pair, client_ch, server_ch) = setup_ack_frequency_test(max_ack_delay);

    // The client sends the following frames:
    //
    // * 0 ms: ping
    // * 5 ms: ping (lost)
    // * 5 ms: ping
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    pair.time += Duration::from_millis(5);

    // Send and lose an ack-eliciting packet
    pair.mtu = 0;
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    // Restore the default MTU and send another ping, which will arrive earlier than the dropped one
    pair.mtu = DEFAULT_MTU;
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    // Server: receive first ping, send no ACK
    pair.time += Duration::from_millis(5);
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        1
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        0
    );

    // Server: receive second ping, send no ACK
    pair.time += Duration::from_millis(5);
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        1
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        0
    );
}

#[test]
fn ack_frequency_ack_sent_after_reordered_packets_above_threshold() {
    let _guard = subscribe();
    let max_ack_delay = Duration::from_millis(30);
    let (mut pair, client_ch, server_ch) = setup_ack_frequency_test(max_ack_delay);

    // Send a ping
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    // Send and lose two ack-eliciting packets
    pair.time += Duration::from_millis(5);
    pair.mtu = 0;
    for _ in 0..2 {
        pair.client_conn_mut(client_ch).ping();
        pair.drive_client();
    }

    // Restore the default MTU and send another ping, which will arrive earlier than the dropped ones
    pair.mtu = DEFAULT_MTU;
    pair.client_conn_mut(client_ch).ping();
    pair.drive_client();

    // Server: receive first ping, send no ACK
    pair.time += Duration::from_millis(5);
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        1
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        0
    );

    // Server: receive remaining ping, send ACK
    pair.time += Duration::from_millis(5);
    let server_stats_before = pair.server_conn_mut(server_ch).stats();
    pair.drive_server();
    let server_stats_after = pair.server_conn_mut(server_ch).stats();
    assert_eq!(
        server_stats_after.frame_rx.ping - server_stats_before.frame_rx.ping,
        1
    );
    assert_eq!(
        server_stats_after.frame_tx.acks - server_stats_before.frame_tx.acks,
        1
    );
}

#[test]
fn ack_frequency_update_max_delay() {
    let _guard = subscribe();
    let (mut pair, client_ch, server_ch) = setup_ack_frequency_test(Duration::from_millis(200));

    // Ack frequency was sent initially
    assert_eq!(
        pair.server_conn_mut(server_ch)
            .stats()
            .frame_rx
            .ack_frequency,
        1
    );

    // Client sends a PING
    info!("first ping");
    pair.client_conn_mut(client_ch).ping();
    pair.drive();

    // No change in ACK frequency
    assert_eq!(
        pair.server_conn_mut(server_ch)
            .stats()
            .frame_rx
            .ack_frequency,
        1
    );

    // RTT jumps, client sends another ping
    info!("delayed ping");
    pair.latency *= 10;
    pair.client_conn_mut(client_ch).ping();
    pair.drive();

    // ACK frequency updated
    assert!(
        pair.server_conn_mut(server_ch)
            .stats()
            .frame_rx
            .ack_frequency
            >= 2
    );
}

fn stream_chunks(mut recv: RecvStream) -> Vec<u8> {
    let mut buf = Vec::new();

    let mut chunks = recv.read(true).unwrap();
    while let Ok(Some(chunk)) = chunks.next(usize::MAX) {
        buf.extend(chunk.bytes);
    }

    let _ = chunks.finalize();

    buf
}

/// Verify that an endpoint which receives but does not send ACK-eliciting data still receives ACKs
/// occasionally. This is not required for conformance, but makes loss detection more responsive and
/// reduces receiver memory use.
#[test]
fn pure_sender_voluntarily_acks() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let receiver_acks_initial = pair.server_conn_mut(server_ch).stats().frame_rx.acks;

    for _ in 0..100 {
        const MSG: &[u8] = b"hello";
        pair.client_datagrams(client_ch)
            .send(Bytes::from_static(MSG), true)
            .unwrap();
        pair.drive();
        assert_eq!(pair.server_datagrams(server_ch).recv().unwrap(), MSG);
    }

    let receiver_acks_final = pair.server_conn_mut(server_ch).stats().frame_rx.acks;
    assert!(receiver_acks_final > receiver_acks_initial);
}

/// Initials rejected under saturation (here via `max_incoming(0)`) are dropped without
/// sending a response: the client times out rather than receiving a CONNECTION_REFUSED.
#[test]
fn silently_drop_rejected_initials() {
    let _guard = subscribe();
    let mut server_config = server_config();
    server_config.max_incoming(0);
    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);

    let client_ch = pair.begin_connect(client_config());
    pair.drive();
    pair.server.assert_no_accept();
    // `drive()` stops once the client's only remaining timer is its idle timeout; advance
    // past it so the unanswered attempt gives up.
    pair.time += Duration::from_secs(60);
    pair.drive();
    assert_matches!(
        pair.client_conn_mut(client_ch).poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::TimedOut,
        })
    );
}

#[test]
fn reject_manually() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    pair.server.handle_incoming = Box::new(|_| IncomingConnectionBehavior::Reject);

    // The server should now reject incoming connections.
    let client_ch = pair.begin_connect(client_config());
    pair.drive();
    pair.server.assert_no_accept();
    let client = pair.client.connections.get_mut(&client_ch).unwrap();
    assert!(client.is_closed());
    assert!(matches!(
        client.poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::ConnectionClosed(close)
        }) if close.error_code == TransportErrorCode::CONNECTION_REFUSED
    ));
}

#[test]
fn validate_then_reject_manually() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    pair.server.handle_incoming = Box::new({
        let mut i = 0;
        move |incoming| {
            if incoming.remote_address_validated() {
                assert_eq!(i, 1);
                i += 1;
                IncomingConnectionBehavior::Reject
            } else {
                assert_eq!(i, 0);
                i += 1;
                IncomingConnectionBehavior::Retry
            }
        }
    });

    // The server should now retry and reject incoming connections.
    let client_ch = pair.begin_connect(client_config());
    pair.drive();
    pair.server.assert_no_accept();
    let client = pair.client.connections.get_mut(&client_ch).unwrap();
    assert!(client.is_closed());
    assert!(matches!(
        client.poll(),
        Some(Event::ConnectionLost {
            reason: ConnectionError::ConnectionClosed(close)
        }) if close.error_code == TransportErrorCode::CONNECTION_REFUSED
    ));
    pair.drive();
    assert_matches!(pair.client_conn_mut(client_ch).poll(), None);
    assert_eq!(pair.client.known_connections(), 0);
    assert_eq!(pair.client.known_cids(), 0);
    assert_eq!(pair.server.known_connections(), 0);
    assert_eq!(pair.server.known_cids(), 0);
}

#[test]
fn endpoint_and_connection_impl_send_sync() {
    const fn is_send_sync<T: Send + Sync>() {}
    is_send_sync::<Endpoint>();
    is_send_sync::<Connection>();
}

#[test]
fn stream_gso() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, _) = pair.connect();

    let s = pair.client_streams(client_ch).open(Dir::Uni).unwrap();

    let initial_ios = pair.client_conn_mut(client_ch).stats().udp_tx.ios;

    // Send 20KiB of stream data, which comfortably fits inside two `tests::util::MAX_DATAGRAMS`
    // datagram batches
    info!("sending");
    for _ in 0..20 {
        pair.client_send(client_ch, s).write(&[0; 1024]).unwrap();
    }
    pair.client_send(client_ch, s).finish().unwrap();
    pair.drive();
    let final_ios = pair.client_conn_mut(client_ch).stats().udp_tx.ios;
    assert_eq!(final_ios - initial_ios, 2);
}

#[test]
fn datagram_gso() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    // Sending ack-eliciting packet from server let client send ACK, which prevents
    // sending bundled ACK for a while.
    pair.server_datagrams(server_ch)
        .send(Bytes::new(), false)
        .unwrap();
    pair.drive();

    let initial_ios = pair.client_conn_mut(client_ch).stats().udp_tx.ios;
    let initial_bytes = pair.client_conn_mut(client_ch).stats().udp_tx.bytes;

    // Send 10 datagrams above half the MTU, which fits inside a `tests::util::MAX_DATAGRAMS`
    // datagram batch
    info!("sending");
    const DATAGRAM_LEN: usize = 1024;
    const DATAGRAMS: usize = 10;
    for _ in 0..DATAGRAMS {
        pair.client_datagrams(client_ch)
            .send(Bytes::from_static(&[0; DATAGRAM_LEN]), false)
            .unwrap();
    }
    pair.drive();
    let final_ios = pair.client_conn_mut(client_ch).stats().udp_tx.ios;
    let final_bytes = pair.client_conn_mut(client_ch).stats().udp_tx.bytes;
    assert_eq!(final_ios - initial_ios, 1);
    // Expected overhead: flags + CID + PN + tag + frame type + frame length = 1 + 8 + 1 + 16 + 1 + 2 = 29
    assert_eq!(
        final_bytes - initial_bytes,
        ((29 + DATAGRAM_LEN) * DATAGRAMS) as u64
    );
}

#[test]
fn gso_truncation() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    let initial_ios = pair.client_conn_mut(client_ch).stats().udp_tx.ios;

    // Send three application datagrams such that each is large to be combined with another in a
    // single MTU, and the second datagram would require an unreasonably large amount of padding to
    // produce a QUIC packet of the same length as the first.
    info!("sending");
    const SIZES: [usize; 3] = [1024, 768, 768];
    for len in SIZES {
        pair.client_datagrams(client_ch)
            .send(vec![0; len].into(), false)
            .unwrap();
    }
    pair.drive();
    let final_ios = pair.client_conn_mut(client_ch).stats().udp_tx.ios;
    assert_eq!(final_ios - initial_ios, 2);
    for len in SIZES {
        assert_eq!(
            pair.server_datagrams(server_ch)
                .recv()
                .expect("datagram lost")
                .len(),
            len
        );
    }
}

#[test]
fn pad_initial_to_min_mtu() {
    let _guard = subscribe();
    for min_mtu in [INITIAL_MTU, 1280, 1333] {
        let mut transport = TransportConfig::default();
        transport
            .initial_mtu(1452)
            .min_mtu(min_mtu)
            .mtu_discovery_config(None);
        let mut config = client_config();
        config.transport_config(Arc::new(transport));
        let mut pair = Pair::default();
        let client_ch = pair.begin_connect(config);
        let expected_size = usize::from(min_mtu);

        // Check the first Initial and two PTO retransmissions after dropping it.
        for attempt in 0..3 {
            pair.client.drive(pair.time, pair.server.addr);
            assert!(!pair.client.outbound.is_empty());
            for (transmit, data) in &pair.client.outbound {
                assert_eq!(transmit.size, expected_size);
                assert_eq!(data.len(), expected_size);
            }
            if attempt < 2 {
                pair.client.outbound.clear();
                pair.time = pair.client.next_wakeup().unwrap();
            }
        }

        pair.drive();
        let server_ch = pair.server.assert_accept();
        pair.finish_connect(client_ch, server_ch);
    }
}

#[test]
fn min_mtu_does_not_pad_application_data() {
    let _guard = subscribe();
    const MTU: u16 = 1333;
    let mut transport = TransportConfig::default();
    transport.min_mtu(MTU).mtu_discovery_config(None);
    let mut config = client_config();
    config.transport_config(Arc::new(transport));
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect_with(config);

    let message = Bytes::from_static(b"hello");
    pair.client_datagrams(client_ch)
        .send(message.clone(), false)
        .unwrap();
    pair.client.drive(pair.time, pair.server.addr);
    assert_eq!(pair.client.outbound.len(), 1);
    assert!(pair.client.outbound[0].0.size < usize::from(MTU));
    assert!(pair.client.outbound[0].1.len() < usize::from(MTU));
    pair.drive();
    assert_eq!(pair.server_datagrams(server_ch).recv().unwrap(), message);
}

#[test]
fn min_mtu_does_not_pad_zero_rtt_batch_tail() {
    let _guard = subscribe();
    const MTU: u16 = 1333;
    for pad_to_mtu in [false, true] {
        let mut transport = TransportConfig::default();
        transport
            // Allow the Initial and 0-RTT data to be sent in one GSO batch without pacing delays.
            .initial_rtt(Duration::from_millis(10))
            .min_mtu(MTU)
            .mtu_discovery_config(None)
            .pad_to_mtu(pad_to_mtu);
        let mut config = client_config();
        config.transport_config(Arc::new(transport));
        let mut pair = Pair::default();

        // Establish a session to resume with 0-RTT.
        let (client_ch, _) = pair.connect_with(config.clone());
        let now = pair.time;
        pair.client_conn_mut(client_ch)
            .close(now, VarInt(0), Bytes::new());
        pair.drive();

        let client_ch = pair.begin_connect(config);
        assert!(pair.client_conn_mut(client_ch).has_0rtt());
        let stream = pair.client_streams(client_ch).open(Dir::Uni).unwrap();
        let data = vec![42; 3_000];
        assert_eq!(
            pair.client_send(client_ch, stream).write(&data),
            Ok(data.len())
        );
        pair.client_send(client_ch, stream).finish().unwrap();
        pair.client.drive(pair.time, pair.server.addr);

        // The first datagram contains the Initial; the last contains only 0-RTT data.
        assert_eq!(pair.client_conn_mut(client_ch).stats().udp_tx.ios, 1);
        assert!(pair.client.outbound.len() > 1);
        assert_eq!(
            pair.client.outbound.front().unwrap().0.size,
            usize::from(MTU)
        );
        let (transmit, buffer) = pair.client.outbound.back().unwrap();
        assert_eq!(transmit.size, buffer.len());
        if pad_to_mtu {
            assert_eq!(transmit.size, usize::from(MTU));
        } else {
            assert!(transmit.size < usize::from(MTU));
        }

        pair.drive();
        assert!(pair.client_conn_mut(client_ch).accepted_0rtt());
        let server_ch = pair.server.assert_accept();
        let mut recv = pair.server_recv(server_ch, stream);
        let mut chunks = recv.read(true).unwrap();
        let mut received = Vec::new();
        while let Some(chunk) = chunks.next(usize::MAX).unwrap() {
            received.extend_from_slice(&chunk.bytes);
        }
        let _ = chunks.finalize();
        assert_eq!(received, data);
    }
}

#[test]
fn min_mtu_limits_application_loss_probes() {
    let _guard = subscribe();
    const MIN_MTU: u16 = 1280;
    const MTU: u16 = 1452;
    let mut transport = TransportConfig::default();
    transport
        .initial_mtu(MTU)
        .min_mtu(MIN_MTU)
        .mtu_discovery_config(None)
        .pad_to_mtu(true);
    let mut config = client_config();
    config.transport_config(Arc::new(transport));
    let mut pair = Pair::default();
    let (client_ch, _) = pair.connect_with(config);

    pair.client_conn_mut(client_ch).ping();
    pair.client.drive(pair.time, pair.server.addr);
    assert_eq!(pair.client.outbound.len(), 1);
    assert_eq!(pair.client.outbound[0].0.size, usize::from(MTU));
    pair.client.outbound.clear();

    // Fill the loss probe with stream data to check the configured minimum MTU is the limit.
    pair.time = pair.client.next_wakeup().unwrap();
    let now = pair.time;
    let client = pair.client_conn_mut(client_ch);
    client.handle_timeout(now);
    let stream = client.streams().open(Dir::Uni).unwrap();
    client.send_stream(stream).write(&[42; 3000]).unwrap();
    let mut buf = Vec::new();
    let transmit = client.poll_transmit(now, 1, &mut buf).unwrap();
    assert_eq!(transmit.size, usize::from(MIN_MTU));
    assert_eq!(buf.len(), usize::from(MIN_MTU));
    pair.drive();
}

#[test]
fn pad_server_initial_to_min_mtu() {
    let _guard = subscribe();
    const MIN_MTU: u16 = 1333;
    let mut transport = TransportConfig::default();
    transport
        .initial_mtu(1452)
        .min_mtu(MIN_MTU)
        .mtu_discovery_config(None);
    let mut config = server_config();
    config.transport_config(Arc::new(transport));
    let mut pair = Pair::new(Default::default(), config);
    let client_ch = pair.begin_connect(client_config());
    pair.drive_client();
    pair.server.drive(pair.time, pair.client.addr);
    let (transmit, data) = pair.server.outbound.front().unwrap();
    assert_eq!(transmit.size, usize::from(MIN_MTU));
    assert_eq!(data.len(), usize::from(MIN_MTU));

    pair.drive();
    let server_ch = pair.server.assert_accept();
    pair.finish_connect(client_ch, server_ch);
}

#[test]
fn min_mtu_respects_peer_max_udp_payload_size() {
    let _guard = subscribe();
    const PEER_MAX: u16 = 1280;
    let mut transport = TransportConfig::default();
    transport.min_mtu(1452).mtu_discovery_config(None);
    let mut config = server_config();
    config.transport_config(Arc::new(transport));
    let server = Endpoint::new(Default::default(), Some(Arc::new(config)), true, None);
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.max_udp_payload_size(PEER_MAX).unwrap();
    let client = Endpoint::new(Arc::new(endpoint_config), None, true, None);
    let mut pair = Pair::new_from_endpoint(client, server);
    let client_ch = pair.begin_connect(client_config());
    pair.drive_client();
    pair.server.drive(pair.time, pair.client.addr);
    let (transmit, data) = pair.server.outbound.front().unwrap();
    assert_eq!(transmit.size, usize::from(PEER_MAX));
    assert_eq!(data.len(), usize::from(PEER_MAX));

    pair.drive();
    let server_ch = pair.server.assert_accept();
    pair.finish_connect(client_ch, server_ch);
}

/// Verify that UDP datagrams are padded to MTU if specified in the transport config.
#[test]
fn pad_to_mtu() {
    let _guard = subscribe();
    const MTU: u16 = 1333;
    let client_config = {
        let mut c_config = client_config();
        let t_config = TransportConfig {
            initial_mtu: MTU,
            mtu_discovery_config: None,
            pad_to_mtu: true,
            ..TransportConfig::default()
        };
        c_config.transport_config(t_config.into());
        c_config
    };
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect_with(client_config);

    let initial_ios = pair.client_conn_mut(client_ch).stats().udp_tx.ios;
    pair.server.capture_inbound_packets = true;

    info!("sending");
    // Send two datagrams significantly smaller than MTU, but large enough to require two UDP datagrams.
    const LEN_1: usize = 800;
    const LEN_2: usize = 600;
    pair.client_datagrams(client_ch)
        .send(vec![0; LEN_1].into(), false)
        .unwrap();
    pair.client_datagrams(client_ch)
        .send(vec![0; LEN_2].into(), false)
        .unwrap();
    pair.client.drive(pair.time, pair.server.addr);

    // Check padding
    assert_eq!(pair.client.outbound.len(), 2);
    assert_eq!(pair.client.outbound[0].0.size, usize::from(MTU));
    assert_eq!(pair.client.outbound[0].1.len(), usize::from(MTU));
    assert_eq!(pair.client.outbound[1].0.size, usize::from(MTU));
    assert_eq!(pair.client.outbound[1].1.len(), usize::from(MTU));
    pair.drive_client();
    assert_eq!(pair.server.inbound.len(), 2);
    assert_eq!(pair.server.inbound[0].2.len(), usize::from(MTU));
    assert_eq!(pair.server.inbound[1].2.len(), usize::from(MTU));
    pair.drive();

    // Check that both datagrams ended up in the same GSO batch
    let final_ios = pair.client_conn_mut(client_ch).stats().udp_tx.ios;
    assert_eq!(final_ios - initial_ios, 1);

    assert_eq!(
        pair.server_datagrams(server_ch)
            .recv()
            .expect("datagram lost")
            .len(),
        LEN_1
    );
    assert_eq!(
        pair.server_datagrams(server_ch)
            .recv()
            .expect("datagram lost")
            .len(),
        LEN_2
    );
}

/// Verify that a large application datagram is sent successfully when an ACK frame too large to fit
/// alongside it is also queued, in exactly 2 UDP datagrams.
#[test]
fn large_datagram_with_acks() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, server_ch) = pair.connect();

    // Force the client to generate a large ACK frame by dropping several packets
    for _ in 0..10 {
        pair.server_conn_mut(server_ch).ping();
        pair.drive_server();
        pair.client.inbound.pop_back();
        pair.server_conn_mut(server_ch).ping();
        pair.drive_server();
    }

    let max_size = pair.client_datagrams(client_ch).max_size().unwrap();
    let msg = Bytes::from(vec![0; max_size]);
    pair.client_datagrams(client_ch)
        .send(msg.clone(), true)
        .unwrap();
    let initial_datagrams = pair.client_conn_mut(client_ch).stats().udp_tx.datagrams;
    pair.drive();
    let final_datagrams = pair.client_conn_mut(client_ch).stats().udp_tx.datagrams;
    assert_eq!(pair.server_datagrams(server_ch).recv().unwrap(), msg);
    assert_eq!(final_datagrams - initial_datagrams, 2);
}

/// Verify that an ACK prompted by receipt of many non-ACK-eliciting packets is sent alongside
/// outgoing application datagrams too large to coexist in the same packet with it.
#[test]
fn voluntary_ack_with_large_datagrams() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    let (client_ch, _) = pair.connect();

    // Prompt many large ACKs from the server
    let initial_datagrams = pair.client_conn_mut(client_ch).stats().udp_tx.datagrams;
    // Send enough packets that we're confident some packet numbers will be skipped, ensuring that
    // larger ACKs occur
    const COUNT: usize = 256;
    for _ in 0..COUNT {
        let max_size = pair.client_datagrams(client_ch).max_size().unwrap();
        pair.client_datagrams(client_ch)
            .send(vec![0; max_size].into(), true)
            .unwrap();
        pair.drive();
    }
    let final_datagrams = pair.client_conn_mut(client_ch).stats().udp_tx.datagrams;
    // Failure may indicate `max_size` is too small and ACKs are reliably being packed into the same
    // datagram, which is reasonable behavior but makes this test ineffective.
    assert_ne!(
        final_datagrams - initial_datagrams,
        COUNT as u64,
        "client should have sent some ACK-only packets"
    );
}

#[test]
fn path_changes_unblock_oversized_datagrams() {
    let _guard = subscribe();
    for migrate in [false, true] {
        let mut pair = Pair::default();
        let (client_ch, server_ch) = pair.connect();
        pair.drive();
        let old_max = pair.server_datagrams(server_ch).max_size().unwrap();
        assert!(old_max > 1200);
        let empty_space = pair.server_datagrams(server_ch).send_buffer_space();
        let data = Bytes::from(vec![42; old_max]);
        loop {
            match pair.server_datagrams(server_ch).send(data.clone(), false) {
                Ok(()) => {}
                Err(SendDatagramError::Blocked(_)) => break,
                Err(error) => panic!("unexpected send error: {error}"),
            }
        }
        while pair.server_conn_mut(server_ch).poll().is_some() {}

        pair.mtu = 1200;
        if migrate {
            pair.client
                .addr
                .set_port(CLIENT_PORTS.lock().unwrap().next().unwrap());
            pair.client_conn_mut(client_ch).ping();
            pair.drive_client();
            // Process migration without transmitting, so sends cannot free the buffer first.
            let mut buf = Vec::new();
            while let Some((received, ecn, packet)) = pair.server.inbound.pop_front() {
                let Some(DatagramEvent::ConnectionEvent(ch, event)) =
                    pair.server
                        .handle(received, pair.client.addr, None, ecn, packet, &mut buf)
                else {
                    panic!("expected a connection event");
                };
                assert_eq!(ch, server_ch);
                pair.server_conn_mut(ch).handle_event(event);
            }
            assert_eq!(
                pair.server_conn_mut(server_ch).remote_address(),
                pair.client.addr
            );
        } else {
            let now = pair.time;
            pair.server_conn_mut(server_ch).path_changed(now);
        }

        assert!(pair.server_datagrams(server_ch).max_size().unwrap() < old_max);
        assert_eq!(
            pair.server_datagrams(server_ch).send_buffer_space(),
            empty_space
        );
        assert!(
            iter::from_fn(|| pair.server_conn_mut(server_ch).poll())
                .any(|event| matches!(event, Event::DatagramsUnblocked))
        );

        let small = Bytes::from_static(b"small");
        pair.server_datagrams(server_ch)
            .send(small.clone(), false)
            .unwrap();
        pair.drive();
        assert_eq!(pair.client_datagrams(client_ch).recv(), Some(small));
        assert_eq!(pair.client_datagrams(client_ch).recv(), None);
    }
}

/// Verify that dropping oversized datagrams will trigger a DatagramsUnblocked event.
#[test]
fn oversized_datagrams_trigger_unblock() {
    let _guard = subscribe();
    let mut pair = Pair::default();
    // Start the connection with a large MTU.
    const INITIAL_MTU: usize = 1300;
    pair.mtu = INITIAL_MTU;

    let mut client_config = client_config();
    let mut transport_config = TransportConfig::default();
    let send_buffer_size = transport_config.datagram_send_buffer_size;
    transport_config.initial_mtu(INITIAL_MTU as u16);
    client_config.transport_config(transport_config.into());

    let (client_ch, _) = pair.connect_with(client_config);

    // Send datagrams until the send buffer is full.
    let max_size = pair.client_datagrams(client_ch).max_size().unwrap();
    let data = vec![0; max_size];
    loop {
        match pair
            .client_datagrams(client_ch)
            .send(data.clone().into(), false)
        {
            Ok(_) => {}
            Err(SendDatagramError::Blocked(_)) => {
                break;
            }
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    // Set the MTU to a smaller value so the queued datagrams cannot be sent.
    pair.mtu = 1200;

    // Drive the pair until black hole detection kicks in and the path MTU is adjusted.
    while pair.step() {
        let err = loop {
            if let Err(e) = pair
                .client_datagrams(client_ch)
                .send(data.clone().into(), false)
            {
                break e;
            }
        };
        match err {
            SendDatagramError::Blocked(_) => {
                // continue with the next step but drain the DatagramsUnblocked events
                // emitted datagrams were sent out.
                while let Some(event) = pair.client_conn_mut(client_ch).poll() {
                    tracing::info!("ignoring connection event: {event:?}");
                }
            }
            SendDatagramError::TooLarge => {
                // mtu adjusted, break the loop
                break;
            }
            _ => panic!("unexpected error: {err}"),
        }
    }

    assert_eq!(
        pair.client_conn_mut(client_ch)
            .stats()
            .path
            .black_holes_detected,
        1,
        "expected a black hole to have been detected",
    );

    assert_eq!(
        pair.client_datagrams(client_ch).send_buffer_space(),
        send_buffer_size - size_of::<Datagram>(),
        "expected the send buffer to be empty after too large datagrams were dropped",
    );
    match pair.client_conn_mut(client_ch).poll() {
        Some(Event::DatagramsUnblocked) => {}
        _ => panic!("expected DatagramsUnblocked event"),
    }
}

#[test]
fn ack_bundled_with_datagrams() {
    let _guard = subscribe();
    let mut pair = Pair::default_with_deterministic_pns();
    let (client_ch, server_ch) = pair.connect_with(client_config_with_deterministic_pns());

    // Send packet from client and then send from server. the packet from server should include ACKs
    pair.client_datagrams(client_ch)
        .send(vec![0; 1].into(), false)
        .unwrap();
    pair.drive_client();
    pair.drive_server();

    let server_tx_acks_before_datagram = pair.server_conn_mut(server_ch).stats().frame_tx.acks;
    let server_tx_packets_before_datagram =
        pair.server_conn_mut(server_ch).stats().udp_tx.datagrams;

    pair.server_datagrams(server_ch)
        .send(vec![0; 1].into(), false)
        .unwrap();
    pair.drive_server();

    let server_tx_acks_after_datagram = pair.server_conn_mut(server_ch).stats().frame_tx.acks;

    assert_eq!(
        server_tx_acks_before_datagram + 1,
        server_tx_acks_after_datagram,
        "server should have sent ACK frame along with DATAGRAM frame"
    );
    assert_eq!(
        server_tx_packets_before_datagram + 1,
        pair.server_conn_mut(server_ch).stats().udp_tx.datagrams,
        "server should not have sent two or more QUIC packets"
    );

    pair.drive();

    // No more acks should be sent from server since ACK to the first packet has been sent with the datagram
    assert_eq!(
        server_tx_acks_after_datagram,
        pair.server_conn_mut(server_ch).stats().frame_tx.acks,
        "server should not sent ACK frames"
    );
}

#[test]
fn first_client_initial_uses_version_1_salt() {
    use crate::crypto::rustls::{configured_provider, initial_keys, initial_suite_from_provider};
    use crate::packet::{FixedLengthConnectionIdParser, Header, PartialDecode};
    use rustls::quic::Version;

    let _guard = subscribe();
    let mut endpoint_config = EndpointConfig::default();
    let mut versions = crate::DEFAULT_SUPPORTED_VERSIONS.to_vec();
    versions.push(crate::QUIC_VERSION_2);
    assert!(versions.contains(&crate::QUIC_VERSION_2));
    endpoint_config.supported_versions(versions);
    let mut endpoint = Endpoint::new(Arc::new(endpoint_config), None, false, None);
    let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, 443));
    let now = Instant::now();
    let (_, mut conn) = endpoint
        .connect(now, client_config(), remote, "localhost")
        .expect("connect");
    let mut buf = Vec::new();
    let transmit = conn.poll_transmit(now, 1, &mut buf).expect("initial");
    let datagram = &buf[..transmit.size];
    assert!(datagram[0] & 0x80 != 0, "first flight is a long header");
    assert_eq!(&datagram[1..5], &crate::QUIC_VERSION_1.to_be_bytes());
    assert_ne!(&datagram[1..5], &crate::QUIC_VERSION_2.to_be_bytes());

    let supported = [crate::QUIC_VERSION_1, crate::QUIC_VERSION_2];
    let suite = initial_suite_from_provider(&configured_provider()).expect("aes-128-gcm");
    let (partial, _) = PartialDecode::new(
        BytesMut::from(datagram),
        &FixedLengthConnectionIdParser::new(0),
        &supported,
        true,
    )
    .expect("decode");
    let dcid = *partial.dst_cid();
    let v1 = initial_keys(Version::V1, dcid, Side::Server, &suite);
    let mut packet = partial
        .finish(Some(&*v1.header.remote))
        .expect("v1 header protection");
    let pn = match &packet.header {
        Header::Initial(header) => {
            assert_eq!(header.version, crate::QUIC_VERSION_1);
            header.number.expand(0)
        }
        _ => panic!("first flight is an Initial"),
    };
    v1.packet
        .remote
        .decrypt(pn, &packet.header_data, &mut packet.payload)
        .expect("v1 salt opens the first Initial");

    let (partial, _) = PartialDecode::new(
        BytesMut::from(datagram),
        &FixedLengthConnectionIdParser::new(0),
        &supported,
        true,
    )
    .expect("decode");
    let v2 = initial_keys(Version::V2, dcid, Side::Server, &suite);
    let v2_opens = match partial.finish(Some(&*v2.header.remote)) {
        Ok(mut packet) => {
            let pn = match &packet.header {
                Header::Initial(header) => header.number.expand(0),
                _ => 0,
            };
            v2.packet
                .remote
                .decrypt(pn, &packet.header_data, &mut packet.payload)
                .is_ok()
        }
        Err(_) => false,
    };
    assert!(!v2_opens, "v2 salt must not open the first Initial");
}

fn opened_initial(datagram: &[u8], version: rustls::quic::Version) -> Option<Vec<u8>> {
    use crate::crypto::rustls::{configured_provider, initial_keys, initial_suite_from_provider};
    use crate::packet::{FixedLengthConnectionIdParser, Header, PartialDecode};

    let supported = [crate::QUIC_VERSION_1, crate::QUIC_VERSION_2];
    let suite = initial_suite_from_provider(&configured_provider())?;
    let (partial, _) = PartialDecode::new(
        BytesMut::from(datagram),
        &FixedLengthConnectionIdParser::new(0),
        &supported,
        true,
    )
    .ok()?;
    let dcid = *partial.dst_cid();
    let keys = initial_keys(version, dcid, Side::Server, &suite);
    let mut packet = partial.finish(Some(&*keys.header.remote)).ok()?;
    let pn = match &packet.header {
        Header::Initial(header) => header.number.expand(0),
        _ => return None,
    };
    keys.packet
        .remote
        .decrypt(pn, &packet.header_data, &mut packet.payload)
        .ok()?;
    Some(packet.payload.to_vec())
}

fn first_flight_on(versions: &[u32], client: ClientConfig) -> Vec<u8> {
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.supported_versions(versions.to_vec());
    let mut endpoint = Endpoint::new(Arc::new(endpoint_config), None, false, None);
    let (_, mut conn) = endpoint
        .connect(
            Instant::now(),
            client,
            SocketAddr::from((Ipv4Addr::LOCALHOST, 443)),
            "localhost",
        )
        .expect("connect");
    poll_flight(&mut conn, Instant::now())
}

fn issue_version_2_ticket(config: &Arc<crate::crypto::rustls::QuicClientConfig>) {
    let params = TransportParameters::default();
    let mut client = crate::crypto::ClientConfig::start_session(
        Arc::clone(config),
        crate::QUIC_VERSION_2,
        "localhost",
        &params,
    )
    .expect("client session");
    let mut server = crate::crypto::ServerConfig::start_session(
        server_config().crypto,
        crate::QUIC_VERSION_2,
        &params,
    );
    for _ in 0..12 {
        let mut to_server = Vec::new();
        client.write_handshake(&mut to_server);
        let mut to_client = Vec::new();
        server.write_handshake(&mut to_client);
        if to_server.is_empty() && to_client.is_empty() {
            break;
        }
        if !to_server.is_empty() {
            server
                .read_handshake(&to_server)
                .expect("server reads the client flight");
        }
        if !to_client.is_empty() {
            client
                .read_handshake(&to_client)
                .expect("client reads the server flight");
        }
    }
}

#[test]
fn explicit_v2_start_and_v2_ticket_use_version_2_and_709a50c4_gets_negotiation() {
    let _guard = subscribe();
    let versions = [crate::QUIC_VERSION_1, crate::QUIC_VERSION_2];

    let mut explicit = client_config();
    explicit.version(crate::QUIC_VERSION_2);
    let mut transport = TransportConfig::default();
    transport.send_version_information(true);
    explicit.transport_config(Arc::new(transport));
    let explicit_flight = first_flight_on(&versions, explicit);
    assert_ne!(explicit_flight[0] & 0x80, 0);
    assert_eq!(
        &explicit_flight[1..5],
        &crate::QUIC_VERSION_2.to_be_bytes()
    );
    let payload = opened_initial(&explicit_flight, rustls::quic::Version::V2)
        .expect("version-2 salt opens an explicit version-2 Initial");
    let chosen = [
        0x11, 0x0c, 0x6b, 0x33, 0x43, 0xcf, 0x6b, 0x33, 0x43, 0xcf, 0x00, 0x00, 0x00, 0x01,
    ];
    assert!(
        payload.windows(chosen.len()).any(|window| window == chosen),
        "chosen version of an explicit version-2 start is 0x6b3343cf"
    );
    assert!(opened_initial(&explicit_flight, rustls::quic::Version::V1).is_none());

    let crypto = Arc::new(client_crypto());
    issue_version_2_ticket(&crypto);
    assert_eq!(
        crate::crypto::ClientConfig::ticket_version(crypto.as_ref(), "localhost"),
        Some(crate::QUIC_VERSION_2)
    );
    assert_eq!(
        crate::crypto::ClientConfig::ticket_version(crypto.as_ref(), "localhost"),
        Some(crate::QUIC_VERSION_2)
    );
    let ticket_crypto = Arc::<crate::crypto::rustls::QuicClientConfig>::clone(&crypto);
    let ticket_flight = first_flight_on(&versions, ClientConfig::new(ticket_crypto));
    assert_eq!(&ticket_flight[1..5], &crate::QUIC_VERSION_2.to_be_bytes());
    assert!(opened_initial(&ticket_flight, rustls::quic::Version::V2).is_some());
    assert!(opened_initial(&ticket_flight, rustls::quic::Version::V1).is_none());

    let mut compatible = client_config();
    let mut transport = TransportConfig::default();
    transport.send_version_information(true);
    compatible.transport_config(Arc::new(transport));
    let compatible_flight = first_flight_on(&versions, compatible);
    assert_eq!(
        &compatible_flight[1..5],
        &crate::QUIC_VERSION_1.to_be_bytes()
    );
    assert!(opened_initial(&compatible_flight, rustls::quic::Version::V1).is_some());
    assert!(opened_initial(&compatible_flight, rustls::quic::Version::V2).is_none());

    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.supported_versions(versions.to_vec());
    let mut server = Endpoint::new(
        Arc::new(endpoint_config),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    let packet = padded_unknown_initial(0x709a_50c4);
    let mut buf = Vec::new();
    let event = server.handle(
        Instant::now(),
        FLIGHT_CLIENT,
        None,
        None,
        BytesMut::from(packet.as_slice()),
        &mut buf,
    );
    let Some(DatagramEvent::Response(transmit)) = event else {
        panic!("provisional version gets Version Negotiation");
    };
    let datagram = &buf[..transmit.size];
    assert_eq!(&datagram[1..5], &0u32.to_be_bytes());
    let listed = version_negotiation_versions(datagram);
    assert!(listed.contains(&crate::QUIC_VERSION_1));
    assert!(listed.contains(&crate::QUIC_VERSION_2));
    assert!(!listed.contains(&0x709a_50c4));
    assert!(!crate::DEFAULT_SUPPORTED_VERSIONS.contains(&0x709a_50c4));
}

#[test]
fn negotiate_version_checks_the_first_flight_and_the_long_header() {
    use crate::transport_parameters::VersionInformation;

    let _guard = subscribe();
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.supported_versions(vec![crate::QUIC_VERSION_1, crate::QUIC_VERSION_2]);
    let mut endpoint = Endpoint::new(Arc::new(endpoint_config), None, false, None);
    let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, 443));
    let now = Instant::now();
    let (_, mut conn) = endpoint
        .connect(now, client_config(), remote, "localhost")
        .expect("connect");
    let server = Arc::new(server_config());

    let mismatch = |chosen| {
        let mut params = TransportParameters::default();
        params.version_information = Some(VersionInformation::for_witness(
            chosen,
            &[crate::QUIC_VERSION_1, crate::QUIC_VERSION_2],
        ));
        params
    };

    let server_flight = conn
        .negotiate_version_witness(
            Some(Arc::clone(&server)),
            true,
            &[crate::QUIC_VERSION_1, crate::QUIC_VERSION_2],
            crate::QUIC_VERSION_1,
            crate::QUIC_VERSION_1,
            &mismatch(crate::QUIC_VERSION_2),
        )
        .expect_err("chosen version must match the first flight");
    assert_eq!(server_flight.code, TransportErrorCode::VERSION_NEGOTIATION_ERROR);
    assert_eq!(
        server_flight.reason,
        "client chosen version does not match the first flight"
    );

    let long_header = conn
        .negotiate_version_witness(
            None,
            true,
            &[crate::QUIC_VERSION_1, crate::QUIC_VERSION_2],
            crate::QUIC_VERSION_1,
            crate::QUIC_VERSION_1,
            &mismatch(crate::QUIC_VERSION_2),
        )
        .expect_err("chosen version must match the long header");
    assert_eq!(long_header.code, TransportErrorCode::VERSION_NEGOTIATION_ERROR);
    assert_eq!(
        long_header.reason,
        "server chosen version disagrees with the long header"
    );

    let unannounced = conn
        .negotiate_version_witness(
            None,
            true,
            &[crate::QUIC_VERSION_1],
            crate::QUIC_VERSION_1,
            crate::QUIC_VERSION_2,
            &mismatch(crate::QUIC_VERSION_2),
        )
        .expect_err("version 2 is accepted only when the endpoint announces it");
    assert_eq!(
        unannounced.reason,
        "server chosen version disagrees with the long header"
    );
    conn.negotiate_version_witness(
        None,
        false,
        &[crate::QUIC_VERSION_1, crate::QUIC_VERSION_2],
        crate::QUIC_VERSION_1,
        crate::QUIC_VERSION_2,
        &mismatch(crate::QUIC_VERSION_2),
    )
    .expect_err("version information has to be offered with the announcement");

    conn.negotiate_version_witness(
        None,
        true,
        &[crate::QUIC_VERSION_1, crate::QUIC_VERSION_2],
        crate::QUIC_VERSION_1,
        crate::QUIC_VERSION_2,
        &mismatch(crate::QUIC_VERSION_2),
    )
    .expect("announced version 2 matches the long header");
    conn.negotiate_version_witness(
        None,
        false,
        &[crate::QUIC_VERSION_1],
        crate::QUIC_VERSION_1,
        crate::QUIC_VERSION_1,
        &mismatch(crate::QUIC_VERSION_1),
    )
    .expect("version 1 does not require a version 2 announcement");
}

#[test]
fn client_closes_when_the_server_choice_was_not_sent() {
    use crate::transport_parameters::VersionInformation;

    let _guard = subscribe();
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.supported_versions(vec![crate::QUIC_VERSION_1]);
    let mut endpoint = Endpoint::new(Arc::new(endpoint_config), None, false, None);
    let mut transport = TransportConfig::default();
    transport.send_version_information(true);
    let mut client = client_config();
    client.transport_config(Arc::new(transport));
    let (_, mut conn) = endpoint
        .connect(
            Instant::now(),
            client,
            SocketAddr::from((Ipv4Addr::LOCALHOST, 443)),
            "localhost",
        )
        .expect("connect");
    let mut params = TransportParameters::default();
    params.version_information = Some(VersionInformation::for_witness(
        crate::QUIC_VERSION_2,
        &[crate::QUIC_VERSION_1, crate::QUIC_VERSION_2],
    ));
    let error = conn
        .negotiate_version_witness(
            None,
            true,
            &[crate::QUIC_VERSION_1, crate::QUIC_VERSION_2],
            crate::QUIC_VERSION_1,
            crate::QUIC_VERSION_2,
            &params,
        )
        .expect_err("the sent list was only version 1");
    assert_eq!(error.code, TransportErrorCode::VERSION_NEGOTIATION_ERROR);
    assert_eq!(
        error.reason,
        "server chosen version is absent from the list this client sent"
    );
}

#[test]
fn first_flight_carries_version_information_under_version_1_salt() {
    use crate::crypto::rustls::{configured_provider, initial_keys, initial_suite_from_provider};
    use crate::packet::{FixedLengthConnectionIdParser, Header, PartialDecode};
    use rustls::quic::Version;

    let _guard = subscribe();
    let mut endpoint_config = EndpointConfig::default();
    let mut versions = crate::DEFAULT_SUPPORTED_VERSIONS.to_vec();
    versions.push(crate::QUIC_VERSION_2);
    endpoint_config.supported_versions(versions);
    let mut endpoint = Endpoint::new(Arc::new(endpoint_config), None, false, None);
    let mut transport = TransportConfig::default();
    transport.send_version_information(true);
    let mut client = client_config();
    client.transport_config(Arc::new(transport));
    let (_, mut conn) = endpoint
        .connect(
            Instant::now(),
            client,
            SocketAddr::from((Ipv4Addr::LOCALHOST, 443)),
            "localhost",
        )
        .expect("connect");
    let mut buf = Vec::new();
    let transmit = conn
        .poll_transmit(Instant::now(), 1, &mut buf)
        .expect("initial");
    let datagram = &buf[..transmit.size];
    assert_eq!(&datagram[1..5], &crate::QUIC_VERSION_1.to_be_bytes());

    let supported = [crate::QUIC_VERSION_1, crate::QUIC_VERSION_2];
    let suite = initial_suite_from_provider(&configured_provider()).expect("aes-128-gcm");
    let (partial, _) = PartialDecode::new(
        BytesMut::from(datagram),
        &FixedLengthConnectionIdParser::new(0),
        &supported,
        true,
    )
    .expect("decode");
    let dcid = *partial.dst_cid();
    let v1 = initial_keys(Version::V1, dcid, Side::Server, &suite);
    let mut packet = partial
        .finish(Some(&*v1.header.remote))
        .expect("v1 header protection");
    let pn = match &packet.header {
        Header::Initial(header) => header.number.expand(0),
        _ => panic!("first flight is an Initial"),
    };
    v1.packet
        .remote
        .decrypt(pn, &packet.header_data, &mut packet.payload)
        .expect("v1 salt opens the flight that carries version_information");
    let needle = [
        0x11, 0x0c, 0x00, 0x00, 0x00, 0x01, 0x6b, 0x33, 0x43, 0xcf, 0x00, 0x00, 0x00, 0x01,
    ];
    assert!(
        packet
            .payload
            .windows(needle.len())
            .any(|window| window == needle)
    );

    let (partial, _) = PartialDecode::new(
        BytesMut::from(datagram),
        &FixedLengthConnectionIdParser::new(0),
        &supported,
        true,
    )
    .expect("decode");
    let v2 = initial_keys(Version::V2, dcid, Side::Server, &suite);
    let v2_opens = match partial.finish(Some(&*v2.header.remote)) {
        Ok(mut packet) => {
            let pn = match &packet.header {
                Header::Initial(header) => header.number.expand(0),
                _ => 0,
            };
            v2.packet
                .remote
                .decrypt(pn, &packet.header_data, &mut packet.payload)
                .is_ok()
        }
        Err(_) => false,
    };
    assert!(!v2_opens);
}

#[test]
fn retry_of_another_version_is_ignored_and_the_token_initial_stays_v1() {
    use crate::packet::{FixedLengthConnectionIdParser, Header, ProtectedHeader};
    use std::io::Cursor;

    let _guard = subscribe();
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.supported_versions(vec![crate::QUIC_VERSION_1, crate::QUIC_VERSION_2]);
    let mut endpoint = Endpoint::new(Arc::new(endpoint_config), None, true, None);
    let address = "[::1]:4433".parse().unwrap();
    let now = Instant::now();
    let (_, mut conn) = endpoint
        .connect(now, client_config(), address, "localhost")
        .unwrap();
    assert_eq!(
        conn.versions_for_test(),
        (crate::QUIC_VERSION_1, crate::QUIC_VERSION_1)
    );
    let mut buf = Vec::new();
    let _ = conn.poll_transmit(now, 1, &mut buf).unwrap();
    let mut bytes = BytesMut::new();
    bytes.extend_from_slice(&buf);
    let ProtectedHeader::Initial(initial) = ProtectedHeader::decode(
        &mut Cursor::new(bytes),
        &FixedLengthConnectionIdParser::new(0),
        &[crate::QUIC_VERSION_1, crate::QUIC_VERSION_2],
        false,
    )
    .unwrap() else {
        panic!("expected an Initial packet")
    };

    let foreign = Header::Retry {
        src_cid: ConnectionId::new(&[1; 8]),
        dst_cid: initial.src_cid,
        version: crate::QUIC_VERSION_2,
    };
    let mut retry = Vec::new();
    foreign.encode(&mut retry);
    retry.extend_from_slice(&[0; 32]);
    let Some(DatagramEvent::ConnectionEvent(_, event)) = endpoint.handle(
        now,
        address,
        None,
        None,
        BytesMut::from(&retry[..]),
        &mut buf,
    ) else {
        panic!("Retry must be routed to the client connection")
    };
    conn.handle_event(event);
    assert_eq!(
        conn.versions_for_test(),
        (crate::QUIC_VERSION_1, crate::QUIC_VERSION_1)
    );

    let same = Header::Retry {
        src_cid: ConnectionId::new(&[2; 8]),
        dst_cid: initial.src_cid,
        version: initial.version,
    };
    let mut retry = Vec::new();
    same.encode(&mut retry);
    retry.extend_from_slice(&[9; 24]);
    let tag = server_config()
        .crypto
        .retry_tag(initial.version, &initial.dst_cid, &retry);
    retry.extend_from_slice(&tag);
    buf.clear();
    let Some(DatagramEvent::ConnectionEvent(_, event)) = endpoint.handle(
        now,
        address,
        None,
        None,
        BytesMut::from(&retry[..]),
        &mut buf,
    ) else {
        panic!("same-version Retry must be routed")
    };
    conn.handle_event(event);
    assert_eq!(
        conn.versions_for_test(),
        (crate::QUIC_VERSION_1, crate::QUIC_VERSION_1)
    );
    buf.clear();
    let transmit = conn
        .poll_transmit(now + Duration::from_secs(1), 1, &mut buf)
        .expect("Initial carrying the Retry token");
    assert_eq!(
        &buf[1..5],
        &crate::QUIC_VERSION_1.to_be_bytes(),
        "size {}",
        transmit.size
    );
}

/// One long-header datagram: cleartext version, and the Initial token length
/// when the unprotected type bits say Initial.
struct LongFlight {
    version: u32,
    initial_token: Option<usize>,
}

fn quic_varint(bytes: &[u8]) -> Option<(u64, usize)> {
    let first = *bytes.first()?;
    let len = 1usize << (first >> 6);
    if bytes.len() < len {
        return None;
    }
    let mut raw = [0u8; 8];
    raw[8 - len..].copy_from_slice(&bytes[..len]);
    raw[8 - len] &= 0x3f;
    Some((u64::from_be_bytes(raw), len))
}

fn read_long_flight(datagram: &[u8]) -> Option<LongFlight> {
    if datagram.first()? & 0x80 == 0 || datagram.len() < 7 {
        return None;
    }
    let version = u32::from_be_bytes(datagram[1..5].try_into().ok()?);
    let dcid_len = datagram[5] as usize;
    let scid_len_at = 6 + dcid_len;
    let scid_len = *datagram.get(scid_len_at)? as usize;
    let after_cids = scid_len_at + 1 + scid_len;
    let type_bits = (datagram[0] & 0x30) >> 4;
    let initial_bits = u8::from(version == crate::QUIC_VERSION_2);
    let initial_token = if type_bits == initial_bits {
        let (token_len, _) = quic_varint(datagram.get(after_cids..)?)?;
        Some(usize::try_from(token_len).ok()?)
    } else {
        None
    };
    Some(LongFlight {
        version,
        initial_token,
    })
}

fn handshake_packet(version: u32, dst: &[u8]) -> Vec<u8> {
    let type_bits: u8 = if version == crate::QUIC_VERSION_2 {
        0x3
    } else {
        0x2
    };
    let mut packet = vec![0xc0 | (type_bits << 4)];
    packet.extend_from_slice(&version.to_be_bytes());
    packet.push(dst.len() as u8);
    packet.extend_from_slice(dst);
    packet.push(0);
    let len_at = packet.len();
    packet.extend_from_slice(&[0, 0]);
    let body = 64u16;
    packet.resize(packet.len() + body as usize, 0x11);
    packet[len_at] = 0x40 | ((body >> 8) as u8);
    packet[len_at + 1] = (body & 0xff) as u8;
    packet
}

#[test]
fn finish_handshake_on_v2_drop_709a50c4() {
    use std::cell::Cell;

    let _guard = subscribe();
    let mut endpoint_config = EndpointConfig::default();
    endpoint_config.supported_versions(vec![crate::QUIC_VERSION_1, crate::QUIC_VERSION_2]);
    let mut server_cfg = server_config();
    let mut server_transport = TransportConfig::default();
    server_transport.send_version_information(true);
    server_cfg.transport = Arc::new(server_transport);
    let mut pair = Pair::new(Arc::new(endpoint_config), server_cfg);
    pair.client.capture_outbound = true;
    pair.server.capture_outbound = true;

    let retried = Cell::new(false);
    pair.server.handle_incoming = Box::new(move |_| {
        if retried.replace(true) {
            IncomingConnectionBehavior::Accept
        } else {
            IncomingConnectionBehavior::Retry
        }
    });

    let mut client = client_config();
    let mut client_transport = TransportConfig::default();
    client_transport.send_version_information(true);
    client.transport_config(Arc::new(client_transport));
    let client_ch = pair.begin_connect(client);
    assert!(
        !pair.drive_bounded(),
        "version 2 handshake did not become idle"
    );
    let server_ch = pair.server.assert_accept();
    pair.finish_connect(client_ch, server_ch);

    let client_flights: Vec<_> = pair
        .client
        .captured_outbound
        .iter()
        .filter_map(|datagram| read_long_flight(datagram))
        .collect();
    let server_flights: Vec<_> = pair
        .server
        .captured_outbound
        .iter()
        .filter_map(|datagram| read_long_flight(datagram))
        .collect();

    assert_eq!(client_flights[0].version, crate::QUIC_VERSION_1);
    assert_eq!(client_flights[0].initial_token, Some(0));
    assert_ne!(client_flights[0].version, crate::QUIC_VERSION_2);
    let token_on_v1 = client_flights
        .iter()
        .position(|flight| flight.initial_token.is_some_and(|len| len > 0))
        .expect("Retry token Initial");
    assert_eq!(client_flights[token_on_v1].version, crate::QUIC_VERSION_1);

    let server_crypto = server_flights
        .iter()
        .position(|flight| flight.initial_token.is_some())
        .expect("server CRYPTO rides an Initial");
    assert_eq!(server_flights[server_crypto].version, crate::QUIC_VERSION_2);
    assert!(server_flights[..server_crypto]
        .iter()
        .all(|flight| flight.version == crate::QUIC_VERSION_1 && flight.initial_token.is_none()));
    assert!(server_flights[server_crypto..]
        .iter()
        .all(|flight| flight.version == crate::QUIC_VERSION_2));

    let first_v2 = client_flights
        .iter()
        .position(|flight| flight.version == crate::QUIC_VERSION_2)
        .expect("client long header in the negotiated version");
    assert!(first_v2 > token_on_v1);
    assert!(client_flights[first_v2..]
        .iter()
        .all(|flight| flight.version == crate::QUIC_VERSION_2));
    assert!(
        client_flights[first_v2..]
            .iter()
            .any(|flight| flight.initial_token.is_some_and(|len| len > 0)),
        "an Initial that still carries the token uses the negotiated version"
    );

    assert_eq!(
        pair.client_conn_mut(client_ch).versions_for_test(),
        (crate::QUIC_VERSION_1, crate::QUIC_VERSION_2)
    );
    assert_eq!(
        pair.server_conn_mut(server_ch).versions_for_test(),
        (crate::QUIC_VERSION_1, crate::QUIC_VERSION_2)
    );
    assert_eq!(
        pair.client_conn_mut(client_ch).stats().negotiated_version,
        crate::QUIC_VERSION_2
    );
    assert_eq!(
        pair.server_conn_mut(server_ch).stats().negotiated_version,
        crate::QUIC_VERSION_2
    );
    assert!(pair.client_conn_mut(client_ch).stats().peer_version_information);
    assert!(pair.server_conn_mut(server_ch).stats().peer_version_information);
    assert!(!pair.client_conn_mut(client_ch).stats().peer_initial_max_path_id);
    assert!(!pair.server_conn_mut(server_ch).stats().peer_initial_max_path_id);
    assert!(!client_flights.iter().any(|flight| flight.version == 0x709a_50c4));
    assert!(!server_flights.iter().any(|flight| flight.version == 0x709a_50c4));

    let (_, client_scid) = long_header_cids(&pair.client.captured_outbound[0]);
    let ios_before = pair.client_conn_mut(client_ch).stats().udp_rx.ios;
    let other = handshake_packet(crate::QUIC_VERSION_1, &client_scid);
    let mut buf = Vec::new();
    if let Some(DatagramEvent::ConnectionEvent(_, event)) = pair.client.handle(
        pair.time,
        pair.server.addr,
        None,
        None,
        BytesMut::from(other.as_slice()),
        &mut buf,
    ) {
        pair.client_conn_mut(client_ch).handle_event(event);
    }
    assert_eq!(pair.client_conn_mut(client_ch).stats().udp_rx.ios, ios_before);
    assert_eq!(
        pair.client_conn_mut(client_ch).versions_for_test(),
        (crate::QUIC_VERSION_1, crate::QUIC_VERSION_2)
    );
    assert_still_open(pair.client_conn_mut(client_ch));

    let provisional = padded_unknown_initial(0x709a_50c4);
    buf.clear();
    let dropped = pair.client.handle(
        pair.time,
        pair.server.addr,
        None,
        None,
        BytesMut::from(provisional.as_slice()),
        &mut buf,
    );
    assert!(dropped.is_none());
    assert!(buf.is_empty());
    let known = pair.server.known_connections();
    buf.clear();
    let server_saw = pair.server.handle(
        pair.time,
        pair.client.addr,
        None,
        None,
        BytesMut::from(provisional.as_slice()),
        &mut buf,
    );
    match server_saw {
        None => {}
        Some(DatagramEvent::Response(transmit)) => {
            let datagram = &buf[..transmit.size];
            assert_eq!(&datagram[1..5], &0u32.to_be_bytes());
            let versions = version_negotiation_versions(datagram);
            assert!(!versions.contains(&0x709a_50c4));
            assert!(versions.contains(&crate::QUIC_VERSION_1));
        }
        Some(_) => panic!("provisional version must not open a connection"),
    }
    assert_eq!(pair.server.known_connections(), known);
    assert_eq!(
        pair.server_conn_mut(server_ch).versions_for_test(),
        (crate::QUIC_VERSION_1, crate::QUIC_VERSION_2)
    );
    assert_still_open(pair.server_conn_mut(server_ch));
    assert!(!crate::DEFAULT_SUPPORTED_VERSIONS.contains(&0x709a_50c4));
}

#[test]
fn reject_short_idcid() {
    let _guard = subscribe();
    let client_addr = "[::2]:7890".parse().unwrap();
    let mut server = Endpoint::new(
        Default::default(),
        Some(Arc::new(server_config())),
        true,
        None,
    );
    let now = Instant::now();
    let mut buf = Vec::with_capacity(server.config().get_max_udp_payload_size() as usize);
    // Initial header that has an empty DCID but is otherwise well-formed
    let mut initial = BytesMut::from(hex!("c4 00000001 00 00 00 3f").as_ref());
    initial.resize(MIN_INITIAL_SIZE.into(), 0);
    let event = server.handle(now, client_addr, None, None, initial, &mut buf);
    let Some(DatagramEvent::Response(Transmit { .. })) = event else {
        panic!("expected an initial close");
    };
}

/// Ensure that a connection can be made when a preferred address is advertised by the server,
/// regardless of whether the address is actually used.
#[test]
fn preferred_address() {
    let _guard = subscribe();
    let mut server_config = server_config();
    server_config.preferred_address_v6(Some("[::1]:65535".parse().unwrap()));

    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    pair.connect();
}

/// A datagram for path 1 does not migrate path 0, and its packet number stays out of PATH_ACK 0.
#[test]
fn a_foreign_path_does_not_migrate_and_acks_its_own_number() {
    let _guard = subscribe();
    let mut server_config = server_config();
    let mut server_transport = TransportConfig::default();
    server_transport.initial_max_path_id(Some(VarInt::from_u32(1)));
    server_config.transport = Arc::new(server_transport);

    let mut client_cfg = client_config();
    let mut client_transport = TransportConfig::default();
    client_transport.initial_max_path_id(Some(VarInt::from_u32(1)));
    client_cfg.transport = Arc::new(client_transport);

    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let (client_ch, server_ch) = pair.connect_with(client_cfg);

    let server_local = pair
        .server_conn_mut(server_ch)
        .path_local_cid(1)
        .expect("server path 1 cid");
    let client_saw = pair
        .client_conn_mut(client_ch)
        .path_peer_cid(1)
        .expect("client saw the server path 1 cid");
    assert_eq!(server_local, client_saw);
    let client_local = pair
        .client_conn_mut(client_ch)
        .path_local_cid(1)
        .expect("client path 1 cid");
    let server_saw = pair
        .server_conn_mut(server_ch)
        .path_peer_cid(1)
        .expect("server saw the client path 1 cid");
    assert_eq!(client_local, server_saw);

    let kept = pair.server_conn_mut(server_ch).primary_path_remote();
    let acks_before = pair.server_conn_mut(server_ch).data_pending_ack_ranges();

    let newer = ConnectionId::new(&[4, 4, 4, 4, 4, 4, 4, 4]);
    let mut payload = Vec::new();
    payload.write(FrameType::PATH_NEW_CONNECTION_ID);
    payload.write_var(1);
    payload.write_var(4);
    payload.write_var(0);
    payload.write(newer.len() as u8);
    payload.put_slice(&newer);
    payload.put_slice(&[7u8; 16]);
    payload.write(FrameType::PATH_RETIRE_CONNECTION_ID);
    payload.write_var(1);
    payload.write_var(1);

    let datagram = pair
        .client_conn_mut(client_ch)
        .seal_1rtt_on_path(1, server_local, &payload);
    let foreign = SocketAddr::from((Ipv4Addr::new(203, 0, 113, 5), 9));
    let now = pair.time;
    pair.server_conn_mut(server_ch)
        .handle_test_datagram(now, foreign, &datagram);

    assert_eq!(pair.server_conn_mut(server_ch).primary_path_remote(), kept);
    assert!(!pair.server_conn_mut(server_ch).path_validated(1));
    assert_eq!(
        pair.server_conn_mut(server_ch).path_peer_cid(1),
        Some(newer)
    );
    assert_eq!(
        pair.server_conn_mut(server_ch).data_pending_ack_ranges(),
        acks_before
    );

    let mut buf = Vec::new();
    let transmit = pair
        .server_conn_mut(server_ch)
        .poll_transmit(now, 1, &mut buf)
        .expect("path 1 acknowledgement");
    assert_eq!(transmit.destination, foreign);
    // The forged CID is the server's destination. The client opens it only
    // once that CID is a local CID of path 1.
    pair.client_conn_mut(client_ch)
        .grant_test_local_cid(1, newer);
    let (pn, opened) = pair
        .client_conn_mut(client_ch)
        .decode_datagram(&buf[..transmit.size])
        .expect("client opens the server packet");
    assert_eq!(pn, 0);
    let mut saw_path_ack = false;
    let mut saw_plain_ack = false;
    for frame in crate::frame::Iter::with_multipath(Bytes::copy_from_slice(&opened), true)
        .expect("frames")
    {
        match frame.expect("frame") {
            crate::frame::Frame::PathAck { path_id, ack } => {
                assert_eq!(path_id, 1);
                assert!(ack.iter().any(|range| range.contains(&0)));
                saw_path_ack = true;
            }
            crate::frame::Frame::Ack(_) => saw_plain_ack = true,
            _ => {}
        }
    }
    assert!(saw_path_ack);
    assert!(!saw_plain_ack);

    pair.client_conn_mut(client_ch)
        .open_path(1, now)
        .expect("client opens path 1");
    assert!(!pair.client_conn_mut(client_ch).path_validated(1));
    let client_remote = pair.client_conn_mut(client_ch).primary_path_remote();
    let mut client_buf = Vec::new();
    if let Some(sent) = pair
        .client_conn_mut(client_ch)
        .poll_transmit(now, 1, &mut client_buf)
    {
        assert_eq!(sent.destination, client_remote);
    }
    assert!(pair
        .server_conn_mut(server_ch)
        .open_path(1, now)
        .is_err());
}

fn multipath_pair() -> (Pair, ConnectionHandle, ConnectionHandle) {
    let mut server_config = server_config();
    let mut server_transport = TransportConfig::default();
    server_transport.initial_max_path_id(Some(VarInt::from_u32(1)));
    server_config.transport = Arc::new(server_transport);

    let mut client_cfg = client_config();
    let mut client_transport = TransportConfig::default();
    client_transport.initial_max_path_id(Some(VarInt::from_u32(1)));
    client_cfg.transport = Arc::new(client_transport);

    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let handles = pair.connect_with(client_cfg);
    (pair, handles.0, handles.1)
}

/// Path 0 is `path0`. Path 1's local address is stored and the flag stays off
/// until the test has a path-0 sample.
fn multipath_pair_with_path_one(
    path0: SocketAddr,
    path1: SocketAddr,
) -> (Pair, ConnectionHandle, ConnectionHandle) {
    let mut server_config = server_config();
    let mut server_transport = TransportConfig::default();
    server_transport.initial_max_path_id(Some(VarInt::from_u32(1)));
    server_config.transport = Arc::new(server_transport);

    let mut client_cfg = client_config();
    let mut client_transport = TransportConfig::default();
    client_transport.initial_max_path_id(Some(VarInt::from_u32(1)));
    client_transport.path_one_local(path1);
    client_cfg.transport = Arc::new(client_transport);

    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    pair.client.addr = path0;
    let handles = pair.connect_with(client_cfg);
    (pair, handles.0, handles.1)
}

fn path_ack_covers(payload: &[u8], path_id: u64, numbers: &[u64]) -> bool {
    let mut saw = false;
    for frame in crate::frame::Iter::with_multipath(Bytes::copy_from_slice(payload), true)
        .expect("frames")
    {
        match frame.expect("frame") {
            crate::frame::Frame::PathAck {
                path_id: got,
                ack,
            } => {
                assert_ne!(got, 0, "path 0 ack must not carry path 1 numbers");
                if got == path_id {
                    assert!(numbers.iter().all(|n| ack.iter().any(|range| range.contains(n))));
                    saw = true;
                }
            }
            crate::frame::Frame::Ack(_) => {
                panic!("plain ACK would number path 1 as path 0");
            }
            _ => {}
        }
    }
    saw
}

#[test]
fn a_lost_path_ack_is_rebuilt_with_the_new_number() {
    let _guard = subscribe();
    let (mut pair, client_ch, server_ch) = multipath_pair();
    let server_local = pair
        .server_conn_mut(server_ch)
        .path_local_cid(1)
        .expect("server path 1 cid");
    let foreign = SocketAddr::from((Ipv4Addr::new(203, 0, 113, 5), 9));
    let now = pair.time;
    let acks_before = pair.server_conn_mut(server_ch).data_pending_ack_ranges();

    let mut ping = Vec::new();
    ping.write(FrameType::PING);
    let first = pair
        .client_conn_mut(client_ch)
        .seal_1rtt_on_path(1, server_local, &ping);
    pair.server_conn_mut(server_ch)
        .handle_test_datagram(now, foreign, &first);

    let mut buf = Vec::new();
    let sent = pair
        .server_conn_mut(server_ch)
        .poll_transmit(now, 1, &mut buf)
        .expect("path 1 acknowledgement");
    assert_eq!(sent.destination, foreign);
    let (_, opened) = pair
        .client_conn_mut(client_ch)
        .decode_datagram(&buf[..sent.size])
        .expect("client opens the first acknowledgement");
    assert!(path_ack_covers(&opened, 1, &[0]));

    // The acknowledgement is dropped. Live ranges are not a reason to send again.
    for _ in 0..4 {
        let mut quiet = Vec::new();
        if let Some(extra) = pair
            .server_conn_mut(server_ch)
            .poll_transmit(now, 1, &mut quiet)
        {
            assert_ne!(extra.destination, foreign);
        }
    }

    let second = pair.client_conn_mut(client_ch).seal_1rtt_numbered(
        1,
        server_local,
        1,
        &ping,
    );
    pair.server_conn_mut(server_ch)
        .handle_test_datagram(now, foreign, &second);
    buf.clear();
    let sent = pair
        .server_conn_mut(server_ch)
        .poll_transmit(now, 1, &mut buf)
        .expect("rebuilt path 1 acknowledgement");
    assert_eq!(sent.destination, foreign);
    let (_, opened) = pair
        .client_conn_mut(client_ch)
        .decode_datagram(&buf[..sent.size])
        .expect("client opens the rebuilt acknowledgement");
    assert!(path_ack_covers(&opened, 1, &[0, 1]));
    assert_eq!(
        pair.server_conn_mut(server_ch).data_pending_ack_ranges(),
        acks_before
    );
}

#[test]
fn a_retire_ahead_of_a_path_cid_does_not_swap_them() {
    let _guard = subscribe();
    let (mut pair, client_ch, server_ch) = multipath_pair();
    let now = pair.time;
    let handshake_cid = pair
        .client_conn_mut(client_ch)
        .path_local_cid(1)
        .expect("client path 1 cid");
    assert_eq!(
        pair.server_conn_mut(server_ch).path_peer_cid(1),
        Some(handshake_cid)
    );

    pair.client_conn_mut(client_ch)
        .request_test_cids(now, 1, Some(1));
    let path_request = pair
        .client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .poll_endpoint_events()
        .expect("path 1 cid request");

    let sequence = pair.client_conn_mut(client_ch).active_local_cid_seq().0;
    pair.client_conn_mut(client_ch)
        .queue_local_cid_retirement(sequence, now);
    let retire_request = pair
        .client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .poll_endpoint_events()
        .expect("path 0 retirement");

    // The retirement event is delivered first. It must not take the path-1 request.
    let retire_event = pair
        .client
        .endpoint
        .handle_event(client_ch, retire_request)
        .expect("replacement cid");
    let path_event = pair
        .client
        .endpoint
        .handle_event(client_ch, path_request)
        .expect("path 1 cid");
    let (retire_path, retire_cid) = issued_path(&retire_event);
    let (path_id, path_cid) = issued_path(&path_event);
    assert!(retire_path.is_none());
    assert_eq!(path_id, Some(1));
    assert_ne!(retire_cid, path_cid);

    pair.client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .handle_event(retire_event);
    pair.client
        .connections
        .get_mut(&client_ch)
        .unwrap()
        .handle_event(path_event);

    let mut saw_path = false;
    let mut saw_retire = false;
    for _ in 0..8 {
        let mut buf = Vec::new();
        let Some(sent) = pair
            .client_conn_mut(client_ch)
            .poll_transmit(now, 1, &mut buf)
        else {
            break;
        };
        let bytes = buf[..sent.size].to_vec();
        let Some((_, payload)) = pair.server_conn_mut(server_ch).decode_datagram(&bytes) else {
            continue;
        };
        for frame in crate::frame::Iter::with_multipath(Bytes::copy_from_slice(&payload), true)
            .expect("frames")
        {
            match frame.expect("frame") {
                crate::frame::Frame::PathNewConnectionId { path_id, inner } => {
                    assert_eq!(path_id, 1);
                    assert_eq!(inner.id, path_cid);
                    saw_path = true;
                }
                crate::frame::Frame::NewConnectionId(inner) => {
                    assert_ne!(inner.id, path_cid);
                    if inner.id == retire_cid {
                        saw_retire = true;
                    }
                }
                _ => {}
            }
        }
    }
    assert!(saw_path, "path 1 cid leaves as PATH_NEW_CONNECTION_ID");
    assert!(saw_retire, "retired cid leaves as NEW_CONNECTION_ID");
    assert!(pair
        .client_conn_mut(client_ch)
        .owns_local_cid(1, handshake_cid));
    assert_eq!(
        pair.server_conn_mut(server_ch).path_peer_cid(1),
        Some(handshake_cid)
    );
}

fn seal_total(conn: &Connection, dst: ConnectionId, pn: u64, total: usize) -> Vec<u8> {
    for n in 1..1500 {
        let mut payload = Vec::new();
        payload.write(FrameType::PING);
        payload.resize(n, 0);
        let pkt = conn.seal_1rtt_numbered(1, dst, pn, &payload);
        if pkt.len() == total {
            return pkt;
        }
    }
    panic!("no datagram of {total} bytes");
}

fn frames_of(payload: &[u8]) -> Vec<crate::frame::Frame> {
    crate::frame::Iter::with_multipath(Bytes::copy_from_slice(payload), true)
        .expect("frames")
        .map(|frame| frame.expect("frame"))
        .collect()
}

/// Padding, challenges, responses, and new CIDs are probing. Anything else is not.
fn is_probing(frames: &[crate::frame::Frame]) -> bool {
    frames.iter().all(|frame| {
        matches!(
            frame,
            crate::frame::Frame::Padding
                | crate::frame::Frame::PathChallenge(_)
                | crate::frame::Frame::PathResponse(_)
                | crate::frame::Frame::NewConnectionId(_)
                | crate::frame::Frame::PathNewConnectionId { .. }
        )
    })
}

/// Path 1 already validated at address A moves to B without touching path 0.
#[test]
fn an_active_path_migrates_without_moving_path_0() {
    let _guard = subscribe();
    let (mut pair, client_ch, server_ch) = multipath_pair();
    let now = pair.time;
    pair.client_conn_mut(client_ch)
        .open_path(1, now)
        .expect("client opens path 1");
    let token = pair
        .client_conn_mut(client_ch)
        .path_challenge_token(1)
        .expect("challenge");
    let client_local = pair
        .client_conn_mut(client_ch)
        .path_local_cid(1)
        .expect("client path 1 cid");
    let peer_cid = pair
        .client_conn_mut(client_ch)
        .path_peer_cid(1)
        .expect("path 1 peer cid");
    let path0 = pair.client_conn_mut(client_ch).primary_path_remote();
    let addr_a = SocketAddr::from((Ipv4Addr::new(203, 0, 113, 8), 443));
    let addr_b = SocketAddr::from((Ipv4Addr::new(203, 0, 113, 9), 443));

    let mut response = Vec::new();
    response.write(FrameType::PATH_RESPONSE);
    response.write(token);
    let opening = pair
        .server_conn_mut(server_ch)
        .seal_1rtt_on_path(1, client_local, &response);
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(now, addr_a, &opening);
    assert!(pair.client_conn_mut(client_ch).path_validated(1));
    assert!(!pair.client_conn_mut(client_ch).path_mtu_ok(1));
    assert_eq!(
        pair.client_conn_mut(client_ch).path_remote(1),
        Some(addr_a)
    );
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);
    assert!(pair.client_conn_mut(client_ch).path_remote(2).is_none());

    let mut ping = Vec::new();
    ping.write(FrameType::PING);
    ping.resize(80, 0);
    let moved = pair
        .server_conn_mut(server_ch)
        .seal_1rtt_numbered(1, client_local, 1, &ping);
    assert!(moved.len() < 1200);
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(now, addr_b, &moved);

    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);
    assert_eq!(
        pair.client_conn_mut(client_ch).path_remote(1),
        Some(addr_b)
    );
    assert!(pair.client_conn_mut(client_ch).path_remote(2).is_none());
    assert!(!pair.client_conn_mut(client_ch).path_validated(1));
    assert!(!pair.client_conn_mut(client_ch).path_abandoned(1));
    assert_eq!(
        pair.client_conn_mut(client_ch).path_peer_cid(1),
        Some(peer_cid)
    );
    assert!(pair
        .client_conn_mut(client_ch)
        .owns_local_cid(1, client_local));

    let mut buf = Vec::new();
    let transmit = pair
        .client_conn_mut(client_ch)
        .poll_transmit(now, 1, &mut buf)
        .expect("challenge toward the new address");
    assert_eq!(transmit.destination, addr_b);
    assert!(transmit.size < 1200, "anti-amplification keeps the first challenge short");
    assert_eq!(&buf[1..1 + peer_cid.len()], &peer_cid[..]);
    let (_, opened) = pair
        .server_conn_mut(server_ch)
        .decode_datagram(&buf[..transmit.size])
        .expect("server opens the migrated path");
    let frames = frames_of(&opened);
    assert!(frames
        .iter()
        .any(|frame| matches!(frame, crate::frame::Frame::PathChallenge(_))));
    assert!(!pair.client_conn_mut(client_ch).path_abandoned(1));
    assert!(!pair.client_conn_mut(client_ch).path_validated(1));

    buf.clear();
    let mut more = Vec::new();
    more.write(FrameType::PING);
    more.resize(500, 0);
    let budget = pair
        .server_conn_mut(server_ch)
        .seal_1rtt_numbered(1, client_local, 2, &more);
    assert!(budget.len() < 1200);
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(now, addr_b, &budget);
    let padded = pair
        .client_conn_mut(client_ch)
        .poll_transmit(now, 1, &mut buf)
        .expect("padded challenge once the budget allows");
    assert_eq!(padded.destination, addr_b);
    assert!(padded.size >= 1200);
    assert_eq!(&buf[1..1 + peer_cid.len()], &peer_cid[..]);
    let (_, opened) = pair
        .server_conn_mut(server_ch)
        .decode_datagram(&buf[..padded.size])
        .expect("padded challenge");
    let frames = frames_of(&opened);
    assert!(is_probing(&frames));
    assert!(frames
        .iter()
        .any(|frame| matches!(frame, crate::frame::Frame::PathChallenge(_))));
    assert!(!pair.client_conn_mut(client_ch).path_abandoned(1));
    assert!(!pair.client_conn_mut(client_ch).path_validated(1));
    assert!(!pair.client_conn_mut(client_ch).path_mtu_ok(1));
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);
    assert!(pair.client_conn_mut(client_ch).path_remote(2).is_none());
}

/// A token validates the address without a 1200-byte datagram. A non-probing
/// 1200-byte packet does not leave while `mtu_ok` is false.
#[test]
fn a_non_probing_1200_does_not_leave_before_mtu_is_proved() {
    let _guard = subscribe();
    let (mut pair, client_ch, server_ch) = multipath_pair();
    let now = pair.time;
    pair.client_conn_mut(client_ch)
        .open_path(1, now)
        .expect("client opens path 1");
    let token = pair
        .client_conn_mut(client_ch)
        .path_challenge_token(1)
        .expect("challenge");
    let client_local = pair
        .client_conn_mut(client_ch)
        .path_local_cid(1)
        .expect("client path 1 cid");
    let peer_cid = pair
        .client_conn_mut(client_ch)
        .path_peer_cid(1)
        .expect("path 1 peer cid");
    let path0 = pair.client_conn_mut(client_ch).primary_path_remote();
    let addr_a = SocketAddr::from((Ipv4Addr::new(203, 0, 113, 8), 443));

    let short = seal_total(
        pair.server_conn_mut(server_ch),
        client_local,
        0,
        1199,
    );
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(now, addr_a, &short);
    assert!(!pair.client_conn_mut(client_ch).path_mtu_ok(1));
    assert!(!pair.client_conn_mut(client_ch).path_validated(1));
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);

    let mut buf = Vec::new();
    let transmit = pair
        .client_conn_mut(client_ch)
        .poll_transmit(now, 1, &mut buf)
        .expect("padded challenge");
    assert_eq!(transmit.destination, addr_a);
    assert!(transmit.size >= 1200);
    assert_eq!(&buf[1..1 + peer_cid.len()], &peer_cid[..]);
    let (_, opened) = pair
        .server_conn_mut(server_ch)
        .decode_datagram(&buf[..transmit.size])
        .expect("challenge opens");
    let frames = frames_of(&opened);
    assert!(is_probing(&frames), "a 1200-byte packet before mtu_ok is probing");
    assert!(frames
        .iter()
        .any(|frame| matches!(frame, crate::frame::Frame::PathChallenge(_))));

    buf.clear();
    if let Some(ack) = pair
        .client_conn_mut(client_ch)
        .poll_transmit(now, 1, &mut buf)
    {
        if ack.destination == addr_a && ack.size >= 1200 {
            let (_, opened) = pair
                .server_conn_mut(server_ch)
                .decode_datagram(&buf[..ack.size])
                .expect("follow-up");
            assert!(
                is_probing(&frames_of(&opened)),
                "non-probing 1200-byte packet left before mtu_ok"
            );
        }
    }

    let mut response = Vec::new();
    response.write(FrameType::PATH_RESPONSE);
    response.write(token);
    let reply = pair
        .server_conn_mut(server_ch)
        .seal_1rtt_numbered(1, client_local, 1, &response);
    assert!(reply.len() < 1200);
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(now, addr_a, &reply);
    assert!(pair.client_conn_mut(client_ch).path_validated(1));
    assert!(!pair.client_conn_mut(client_ch).path_mtu_ok(1));
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);
}

/// Path 1 takes only an address a datagram already brought. After PATH_ABANDON
/// the JSON-RPC document leaves on path 0.
#[test]
fn rfc10069_document_stays_on_path_0_after_path_1_is_abandoned() {
    let _guard = subscribe();
    let (mut pair, client_ch, server_ch) = multipath_pair();
    let now = pair.time;
    let path0 = pair.client_conn_mut(client_ch).primary_path_remote();
    let foreign = SocketAddr::from((Ipv4Addr::new(203, 0, 113, 5), 9));
    assert_ne!(foreign, path0);
    pair.client_conn_mut(client_ch)
        .open_path(1, now)
        .expect("client opens path 1");
    assert!(pair
        .server_conn_mut(server_ch)
        .open_path(1, now)
        .is_err());
    let client_local = pair
        .client_conn_mut(client_ch)
        .path_local_cid(1)
        .expect("client path 1 cid");

    let mut ping = Vec::new();
    ping.write(FrameType::PING);
    let same = pair
        .server_conn_mut(server_ch)
        .seal_1rtt_on_path(1, client_local, &ping);
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(now, path0, &same);
    assert!(pair.client_conn_mut(client_ch).path_remote(1).is_none());
    assert!(pair.client_conn_mut(client_ch).path_remote(2).is_none());
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);

    let opened = pair
        .server_conn_mut(server_ch)
        .seal_1rtt_numbered(1, client_local, 1, &ping);
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(now, foreign, &opened);
    assert_eq!(
        pair.client_conn_mut(client_ch).path_remote(1),
        Some(foreign)
    );
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);

    let again = pair
        .server_conn_mut(server_ch)
        .seal_1rtt_numbered(1, client_local, 2, &ping);
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(now, path0, &again);
    assert_eq!(
        pair.client_conn_mut(client_ch).path_remote(1),
        Some(foreign)
    );
    assert!(!pair.client_conn_mut(client_ch).path_abandoned(1));
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);

    let mut buf = Vec::new();
    if let Some(extra) = pair
        .client_conn_mut(client_ch)
        .poll_transmit(now, 1, &mut buf)
    {
        if extra.destination == foreign {
            let bytes = buf[..extra.size].to_vec();
            if let Some((_, payload)) = pair.server_conn_mut(server_ch).decode_datagram(&bytes) {
                assert!(
                    !payload.windows(DOCUMENT.len()).any(|window| window == DOCUMENT),
                    "path 1 carried the document before it was written"
                );
            }
        }
    }

    pair.client_conn_mut(client_ch).fail_path_validation(1);
    assert!(pair.client_conn_mut(client_ch).path_abandoned(1));
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);
    assert_eq!(
        pair.client_conn_mut(client_ch).path_remote(1),
        Some(foreign)
    );

    let mut saw_abandon = false;
    for _ in 0..8 {
        buf.clear();
        let Some(sent) = pair
            .client_conn_mut(client_ch)
            .poll_transmit(now, 1, &mut buf)
        else {
            break;
        };
        let bytes = buf[..sent.size].to_vec();
        let Some((_, payload)) = pair.server_conn_mut(server_ch).decode_datagram(&bytes) else {
            continue;
        };
        let abandon = frames_of(&payload).into_iter().any(|frame| {
            matches!(
                frame,
                crate::frame::Frame::PathAbandon {
                    path_id: 1,
                    error_code: 0,
                }
            )
        });
        if abandon {
            assert_eq!(sent.destination, path0);
            assert!(
                payload.windows(4).any(|window| window == [0x7e, 0x75, 0x01, 0x00]),
                "PATH_ABANDON type 0x3e75, path id 1, error 0"
            );
            saw_abandon = true;
            break;
        }
    }
    assert!(saw_abandon, "PATH_ABANDON left on path 0");

    let client = pair.client_conn_mut(client_ch);
    let stream = client.streams().open(Dir::Uni).expect("uni stream");
    assert_eq!(
        client.send_stream(stream).write(DOCUMENT).expect("write"),
        DOCUMENT.len()
    );

    let mut saw_document = false;
    for _ in 0..8 {
        buf.clear();
        let Some(sent) = pair
            .client_conn_mut(client_ch)
            .poll_transmit(now, 1, &mut buf)
        else {
            break;
        };
        let bytes = buf[..sent.size].to_vec();
        let Some((_, payload)) = pair.server_conn_mut(server_ch).decode_datagram(&bytes) else {
            continue;
        };
        let carries = payload.windows(DOCUMENT.len()).any(|window| window == DOCUMENT);
        if sent.destination == foreign {
            assert!(!carries, "path 1 datagram holds the document");
        }
        if sent.destination == path0 && carries {
            saw_document = true;
            break;
        }
    }
    assert!(saw_document, "document left on path 0");
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0);
    assert!(pair.client_conn_mut(client_ch).path_abandoned(1));
    assert_eq!(
        pair.client_conn_mut(client_ch).path_remote(1),
        Some(foreign)
    );
}

const DOCUMENT: &[u8] = br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;

fn issued_path(event: &ConnectionEvent) -> (Option<u32>, ConnectionId) {
    match &event.0 {
        crate::shared::ConnectionEventInner::NewIdentifiers(ids, _, path_id) => {
            assert_eq!(ids.len(), 1);
            (*path_id, ids[0].id)
        }
        _ => panic!("expected new identifiers"),
    }
}

fn header_has_cid(buf: &[u8], cid: &ConnectionId) -> bool {
    let len = cid.len();
    buf.len() >= 1 + len && &buf[1..1 + len] == &cid[..]
}

fn write_document(pair: &mut Pair, client_ch: ConnectionHandle, body: &[u8]) {
    let client = pair.client_conn_mut(client_ch);
    let stream = client.streams().open(Dir::Uni).expect("uni stream");
    assert_eq!(
        client.send_stream(stream).write(body).expect("write"),
        body.len()
    );
}

fn leave_with(
    pair: &mut Pair,
    client_ch: ConnectionHandle,
    server_ch: ConnectionHandle,
    now: Instant,
    body: &[u8],
) -> (SocketAddr, Option<IpAddr>, Vec<u8>) {
    for _ in 0..12 {
        let mut buf = Vec::new();
        let Some(sent) = pair
            .client_conn_mut(client_ch)
            .poll_transmit(now, 1, &mut buf)
        else {
            break;
        };
        let bytes = buf[..sent.size].to_vec();
        let destination = sent.destination;
        let src_ip = sent.src_ip;
        let Some((_, payload)) = pair.server_conn_mut(server_ch).decode_datagram(&bytes) else {
            continue;
        };
        if payload.windows(body.len()).any(|window| window == body) {
            return (destination, src_ip, bytes);
        }
    }
    panic!("document did not leave");
}

/// Two local sockets. The client opens path 1 itself. The smaller path-1 RTT
/// carries the next document, and PATH_ABANDON returns the one after it to path 0.
#[test]
fn path_one_smaller_rtt_carries_the_next_document() {
    let _guard = subscribe();
    let sock_a = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("path 0 socket");
    let path0_ip = sock_a.local_addr().unwrap().ip();
    // A failed bind of 127.0.0.2 is not replaced by another socket on path 0.
    let sock_b = bind_path_one(path0_ip);
    sock_a
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    sock_b
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let path0_addr = sock_a.local_addr().unwrap();
    let path1_addr = sock_b.local_addr().unwrap();
    assert_ne!(path0_addr.ip(), path1_addr.ip());
    sock_a.send_to(&[0x7e], path1_addr).unwrap();
    let mut poke = [0u8; 1];
    let (_, from) = sock_b.recv_from(&mut poke).unwrap();
    assert_eq!(poke, [0x7e]);
    assert_eq!(from, path0_addr);

    let (mut pair, client_ch, server_ch) = multipath_pair_with_path_one(path0_addr, path1_addr);
    let path0_remote = pair.client_conn_mut(client_ch).primary_path_remote();
    // Path 0 packets carry `rem_cids.active()`. `path_peer_cid(0)` may already
    // be a newer NEW_CONNECTION_ID that this queue has not retired onto.
    let path0_cid = pair.client_conn_mut(client_ch).active_remote_cid();
    let path1_cid = pair
        .client_conn_mut(client_ch)
        .path_peer_cid(1)
        .expect("path 1 cid");
    assert_ne!(path0_cid, path1_cid);
    let opened = pair.time;
    assert!(pair
        .server_conn_mut(server_ch)
        .open_path(1, opened)
        .is_err());
    assert!(pair.client_conn_mut(client_ch).local_ip().is_none());
    // The caller address is already stored. Path 1 stays shut until a path-0
    // datagram teaches the socket address there is something to exclude.
    pair.client_conn_mut(client_ch).set_open_extra_path(true);
    for _ in 0..4 {
        let mut buf = Vec::new();
        let _ = pair.client_conn_mut(client_ch).poll_transmit(opened, 1, &mut buf);
    }
    assert!(!pair.client_conn_mut(client_ch).path_validated(1));
    assert!(pair.client_conn_mut(client_ch).path_remote(1).is_none());
    assert!(!pair.client_conn_mut(client_ch).scanned_host());
    pair.client_conn_mut(client_ch).set_open_extra_path(false);

    let t0 = pair.time;
    pair.client_conn_mut(client_ch).ping();
    let mut client_pkts = Vec::new();
    for _ in 0..8 {
        let mut buf = Vec::new();
        let Some(sent) = pair.client_conn_mut(client_ch).poll_transmit(t0, 1, &mut buf) else {
            break;
        };
        client_pkts.push(buf[..sent.size].to_vec());
    }
    assert!(!client_pkts.is_empty(), "ping did not leave");
    for pkt in &client_pkts {
        pair.server_conn_mut(server_ch)
            .handle_test_datagram(t0, path0_addr, pkt);
    }
    let mut server_pkts = Vec::new();
    for _ in 0..8 {
        let mut buf = Vec::new();
        if let Some(sent) = pair.server_conn_mut(server_ch).poll_transmit(t0, 1, &mut buf) {
            server_pkts.push(buf[..sent.size].to_vec());
            continue;
        }
        break;
    }
    if server_pkts.is_empty() {
        if let Some(when) = pair.server_conn_mut(server_ch).poll_timeout() {
            let when = when.min(t0 + Duration::from_millis(25));
            pair.server_conn_mut(server_ch).handle_timeout(when);
            for _ in 0..8 {
                let mut buf = Vec::new();
                let Some(sent) = pair
                    .server_conn_mut(server_ch)
                    .poll_transmit(when, 1, &mut buf)
                else {
                    break;
                };
                server_pkts.push(buf[..sent.size].to_vec());
            }
        }
    }
    assert!(!server_pkts.is_empty(), "server sent no acknowledgement");
    let t1 = t0 + Duration::from_millis(40);
    for pkt in &server_pkts {
        pair.client_conn_mut(client_ch).handle_test_datagram_on(
            t1,
            path0_remote,
            Some(path0_addr.ip()),
            pkt,
        );
    }
    assert_eq!(
        pair.client_conn_mut(client_ch).local_ip(),
        Some(path0_addr.ip())
    );
    // The caller address equal to path 0 is refused, and the interface list
    // is not read.
    pair.client_conn_mut(client_ch)
        .set_path_one_local(SocketAddr::new(path0_addr.ip(), 0));
    pair.client_conn_mut(client_ch).set_open_extra_path(true);
    for _ in 0..4 {
        let mut buf = Vec::new();
        let _ = pair.client_conn_mut(client_ch).poll_transmit(t1, 1, &mut buf);
    }
    assert!(!pair.client_conn_mut(client_ch).path_validated(1));
    assert!(pair.client_conn_mut(client_ch).path_remote(1).is_none());
    assert!(!pair.client_conn_mut(client_ch).scanned_host());
    pair.client_conn_mut(client_ch).set_path_one_local(path1_addr);
    pair.client_conn_mut(client_ch).set_open_extra_path(false);
    let path0_rtt = pair
        .client_conn_mut(client_ch)
        .path_last_rtt(0)
        .expect("path 0 sample");
    assert!(
        path0_rtt >= Duration::from_millis(40),
        "path 0 sample {path0_rtt:?}"
    );

    let pre = br#"{"jsonrpc":"2.0","id":1,"method":"pre"}"#;
    write_document(&mut pair, client_ch, pre);
    let path0_cid = pair.client_conn_mut(client_ch).active_remote_cid();
    let (dest, src, bytes) = leave_with(&mut pair, client_ch, server_ch, t1, pre);
    assert_eq!(dest, path0_remote);
    assert!(
        header_has_cid(&bytes, &path0_cid),
        "pre-probe document left path 0: {:02x?} path0 {} path1 {}",
        &bytes[..1 + path0_cid.len()],
        path0_cid,
        path1_cid
    );
    assert!(!header_has_cid(&bytes, &path1_cid));
    assert_ne!(src, Some(path1_addr.ip()));
    assert!(!pair.client_conn_mut(client_ch).path_validated(1));

    pair.client_conn_mut(client_ch).set_open_extra_path(true);
    let t2 = t1;
    let mut challenge = None;
    for _ in 0..8 {
        let mut buf = Vec::new();
        let Some(sent) = pair.client_conn_mut(client_ch).poll_transmit(t2, 1, &mut buf) else {
            break;
        };
        if sent.size >= 1200 && header_has_cid(&buf, &path1_cid) {
            challenge = Some((sent.destination, sent.src_ip, buf[..sent.size].to_vec()));
            break;
        }
    }
    let (destination, src_ip, challenge_bytes) = challenge.expect("path 1 challenge");
    assert_eq!(destination, path0_remote);
    assert_eq!(src_ip, Some(path1_addr.ip()));
    assert!(challenge_bytes.len() >= 1200);
    assert!(!pair.client_conn_mut(client_ch).scanned_host());

    let mid = br#"{"jsonrpc":"2.0","id":2,"method":"mid"}"#;
    write_document(&mut pair, client_ch, mid);
    let path0_cid = pair.client_conn_mut(client_ch).active_remote_cid();
    let (dest, src, bytes) = leave_with(&mut pair, client_ch, server_ch, t2, mid);
    assert_eq!(dest, path0_remote);
    assert!(
        header_has_cid(&bytes, &path0_cid),
        "document before the probe sample stays on path 0"
    );
    assert!(!header_has_cid(&bytes, &path1_cid));
    assert_ne!(src, Some(path1_addr.ip()));

    pair.server_conn_mut(server_ch)
        .handle_test_datagram(t2, path1_addr, &challenge_bytes);
    let mut response = None;
    for _ in 0..8 {
        let mut buf = Vec::new();
        let Some(sent) = pair.server_conn_mut(server_ch).poll_transmit(t2, 1, &mut buf) else {
            break;
        };
        if sent.destination != path1_addr {
            continue;
        }
        let bytes = buf[..sent.size].to_vec();
        let (_, payload) = pair
            .client_conn_mut(client_ch)
            .decode_datagram(&bytes)
            .expect("client opens the path response");
        let frames = frames_of(&payload);
        assert!(frames
            .iter()
            .any(|frame| matches!(frame, crate::frame::Frame::PathResponse(_))));
        assert!(!frames
            .iter()
            .any(|frame| matches!(frame, crate::frame::Frame::Stream(_))));
        assert!(!payload.windows(4).any(|window| window == b"json"));
        response = Some(bytes);
        break;
    }
    let response = response.expect("PATH_RESPONSE on path 1");
    let t3 = t2 + Duration::from_millis(1);
    pair.client_conn_mut(client_ch)
        .handle_test_datagram(t3, path0_remote, &response);
    assert!(pair.client_conn_mut(client_ch).path_validated(1));
    let path1_rtt = pair
        .client_conn_mut(client_ch)
        .path_last_rtt(1)
        .expect("path 1 sample");
    assert!(path1_rtt < path0_rtt, "path 1 {path1_rtt:?} path 0 {path0_rtt:?}");
    assert!(!pair.client_conn_mut(client_ch).scanned_host());
    assert!(pair.server_conn_mut(server_ch).open_path(1, t3).is_err());

    let next = br#"{"jsonrpc":"2.0","id":3,"method":"next"}"#;
    write_document(&mut pair, client_ch, next);
    let (dest, src, bytes) = leave_with(&mut pair, client_ch, server_ch, t3, next);
    assert_eq!(dest, path0_remote);
    assert_eq!(src, Some(path1_addr.ip()));
    assert!(header_has_cid(&bytes, &path1_cid), "smaller RTT carries the next document");

    pair.client_conn_mut(client_ch).fail_path_validation(1);
    assert!(pair.client_conn_mut(client_ch).path_abandoned(1));
    let last = br#"{"jsonrpc":"2.0","id":4,"method":"last"}"#;
    write_document(&mut pair, client_ch, last);
    let path0_cid = pair.client_conn_mut(client_ch).active_remote_cid();
    let (dest, src, bytes) = leave_with(&mut pair, client_ch, server_ch, t3, last);
    assert_eq!(dest, path0_remote);
    assert!(
        header_has_cid(&bytes, &path0_cid),
        "PATH_ABANDON returns the next document to path 0"
    );
    assert_ne!(src, Some(path1_addr.ip()));
    assert_eq!(pair.client_conn_mut(client_ch).primary_path_remote(), path0_remote);

    let (mut scan, scan_client, scan_server) = multipath_pair();
    teach_path0_local(&mut scan, scan_client, scan_server, path0_addr.ip());
    scan.client_conn_mut(scan_client).clear_path_one_local();
    scan.client_conn_mut(scan_client).set_open_extra_path(true);
    let scan_now = scan.time;
    for _ in 0..4 {
        let mut buf = Vec::new();
        let _ = scan
            .client_conn_mut(scan_client)
            .poll_transmit(scan_now, 1, &mut buf);
    }
    assert!(scan.client_conn_mut(scan_client).scanned_host());
    if scan.client_conn_mut(scan_client).path_remote(1).is_some() {
        assert_ne!(
            scan.client_conn_mut(scan_client).path_local_ip(1),
            Some(path0_addr.ip())
        );
    } else {
        assert!(!scan.client_conn_mut(scan_client).path_validated(1));
    }

    let (mut quiet, quiet_client, quiet_server) = multipath_pair();
    teach_path0_local(&mut quiet, quiet_client, quiet_server, path0_addr.ip());
    quiet.client_conn_mut(quiet_client).set_path_one_scan_empty();
    let now = quiet.time;
    for _ in 0..4 {
        let mut buf = Vec::new();
        let _ = quiet
            .client_conn_mut(quiet_client)
            .poll_transmit(now, 1, &mut buf);
    }
    assert!(quiet.client_conn_mut(quiet_client).scanned_host());
    assert!(!quiet.client_conn_mut(quiet_client).path_validated(1));
    assert!(quiet.client_conn_mut(quiet_client).path_remote(1).is_none());
}

/// Bind a second local IP. A refused address is not replaced by `path0`.
fn bind_path_one(path0: IpAddr) -> UdpSocket {
    if let Ok(sock) = UdpSocket::bind((Ipv4Addr::new(127, 0, 0, 2), 0)) {
        if sock.local_addr().expect("path 1 address").ip() != path0 {
            return sock;
        }
    }
    let ip = crate::connection::Connection::second_host_v4(path0).expect("second local IP");
    assert_ne!(IpAddr::V4(ip), path0);
    UdpSocket::bind((ip, 0)).expect("path 1 socket")
}

/// Feed one path-0 datagram that carries `ip`, and require the client to store it.
fn teach_path0_local(pair: &mut Pair, client_ch: ConnectionHandle, server_ch: ConnectionHandle, ip: IpAddr) {
    let now = pair.time;
    pair.client_conn_mut(client_ch).ping();
    let mut client_pkt = None;
    for _ in 0..8 {
        let mut buf = Vec::new();
        if let Some(sent) = pair.client_conn_mut(client_ch).poll_transmit(now, 1, &mut buf) {
            client_pkt = Some(buf[..sent.size].to_vec());
            break;
        }
    }
    let client_pkt = client_pkt.expect("path 0 ping");
    pair.server_conn_mut(server_ch).handle_test_datagram(
        now,
        SocketAddr::new(ip, 9),
        &client_pkt,
    );
    let mut server_pkt = None;
    for _ in 0..8 {
        let mut buf = Vec::new();
        if let Some(sent) = pair.server_conn_mut(server_ch).poll_transmit(now, 1, &mut buf) {
            server_pkt = Some(buf[..sent.size].to_vec());
            break;
        }
    }
    if server_pkt.is_none() {
        if let Some(when) = pair.server_conn_mut(server_ch).poll_timeout() {
            let when = when.min(now + Duration::from_millis(25));
            pair.server_conn_mut(server_ch).handle_timeout(when);
            for _ in 0..8 {
                let mut buf = Vec::new();
                if let Some(sent) = pair
                    .server_conn_mut(server_ch)
                    .poll_transmit(when, 1, &mut buf)
                {
                    server_pkt = Some(buf[..sent.size].to_vec());
                    break;
                }
            }
        }
    }
    let server_pkt = server_pkt.expect("path 0 acknowledgement");
    let remote = pair.client_conn_mut(client_ch).primary_path_remote();
    pair.client_conn_mut(client_ch)
        .handle_test_datagram_on(now, remote, Some(ip), &server_pkt);
    assert_eq!(pair.client_conn_mut(client_ch).local_ip(), Some(ip));
}
