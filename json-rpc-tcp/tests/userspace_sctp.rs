//! Userspace SCTP association over an already open UDP socket.
//!
//! This is not a catalog transport. Catalog `sctp` stays on the kernel socket.
//! The zero checksum is not enabled. Chunks use CRC32c.

use tokio::net::UdpSocket;

const COMMON: usize = 12;
const DATA: u8 = 0;
const INIT: u8 = 1;
const INIT_ACK: u8 = 2;
const SACK: u8 = 3;
const COOKIE_ECHO: u8 = 10;
const COOKIE_ACK: u8 = 11;

#[tokio::test(flavor = "current_thread")]
async fn one_byte_crosses_the_udp_loopback_and_the_side_closes() {
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.connect(server.local_addr().unwrap()).await.unwrap();
    server.connect(client.local_addr().unwrap()).await.unwrap();

    let verify = 0x11_u32;
    let initiate = 0x22_u32;
    let cookie = [0x63_u8];
    send_packet(
        &client,
        packet(1, 0, 0, &[chunk(INIT, &init_body(initiate))]),
    )
    .await;
    let init = recv_packet(&server).await;
    assert_eq!(init.chunks[0].kind, INIT);

    send_packet(
        &server,
        packet(2, 1, 0, &[chunk(INIT_ACK, &init_ack_body(verify, &cookie))]),
    )
    .await;
    let init_ack = recv_packet(&client).await;
    assert_eq!(init_ack.chunks[0].kind, INIT_ACK);

    send_packet(&client, packet(1, 2, 0, &[chunk(COOKIE_ECHO, &cookie)])).await;
    let echo = recv_packet(&server).await;
    assert_eq!(echo.chunks[0].kind, COOKIE_ECHO);
    assert_eq!(echo.chunks[0].body, cookie);

    send_packet(&server, packet(2, 1, 0, &[chunk(COOKIE_ACK, &[])])).await;
    let cookie_ack = recv_packet(&client).await;
    assert_eq!(cookie_ack.chunks[0].kind, COOKIE_ACK);

    let payload = [0x7a];
    send_packet(
        &client,
        packet(1, 2, 0, &[chunk(DATA, &data_body(0, &payload))]),
    )
    .await;
    let data = recv_packet(&server).await;
    assert_eq!(data.chunks[0].kind, DATA);
    assert_eq!(data_payload(&data.chunks[0].body), payload);

    send_packet(&server, packet(2, 1, 1, &[chunk(SACK, &sack_body(1))])).await;
    let sack = recv_packet(&client).await;
    assert_eq!(sack.chunks[0].kind, SACK);
    assert_eq!(cumulative(&sack.chunks[0].body), 1);
}

struct Chunk {
    kind: u8,
    body: Vec<u8>,
}

struct Packet {
    chunks: Vec<Chunk>,
}

fn packet(source: u16, destination: u16, verification: u32, chunks: &[Vec<u8>]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(COMMON + chunks.iter().map(Vec::len).sum::<usize>());
    bytes.extend_from_slice(&source.to_be_bytes());
    bytes.extend_from_slice(&destination.to_be_bytes());
    bytes.extend_from_slice(&verification.to_be_bytes());
    bytes.extend_from_slice(&0_u32.to_be_bytes());
    for chunk in chunks {
        bytes.extend_from_slice(chunk);
    }
    let sum = crc32c(&bytes);
    bytes[8..12].copy_from_slice(&sum.to_le_bytes());
    bytes
}

fn chunk(kind: u8, body: &[u8]) -> Vec<u8> {
    let length = u16::try_from(4 + body.len()).unwrap();
    let pad = (4 - (body.len() % 4)) % 4;
    let mut bytes = Vec::with_capacity(4 + body.len() + pad);
    bytes.push(kind);
    bytes.push(0);
    bytes.extend_from_slice(&length.to_be_bytes());
    bytes.extend_from_slice(body);
    bytes.extend(std::iter::repeat_n(0, pad));
    bytes
}

fn init_body(tag: u32) -> Vec<u8> {
    let mut body = vec![0_u8; 16];
    body[0..4].copy_from_slice(&tag.to_be_bytes());
    body[4..8].copy_from_slice(&65_536_u32.to_be_bytes());
    body[8..10].copy_from_slice(&8_u16.to_be_bytes());
    body[10..12].copy_from_slice(&8_u16.to_be_bytes());
    body[12..16].copy_from_slice(&1_u32.to_be_bytes());
    body
}

fn init_ack_body(tag: u32, cookie: &[u8]) -> Vec<u8> {
    let mut body = init_body(tag);
    let length = u16::try_from(4 + cookie.len()).unwrap();
    body.extend_from_slice(&7_u16.to_be_bytes());
    body.extend_from_slice(&length.to_be_bytes());
    body.extend_from_slice(cookie);
    body
}

fn data_body(tsn: u32, payload: &[u8]) -> Vec<u8> {
    let mut body = vec![0_u8; 12 + payload.len()];
    body[0..4].copy_from_slice(&tsn.to_be_bytes());
    body[12..].copy_from_slice(payload);
    body
}

fn sack_body(cumulative_tsn: u32) -> Vec<u8> {
    let mut body = vec![0_u8; 12];
    body[0..4].copy_from_slice(&cumulative_tsn.to_be_bytes());
    body[4..8].copy_from_slice(&65_536_u32.to_be_bytes());
    body
}

fn data_payload(body: &[u8]) -> &[u8] {
    &body[12..]
}

fn cumulative(body: &[u8]) -> u32 {
    u32::from_be_bytes([body[0], body[1], body[2], body[3]])
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = 0xffff_ffff_u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82f6_3b78 & mask);
        }
    }
    !crc
}

async fn send_packet(socket: &UdpSocket, bytes: impl AsRef<[u8]>) {
    socket.send(bytes.as_ref()).await.unwrap();
}

async fn recv_packet(socket: &UdpSocket) -> Packet {
    let mut buffer = [0_u8; 256];
    let size = tokio::time::timeout(std::time::Duration::from_secs(2), socket.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    parse(&buffer[..size])
}

fn parse(bytes: &[u8]) -> Packet {
    assert!(bytes.len() >= COMMON);
    let mut check = bytes.to_vec();
    let stored = u32::from_le_bytes([check[8], check[9], check[10], check[11]]);
    check[8..12].fill(0);
    assert_eq!(crc32c(&check), stored, "CRC32c");
    let mut chunks = Vec::new();
    let mut offset = COMMON;
    while offset + 4 <= bytes.len() {
        let kind = bytes[offset];
        let length = usize::from(u16::from_be_bytes([bytes[offset + 2], bytes[offset + 3]]));
        assert!(length >= 4);
        assert!(offset + length <= bytes.len());
        let body = bytes[offset + 4..offset + length].to_vec();
        chunks.push(Chunk { kind, body });
        offset += (length + 3) & !3;
    }
    Packet { chunks }
}
