//! Userspace TCP handshake over an already open UDP socket.
//!
//! This is not a catalog transport. Catalog `tcp` stays on the kernel socket.
//! The header is 20 bytes with no options. The window stays constant. The
//! checksum covers the IPv4 pseudo-header, the header, and the payload.
//! Retransmission and congestion stay unused: each segment is sent once.

use tokio::net::UdpSocket;

const HEADER: usize = 20;
const WINDOW: u16 = 1024;
const FLAG_FIN: u8 = 0x01;
const FLAG_SYN: u8 = 0x02;
const FLAG_ACK: u8 = 0x10;

#[tokio::test(flavor = "current_thread")]
async fn one_byte_crosses_the_udp_loopback_and_the_side_closes() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client_addr = client.local_addr().unwrap();
    client.connect(server_addr).await.unwrap();
    server.connect(client_addr).await.unwrap();

    let client_isn = 1000_u32;
    let server_isn = 5000_u32;
    send_segment(&client, segment(client_isn, 0, FLAG_SYN, &[])).await;
    let syn = recv_segment(&server).await;
    assert_eq!(syn.flags, FLAG_SYN);
    assert!(syn.payload.is_empty());

    send_segment(
        &server,
        segment(
            server_isn,
            client_isn.wrapping_add(1),
            FLAG_SYN | FLAG_ACK,
            &[],
        ),
    )
    .await;
    let syn_ack = recv_segment(&client).await;
    assert_eq!(syn_ack.flags, FLAG_SYN | FLAG_ACK);
    assert_eq!(syn_ack.ack, client_isn.wrapping_add(1));

    send_segment(
        &client,
        segment(
            client_isn.wrapping_add(1),
            server_isn.wrapping_add(1),
            FLAG_ACK,
            &[],
        ),
    )
    .await;
    let ack = recv_segment(&server).await;
    assert_eq!(ack.flags, FLAG_ACK);

    let payload = [0x7a];
    send_segment(
        &client,
        segment(
            client_isn.wrapping_add(1),
            server_isn.wrapping_add(1),
            FLAG_ACK,
            &payload,
        ),
    )
    .await;
    let data = recv_segment(&server).await;
    assert_eq!(data.payload, payload);
    assert_eq!(data.window, WINDOW);

    send_segment(
        &server,
        segment(
            server_isn.wrapping_add(1),
            client_isn.wrapping_add(2),
            FLAG_ACK,
            &[],
        ),
    )
    .await;
    let data_ack = recv_segment(&client).await;
    assert_eq!(data_ack.ack, client_isn.wrapping_add(2));

    send_segment(
        &client,
        segment(
            client_isn.wrapping_add(2),
            server_isn.wrapping_add(1),
            FLAG_FIN | FLAG_ACK,
            &[],
        ),
    )
    .await;
    let fin = recv_segment(&server).await;
    assert_eq!(fin.flags, FLAG_FIN | FLAG_ACK);
    assert!(fin.payload.is_empty());
}

struct Segment {
    flags: u8,
    ack: u32,
    window: u16,
    payload: Vec<u8>,
}

fn segment(seq: u32, ack: u32, flags: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0_u8; HEADER + payload.len()];
    bytes[4..8].copy_from_slice(&seq.to_be_bytes());
    bytes[8..12].copy_from_slice(&ack.to_be_bytes());
    bytes[12] = 5 << 4;
    bytes[13] = flags;
    bytes[14..16].copy_from_slice(&WINDOW.to_be_bytes());
    bytes[HEADER..].copy_from_slice(payload);
    let sum = checksum(&bytes);
    bytes[16..18].copy_from_slice(&sum.to_be_bytes());
    bytes
}

fn checksum(segment: &[u8]) -> u16 {
    let mut sum = add(0, &pseudo(segment.len()));
    sum = add(sum, segment);
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}

fn pseudo(segment_len: usize) -> [u8; 12] {
    let mut bytes = [0_u8; 12];
    bytes[0..4].copy_from_slice(&[127, 0, 0, 1]);
    bytes[4..8].copy_from_slice(&[127, 0, 0, 1]);
    bytes[9] = 6;
    let length = u16::try_from(segment_len).unwrap();
    bytes[10..12].copy_from_slice(&length.to_be_bytes());
    bytes
}

fn add(mut sum: u32, bytes: &[u8]) -> u32 {
    let mut index = 0;
    while index + 1 < bytes.len() {
        sum += u32::from(u16::from_be_bytes([bytes[index], bytes[index + 1]]));
        index += 2;
    }
    if index < bytes.len() {
        sum += u32::from(bytes[index]) << 8;
    }
    sum
}

async fn send_segment(socket: &UdpSocket, bytes: impl AsRef<[u8]>) {
    socket.send(bytes.as_ref()).await.unwrap();
}

async fn recv_segment(socket: &UdpSocket) -> Segment {
    let mut buffer = [0_u8; 64];
    let size = tokio::time::timeout(std::time::Duration::from_secs(2), socket.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    parse(&buffer[..size])
}

fn parse(bytes: &[u8]) -> Segment {
    assert!(bytes.len() >= HEADER);
    let data_offset = usize::from(bytes[12] >> 4) * 4;
    assert_eq!(data_offset, HEADER);
    let flags = bytes[13];
    let window = u16::from_be_bytes([bytes[14], bytes[15]]);
    let ack = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    let stored = u16::from_be_bytes([bytes[16], bytes[17]]);
    let mut check = bytes.to_vec();
    check[16] = 0;
    check[17] = 0;
    assert_eq!(checksum(&check), stored);
    Segment {
        flags,
        ack,
        window,
        payload: bytes[HEADER..].to_vec(),
    }
}
