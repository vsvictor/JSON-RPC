//! Wire codecs for the datagram family.
//!
//! UDP and UDP-Lite share the `JRP2` header. RTP carries the document after a
//! 12-byte header and 9 bytes of metadata. Control on that socket is one
//! compound RTCP packet: an empty RR (type 201), one SDES CNAME, then the APP
//! (`JRP2`, type 204) for ack, ping, and pong. RUDP uses the `RUDP` header. A
//! transport ack packet has an empty payload: a JSON `ack` stays in the
//! document and is not written into the ack packet.
//!
//! `ws-*` puts one `WSU2` frame in that payload. The frame is the project
//! envelope: magic `WSU2`, version 1, a kind, and a big-endian length.

use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::TransportError;

pub(crate) const KIND_REQUEST: u8 = 1;
pub(crate) const KIND_RESPONSE: u8 = 2;
pub(crate) const KIND_ACK: u8 = 3;
pub(crate) const KIND_PING: u8 = 4;
pub(crate) const KIND_PONG: u8 = 5;

const UDP_MAGIC: &[u8] = b"JRP2";
const UDP_VERSION: u8 = 1;
const UDP_HEADER: usize = 20;
const UDP_MAX_PAYLOAD: usize = 65_507 - UDP_HEADER;

const RUDP_MAGIC: &[u8] = b"RUDP";
const RUDP_VERSION: u8 = 1;
const RUDP_HEADER: usize = 24;
const RUDP_MAX_PAYLOAD: usize = 65_507 - RUDP_HEADER;

const RTP_VERSION: u8 = 2;
const RTP_HEADER: usize = 12;
const RTP_PAYLOAD_TYPE: u8 = 96;
const RTP_METADATA: usize = 9;
const RTP_MAX_PAYLOAD: usize = 65_507 - RTP_HEADER;

const RTCP_RR_TYPE: u8 = 201;
const RTCP_SDES_TYPE: u8 = 202;
const RTCP_PACKET_TYPE: u8 = 204;
const RTCP_NAME: &[u8] = b"JRP2";
const RTCP_CNAME: &[u8] = b"json-rpc@local";
const RTCP_CNAME_LEN: u8 = 14;
const RTCP_RR_LEN: usize = 8;
const RTCP_SDES_LEN: usize = 28;
const RTCP_APP_LEN: usize = 20;
const RTCP_APP_AT: usize = RTCP_RR_LEN + RTCP_SDES_LEN;
const RTCP_LEN: usize = RTCP_APP_AT + RTCP_APP_LEN;

const WSU2_MAGIC: &[u8] = b"WSU2";
const WSU2_VERSION: u8 = 1;
const WSU2_HEADER: usize = 10;
const WSU2_CONTROL_MAX: usize = 125;
const WSU2_TEXT: u8 = 1;
const WSU2_BINARY: u8 = 2;
const WSU2_CLOSE: u8 = 3;
const WSU2_PING: u8 = 4;
const WSU2_PONG: u8 = 5;

/// Which datagram header wraps one payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wire {
    /// `JRP2` on UDP or UDP-Lite.
    Udp,
    /// RTP plus compound RTCP on the same UDP socket.
    Rtp,
    /// `RUDP`.
    Rudp,
    /// The datagram is the payload. DCCP has no extra header.
    Dccp,
}

/// Raw JSON, or one `WSU2` frame around that JSON.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wrap {
    /// The payload is the JSON document.
    Raw,
    /// The payload is one `WSU2` frame.
    Wsu2,
}

/// One decoded datagram after the family header, before the envelope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Inbound {
    /// Transport correlation. `None` on DCCP, which has no packet id.
    pub id: Option<u64>,
    /// Packet number `encode_packet` already writes, used to order a `"3.0"`
    /// stream. `JRP2` stores the packet id (`u64`); the `u16` at bytes 6–7
    /// stays zero. RUDP stores its `u32` sequence. RTP stores its `u16`
    /// sequence. DCCP and RTCP APP have no such number.
    pub order: Option<u64>,
    /// [`KIND_REQUEST`], [`KIND_RESPONSE`], [`KIND_ACK`], [`KIND_PING`], or [`KIND_PONG`].
    pub kind: u8,
    /// Document bytes, or empty for a transport control packet.
    pub payload: Vec<u8>,
}

/// What the envelope produced from a request or response payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum App {
    /// One JSON document.
    Document(Vec<u8>),
    /// `WSU2` ping. The reply is a pong frame, not a JSON document.
    Ping(Vec<u8>),
    /// `WSU2` pong. A waiting client ping completes. Otherwise the reader ignores it.
    Pong,
    /// `WSU2` close. The session ends.
    Close,
}

/// UDP-Lite checksum coverage (RFC 3828).
///
/// `0` is full coverage. A partial value is at least 8 bytes so the UDP-Lite
/// header stays inside the checksum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UdpLiteConfig {
    /// Coverage requested for outbound packets.
    pub send_checksum_coverage: u16,
    /// Minimum coverage required for inbound packets.
    pub recv_checksum_coverage: u16,
}

impl Default for UdpLiteConfig {
    fn default() -> Self {
        Self {
            send_checksum_coverage: 8,
            recv_checksum_coverage: 8,
        }
    }
}

impl UdpLiteConfig {
    /// Rejects a coverage of 1..=7.
    ///
    /// # Errors
    ///
    /// [`TransportError`] naming the field when coverage is neither 0 nor at
    /// least 8.
    pub fn validate(self) -> Result<(), TransportError> {
        check_coverage(self.send_checksum_coverage, "send_checksum_coverage")?;
        check_coverage(self.recv_checksum_coverage, "recv_checksum_coverage")?;
        Ok(())
    }
}

fn check_coverage(value: u16, field: &str) -> Result<(), TransportError> {
    if value == 0 || value >= 8 {
        Ok(())
    } else {
        Err(TransportError::new(format!(
            "UDP-Lite {field} must be 0 (full coverage) or at least 8 bytes"
        )))
    }
}

pub(crate) fn encode_packet(
    wire: Wire,
    kind: u8,
    packet_id: u64,
    sequence: u32,
    ssrc: u32,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    match wire {
        Wire::Udp => encode_udp(kind, packet_id, payload),
        Wire::Rtp => {
            if matches!(kind, KIND_ACK | KIND_PING | KIND_PONG) {
                encode_rtcp(rtcp_kind(kind), ssrc, packet_id)
            } else {
                encode_rtp(kind, sequence as u16, ssrc, packet_id, payload)
            }
        }
        Wire::Rudp => encode_rudp(kind, sequence, packet_id, payload),
        Wire::Dccp => {
            if payload.len() > MAX_MESSAGE_BYTES {
                return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
            }
            Ok(payload.to_vec())
        }
    }
}

pub(crate) fn decode_packet(wire: Wire, bytes: &[u8]) -> Result<Inbound, TransportError> {
    match wire {
        Wire::Udp => decode_udp(bytes),
        Wire::Rtp => decode_rtp_family(bytes),
        Wire::Rudp => decode_rudp(bytes),
        Wire::Dccp => {
            if bytes.len() > MAX_MESSAGE_BYTES {
                return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
            }
            Ok(Inbound {
                id: None,
                order: None,
                kind: KIND_REQUEST,
                payload: bytes.to_vec(),
            })
        }
    }
}

pub(crate) fn encode_wsu2_document(document: &[u8]) -> Result<Vec<u8>, TransportError> {
    if document.len() > MAX_MESSAGE_BYTES {
        return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
    }
    let kind = if std::str::from_utf8(document).is_ok() {
        WSU2_TEXT
    } else {
        WSU2_BINARY
    };
    encode_wsu2(kind, document)
}

pub(crate) fn encode_wsu2_pong(payload: &[u8]) -> Result<Vec<u8>, TransportError> {
    encode_wsu2(WSU2_PONG, payload)
}

pub(crate) fn encode_wsu2_ping(payload: &[u8]) -> Result<Vec<u8>, TransportError> {
    encode_wsu2(WSU2_PING, payload)
}

pub(crate) fn decode_app(wrap: Wrap, payload: &[u8]) -> Result<App, TransportError> {
    match wrap {
        Wrap::Raw => Ok(App::Document(payload.to_vec())),
        Wrap::Wsu2 => decode_wsu2(payload),
    }
}

fn rtcp_kind(kind: u8) -> u8 {
    match kind {
        KIND_ACK => 1,
        KIND_PING => 2,
        KIND_PONG => 3,
        _ => 1,
    }
}

fn rtp_kind_from_rtcp(kind: u8) -> Result<u8, TransportError> {
    match kind {
        1 => Ok(KIND_ACK),
        2 => Ok(KIND_PING),
        3 => Ok(KIND_PONG),
        _ => Err(TransportError::new("unknown RTCP control kind")),
    }
}

fn encode_udp(kind: u8, packet_id: u64, payload: &[u8]) -> Result<Vec<u8>, TransportError> {
    if payload.len() > UDP_MAX_PAYLOAD {
        return Err(TransportError::new("UDP payload exceeds transport limit"));
    }
    let mut bytes = Vec::with_capacity(UDP_HEADER + payload.len());
    bytes.extend_from_slice(UDP_MAGIC);
    bytes.push(UDP_VERSION);
    bytes.push(kind);
    bytes.extend_from_slice(&0_u16.to_be_bytes());
    bytes.extend_from_slice(&packet_id.to_be_bytes());
    bytes.extend_from_slice(&u32_len(payload)?);
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

fn decode_udp(bytes: &[u8]) -> Result<Inbound, TransportError> {
    if bytes.len() < UDP_HEADER {
        return Err(TransportError::new("UDP packet too short"));
    }
    if &bytes[..4] != UDP_MAGIC {
        return Err(TransportError::new("invalid UDP transport magic"));
    }
    if bytes[4] != UDP_VERSION {
        return Err(TransportError::new("unsupported UDP transport version"));
    }
    let kind = known_kind(bytes[5])?;
    let payload_len = read_u32(bytes, 16)? as usize;
    if payload_len != bytes.len() - UDP_HEADER {
        return Err(TransportError::new("UDP payload length mismatch"));
    }
    let packet_id = read_u64(bytes, 8)?;
    Ok(Inbound {
        id: Some(packet_id),
        order: Some(packet_id),
        kind,
        payload: bytes[UDP_HEADER..].to_vec(),
    })
}

fn encode_rudp(
    kind: u8,
    sequence: u32,
    packet_id: u64,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    if payload.len() > RUDP_MAX_PAYLOAD {
        return Err(TransportError::new("RUDP payload exceeds transport limit"));
    }
    let mut bytes = Vec::with_capacity(RUDP_HEADER + payload.len());
    bytes.extend_from_slice(RUDP_MAGIC);
    bytes.push(RUDP_VERSION);
    bytes.push(kind);
    bytes.extend_from_slice(&sequence.to_be_bytes());
    bytes.extend_from_slice(&packet_id.to_be_bytes());
    bytes.extend_from_slice(&u32_len(payload)?);
    bytes.extend_from_slice(&0_u16.to_be_bytes());
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

fn decode_rudp(bytes: &[u8]) -> Result<Inbound, TransportError> {
    if bytes.len() < RUDP_HEADER {
        return Err(TransportError::new("RUDP packet too short"));
    }
    if &bytes[..4] != RUDP_MAGIC {
        return Err(TransportError::new("invalid RUDP transport magic"));
    }
    if bytes[4] != RUDP_VERSION {
        return Err(TransportError::new("unsupported RUDP transport version"));
    }
    let kind = known_kind(bytes[5])?;
    let sequence = read_u32(bytes, 6)?;
    let payload_len = read_u32(bytes, 18)? as usize;
    if payload_len != bytes.len() - RUDP_HEADER {
        return Err(TransportError::new("RUDP payload length mismatch"));
    }
    Ok(Inbound {
        id: Some(read_u64(bytes, 10)?),
        order: Some(u64::from(sequence)),
        kind,
        payload: bytes[RUDP_HEADER..].to_vec(),
    })
}

fn encode_rtp(
    kind: u8,
    sequence: u16,
    ssrc: u32,
    message_id: u64,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    if !matches!(kind, KIND_REQUEST | KIND_RESPONSE) {
        return Err(TransportError::new("unknown RTP packet kind"));
    }
    let payload_len = RTP_METADATA + payload.len();
    if payload_len > RTP_MAX_PAYLOAD {
        return Err(TransportError::new("RTP payload exceeds transport limit"));
    }
    let mut bytes = Vec::with_capacity(RTP_HEADER + payload_len);
    bytes.push(RTP_VERSION << 6);
    bytes.push(RTP_PAYLOAD_TYPE);
    bytes.extend_from_slice(&sequence.to_be_bytes());
    bytes.extend_from_slice(&0_u32.to_be_bytes());
    bytes.extend_from_slice(&ssrc.to_be_bytes());
    bytes.push(kind);
    bytes.extend_from_slice(&message_id.to_be_bytes());
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

fn encode_rtcp(kind: u8, ssrc: u32, message_id: u64) -> Result<Vec<u8>, TransportError> {
    if !matches!(kind, 1 | 2 | 3) {
        return Err(TransportError::new("unknown RTCP control kind"));
    }
    debug_assert_eq!(RTCP_CNAME.len(), usize::from(RTCP_CNAME_LEN));
    let mut bytes = Vec::with_capacity(RTCP_LEN);
    bytes.push(RTP_VERSION << 6);
    bytes.push(RTCP_RR_TYPE);
    bytes.extend_from_slice(&1_u16.to_be_bytes());
    bytes.extend_from_slice(&ssrc.to_be_bytes());
    bytes.push((RTP_VERSION << 6) | 1);
    bytes.push(RTCP_SDES_TYPE);
    bytes.extend_from_slice(&6_u16.to_be_bytes());
    bytes.extend_from_slice(&ssrc.to_be_bytes());
    bytes.push(1);
    bytes.push(RTCP_CNAME_LEN);
    bytes.extend_from_slice(RTCP_CNAME);
    bytes.extend_from_slice(&[0, 0, 0, 0]);
    bytes.push((RTP_VERSION << 6) | (kind & 0x1f));
    bytes.push(RTCP_PACKET_TYPE);
    bytes.extend_from_slice(&4_u16.to_be_bytes());
    bytes.extend_from_slice(&ssrc.to_be_bytes());
    bytes.extend_from_slice(RTCP_NAME);
    bytes.extend_from_slice(&message_id.to_be_bytes());
    debug_assert_eq!(bytes.len(), RTCP_LEN);
    Ok(bytes)
}

fn decode_rtp_family(bytes: &[u8]) -> Result<Inbound, TransportError> {
    if bytes.get(1).is_some_and(|second| (200..=204).contains(second)) {
        return decode_rtcp(bytes);
    }
    decode_rtp(bytes)
}

fn decode_rtp(bytes: &[u8]) -> Result<Inbound, TransportError> {
    if bytes.len() < RTP_HEADER + RTP_METADATA {
        return Err(TransportError::new("RTP packet too short"));
    }
    if bytes[0] >> 6 != RTP_VERSION {
        return Err(TransportError::new("unsupported RTP version"));
    }
    if bytes[1] != RTP_PAYLOAD_TYPE {
        return Err(TransportError::new("unexpected RTP payload type"));
    }
    let kind = match bytes[RTP_HEADER] {
        KIND_REQUEST | KIND_RESPONSE => bytes[RTP_HEADER],
        _ => return Err(TransportError::new("unknown RTP packet kind")),
    };
    Ok(Inbound {
        id: Some(read_u64(bytes, RTP_HEADER + 1)?),
        order: Some(u64::from(read_u16(bytes, 2)?)),
        kind,
        payload: bytes[RTP_HEADER + RTP_METADATA..].to_vec(),
    })
}

fn decode_rtcp(bytes: &[u8]) -> Result<Inbound, TransportError> {
    if bytes.len() != RTCP_LEN {
        return Err(TransportError::new(
            "RTCP control packet must be exactly 56 bytes",
        ));
    }
    if bytes[0] >> 6 != RTP_VERSION {
        return Err(TransportError::new("unsupported RTCP version"));
    }
    // RC is the low five bits of the RR header. The APP subtype lives in the
    // next subpacket and is not this check.
    if bytes[0] & 0x1f != 0 {
        return Err(TransportError::new(
            "unexpected RTCP RR reception report count",
        ));
    }
    if bytes[1] != RTCP_RR_TYPE {
        return Err(TransportError::new(
            "RTCP compound packet must start with RR",
        ));
    }
    if read_u16(bytes, 2)? != 1 {
        return Err(TransportError::new("unexpected RTCP RR length"));
    }
    let rr_ssrc = read_u32(bytes, 4)?;
    let sdes = &bytes[RTCP_RR_LEN..RTCP_APP_AT];
    if sdes[0] != 0x81 {
        return Err(TransportError::new("unexpected RTCP SDES source count"));
    }
    if sdes[1] != RTCP_SDES_TYPE {
        return Err(TransportError::new("unexpected RTCP SDES type"));
    }
    if read_u16(sdes, 2)? != 6 {
        return Err(TransportError::new("unexpected RTCP SDES length"));
    }
    if read_u32(sdes, 4)? != rr_ssrc {
        return Err(TransportError::new("RTCP RR and SDES SSRC differ"));
    }
    if sdes[8] != 1 {
        return Err(TransportError::new("unexpected RTCP SDES item type"));
    }
    if sdes[9] != RTCP_CNAME_LEN {
        return Err(TransportError::new("unexpected RTCP SDES item length"));
    }
    if &sdes[10..24] != RTCP_CNAME {
        return Err(TransportError::new("unexpected RTCP SDES CNAME"));
    }
    if sdes[24..] != [0, 0, 0, 0] {
        return Err(TransportError::new("unexpected RTCP SDES end"));
    }
    let app = &bytes[RTCP_APP_AT..];
    if app[0] >> 6 != RTP_VERSION {
        return Err(TransportError::new("unsupported RTCP version"));
    }
    if app[1] != RTCP_PACKET_TYPE {
        return Err(TransportError::new("unexpected RTCP packet type"));
    }
    if read_u16(app, 2)? != 4 {
        return Err(TransportError::new("unexpected RTCP APP length"));
    }
    if read_u32(app, 4)? != rr_ssrc {
        return Err(TransportError::new("RTCP RR and APP SSRC differ"));
    }
    if &app[8..12] != RTCP_NAME {
        return Err(TransportError::new("invalid RTCP APP name"));
    }
    Ok(Inbound {
        id: Some(read_u64(app, 12)?),
        order: None,
        kind: rtp_kind_from_rtcp(app[0] & 0x1f)?,
        payload: Vec::new(),
    })
}

fn encode_wsu2(kind: u8, payload: &[u8]) -> Result<Vec<u8>, TransportError> {
    if is_wsu2_control(kind)
        && (payload.len() > WSU2_CONTROL_MAX || (kind == WSU2_CLOSE && payload.len() == 1))
    {
        return Err(TransportError::new(
            "invalid WebSocket control frame payload length",
        ));
    }
    if payload.len() > MAX_MESSAGE_BYTES {
        return Err(TransportError::new("frame exceeds MAX_MESSAGE_BYTES"));
    }
    let mut bytes = Vec::with_capacity(WSU2_HEADER + payload.len());
    bytes.extend_from_slice(WSU2_MAGIC);
    bytes.push(WSU2_VERSION);
    bytes.push(kind);
    bytes.extend_from_slice(&u32_len(payload)?);
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

fn decode_wsu2(bytes: &[u8]) -> Result<App, TransportError> {
    if bytes.len() < WSU2_HEADER {
        return Err(TransportError::new("WebSocket frame too short"));
    }
    if &bytes[..4] != WSU2_MAGIC {
        return Err(TransportError::new("invalid WebSocket frame magic"));
    }
    if bytes[4] != WSU2_VERSION {
        return Err(TransportError::new("unsupported WebSocket frame version"));
    }
    let kind = bytes[5];
    if !matches!(
        kind,
        WSU2_TEXT | WSU2_BINARY | WSU2_CLOSE | WSU2_PING | WSU2_PONG
    ) {
        return Err(TransportError::new("unknown WebSocket frame kind"));
    }
    let payload_len = read_u32(bytes, 6)? as usize;
    if payload_len > MAX_MESSAGE_BYTES {
        return Err(TransportError::new("frame exceeds MAX_MESSAGE_BYTES"));
    }
    if is_wsu2_control(kind)
        && (payload_len > WSU2_CONTROL_MAX || (kind == WSU2_CLOSE && payload_len == 1))
    {
        return Err(TransportError::new(
            "invalid WebSocket control frame payload length",
        ));
    }
    if payload_len != bytes.len() - WSU2_HEADER {
        return Err(TransportError::new("WebSocket payload length mismatch"));
    }
    let payload = bytes[WSU2_HEADER..].to_vec();
    match kind {
        WSU2_TEXT => {
            if std::str::from_utf8(&payload).is_err() {
                return Err(TransportError::new("invalid WebSocket text payload"));
            }
            Ok(App::Document(payload))
        }
        WSU2_BINARY => Ok(App::Document(payload)),
        WSU2_CLOSE => Ok(App::Close),
        WSU2_PING => Ok(App::Ping(payload)),
        WSU2_PONG => Ok(App::Pong),
        _ => Err(TransportError::new("unknown WebSocket frame kind")),
    }
}

fn is_wsu2_control(kind: u8) -> bool {
    matches!(kind, WSU2_CLOSE | WSU2_PING | WSU2_PONG)
}

fn known_kind(kind: u8) -> Result<u8, TransportError> {
    if matches!(
        kind,
        KIND_REQUEST | KIND_RESPONSE | KIND_ACK | KIND_PING | KIND_PONG
    ) {
        Ok(kind)
    } else {
        Err(TransportError::new("unknown datagram packet kind"))
    }
}

fn u32_len(payload: &[u8]) -> Result<[u8; 4], TransportError> {
    let len = u32::try_from(payload.len())
        .map_err(|_| TransportError::new("document exceeds MAX_MESSAGE_BYTES"))?;
    Ok(len.to_be_bytes())
}

fn read_u16(bytes: &[u8], at: usize) -> Result<u16, TransportError> {
    let slice = bytes
        .get(at..at + 2)
        .ok_or_else(|| TransportError::new("packet too short"))?;
    let mut buf = [0_u8; 2];
    buf.copy_from_slice(slice);
    Ok(u16::from_be_bytes(buf))
}

fn read_u32(bytes: &[u8], at: usize) -> Result<u32, TransportError> {
    let slice = bytes
        .get(at..at + 4)
        .ok_or_else(|| TransportError::new("packet too short"))?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(slice);
    Ok(u32::from_be_bytes(buf))
}

fn read_u64(bytes: &[u8], at: usize) -> Result<u64, TransportError> {
    let slice = bytes
        .get(at..at + 8)
        .ok_or_else(|| TransportError::new("packet too short"))?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(slice);
    Ok(u64::from_be_bytes(buf))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unary_2_0_document_is_the_udp_payload() {
        let document = br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}"#;
        let packet = encode_packet(Wire::Udp, KIND_REQUEST, 1, 0, 0, document).unwrap();
        assert_eq!(&packet[UDP_HEADER..], document);
        assert!(!packet[UDP_HEADER..].contains(&b'\n'));
        let frame = encode_wsu2_document(document).unwrap();
        assert_eq!(&frame[..4], b"WSU2");
        assert_eq!(frame[4], WSU2_VERSION);
        assert_eq!(frame[5], WSU2_TEXT);
        assert_eq!(&frame[WSU2_HEADER..], document);
    }

    #[test]
    fn udp_request_bytes_match_the_workspace_header() {
        let packet = encode_udp(KIND_REQUEST, 1, b"{}").unwrap();
        assert_eq!(
            packet,
            [
                b'J', b'R', b'P', b'2', 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, b'{', b'}',
            ]
        );
        let decoded = decode_udp(&packet).unwrap();
        assert_eq!(decoded.kind, KIND_REQUEST);
        assert_eq!(decoded.order, Some(1));
        assert_eq!(decoded.payload, b"{}");
    }

    #[test]
    fn packet_order_is_the_number_the_header_already_stores() {
        let udp = encode_packet(Wire::Udp, KIND_RESPONSE, 4, 9, 0, b"{}").unwrap();
        let decoded = decode_packet(Wire::Udp, &udp).unwrap();
        assert_eq!(decoded.order, Some(4));
        assert_eq!(&udp[6..8], &[0, 0]);

        let rudp = encode_packet(Wire::Rudp, KIND_RESPONSE, 4, 9, 0, b"{}").unwrap();
        assert_eq!(decode_packet(Wire::Rudp, &rudp).unwrap().order, Some(9));

        let rtp = encode_packet(Wire::Rtp, KIND_RESPONSE, 4, 9, 1, b"{}").unwrap();
        assert_eq!(decode_packet(Wire::Rtp, &rtp).unwrap().order, Some(9));

        let dccp = encode_packet(Wire::Dccp, KIND_RESPONSE, 4, 9, 0, b"{}").unwrap();
        assert_eq!(decode_packet(Wire::Dccp, &dccp).unwrap().order, None);
    }

    #[test]
    fn a_json_ack_stays_in_the_udp_payload_and_the_transport_ack_is_empty() {
        let document = br#"{"jsonrpc":"4.0","ack":{"progress":1},"id":1}"#;
        let packet = encode_udp(KIND_REQUEST, 3, document).unwrap();
        assert_eq!(packet[5], KIND_REQUEST);
        assert_eq!(&packet[UDP_HEADER..], document);
        let ack = encode_udp(KIND_ACK, 3, b"").unwrap();
        assert_eq!(ack.len(), UDP_HEADER);
        assert_eq!(ack[5], KIND_ACK);
        assert!(!ack.contains(&b'{'));
    }

    #[test]
    fn rtp_document_and_rtcp_ack_use_different_packets() {
        let rtp = encode_rtp(KIND_REQUEST, 1, 0x4a52_5032, 7, b"{}").unwrap();
        assert_eq!(rtp[0], 0x80);
        assert_eq!(rtp[1], RTP_PAYLOAD_TYPE);
        assert_eq!(rtp[RTP_HEADER], KIND_REQUEST);
        assert_eq!(&rtp[RTP_HEADER + RTP_METADATA..], b"{}");
        let document = decode_rtp_family(&rtp).unwrap();
        assert_eq!(document.kind, KIND_REQUEST);
        assert_eq!(document.payload, b"{}");
        for second in 200..=204 {
            let mut marked = rtp.clone();
            marked[1] = second;
            assert!(decode_rtp_family(&marked).is_err());
        }
        for (kind, subtype) in [(KIND_ACK, 1_u8), (KIND_PING, 2), (KIND_PONG, 3)] {
            let ack = encode_packet(Wire::Rtp, kind, 7, 0, 0x4a52_5032, b"").unwrap();
            assert_eq!(ack.len(), 56);
            assert_eq!(ack.len(), RTCP_LEN);
            assert_eq!(ack[0], 0x80);
            assert_eq!(ack[1], RTCP_RR_TYPE);
            assert_eq!(&ack[2..4], &1_u16.to_be_bytes());
            assert_eq!(ack[8], 0x81);
            assert_eq!(ack[9], RTCP_SDES_TYPE);
            assert_eq!(&ack[10..12], &6_u16.to_be_bytes());
            assert_eq!(&ack[4..8], &ack[12..16]);
            assert_eq!(ack[16], 1);
            assert_eq!(ack[17], RTCP_CNAME_LEN);
            assert_eq!(&ack[18..32], RTCP_CNAME);
            assert_eq!(&ack[32..36], &[0, 0, 0, 0]);
            assert_eq!(ack[RTCP_APP_AT] >> 6, RTP_VERSION);
            assert_eq!(ack[RTCP_APP_AT] & 0x1f, subtype);
            assert_eq!(ack[RTCP_APP_AT + 1], RTCP_PACKET_TYPE);
            assert_eq!(&ack[RTCP_APP_AT + 8..RTCP_APP_AT + 12], b"JRP2");
            assert_eq!(&ack[4..8], &ack[RTCP_APP_AT + 4..RTCP_APP_AT + 8]);
            assert!(!ack.contains(&b'{'));
            let decoded = decode_rtp_family(&ack).unwrap();
            assert_eq!(decoded.kind, kind);
            assert!(decoded.payload.is_empty());
            assert_eq!(decoded.id, Some(7));
        }
        let ack = encode_rtcp(1, 0x4a52_5032, 7).unwrap();
        let mut other_name = ack.clone();
        other_name[18] = b'x';
        assert!(decode_rtp_family(&other_name).is_err());
        let mut second_chunk = ack.clone();
        second_chunk[8] = 0x82;
        assert!(decode_rtp_family(&second_chunk).is_err());
        let mut other_item = ack.clone();
        other_item[16] = 2;
        assert!(decode_rtp_family(&other_item).is_err());
        let mut old = Vec::new();
        old.extend_from_slice(&ack[..RTCP_RR_LEN]);
        old.extend_from_slice(&ack[RTCP_APP_AT..]);
        assert_eq!(old.len(), 28);
        let error = decode_rtp_family(&old).unwrap_err();
        assert_eq!(
            error.to_string(),
            "RTCP control packet must be exactly 56 bytes"
        );
        let lone = ack[RTCP_APP_AT..].to_vec();
        assert_eq!(lone.len(), RTCP_APP_LEN);
        let error = decode_rtp_family(&lone).unwrap_err();
        assert_eq!(
            error.to_string(),
            "RTCP control packet must be exactly 56 bytes"
        );
        let mut rc_one = ack.clone();
        rc_one[0] = 0x81;
        let error = decode_rtp_family(&rc_one).unwrap_err();
        assert_eq!(
            error.to_string(),
            "unexpected RTCP RR reception report count"
        );
        println!("witness rtcp: RR, SDES CNAME, APP JRP2, 56 bytes; data 0x80 type 96");
    }

    #[test]
    fn rudp_header_is_twenty_four_bytes() {
        let packet = encode_rudp(KIND_RESPONSE, 4, 9, b"{}").unwrap();
        assert_eq!(&packet[..4], b"RUDP");
        assert_eq!(packet.len(), RUDP_HEADER + 2);
        assert_eq!(read_u32(&packet, 6).unwrap(), 4);
        assert_eq!(&packet[RUDP_HEADER..], b"{}");
    }

    #[test]
    fn wsu2_wraps_the_json_document_without_a_new_kind() {
        let document = br#"{"jsonrpc":"2.0","method":"echo","id":1}"#;
        let frame = encode_wsu2_document(document).unwrap();
        assert_eq!(&frame[..4], b"WSU2");
        assert_eq!(frame[4], 1);
        assert_eq!(frame[5], WSU2_TEXT);
        assert_eq!(&frame[WSU2_HEADER..], document);
        assert!(matches!(decode_wsu2(&frame).unwrap(), App::Document(body) if body == document));
    }

    #[test]
    fn a_close_payload_of_one_byte_is_rejected() {
        let mut frame = Vec::new();
        frame.extend_from_slice(b"WSU2");
        frame.push(1);
        frame.push(WSU2_CLOSE);
        frame.extend_from_slice(&1_u32.to_be_bytes());
        frame.push(0);
        let error = decode_wsu2(&frame).unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid WebSocket control frame payload length"
        );
    }

    #[test]
    fn udp_lite_coverage_rejects_a_partial_header() {
        let error = UdpLiteConfig {
            send_checksum_coverage: 7,
            recv_checksum_coverage: 8,
        }
        .validate()
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "UDP-Lite send_checksum_coverage must be 0 (full coverage) or at least 8 bytes"
        );
        assert!(UdpLiteConfig::default().validate().is_ok());
        assert!(
            UdpLiteConfig {
                send_checksum_coverage: 0,
                recv_checksum_coverage: 0,
            }
            .validate()
            .is_ok()
        );
    }
}
