//! Wire codecs for the datagram family.
//!
//! UDP carries the `JRP2` header. RTP carries the document after a
//! 12-byte header and 9 bytes of metadata. The frame `encode_rtp` writes
//! keeps bit X clear. A received packet with bit X set has one RFC 8285
//! extension after that header, and the metadata follows the extension
//! length. `RTP/AVP` and `RTP/AVPF` leave that frame clear. `RTP/SAVP` and
//! `RTP/SAVPF` encrypt the bytes after the header with AES-CM and append a
//! 10-byte HMAC-SHA1 tag. The caller passes the master key beside that
//! protected profile. Control on that socket is one compound RTCP packet:
//! an empty RR (type 201), one SDES CNAME, then the APP (`JRP2`, type 204)
//! for ack, ping, and pong. RTCP stays clear.
//! RUDP uses the `RUDP` header. A transport ack packet has an empty payload:
//! a JSON `ack` stays in the document and is not written into the ack packet.
//!
//! `ws-*` puts one `WSU2` frame in that payload. The frame is the project
//! envelope: magic `WSU2`, version 1, a kind, and a big-endian length.

use aes::Aes128;
use ctr::Ctr128BE;
use ctr::cipher::{KeyIvInit, StreamCipher};
use hmac::{Hmac, Mac};
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::TransportError;
use sha1::Sha1;

type Aes128Ctr = Ctr128BE<Aes128>;
type HmacSha1 = Hmac<Sha1>;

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
const RTP_EXT_ONE_BYTE: u16 = 0xBEDE;
/// Two-byte form: `0x100` in the high 12 bits. The low 4 bits are app bits.
const RTP_EXT_TWO_BYTE: u16 = 0x100;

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
    /// `JRP2` on UDP.
    Udp,
    /// RTP plus compound RTCP on the same UDP socket.
    Rtp,
    /// `RUDP`.
    Rudp,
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
    /// Transport correlation. Absent when the packet has no id.
    pub id: Option<u64>,
    /// Packet number `encode_packet` already writes, used to order a `"3.0"`
    /// stream. `JRP2` stores the packet id (`u64`); the `u16` at bytes 6–7
    /// stays zero. RUDP stores its `u32` sequence. RTP stores its `u16`
    /// sequence. RTCP APP has no such number.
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
    }
}

pub(crate) fn decode_packet(wire: Wire, bytes: &[u8]) -> Result<Inbound, TransportError> {
    match wire {
        Wire::Udp => decode_udp(bytes),
        Wire::Rtp => decode_rtp_family(bytes),
        Wire::Rudp => decode_rudp(bytes),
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
    let document_at = rtp_document_at(bytes)?;
    if bytes.len() < document_at + RTP_METADATA {
        return Err(TransportError::new("RTP packet too short"));
    }
    let kind = match bytes[document_at] {
        KIND_REQUEST | KIND_RESPONSE => bytes[document_at],
        _ => return Err(TransportError::new("unknown RTP packet kind")),
    };
    Ok(Inbound {
        id: Some(read_u64(bytes, document_at + 1)?),
        order: Some(u64::from(read_u16(bytes, 2)?)),
        kind,
        payload: bytes[document_at + RTP_METADATA..].to_vec(),
    })
}

/// Kind, the 8-byte id, and the document.
///
/// Bit X clear: they start at byte 12. Bit X set: one extension header of
/// 4 bytes and its length in 32-bit words stand in between. CC is not this
/// step, so that header follows the 12-byte RTP header.
fn rtp_document_at(bytes: &[u8]) -> Result<usize, TransportError> {
    if bytes[0] & 0x10 == 0 {
        return Ok(RTP_HEADER);
    }
    let ext_at = RTP_HEADER;
    if bytes.len() < ext_at + 4 {
        return Err(TransportError::new("RTP packet too short"));
    }
    let profile = u16::from_be_bytes([bytes[ext_at], bytes[ext_at + 1]]);
    let words = usize::from(u16::from_be_bytes([bytes[ext_at + 2], bytes[ext_at + 3]]));
    let body_at = ext_at + 4;
    let document_at = body_at + words * 4;
    if bytes.len() < document_at {
        return Err(TransportError::new("RTP packet too short"));
    }
    walk_rtp_extension(profile, &bytes[body_at..document_at]);
    Ok(document_at)
}

/// Element walk inside one extension. The document stays after `body`.
///
/// A `0x00` byte is padding: it is not an id and it has no length. An
/// unknown local id is skipped by its own length. One-byte id 15 and
/// two-byte id 0 with a length above 0 stop the walk. The length field of
/// those two is ignored. Neither drops the packet.
fn walk_rtp_extension(profile: u16, body: &[u8]) {
    if profile == RTP_EXT_ONE_BYTE {
        walk_one_byte_extension(body);
    } else if profile >> 4 == RTP_EXT_TWO_BYTE {
        walk_two_byte_extension(body);
    }
}

fn walk_one_byte_extension(body: &[u8]) {
    let mut index = 0;
    while index < body.len() {
        let byte = body[index];
        if byte == 0 {
            index += 1;
            continue;
        }
        let id = byte >> 4;
        if id == 0 || id == 15 {
            break;
        }
        let next = index + 2 + usize::from(byte & 0x0f);
        if next > body.len() {
            break;
        }
        index = next;
    }
}

fn walk_two_byte_extension(body: &[u8]) {
    let mut index = 0;
    while index < body.len() {
        if body[index] == 0 {
            // Padding when the next byte is absent or 0. A following
            // length above 0 is id 0: stop, and do not consume that length.
            if body.get(index + 1).copied().unwrap_or(0) > 0 {
                break;
            }
            index += 1;
            continue;
        }
        let Some(length) = body.get(index + 1).copied() else {
            break;
        };
        let next = index + 2 + usize::from(length);
        if next > body.len() {
            break;
        }
        index = next;
    }
}

const SRTP_TAG: usize = 10;
const SRTP_ENC_KEY: usize = 16;
const SRTP_AUTH_KEY: usize = 20;
const SRTP_SALT: usize = 14;
/// Replay window and rollover are not this step, so the index uses ROC 0.
const SRTP_ROC: u32 = 0;
const SRTP_LABEL_ENC: u8 = 0x00;
const SRTP_LABEL_AUTH: u8 = 0x01;
const SRTP_LABEL_SALT: u8 = 0x02;
const SRTP_KEY_REJECTED: &str = "SRTP key is not accepted";
const SRTP_DECRYPT_FAILED: &str = "SRTP decryption failed";

/// Profile of one RTP data frame.
///
/// `Avp` and `Avpf` are the clear frame. `Savp` and `Savpf` are the same
/// protected frame. Feedback and header extensions are not this choice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RtpProfile {
    /// Clear `RTP/AVP`.
    Avp,
    /// Clear `RTP/AVPF`. The bytes match [`Self::Avp`].
    Avpf,
    /// Protected `RTP/SAVP`.
    Savp,
    /// Protected `RTP/SAVPF`. The bytes match [`Self::Savp`].
    Savpf,
}

impl RtpProfile {
    const fn protects(self) -> bool {
        matches!(self, Self::Savp | Self::Savpf)
    }
}

/// Master key and master salt passed beside a protected profile.
///
/// Debug and Display do not print the key.
#[derive(Clone, Copy)]
pub(crate) struct SrtpMaster {
    key: [u8; 16],
    salt: [u8; 14],
}

impl SrtpMaster {
    /// Accept a 16-byte master key and a 14-byte master salt.
    ///
    /// # Errors
    ///
    /// Another length returns `SRTP key is not accepted`. The raw master key
    /// is not used as the AES key.
    pub(crate) fn new(key: &[u8], salt: &[u8]) -> Result<Self, TransportError> {
        let key = key
            .try_into()
            .map_err(|_| TransportError::new(SRTP_KEY_REJECTED))?;
        let salt = salt
            .try_into()
            .map_err(|_| TransportError::new(SRTP_KEY_REJECTED))?;
        Ok(Self { key, salt })
    }

    fn session(self) -> SrtpSession {
        SrtpSession {
            enc: prf::<SRTP_ENC_KEY>(self.key, self.salt, SRTP_LABEL_ENC),
            auth: prf::<SRTP_AUTH_KEY>(self.key, self.salt, SRTP_LABEL_AUTH),
            salt: prf::<SRTP_SALT>(self.key, self.salt, SRTP_LABEL_SALT),
        }
    }
}

impl std::fmt::Debug for SrtpMaster {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SRTP master")
    }
}

impl std::fmt::Display for SrtpMaster {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SRTP master")
    }
}

struct SrtpSession {
    enc: [u8; SRTP_ENC_KEY],
    auth: [u8; SRTP_AUTH_KEY],
    salt: [u8; SRTP_SALT],
}

/// Encode one RTP data frame.
///
/// A clear profile ignores `master` and does not read a key from the
/// process. A protected profile without a master key does not yield a frame.
///
/// # Errors
///
/// The clear-frame errors of `encode_rtp`, or `SRTP key is not accepted`
/// when `RTP/SAVP` or `RTP/SAVPF` has no master key.
pub(crate) fn encode_rtp_profile(
    profile: RtpProfile,
    master: Option<&SrtpMaster>,
    kind: u8,
    sequence: u16,
    ssrc: u32,
    message_id: u64,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    if !profile.protects() {
        return encode_rtp(kind, sequence, ssrc, message_id, payload);
    }
    let master = master.ok_or_else(|| TransportError::new(SRTP_KEY_REJECTED))?;
    if RTP_METADATA + payload.len() + SRTP_TAG > RTP_MAX_PAYLOAD {
        return Err(TransportError::new("RTP payload exceeds transport limit"));
    }
    let mut bytes = encode_rtp(kind, sequence, ssrc, message_id, payload)?;
    let session = master.session();
    let iv = srtp_iv(&session.salt, ssrc, sequence);
    apply_aes_cm(&session.enc, &iv, &mut bytes[RTP_HEADER..]);
    let tag = srtp_tag(&session.auth, &bytes)?;
    bytes.extend_from_slice(&tag);
    Ok(bytes)
}

/// Decode one RTP data frame for `profile`.
///
/// A clear profile ignores `master`. A protected profile checks the tag
/// before it decrypts. RTCP is not this function.
///
/// # Errors
///
/// The clear-frame errors of `decode_rtp`, `SRTP key is not accepted` when
/// a protected profile has no master key, or `SRTP decryption failed` when
/// the tag does not match.
pub(crate) fn decode_rtp_profile(
    profile: RtpProfile,
    master: Option<&SrtpMaster>,
    bytes: &[u8],
) -> Result<Inbound, TransportError> {
    if !profile.protects() {
        return decode_rtp(bytes);
    }
    let master = master.ok_or_else(|| TransportError::new(SRTP_KEY_REJECTED))?;
    if bytes.len() < RTP_HEADER + RTP_METADATA + SRTP_TAG {
        return Err(TransportError::new("RTP packet too short"));
    }
    if bytes[0] >> 6 != RTP_VERSION {
        return Err(TransportError::new("unsupported RTP version"));
    }
    if bytes[1] != RTP_PAYLOAD_TYPE {
        return Err(TransportError::new("unexpected RTP payload type"));
    }
    let tag_at = bytes.len() - SRTP_TAG;
    let session = master.session();
    if !srtp_tag_matches(&session.auth, &bytes[..tag_at], &bytes[tag_at..]) {
        return Err(TransportError::new(SRTP_DECRYPT_FAILED));
    }
    let mut body = bytes[RTP_HEADER..tag_at].to_vec();
    let iv = srtp_iv(&session.salt, read_u32(bytes, 8)?, read_u16(bytes, 2)?);
    apply_aes_cm(&session.enc, &iv, &mut body);
    let kind = match body.first().copied() {
        Some(kind @ (KIND_REQUEST | KIND_RESPONSE)) => kind,
        _ => return Err(TransportError::new("unknown RTP packet kind")),
    };
    Ok(Inbound {
        id: Some(read_u64(&body, 1)?),
        order: Some(u64::from(read_u16(bytes, 2)?)),
        kind,
        payload: body[RTP_METADATA..].to_vec(),
    })
}

/// §4.3. `key_id` is the label plus six zero octets (`index DIV 0` is 0),
/// right-aligned on the 14-byte master salt. AES-CM then uses that block
/// as the counter, keyed by the master key. The master key is not `k_e`.
fn prf<const N: usize>(master_key: [u8; 16], master_salt: [u8; 14], label: u8) -> [u8; N] {
    let mut iv = [0_u8; 16];
    iv[..SRTP_SALT].copy_from_slice(&master_salt);
    iv[7] ^= label;
    let mut out = [0_u8; N];
    apply_aes_cm(&master_key, &iv, &mut out);
    out
}

/// `IV = (k_s * 2^16) XOR (SSRC * 2^64) XOR (i * 2^16)` with `i = ROC || SEQ`.
fn srtp_iv(session_salt: &[u8; SRTP_SALT], ssrc: u32, sequence: u16) -> [u8; 16] {
    let mut iv = [0_u8; 16];
    iv[..SRTP_SALT].copy_from_slice(session_salt);
    iv[4] ^= (ssrc >> 24) as u8;
    iv[5] ^= (ssrc >> 16) as u8;
    iv[6] ^= (ssrc >> 8) as u8;
    iv[7] ^= ssrc as u8;
    iv[8] ^= (SRTP_ROC >> 24) as u8;
    iv[9] ^= (SRTP_ROC >> 16) as u8;
    iv[10] ^= (SRTP_ROC >> 8) as u8;
    iv[11] ^= SRTP_ROC as u8;
    iv[12] ^= (sequence >> 8) as u8;
    iv[13] ^= sequence as u8;
    iv
}

fn apply_aes_cm(key: &[u8; 16], iv: &[u8; 16], buf: &mut [u8]) {
    let mut cipher = Aes128Ctr::new(&(*key).into(), &(*iv).into());
    cipher.apply_keystream(buf);
}

fn srtp_tag(auth: &[u8; SRTP_AUTH_KEY], packet: &[u8]) -> Result<[u8; SRTP_TAG], TransportError> {
    let mut mac = HmacSha1::new_from_slice(auth)
        .map_err(|_| TransportError::new(SRTP_DECRYPT_FAILED))?;
    mac.update(packet);
    mac.update(&SRTP_ROC.to_be_bytes());
    let full = mac.finalize().into_bytes();
    let mut tag = [0_u8; SRTP_TAG];
    tag.copy_from_slice(&full[..SRTP_TAG]);
    Ok(tag)
}

fn srtp_tag_matches(auth: &[u8; SRTP_AUTH_KEY], packet: &[u8], tag: &[u8]) -> bool {
    let Ok(computed) = srtp_tag(auth, packet) else {
        return false;
    };
    if tag.len() != computed.len() {
        return false;
    }
    let mut diff = 0_u8;
    for (left, right) in computed.iter().zip(tag.iter()) {
        diff |= left ^ right;
    }
    diff == 0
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
    fn rtp_header_extension_returns_the_document_after_the_words() {
        let document = br#"{"k":1}"#;
        let clear = encode_rtp(KIND_REQUEST, 1, 0x4a52_5032, 7, document).unwrap();
        assert_eq!(clear[0], 0x80);
        assert_eq!(clear[1], RTP_PAYLOAD_TYPE);
        assert_eq!(&clear[4..8], &[0, 0, 0, 0]);
        assert_eq!(clear[RTP_HEADER], KIND_REQUEST);
        let decoded = decode_rtp(&clear).unwrap();
        assert_eq!(decoded.kind, KIND_REQUEST);
        assert_eq!(decoded.id, Some(7));
        assert_eq!(decoded.payload, document);

        // Pad, unknown ids 1 and 14, pad. Data length is the nibble plus 1.
        let one_byte = [0x00, 0x10, 0xA1, 0xE1, 0xB2, 0xB3, 0x00, 0x00];
        let one = rtp_with_extension(0xBEDE, &one_byte, document);
        assert_eq!(one[0], 0x90);
        let decoded = decode_rtp(&one).unwrap();
        assert_eq!(decoded.id, Some(7));
        assert_eq!(decoded.payload, document);

        // Id 1 with no data, unknown id 255, then padding.
        let two_byte = [0x01, 0x00, 0xFF, 0x01, 0xEE, 0x00, 0x00, 0x00];
        let two = rtp_with_extension(0x1000, &two_byte, document);
        assert_eq!(two[0], 0x90);
        let decoded = decode_rtp(&two).unwrap();
        assert_eq!(decoded.id, Some(7));
        assert_eq!(decoded.payload, document);

        // Id 15: the length nibble is ignored and the document stays put.
        let id_15 = [0x20, 0x11, 0xFF, 0x01, 0x02, 0x03, 0x04, 0x05];
        let stopped = rtp_with_extension(0xBEDE, &id_15, document);
        let decoded = decode_rtp(&stopped).unwrap();
        assert_eq!(decoded.id, Some(7));
        assert_eq!(decoded.payload, document);

        // Two-byte id 0 with a length above 0. That length is not consumed.
        let id_0 = [0x09, 0x01, 0x42, 0x00, 0x1E, 0xAA, 0xBB, 0xCC];
        let stopped = rtp_with_extension(0x1000, &id_0, document);
        let decoded = decode_rtp(&stopped).unwrap();
        assert_eq!(decoded.id, Some(7));
        assert_eq!(decoded.payload, document);

        let mut short_header = vec![0x90, RTP_PAYLOAD_TYPE];
        short_header.extend_from_slice(&[0; 12]);
        assert_eq!(short_header.len(), 14);
        let error = decode_rtp(&short_header).unwrap_err();
        assert_eq!(error.to_string(), "RTP packet too short");

        let mut short_length = vec![0x90, RTP_PAYLOAD_TYPE, 0, 1, 0, 0, 0, 0, 0x4a, 0x52, 0x50, 0x32];
        short_length.extend_from_slice(&0xBEDEu16.to_be_bytes());
        short_length.extend_from_slice(&10u16.to_be_bytes());
        short_length.extend_from_slice(&[0; 8]);
        assert_eq!(short_length.len(), 24);
        let error = decode_rtp(&short_length).unwrap_err();
        assert_eq!(error.to_string(), "RTP packet too short");
    }

    fn rtp_with_extension(profile: u16, extension: &[u8], document: &[u8]) -> Vec<u8> {
        assert_eq!(extension.len() % 4, 0);
        let words = u16::try_from(extension.len() / 4).unwrap();
        let mut bytes = Vec::new();
        bytes.push(0x90);
        bytes.push(RTP_PAYLOAD_TYPE);
        bytes.extend_from_slice(&1u16.to_be_bytes());
        bytes.extend_from_slice(&0u32.to_be_bytes());
        bytes.extend_from_slice(&0x4a52_5032u32.to_be_bytes());
        bytes.extend_from_slice(&profile.to_be_bytes());
        bytes.extend_from_slice(&words.to_be_bytes());
        bytes.extend_from_slice(extension);
        bytes.push(KIND_REQUEST);
        bytes.extend_from_slice(&7u64.to_be_bytes());
        bytes.extend_from_slice(document);
        bytes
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
    fn avp_frames_stay_clear_and_savp_returns_its_payload() {
        let avp_a = br#"{"jsonrpc":"4.0","method":"echo","params":["avp-a"],"id":1}"#;
        let avp_b = br#"{"jsonrpc":"4.0","method":"echo","params":["avp-b"],"id":2}"#;
        let frame_a = encode_rtp_profile(
            RtpProfile::Avp,
            None,
            KIND_REQUEST,
            1,
            0x4a52_5032,
            11,
            avp_a,
        )
        .unwrap();
        let frame_b = encode_rtp_profile(
            RtpProfile::Avp,
            None,
            KIND_RESPONSE,
            2,
            0x4a52_5032,
            12,
            avp_b,
        )
        .unwrap();
        let avp_again = encode_rtp_profile(
            RtpProfile::Avpf,
            None,
            KIND_REQUEST,
            1,
            0x4a52_5032,
            11,
            avp_a,
        )
        .unwrap();
        assert_eq!(frame_a, avp_again);
        let avpf_b = encode_rtp_profile(
            RtpProfile::Avpf,
            None,
            KIND_RESPONSE,
            2,
            0x4a52_5032,
            12,
            avp_b,
        )
        .unwrap();
        assert_eq!(frame_b, avpf_b);
        let keyed = encode_rtp_profile(
            RtpProfile::Avp,
            Some(&rfc_master()),
            KIND_REQUEST,
            1,
            0x4a52_5032,
            11,
            avp_a,
        )
        .unwrap();
        assert_eq!(keyed, frame_a);
        for (frame, document) in [
            (frame_a.as_slice(), avp_a.as_slice()),
            (frame_b.as_slice(), avp_b.as_slice()),
        ] {
            assert_eq!(frame[0], 0x80);
            assert_eq!(frame[1], RTP_PAYLOAD_TYPE);
            assert_eq!(&frame[4..8], &[0, 0, 0, 0]);
            assert!(frame.windows(document.len()).any(|part| part == document));
            let decoded = decode_rtp_profile(RtpProfile::Avp, None, frame).unwrap();
            assert_eq!(decoded.payload, document);
        }
        let decoded_b = decode_rtp_profile(RtpProfile::Avpf, None, &frame_b).unwrap();
        assert_eq!(decoded_b.payload, avp_b);

        let master = rfc_master();
        assert_eq!(format!("{master:?}"), "SRTP master");
        assert_eq!(master.to_string(), "SRTP master");
        let session = master.session();
        assert_eq!(
            session.enc,
            hex_array("C61E7A93744F39EE10734AFE3FF7A087")
        );
        assert_ne!(session.enc, master.key);
        assert_eq!(
            session.auth,
            hex_array("CEBE321F6FF7716B6FD4AB49AF256A156D38BAA4")
        );
        assert_eq!(session.salt, hex_array("30CBBC08863D8C85D49DB34A9AE1"));
        let mut block = [0_u8; 16];
        apply_aes_cm(
            &hex_array("2B7E151628AED2A6ABF7158809CF4F3C"),
            &hex_array("F0F1F2F3F4F5F6F7F8F9FAFBFCFD0000"),
            &mut block,
        );
        assert_eq!(block, hex_array("E03EAD0935C95E80E166B16DD92B4EB4"));

        let savp_doc = br#"{"jsonrpc":"4.0","method":"echo","params":["savp"],"id":3}"#;
        let savpf_doc = br#"{"jsonrpc":"4.0","method":"echo","params":["savpf"],"id":4}"#;
        let savp = encode_rtp_profile(
            RtpProfile::Savp,
            Some(&master),
            KIND_REQUEST,
            7,
            0x4a52_5032,
            21,
            savp_doc,
        )
        .unwrap();
        let savpf = encode_rtp_profile(
            RtpProfile::Savpf,
            Some(&master),
            KIND_RESPONSE,
            8,
            0x4a52_5032,
            22,
            savpf_doc,
        )
        .unwrap();
        let same_savp = encode_rtp_profile(
            RtpProfile::Savpf,
            Some(&master),
            KIND_REQUEST,
            7,
            0x4a52_5032,
            21,
            savp_doc,
        )
        .unwrap();
        assert_eq!(savp, same_savp);
        let clear = encode_rtp(KIND_REQUEST, 7, 0x4a52_5032, 21, savp_doc).unwrap();
        assert_eq!(&savp[..RTP_HEADER], &clear[..RTP_HEADER]);
        assert_eq!(savp[0], 0x80);
        assert_ne!(&savp[RTP_HEADER..clear.len()], &clear[RTP_HEADER..]);
        assert_eq!(savp.len(), clear.len() + SRTP_TAG);
        for (profile, frame, document) in [
            (RtpProfile::Savp, savp.as_slice(), savp_doc.as_slice()),
            (RtpProfile::Savpf, savpf.as_slice(), savpf_doc.as_slice()),
        ] {
            assert_eq!(frame[0], 0x80);
            assert_eq!(frame[1], RTP_PAYLOAD_TYPE);
            assert!(!frame.contains(&b'{'));
            assert!(!frame.windows(document.len()).any(|part| part == document));
            let decoded = decode_rtp_profile(profile, Some(&master), frame).unwrap();
            assert_eq!(decoded.payload, document);
        }

        for profile in [RtpProfile::Savp, RtpProfile::Savpf] {
            let encode_error = encode_rtp_profile(
                profile,
                None,
                KIND_REQUEST,
                3,
                0x4a52_5032,
                21,
                savp_doc,
            )
            .unwrap_err();
            assert_eq!(encode_error.to_string(), "SRTP key is not accepted");
            let decode_error = decode_rtp_profile(profile, None, &savp).unwrap_err();
            assert_eq!(decode_error.to_string(), "SRTP key is not accepted");
        }
        let mut other_key = hex("E1F97A0D3E018BE0D64FA32C06DE4139");
        other_key[15] ^= 0x01;
        let other = SrtpMaster::new(&other_key, &hex("0EC675AD498AFEEBB6960B3AABE6")).unwrap();
        assert_eq!(
            decode_rtp_profile(RtpProfile::Savp, Some(&other), &savp)
                .unwrap_err()
                .to_string(),
            "SRTP decryption failed"
        );
        let mut corrupt = savpf.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0x01;
        assert_eq!(
            decode_rtp_profile(RtpProfile::Savpf, Some(&master), &corrupt)
                .unwrap_err()
                .to_string(),
            "SRTP decryption failed"
        );
        assert_eq!(
            SrtpMaster::new(&[0; 15], &[0; 14])
                .unwrap_err()
                .to_string(),
            "SRTP key is not accepted"
        );
        assert_eq!(
            SrtpMaster::new(&[0; 16], &[0; 13])
                .unwrap_err()
                .to_string(),
            "SRTP key is not accepted"
        );
        if let Ok(inbound) = decode_rtp(&savp) {
            assert_ne!(inbound.payload.as_slice(), savp_doc.as_slice());
        }
        println!("witness srtp: AVP clear 0x80 type 96; SAVP and SAVPF hide the document");
    }

    fn rfc_master() -> SrtpMaster {
        SrtpMaster::new(
            &hex("E1F97A0D3E018BE0D64FA32C06DE4139"),
            &hex("0EC675AD498AFEEBB6960B3AABE6"),
        )
        .unwrap()
    }

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect()
    }

    fn hex_array<const N: usize>(text: &str) -> [u8; N] {
        hex(text).try_into().unwrap()
    }

}
