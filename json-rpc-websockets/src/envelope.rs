//! Project WebSocket envelope. A TCP stream may hold more than one frame.
//!
//! Header: `WSU2`, version `1`, kind, then a big-endian `u32` length. The
//! payload follows. Kinds are text `1`, binary `2`, close `3`, ping `4`,
//! pong `5`. This is not RFC 6455.

use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_tcp::{ConnectionFraming, Decode};
use json_rpc_transport::TransportError;

const MAGIC: &[u8] = b"WSU2";
const VERSION: u8 = 1;
const HEADER: usize = 10;
const CONTROL_MAX: usize = 125;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Text = 1,
    Binary = 2,
    Close = 3,
    Ping = 4,
    Pong = 5,
}

impl Kind {
    fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::Text),
            2 => Some(Self::Binary),
            3 => Some(Self::Close),
            4 => Some(Self::Ping),
            5 => Some(Self::Pong),
            _ => None,
        }
    }

    fn is_control(self) -> bool {
        matches!(self, Self::Close | Self::Ping | Self::Pong)
    }
}

/// `WSU2` frames around one JSON document each.
#[derive(Clone, Copy, Debug, Default)]
pub struct EnvelopeCodec;

impl ConnectionFraming for EnvelopeCodec {
    fn encode_document(&self, document: &[u8]) -> Result<Vec<u8>, TransportError> {
        if document.len() > MAX_MESSAGE_BYTES {
            return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
        }
        let kind = if std::str::from_utf8(document).is_ok() {
            Kind::Text
        } else {
            Kind::Binary
        };
        encode_frame(kind, document)
    }

    fn encode_ping(&self) -> Result<Vec<u8>, TransportError> {
        encode_frame(Kind::Ping, b"#json-rpc-control-ping")
    }

    fn encode_pong(&self, payload: &[u8]) -> Result<Vec<u8>, TransportError> {
        encode_frame(Kind::Pong, payload)
    }

    fn encode_close(&self) -> Result<Vec<u8>, TransportError> {
        encode_frame(Kind::Close, &[])
    }

    fn decode(&self, buffer: &mut Vec<u8>) -> Result<Decode, TransportError> {
        if buffer.len() < HEADER {
            return Ok(Decode::Need);
        }
        if &buffer[..4] != MAGIC {
            return Err(TransportError::new("invalid WebSocket frame magic"));
        }
        if buffer[4] != VERSION {
            return Err(TransportError::new("unsupported WebSocket frame version"));
        }
        let kind = Kind::from_byte(buffer[5])
            .ok_or_else(|| TransportError::new("unknown WebSocket frame kind"))?;
        let mut len_bytes = [0_u8; 4];
        len_bytes.copy_from_slice(&buffer[6..10]);
        let len = u32::from_be_bytes(len_bytes) as usize;
        if len > MAX_MESSAGE_BYTES {
            return Err(TransportError::new("frame exceeds MAX_MESSAGE_BYTES"));
        }
        if kind.is_control() && (len > CONTROL_MAX || (kind == Kind::Close && len == 1)) {
            return Err(TransportError::new(
                "invalid WebSocket control frame payload length",
            ));
        }
        let total = HEADER + len;
        if buffer.len() < total {
            return Ok(Decode::Need);
        }
        let rest = buffer.split_off(total);
        let frame = std::mem::replace(buffer, rest);
        let payload = frame[HEADER..].to_vec();
        match kind {
            Kind::Text => {
                if std::str::from_utf8(&payload).is_err() {
                    return Err(TransportError::new("invalid WebSocket text payload"));
                }
                Ok(Decode::Document(payload))
            }
            Kind::Binary => Ok(Decode::Document(payload)),
            Kind::Close => Ok(Decode::Close),
            Kind::Ping => Ok(Decode::Ping(payload)),
            Kind::Pong => Ok(Decode::Pong(payload)),
        }
    }
}

fn encode_frame(kind: Kind, payload: &[u8]) -> Result<Vec<u8>, TransportError> {
    if kind.is_control()
        && (payload.len() > CONTROL_MAX || (kind == Kind::Close && payload.len() == 1))
    {
        return Err(TransportError::new(
            "invalid WebSocket control frame payload length",
        ));
    }
    let len = u32::try_from(payload.len())
        .map_err(|_| TransportError::new("frame exceeds MAX_MESSAGE_BYTES"))?;
    let mut bytes = Vec::with_capacity(HEADER + payload.len());
    bytes.extend_from_slice(MAGIC);
    bytes.push(VERSION);
    bytes.push(kind as u8);
    bytes.extend_from_slice(&len.to_be_bytes());
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_frames_stay_in_one_buffer_and_close_is_its_own_frame() {
        let codec = EnvelopeCodec;
        let mut buffer = codec.encode_document(br#"{"a":1}"#).unwrap();
        assert_eq!(&buffer[..4], b"WSU2");
        buffer.extend(codec.encode_document(br#"{"b":2}"#).unwrap());
        assert_eq!(
            codec.decode(&mut buffer).unwrap(),
            Decode::Document(br#"{"a":1}"#.to_vec())
        );
        assert_eq!(
            codec.decode(&mut buffer).unwrap(),
            Decode::Document(br#"{"b":2}"#.to_vec())
        );
        assert_eq!(codec.decode(&mut buffer).unwrap(), Decode::Need);

        let mut close = codec.encode_close().unwrap();
        close.extend(codec.encode_document(br#"{"c":3}"#).unwrap());
        assert_eq!(codec.decode(&mut close).unwrap(), Decode::Close);
        assert_eq!(
            codec.decode(&mut close).unwrap(),
            Decode::Document(br#"{"c":3}"#.to_vec())
        );
    }

    #[test]
    fn a_close_payload_of_one_byte_is_rejected() {
        let mut frame = Vec::new();
        frame.extend_from_slice(b"WSU2");
        frame.push(1);
        frame.push(3);
        frame.extend_from_slice(&1_u32.to_be_bytes());
        frame.push(0);
        assert!(EnvelopeCodec.decode(&mut frame).is_err());
    }
}
