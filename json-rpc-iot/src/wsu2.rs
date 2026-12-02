//! Private `WSU2` frame. Magic, version, kind, big-endian length, then payload.
//!
//! Kinds are text `1`, binary `2`, close `3`, ping `4`, pong `5`. This is not
//! RFC 6455. One broker message carries one frame.

use json_rpc_core::MAX_MESSAGE_BYTES;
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

/// One decoded frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Frame {
    /// Text or binary application payload.
    Document(Vec<u8>),
    /// The peer closed the broker session.
    Close,
    /// Ignored control traffic.
    Control,
}

pub(crate) fn encode_document(document: &[u8]) -> Result<Vec<u8>, TransportError> {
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

pub(crate) fn decode_frame(bytes: &[u8]) -> Result<Frame, TransportError> {
    if bytes.len() < HEADER {
        return Err(TransportError::new("invalid WebSocket frame"));
    }
    if &bytes[..4] != MAGIC {
        return Err(TransportError::new("invalid WebSocket frame magic"));
    }
    if bytes[4] != VERSION {
        return Err(TransportError::new("unsupported WebSocket frame version"));
    }
    let kind = Kind::from_byte(bytes[5])
        .ok_or_else(|| TransportError::new("unknown WebSocket frame kind"))?;
    let mut len_bytes = [0_u8; 4];
    len_bytes.copy_from_slice(&bytes[6..10]);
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
    if bytes.len() != total {
        return Err(TransportError::new("invalid WebSocket frame"));
    }
    let payload = bytes[HEADER..].to_vec();
    match kind {
        Kind::Text => {
            if std::str::from_utf8(&payload).is_err() {
                return Err(TransportError::new("invalid WebSocket text payload"));
            }
            Ok(Frame::Document(payload))
        }
        Kind::Binary => Ok(Frame::Document(payload)),
        Kind::Close => Ok(Frame::Close),
        Kind::Ping | Kind::Pong => Ok(Frame::Control),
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
    use json_rpc_core::MAX_MESSAGE_BYTES;

    #[test]
    fn a_text_document_is_a_ten_byte_header_and_the_same_bytes() {
        let frame = encode_document(br#"{"a":1}"#).unwrap();
        assert_eq!(&frame[..4], b"WSU2");
        assert_eq!(frame[4], 1);
        assert_eq!(frame[5], 1);
        assert_eq!(u32::from_be_bytes(frame[6..10].try_into().unwrap()), 7);
        assert_eq!(&frame[10..], br#"{"a":1}"#);
        assert_eq!(
            decode_frame(&frame).unwrap(),
            Frame::Document(br#"{"a":1}"#.to_vec())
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
        let error = decode_frame(&frame).unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid WebSocket control frame payload length"
        );
    }

    #[test]
    fn limits_name_the_document_and_the_frame() {
        let document = vec![b'a'; MAX_MESSAGE_BYTES + 1];
        assert_eq!(
            encode_document(&document).unwrap_err().to_string(),
            "document exceeds MAX_MESSAGE_BYTES"
        );
        let mut frame = Vec::new();
        frame.extend_from_slice(b"WSU2");
        frame.push(1);
        frame.push(1);
        frame.extend_from_slice(&((MAX_MESSAGE_BYTES as u32).saturating_add(1)).to_be_bytes());
        assert_eq!(
            decode_frame(&frame).unwrap_err().to_string(),
            "frame exceeds MAX_MESSAGE_BYTES"
        );
    }
}
