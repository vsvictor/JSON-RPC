//! Stream detection for one HTTP body.
//!
//! A unary document has no added newline. A stream call is written with
//! [`LineFraming`]: one JSON document and a trailing `\n` per frame.

use bytes::Bytes;
use json_rpc_transport::{FrameBoundary, LineFraming, StreamFraming};
use serde_json::Value;

/// `options.stream` is set. The reader and the writer follow that flag.
pub(crate) fn request_is_stream(body: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let Some(stream) = value
        .get("options")
        .and_then(|options| options.get("stream"))
    else {
        return false;
    };
    !matches!(stream, Value::Bool(false) | Value::Null)
}

/// One stream frame. The newline is the [`LineFraming`] boundary.
pub(crate) fn framed_document(frame: &[u8]) -> Bytes {
    let mut bytes = Vec::with_capacity(frame.len().saturating_add(1));
    bytes.extend_from_slice(frame);
    if !bytes.ends_with(b"\n") {
        bytes.push(b'\n');
    }
    Bytes::from(bytes)
}

/// Complete lines already in `buffer`. A partial tail stays buffered.
pub(crate) fn take_lines(buffer: &mut Vec<u8>) -> Vec<Bytes> {
    let mut ready = Vec::new();
    while let Ok(FrameBoundary::Frame(size)) = LineFraming.boundary(buffer) {
        let frame: Vec<u8> = buffer.drain(..size).collect();
        ready.push(Bytes::from(frame));
    }
    ready
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_stream_call_is_framed() {
        assert!(!request_is_stream(
            br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}"#
        ));
        assert!(!request_is_stream(
            br#"{"jsonrpc":"3.0","method":"echo","params":["ok"],"id":4}"#
        ));
        assert!(!request_is_stream(
            br#"{"jsonrpc":"3.0","method":"echo","id":5,"options":{"stream":false}}"#
        ));
        assert!(request_is_stream(
            br#"{"jsonrpc":"3.0","method":"once","params":{},"id":7,"options":{"stream":true}}"#
        ));
        assert!(!request_is_stream(
            br#"[{"jsonrpc":"3.0","method":"logs","id":1,"options":{"stream":true}}]"#
        ));
        let framed = framed_document(br#"{"jsonrpc":"3.0"}"#);
        assert!(framed.ends_with(b"\n"));
        assert!(!framed[..framed.len() - 1].contains(&b'\n'));
        let mut buffer = b"{\"a\":1}\n{\"b\":2}".to_vec();
        let lines = take_lines(&mut buffer);
        assert_eq!(lines.len(), 1);
        assert_eq!(&buffer, b"{\"b\":2}");
    }
}
