//! MQTT application envelope and the AMQP property set.
//!
//! MQTT carries a JSON object. AMQP carries the document or one `WSU2` frame
//! unchanged. Both share the session metadata object.

use bytes::Bytes;
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_transport::TransportError;
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::wsu2::{self, Frame};

/// Lifecycle and application kinds carried in session metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Rpc,
    Open,
    Heartbeat,
    Close,
    Push,
}

impl Kind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Rpc => "rpc",
            Self::Open => "open",
            Self::Heartbeat => "heartbeat",
            Self::Close => "close",
            Self::Push => "push",
        }
    }

    pub(crate) fn control(self) -> bool {
        matches!(self, Self::Open | Self::Heartbeat | Self::Close)
    }

    fn from_name(name: &str) -> Self {
        match name {
            "open" => Self::Open,
            "heartbeat" => Self::Heartbeat,
            "close" => Self::Close,
            "push" => Self::Push,
            _ => Self::Rpc,
        }
    }
}

/// `session.id` and the private reply route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SessionMeta {
    pub id: String,
    pub push_to: String,
}

/// Decoded MQTT application object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MqttMessage {
    pub payload: Vec<u8>,
    pub reply_to: Option<String>,
    pub correlation_id: String,
    pub control: bool,
    pub kind: Kind,
}

/// Fields `lapin` copies onto one AMQP publish. The body is not wrapped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AmqpPublication {
    pub body: Bytes,
    pub content_type: Option<&'static str>,
    pub message_type: &'static str,
    pub correlation_id: String,
    pub reply_to: Option<String>,
    pub session_json: Vec<u8>,
}

/// What the reader should do with one accepted body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AppBody {
    Bytes(Bytes),
    Close,
    Ignore,
    Drop,
}

pub(crate) fn expects_response(document: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(document) else {
        return false;
    };
    if let Some(items) = value.as_array() {
        return items.iter().any(|item| item.get("id").is_some());
    }
    if value.get("method").and_then(Value::as_str) == Some("request.cancel") {
        return false;
    }
    value.get("id").is_some()
}

pub(crate) fn is_terminal(document: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(document) else {
        return false;
    };
    if value.as_array().is_some() {
        return true;
    }
    value.get("result").is_some() || value.get("error").is_some()
}

pub(crate) fn prepare_body(document: &[u8], websocket: bool) -> Result<Bytes, TransportError> {
    if document.len() > MAX_MESSAGE_BYTES {
        return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
    }
    if websocket {
        Ok(Bytes::from(wsu2::encode_document(document)?))
    } else {
        Ok(Bytes::copy_from_slice(document))
    }
}

pub(crate) fn application_body(bytes: &[u8], websocket: bool) -> AppBody {
    if !websocket {
        if bytes.len() > MAX_MESSAGE_BYTES {
            return AppBody::Drop;
        }
        return AppBody::Bytes(Bytes::copy_from_slice(bytes));
    }
    match wsu2::decode_frame(bytes) {
        Ok(Frame::Document(document)) => AppBody::Bytes(Bytes::from(document)),
        Ok(Frame::Close) => AppBody::Close,
        Ok(Frame::Control) => AppBody::Ignore,
        Err(_) => AppBody::Drop,
    }
}

pub(crate) fn encode_mqtt(
    body: &[u8],
    reply_to: Option<&str>,
    correlation_id: &str,
    kind: Kind,
    meta: &SessionMeta,
) -> Result<Vec<u8>, TransportError> {
    if body.len() > MAX_MESSAGE_BYTES.saturating_add(wsu2_header()) {
        return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
    }
    let mut object = Map::new();
    object.insert(
        "payload".to_owned(),
        serde_json::to_value(body)
            .map_err(|_| TransportError::new("MQTT envelope encoding failed"))?,
    );
    if let Some(reply_to) = reply_to {
        object.insert("reply_to".to_owned(), Value::String(reply_to.to_owned()));
    }
    object.insert(
        "correlation_id".to_owned(),
        Value::String(correlation_id.to_owned()),
    );
    object.insert("control".to_owned(), Value::Bool(kind.control()));
    object.insert("metadata".to_owned(), metadata_value(meta, kind));
    serde_json::to_vec(&Value::Object(object))
        .map_err(|_| TransportError::new("MQTT envelope encoding failed"))
}

pub(crate) fn decode_mqtt(bytes: &[u8]) -> Result<MqttMessage, TransportError> {
    let raw: RawEnvelope =
        serde_json::from_slice(bytes).map_err(|_| TransportError::new("MQTT envelope rejected"))?;
    if raw.payload.len() > MAX_MESSAGE_BYTES.saturating_add(wsu2_header()) {
        return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
    }
    Ok(MqttMessage {
        payload: raw.payload,
        reply_to: raw.reply_to,
        correlation_id: raw.correlation_id,
        control: raw.control,
        kind: Kind::from_name(&raw.metadata.kind),
    })
}

pub(crate) fn mqtt_push_to(bytes: &[u8]) -> String {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return String::new();
    };
    value
        .pointer("/metadata/session/push_to")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

pub(crate) fn mqtt_session_id(bytes: &[u8]) -> String {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return String::new();
    };
    value
        .pointer("/metadata/session/id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

pub(crate) fn metadata_push_to(bytes: &[u8]) -> String {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return String::new();
    };
    value
        .pointer("/session/push_to")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

pub(crate) fn metadata_session_id(bytes: &[u8]) -> String {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return String::new();
    };
    value
        .pointer("/session/id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

pub(crate) fn accept_mqtt(retain: bool, payload: &[u8]) -> Option<MqttMessage> {
    if retain {
        return None;
    }
    decode_mqtt(payload).ok()
}

pub(crate) fn amqp_publication(
    document: &[u8],
    kind: Kind,
    correlation_id: &str,
    reply_to: Option<String>,
    websocket: bool,
    meta: &SessionMeta,
) -> Result<AmqpPublication, TransportError> {
    let body = if kind == Kind::Rpc {
        prepare_body(document, websocket)?
    } else if document.len() > MAX_MESSAGE_BYTES {
        return Err(TransportError::new("document exceeds MAX_MESSAGE_BYTES"));
    } else {
        Bytes::copy_from_slice(document)
    };
    let content_type = if kind == Kind::Rpc && !websocket {
        Some("application/json")
    } else {
        None
    };
    let message_type = if kind == Kind::Heartbeat {
        "json-rpc.ping"
    } else {
        "json-rpc"
    };
    Ok(AmqpPublication {
        body,
        content_type,
        message_type,
        correlation_id: correlation_id.to_owned(),
        reply_to,
        session_json: metadata_bytes(meta, kind)?,
    })
}

pub(crate) fn metadata_bytes(meta: &SessionMeta, kind: Kind) -> Result<Vec<u8>, TransportError> {
    serde_json::to_vec(&metadata_value(meta, kind))
        .map_err(|_| TransportError::new("session metadata encoding failed"))
}

fn metadata_value(meta: &SessionMeta, kind: Kind) -> Value {
    serde_json::json!({
        "session": {
            "id": meta.id,
            "push_to": meta.push_to,
        },
        "kind": kind.as_str(),
    })
}

fn wsu2_header() -> usize {
    10
}

#[derive(Deserialize)]
struct RawEnvelope {
    payload: Vec<u8>,
    #[serde(default)]
    reply_to: Option<String>,
    #[serde(default)]
    correlation_id: String,
    #[serde(default)]
    control: bool,
    #[serde(default)]
    metadata: RawMeta,
}

#[derive(Default, Deserialize)]
struct RawMeta {
    #[serde(default)]
    kind: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use json_rpc_core::MAX_MESSAGE_BYTES;

    fn meta() -> SessionMeta {
        SessionMeta {
            id: "550e8400-e29b-41d4-a716-446655440000".to_owned(),
            push_to: "json-rpc/replies/unique-client".to_owned(),
        }
    }

    #[test]
    fn mqtt_request_is_a_byte_array_and_cancel_omits_reply_to() {
        let bytes = encode_mqtt(
            b"{}",
            Some("json-rpc/replies/unique-client"),
            "unique-request",
            Kind::Rpc,
            &meta(),
        )
        .unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["payload"], serde_json::json!([123, 125]));
        assert_eq!(value["reply_to"], "json-rpc/replies/unique-client");
        assert_eq!(value["correlation_id"], "unique-request");
        assert_eq!(value["control"], false);
        assert_eq!(value["metadata"]["kind"], "rpc");
        assert_eq!(value["metadata"]["session"]["id"], meta().id);
        assert_eq!(
            value["metadata"]["session"]["push_to"],
            "json-rpc/replies/unique-client"
        );
        assert_ne!(value["correlation_id"], "1");

        let cancel = br#"{"jsonrpc":"2.0","method":"request.cancel","params":{"id":1}}"#;
        assert!(!expects_response(cancel));
        let encoded = encode_mqtt(cancel, None, "same-call", Kind::Rpc, &meta()).unwrap();
        let value: Value = serde_json::from_slice(&encoded).unwrap();
        assert!(value.get("reply_to").is_none());
        assert_eq!(value["correlation_id"], "same-call");

        let open = encode_mqtt(b"", None, "", Kind::Open, &meta()).unwrap();
        let value: Value = serde_json::from_slice(&open).unwrap();
        assert_eq!(value["control"], true);
        assert_eq!(value["metadata"]["kind"], "open");
        assert_eq!(value["payload"], serde_json::json!([]));
        assert!(value.get("reply_to").is_none());
    }

    #[test]
    fn retained_mqtt_is_discarded_and_a_live_envelope_roundtrips() {
        let bytes = encode_mqtt(
            b"{}",
            Some("json-rpc/replies/c"),
            "corr",
            Kind::Rpc,
            &meta(),
        )
        .unwrap();
        assert!(accept_mqtt(true, &bytes).is_none());
        let message = accept_mqtt(false, &bytes).unwrap();
        assert_eq!(message.payload, b"{}");
        assert_eq!(message.correlation_id, "corr");
        assert_eq!(message.kind, Kind::Rpc);
        assert!(!message.control);
    }

    #[test]
    fn amqp_keeps_the_document_and_ws_amqp_keeps_one_frame() {
        let document = br#"{"jsonrpc":"2.0","method":"echo","id":"1"}"#;
        let raw = amqp_publication(
            document,
            Kind::Rpc,
            "corr",
            Some("reply-q".to_owned()),
            false,
            &meta(),
        )
        .unwrap();
        assert_eq!(raw.body.as_ref(), document);
        assert_eq!(raw.content_type, Some("application/json"));
        assert_eq!(raw.message_type, "json-rpc");
        assert_eq!(raw.reply_to.as_deref(), Some("reply-q"));
        assert_eq!(raw.correlation_id, "corr");
        let header: Value = serde_json::from_slice(&raw.session_json).unwrap();
        assert_eq!(header["kind"], "rpc");
        assert_eq!(header["session"]["push_to"], meta().push_to);
        assert!(!raw.body.windows(4).any(|window| window == b"WSU2"));

        let framed = amqp_publication(
            b"{}",
            Kind::Rpc,
            "corr",
            Some("reply-q".to_owned()),
            true,
            &meta(),
        )
        .unwrap();
        assert_eq!(&framed.body[..4], b"WSU2");
        assert_ne!(framed.body.as_ref(), b"{}");
        assert_eq!(framed.content_type, None);
        assert_eq!(
            application_body(&framed.body, true),
            AppBody::Bytes(Bytes::from_static(b"{}"))
        );

        let ping = amqp_publication(b"", Kind::Heartbeat, "", None, false, &meta()).unwrap();
        assert_eq!(ping.message_type, "json-rpc.ping");
        assert!(ping.reply_to.is_none());
        assert_eq!(ping.content_type, None);
        let header: Value = serde_json::from_slice(&ping.session_json).unwrap();
        assert_eq!(header["kind"], "heartbeat");
    }

    #[test]
    fn a_body_over_the_limit_is_not_prepared() {
        let document = vec![b'{'; MAX_MESSAGE_BYTES + 1];
        assert_eq!(
            prepare_body(&document, false).unwrap_err().to_string(),
            "document exceeds MAX_MESSAGE_BYTES"
        );
        assert_eq!(
            prepare_body(&document, true).unwrap_err().to_string(),
            "document exceeds MAX_MESSAGE_BYTES"
        );
        assert_eq!(application_body(&document, false), AppBody::Drop);
    }

    #[test]
    fn three_frames_share_one_correlation_on_the_wire() {
        let correlation = "same-call";
        let frames = [
            br#"{"jsonrpc":"2.0","stream":{"id":1,"seq":0,"data":"0"}}"#.as_slice(),
            br#"{"jsonrpc":"2.0","stream":{"id":1,"seq":1,"data":"1"}}"#.as_slice(),
            br#"{"jsonrpc":"2.0","result":["ok"],"id":1}"#.as_slice(),
        ];
        let mut seen = Vec::new();
        for frame in frames {
            let encoded = encode_mqtt(frame, None, correlation, Kind::Rpc, &meta()).unwrap();
            let message = decode_mqtt(&encoded).unwrap();
            assert_eq!(message.correlation_id, correlation);
            assert!(message.reply_to.is_none());
            seen.push(message.payload);
        }
        assert!(!is_terminal(&seen[0]));
        assert!(!is_terminal(&seen[1]));
        assert!(is_terminal(&seen[2]));
        let note = br#"[{"jsonrpc":"2.0","method":"note"}]"#;
        assert!(!expects_response(note));
        let call = br#"[{"jsonrpc":"3.0","method":"echo","id":1},{"jsonrpc":"3.0","method":"note"}]"#;
        assert!(expects_response(call));
        assert!(is_terminal(
            br#"[{"jsonrpc":"3.0","result":"ok","id":1}]"#
        ));
        assert_eq!(seen[0], frames[0]);
        assert_eq!(seen[2], frames[2]);
    }
}
