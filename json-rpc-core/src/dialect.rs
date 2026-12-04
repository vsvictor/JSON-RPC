//! Parser and encoder for dialects `"2.0"`, `"3.0"`, and `"4.0"`.
//!
//! [`decode_message`] borrows the caller's buffer. It does not build a
//! [`serde_json::Value`] for `params`, `result`, or stream `data`.
//! The parser does not remember `seq`: a duplicate, a gap, and a frame after
//! the terminal frame are accepted when that frame itself is well formed.
#![warn(missing_docs)]

use std::{borrow::Cow, time::Duration};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Number, value::RawValue};

use crate::{RpcError, RpcId, VERSION, VERSION_3, VERSION_4};

/// Wire dialect.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum Dialect {
    /// `"2.0"`.
    V2,
    /// `"3.0"`.
    V3,
    /// `"4.0"`.
    V4,
}

impl Dialect {
    /// Wire text of this dialect.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V2 => VERSION,
            Self::V3 => VERSION_3,
            Self::V4 => VERSION_4,
        }
    }

    /// Parses `"2.0"`, `"3.0"`, or `"4.0"`.
    pub const fn from_wire(value: &str) -> Option<Self> {
        match value.as_bytes() {
            b"2.0" => Some(Self::V2),
            b"3.0" => Some(Self::V3),
            b"4.0" => Some(Self::V4),
            _ => None,
        }
    }
}

impl Serialize for Dialect {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Dialect {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = <&str>::deserialize(deserializer)?;
        Self::from_wire(value).ok_or_else(|| serde::de::Error::custom("unknown dialect"))
    }
}

/// Dialects a session accepts. The mask is private.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct DialectSet {
    mask: u8,
}

const DIALECT_V2: u8 = 0b001;
const DIALECT_V3: u8 = 0b010;
const DIALECT_V4: u8 = 0b100;

const fn dialect_bit(dialect: Dialect) -> u8 {
    match dialect {
        Dialect::V2 => DIALECT_V2,
        Dialect::V3 => DIALECT_V3,
        Dialect::V4 => DIALECT_V4,
    }
}

impl DialectSet {
    /// Only `"2.0"`.
    pub const fn v2_only() -> Self {
        Self { mask: DIALECT_V2 }
    }

    /// No dialect inserted yet.
    pub const fn empty() -> Self {
        Self { mask: 0 }
    }

    /// A set that contains only `dialect`.
    pub const fn only(dialect: Dialect) -> Self {
        Self {
            mask: dialect_bit(dialect),
        }
    }

    /// Reports whether `dialect` was inserted.
    pub const fn contains(self, dialect: Dialect) -> bool {
        self.mask & dialect_bit(dialect) != 0
    }

    /// Allows one more dialect.
    pub fn insert(&mut self, dialect: Dialect) {
        self.mask |= dialect_bit(dialect);
    }
}

/// Capability advertised by `rpc.negotiate`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum Feature {
    /// `stream`.
    Stream,
    /// `ack`.
    Ack,
    /// `progress`.
    Progress,
    /// `bidirectional`.
    Bidirectional,
    /// `idempotency`.
    Idempotency,
    /// `abort`.
    Abort,
    /// `events`.
    Events,
}

impl Feature {
    /// Wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stream => "stream",
            Self::Ack => "ack",
            Self::Progress => "progress",
            Self::Bidirectional => "bidirectional",
            Self::Idempotency => "idempotency",
            Self::Abort => "abort",
            Self::Events => "events",
        }
    }

    /// Parses a negotiate feature name.
    pub const fn from_wire(value: &str) -> Option<Self> {
        match value.as_bytes() {
            b"stream" => Some(Self::Stream),
            b"ack" => Some(Self::Ack),
            b"progress" => Some(Self::Progress),
            b"bidirectional" => Some(Self::Bidirectional),
            b"idempotency" => Some(Self::Idempotency),
            b"abort" => Some(Self::Abort),
            b"events" => Some(Self::Events),
            _ => None,
        }
    }
}

/// Set of [`Feature`] values. The mask is private.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct FeatureSet {
    mask: u8,
}

const fn feature_bit(feature: Feature) -> u8 {
    match feature {
        Feature::Stream => 1 << 0,
        Feature::Ack => 1 << 1,
        Feature::Progress => 1 << 2,
        Feature::Bidirectional => 1 << 3,
        Feature::Idempotency => 1 << 4,
        Feature::Abort => 1 << 5,
        Feature::Events => 1 << 6,
    }
}

impl FeatureSet {
    /// Inserts one feature.
    pub fn insert(&mut self, feature: Feature) {
        self.mask |= feature_bit(feature);
    }

    /// Reports whether `feature` was inserted.
    pub const fn contains(self, feature: Feature) -> bool {
        self.mask & feature_bit(feature) != 0
    }
}

/// What a peer offers when a session opens.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum DialectPreference {
    /// Stay on `"2.0"` and do not negotiate.
    StayV2,
    /// Offer these dialects and features.
    Offer {
        /// Dialects the peer can speak.
        dialects: DialectSet,
        /// Features the peer can use.
        features: FeatureSet,
    },
}

/// JSON text borrowed from the input buffer, or a `'static` copy.
///
/// `as_str` returns the JSON source, including quotes around strings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawJson<'a> {
    text: &'a str,
}

impl<'a> RawJson<'a> {
    /// JSON text with the input buffer's lifetime.
    pub fn as_str(&self) -> &'a str {
        self.text
    }

    /// Copies the text into a [`RawJson`] that does not borrow the input.
    ///
    /// The copy lives for the rest of the process: the return type is `'static`
    /// and this module does not use `unsafe` to tie the text to an owned buffer.
    pub fn into_owned(self) -> RawJson<'static> {
        RawJson {
            text: leak_str(self.text),
        }
    }

    pub(crate) fn borrowed(text: &'a str) -> Self {
        Self { text }
    }
}

fn leak_str(text: &str) -> &'static str {
    Box::leak(text.to_owned().into_boxed_str())
}

/// One JSON-RPC message.
#[derive(Clone, Debug, PartialEq)]
pub enum Message<'a> {
    /// Call with an id.
    Request(RequestMessage<'a>),
    /// Call without an id.
    Notification(NotificationMessage<'a>),
    /// `result`.
    Success(SuccessMessage<'a>),
    /// `error`.
    Failure(FailureMessage<'a>),
    /// Protocol ack. Not a terminal response and not a transport ack.
    Ack(AckMessage<'a>),
    /// One stream data frame.
    StreamChunk(StreamChunk<'a>),
    /// Terminal stream frame.
    StreamEnd(StreamEnd<'a>),
}

impl<'a> Message<'a> {
    /// Dialect of this message.
    pub fn dialect(&self) -> Dialect {
        match self {
            Self::Request(message) => message.dialect,
            Self::Notification(message) => message.dialect,
            Self::Success(message) => message.dialect,
            Self::Failure(message) => message.dialect,
            Self::Ack(message) => message.dialect,
            Self::StreamChunk(message) => message.dialect,
            Self::StreamEnd(message) => message.dialect,
        }
    }

    /// Copies borrowed text so the message no longer borrows the input buffer.
    pub fn into_owned(self) -> Message<'static> {
        match self {
            Self::Request(message) => Message::Request(message.into_owned()),
            Self::Notification(message) => Message::Notification(message.into_owned()),
            Self::Success(message) => Message::Success(message.into_owned()),
            Self::Failure(message) => Message::Failure(message.into_owned()),
            Self::Ack(message) => Message::Ack(message.into_owned()),
            Self::StreamChunk(message) => Message::StreamChunk(message.into_owned()),
            Self::StreamEnd(message) => Message::StreamEnd(message.into_owned()),
        }
    }
}

/// Request, or a 4.0 abort frame that names a stream and has no method.
#[derive(Clone, Debug, PartialEq)]
pub struct RequestMessage<'a> {
    /// Dialect.
    pub dialect: Dialect,
    /// Absent on a 4.0 abort frame.
    pub method: Option<Cow<'a, str>>,
    /// Raw `params`, when present.
    pub params: Option<RawJson<'a>>,
    /// Present for a call. Absent when this is only an abort frame.
    pub id: Option<RpcId>,
    options: Options,
}

impl<'a> RequestMessage<'a> {
    /// Parsed `options`. Default when the field was absent.
    pub fn options(&self) -> &Options {
        &self.options
    }

    fn into_owned(self) -> RequestMessage<'static> {
        RequestMessage {
            dialect: self.dialect,
            method: self.method.map(|method| Cow::Owned(method.into_owned())),
            params: self.params.map(RawJson::into_owned),
            id: self.id,
            options: self.options,
        }
    }
}

/// Notification. It has no `id`, `ack`, `stream`, or `options`.
#[derive(Clone, Debug, PartialEq)]
pub struct NotificationMessage<'a> {
    /// Dialect.
    pub dialect: Dialect,
    /// Method name.
    pub method: Cow<'a, str>,
    /// Raw `params`, when present.
    pub params: Option<RawJson<'a>>,
}

impl<'a> NotificationMessage<'a> {
    fn into_owned(self) -> NotificationMessage<'static> {
        NotificationMessage {
            dialect: self.dialect,
            method: Cow::Owned(self.method.into_owned()),
            params: self.params.map(RawJson::into_owned),
        }
    }
}

/// Successful response.
#[derive(Clone, Debug, PartialEq)]
pub struct SuccessMessage<'a> {
    /// Dialect.
    pub dialect: Dialect,
    /// Request id.
    pub id: RpcId,
    /// Raw `result`.
    pub result: RawJson<'a>,
}

impl<'a> SuccessMessage<'a> {
    fn into_owned(self) -> SuccessMessage<'static> {
        SuccessMessage {
            dialect: self.dialect,
            id: self.id,
            result: self.result.into_owned(),
        }
    }
}

/// Failed response.
#[derive(Clone, Debug, PartialEq)]
pub struct FailureMessage<'a> {
    /// Dialect.
    pub dialect: Dialect,
    /// Request id.
    pub id: RpcId,
    /// Numeric code.
    pub code: i64,
    /// `message`.
    pub message: Cow<'a, str>,
    /// Present when the sender wrote `title`. Dialect 3.0 writes it; 2.0 and 4.0 do not.
    pub title: Option<Cow<'a, str>>,
    /// Raw `data`, when present.
    pub data: Option<RawJson<'a>>,
}

impl<'a> FailureMessage<'a> {
    fn into_owned(self) -> FailureMessage<'static> {
        FailureMessage {
            dialect: self.dialect,
            id: self.id,
            code: self.code,
            message: Cow::Owned(self.message.into_owned()),
            title: self.title.map(|title| Cow::Owned(title.into_owned())),
            data: self.data.map(RawJson::into_owned),
        }
    }
}

/// Protocol ack for one id.
///
/// `job_id` and `url` are copied from the `ack` object. They do not replace
/// this id and they do not replace `stream.id`.
#[derive(Clone, Debug, PartialEq)]
pub struct AckMessage<'a> {
    /// Dialect.
    pub dialect: Dialect,
    /// Request id.
    pub id: RpcId,
    /// Raw `ack` object.
    pub body: RawJson<'a>,
    /// `ack.jobId` when the object carries both job fields.
    pub job_id: Option<String>,
    /// Absolute `ack.url` when the object carries both job fields.
    pub url: Option<String>,
}

impl<'a> AckMessage<'a> {
    fn into_owned(self) -> AckMessage<'static> {
        AckMessage {
            dialect: self.dialect,
            id: self.id,
            body: self.body.into_owned(),
            job_id: self.job_id,
            url: self.url,
        }
    }
}

/// Non-terminal stream frame.
#[derive(Clone, Debug, PartialEq)]
pub struct StreamChunk<'a> {
    /// Dialect.
    pub dialect: Dialect,
    /// `stream.id`.
    pub id: RpcId,
    /// `seq` when the sender wrote it. The parser does not check order.
    pub seq: Option<Number>,
    /// Raw `stream.data`.
    pub data: RawJson<'a>,
}

impl<'a> StreamChunk<'a> {
    fn into_owned(self) -> StreamChunk<'static> {
        StreamChunk {
            dialect: self.dialect,
            id: self.id,
            seq: self.seq,
            data: self.data.into_owned(),
        }
    }
}

/// Terminal stream frame. Exactly one of `result` or `error` is set.
#[derive(Clone, Debug, PartialEq)]
pub struct StreamEnd<'a> {
    /// Dialect.
    pub dialect: Dialect,
    /// `stream.id`.
    pub id: RpcId,
    /// `seq` when the sender wrote it.
    pub seq: Option<Number>,
    /// Raw `result`.
    pub result: Option<RawJson<'a>>,
    /// Error object, when the frame failed.
    pub error: Option<FailureMessage<'a>>,
}

impl<'a> StreamEnd<'a> {
    fn into_owned(self) -> StreamEnd<'static> {
        StreamEnd {
            dialect: self.dialect,
            id: self.id,
            seq: self.seq,
            result: self.result.map(RawJson::into_owned),
            error: self.error.map(FailureMessage::into_owned),
        }
    }
}

/// How often the server may send a protocol ack.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum AckMode {
    /// Do not send protocol acks.
    #[default]
    Off,
    /// At most one protocol ack.
    Once,
    /// Repeated protocol acks may carry progress.
    Progress,
}

/// `options.stream`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum StreamOption {
    /// Not a stream.
    #[default]
    Off,
    /// Open a stream.
    On,
    /// Abort the named stream. Used by dialect 4.0.
    Abort(RpcId),
}

/// Request options. Fields stay private so a bad key cannot be built by struct update.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Options {
    stream: StreamOption,
    ack: AckMode,
    idempotency_key: Option<IdempotencyKey>,
    timeout: Option<Duration>,
    trace_id: Option<TraceId>,
}

impl Options {
    /// Request a stream (`options.stream = true`).
    pub fn open_stream() -> Self {
        Self {
            stream: StreamOption::On,
            ..Self::default()
        }
    }

    /// Options that carry this idempotency key and no other field.
    pub fn with_idempotency_key(key: IdempotencyKey) -> Self {
        Self {
            idempotency_key: Some(key),
            ..Self::default()
        }
    }

    /// Parse one options object. An empty object is the default.
    ///
    /// # Errors
    ///
    /// Returns `-32602` when a field is unknown or a key, trace id, ack mode,
    /// or stream flag is outside the dialect.
    pub fn from_json(value: &serde_json::Value) -> Result<Self, RpcError> {
        let raw = serde_json::to_string(value).map_err(|_| invalid_option())?;
        parse_options(&raw)
    }

    /// Stream flag or abort target.
    pub fn stream(&self) -> &StreamOption {
        &self.stream
    }

    /// Protocol-ack mode.
    pub fn ack(&self) -> AckMode {
        self.ack
    }

    /// Idempotency key, when the request carried one.
    pub fn idempotency_key(&self) -> Option<&IdempotencyKey> {
        self.idempotency_key.as_ref()
    }

    /// Server hint. The client still applies its own timeout.
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// Trace id. This is not a secret.
    pub fn trace_id(&self) -> Option<&TraceId> {
        self.trace_id.as_ref()
    }

    fn is_default(&self) -> bool {
        self.stream == StreamOption::Off
            && self.ack == AckMode::Off
            && self.idempotency_key.is_none()
            && self.timeout.is_none()
            && self.trace_id.is_none()
    }
}

/// Idempotency key: 1..=128 bytes of visible ASCII (`0x21..=0x7E`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IdempotencyKey {
    value: String,
}

impl IdempotencyKey {
    /// Key text.
    pub fn as_str(&self) -> &str {
        &self.value
    }
}

impl TryFrom<&str> for IdempotencyKey {
    type Error = RpcError;

    /// # Errors
    ///
    /// Returns `-32602` with `data.reason = "invalid_option"` when the length
    /// or the alphabet is outside the norm.
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        if (1..=128).contains(&value.len())
            && value.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        {
            Ok(Self {
                value: value.to_owned(),
            })
        } else {
            Err(invalid_option())
        }
    }
}

/// Trace id: 1..=64 bytes of `[0-9A-Za-z_-]`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TraceId {
    value: String,
}

impl TraceId {
    /// Trace id text.
    pub fn as_str(&self) -> &str {
        &self.value
    }
}

impl TryFrom<&str> for TraceId {
    type Error = RpcError;

    /// # Errors
    ///
    /// Returns `-32602` with `data.reason = "invalid_option"` when the length
    /// or the alphabet is outside the norm.
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let alphabet = value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
        if (1..=64).contains(&value.len()) && alphabet {
            Ok(Self {
                value: value.to_owned(),
            })
        } else {
            Err(invalid_option())
        }
    }
}

/// Which historical code [`RpcError::for_dialect`] remaps.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum WireKind {
    /// Storage failure.
    Storage,
    /// Rate limit.
    RateLimited,
    /// Authenticated, but not allowed.
    Forbidden,
    /// Method resource is missing.
    NotFound,
    /// Extension disconnected.
    Disconnected,
    /// Caller cancelled.
    Cancelled,
    /// Stream on a unary transport.
    StreamUnsupported,
    /// Message or stream is over the size cap.
    PayloadTooLarge,
    /// Session is not authenticated.
    Unauthenticated,
    /// Method exists, but this mode does not.
    MethodNotSupported,
    /// Server deadline.
    Timeout,
    /// Transport session was lost.
    ConnectionFailure,
}

impl RpcError {
    /// Maps `kind` to the code of `dialect`.
    ///
    /// Dialect `"2.0"` keeps storage at `-32000` and rate limit at `-32004`,
    /// without `data`. Dialects `"3.0"` and `"4.0"` use `-32100` and `-32029`
    /// and set `data.reason`. `title` is not stored here; the encoder writes it
    /// only for [`Dialect::V3`].
    pub fn for_dialect(dialect: Dialect, kind: WireKind) -> Self {
        let (v2, later, reason, message) = match kind {
            WireKind::Storage => (-32000, -32100, "storage", "Storage error"),
            WireKind::RateLimited => (-32004, -32029, "rate_limited", "Rate limit exceeded"),
            WireKind::Forbidden => (-32000, -32003, "forbidden", "Forbidden"),
            WireKind::NotFound => (-32001, -32004, "not_found", "Not found"),
            WireKind::Disconnected => (-32002, -32030, "connection_failure", "Disconnected"),
            WireKind::Cancelled => (-32800, -32800, "cancelled", "Request cancelled"),
            WireKind::StreamUnsupported => {
                (-32005, -32005, "stream_unsupported", "Stream unsupported")
            }
            WireKind::PayloadTooLarge => (-32013, -32013, "payload_too_large", "Payload too large"),
            WireKind::Unauthenticated => (-32001, -32001, "unauthenticated", "Unauthenticated"),
            WireKind::MethodNotSupported => (
                -32005,
                -32005,
                "method_not_supported",
                "Method not supported",
            ),
            WireKind::Timeout => (-32008, -32008, "timeout", "Timeout"),
            WireKind::ConnectionFailure => {
                (-32030, -32030, "connection_failure", "Connection failure")
            }
        };
        let code = if dialect == Dialect::V2 { v2 } else { later };
        let error = Self::new(code, message);
        if dialect == Dialect::V2 && matches!(kind, WireKind::Storage | WireKind::RateLimited) {
            error
        } else {
            error.with_data(serde_json::json!({ "reason": reason }))
        }
    }
}

/// Decodes one JSON object.
///
/// A JSON array is a batch. A batch that contains `options.stream = true`
/// fails with `-32600` and `data.reason = "stream_in_batch"`. Any other batch
/// is not a single message and fails with `-32600`.
///
/// # Errors
///
/// Returns [`RpcError`] when the bytes are not JSON, the dialect is outside
/// `allowed`, or the object breaks the dialect rules.
///
/// # Examples
///
/// ```
/// # fn demo() -> Result<(), json_rpc_core::RpcError> {
/// use json_rpc_core::dialect::{DialectSet, decode_message};
///
/// let bytes = br#"{"jsonrpc":"2.0","method":"ping","id":1}"#;
/// let message = decode_message(bytes, DialectSet::v2_only())?;
/// assert_eq!(message.dialect().as_str(), "2.0");
/// # Ok(())
/// # }
/// ```
pub fn decode_message<'a>(bytes: &'a [u8], allowed: DialectSet) -> Result<Message<'a>, RpcError> {
    let bytes = trim_ascii(bytes);
    if bytes.is_empty() {
        return Err(RpcError::parse_error());
    }
    match bytes[0] {
        b'[' => decode_batch(bytes, allowed),
        b'{' => decode_object(bytes, allowed),
        _ => Err(RpcError::invalid_request()),
    }
}

/// Encodes one message.
///
/// Dialect `"2.0"` uses the field order of [`crate::RpcRequest`],
/// [`crate::RpcSuccess`], and [`crate::RpcFailure`].
///
/// # Errors
///
/// Returns [`RpcError`] when the message mixes a 2.0 dialect with 3.0 options
/// or omits a method on a frame that is not an abort.
///
/// # Examples
///
/// ```
/// # fn demo() -> Result<(), json_rpc_core::RpcError> {
/// use json_rpc_core::dialect::{DialectSet, decode_message, encode_message};
///
/// let bytes = br#"{"jsonrpc":"2.0","method":"ping","id":1}"#;
/// let encoded = encode_message(&decode_message(bytes, DialectSet::v2_only())?)?;
/// assert_eq!(encoded, bytes);
/// # Ok(())
/// # }
/// ```
pub fn encode_message(message: &Message<'_>) -> Result<Vec<u8>, RpcError> {
    let mut buf = Buf::new();
    buf.begin_object();
    match message {
        Message::Request(message) => encode_request(&mut buf, message)?,
        Message::Notification(message) => encode_notification(&mut buf, message)?,
        Message::Success(message) => encode_success(&mut buf, message)?,
        Message::Failure(message) => encode_failure(&mut buf, message)?,
        Message::Ack(message) => encode_ack(&mut buf, message)?,
        Message::StreamChunk(message) => encode_chunk(&mut buf, message)?,
        Message::StreamEnd(message) => encode_end(&mut buf, message)?,
    }
    buf.end_object();
    Ok(buf.bytes)
}

fn decode_object<'a>(bytes: &'a [u8], allowed: DialectSet) -> Result<Message<'a>, RpcError> {
    let envelope: Envelope<'a> = serde_json::from_slice(bytes).map_err(map_serde)?;
    from_envelope(envelope, allowed)
}

fn decode_batch<'a>(bytes: &'a [u8], _allowed: DialectSet) -> Result<Message<'a>, RpcError> {
    let elements: Vec<&RawValue> = serde_json::from_slice(bytes).map_err(map_serde)?;
    let mut saw_stream = false;
    for element in elements {
        if stream_flag_is_true(element.get())? {
            saw_stream = true;
        }
    }
    if saw_stream {
        Err(with_reason(RpcError::invalid_request(), "stream_in_batch"))
    } else {
        Err(RpcError::invalid_request())
    }
}

fn stream_flag_is_true(raw: &str) -> Result<bool, RpcError> {
    let probe: BatchProbe<'_> = serde_json::from_str(raw).map_err(map_serde)?;
    Ok(probe
        .options
        .as_ref()
        .and_then(|options| options.stream)
        .is_some_and(|stream| stream.get() == "true"))
}

fn from_envelope<'a>(envelope: Envelope<'a>, allowed: DialectSet) -> Result<Message<'a>, RpcError> {
    let dialect = Dialect::from_wire(envelope.jsonrpc).ok_or_else(RpcError::invalid_request)?;
    if !allowed.contains(dialect) {
        return Err(RpcError::invalid_request());
    }
    let slots = envelope.result.is_some() as u8
        + envelope.error.is_some() as u8
        + envelope.ack.is_some() as u8;
    if slots > 1 {
        return Err(RpcError::invalid_request());
    }
    if envelope.method.is_some() {
        return request_or_notification(dialect, envelope, slots);
    }
    if envelope.options.is_some() {
        return abort_frame(dialect, envelope, slots);
    }
    if let Some(stream) = envelope.stream {
        return stream_frame(
            dialect,
            envelope.id,
            stream,
            envelope.result,
            envelope.error,
        );
    }
    if let Some(ack) = envelope.ack {
        return ack_frame(dialect, envelope.id, ack);
    }
    if let Some(result) = envelope.result {
        let id = envelope.id.ok_or_else(RpcError::invalid_request)?;
        return Ok(Message::Success(SuccessMessage {
            dialect,
            id,
            result: RawJson::borrowed(result.get()),
        }));
    }
    if let Some(error) = envelope.error {
        let id = envelope.id.ok_or_else(RpcError::invalid_request)?;
        return Ok(Message::Failure(failure_message(dialect, id, error)));
    }
    Err(RpcError::invalid_request())
}

fn request_or_notification<'a>(
    dialect: Dialect,
    envelope: Envelope<'a>,
    slots: u8,
) -> Result<Message<'a>, RpcError> {
    if slots > 0 || envelope.stream.is_some() {
        return Err(RpcError::invalid_request());
    }
    let method = envelope.method.ok_or_else(RpcError::invalid_request)?;
    let params = envelope
        .params
        .map(|params| RawJson::borrowed(params.get()));
    if envelope.id.is_none() {
        if envelope.options.is_some() {
            return Err(RpcError::invalid_request());
        }
        return Ok(Message::Notification(NotificationMessage {
            dialect,
            method,
            params,
        }));
    }
    let options = match envelope.options {
        Some(raw) => {
            if dialect == Dialect::V2 {
                return Err(RpcError::invalid_request());
            }
            parse_options(raw.get())?
        }
        None => Options::default(),
    };
    Ok(Message::Request(RequestMessage {
        dialect,
        method: Some(method),
        params,
        id: envelope.id,
        options,
    }))
}

fn abort_frame<'a>(
    dialect: Dialect,
    envelope: Envelope<'a>,
    slots: u8,
) -> Result<Message<'a>, RpcError> {
    if dialect != Dialect::V4 || slots > 0 || envelope.stream.is_some() {
        return Err(RpcError::invalid_request());
    }
    let raw = envelope.options.ok_or_else(RpcError::invalid_request)?;
    let options = parse_options(raw.get())?;
    if !matches!(options.stream(), StreamOption::Abort(_)) {
        return Err(RpcError::invalid_request());
    }
    Ok(Message::Request(RequestMessage {
        dialect,
        method: None,
        params: None,
        id: envelope.id,
        options,
    }))
}

fn stream_frame<'a>(
    dialect: Dialect,
    id: Option<RpcId>,
    stream: StreamEnv<'a>,
    result: Option<&'a RawValue>,
    error: Option<ErrorEnv<'a>>,
) -> Result<Message<'a>, RpcError> {
    if id.is_some() || matches!(stream.id, RpcId::Null) {
        return Err(RpcError::invalid_request());
    }
    let seq = stream.seq;
    match (result, error, stream.data) {
        (None, None, Some(data)) => Ok(Message::StreamChunk(StreamChunk {
            dialect,
            id: stream.id,
            seq,
            data: RawJson::borrowed(data.get()),
        })),
        (Some(result), None, None) => Ok(Message::StreamEnd(StreamEnd {
            dialect,
            id: stream.id,
            seq,
            result: Some(RawJson::borrowed(result.get())),
            error: None,
        })),
        (None, Some(error), None) => Ok(Message::StreamEnd(StreamEnd {
            dialect,
            id: stream.id.clone(),
            seq,
            result: None,
            error: Some(failure_message(dialect, stream.id, error)),
        })),
        _ => Err(RpcError::invalid_request()),
    }
}

fn ack_frame<'a>(
    dialect: Dialect,
    id: Option<RpcId>,
    ack: &'a RawValue,
) -> Result<Message<'a>, RpcError> {
    if dialect == Dialect::V2 {
        return Err(RpcError::invalid_request());
    }
    let id = id.ok_or_else(RpcError::invalid_request)?;
    let text = ack.get();
    if !text.starts_with('{') {
        return Err(RpcError::invalid_request());
    }
    let job = read_ack_job(text)?;
    Ok(Message::Ack(AckMessage {
        dialect,
        id,
        body: RawJson::borrowed(text),
        job_id: job.as_ref().map(|job| job.job_id.clone()),
        url: job.map(|job| job.url),
    }))
}

/// `jobId` and `url` from an `ack` object.
///
/// Neither key leaves the ack unchanged. Exactly one key is
/// `-32602` with `data.reason = "invalid_option"`. This function does not
/// open a socket.
///
/// # Errors
///
/// The object is not JSON, exactly one of the two keys is present, `jobId`
/// is not a string, or `url` is not an absolute `http` or `https` URL.
pub fn read_ack_job(body: &str) -> Result<Option<AckJob>, RpcError> {
    let value: serde_json::Value = serde_json::from_str(body).map_err(|_| invalid_option())?;
    let Some(object) = value.as_object() else {
        return Err(invalid_option());
    };
    match (object.get("jobId"), object.get("url")) {
        (None, None) => Ok(None),
        (Some(serde_json::Value::String(job_id)), Some(serde_json::Value::String(url)))
            if absolute_http_url(url) =>
        {
            Ok(Some(AckJob {
                job_id: job_id.clone(),
                url: url.clone(),
            }))
        }
        _ => Err(invalid_option()),
    }
}

/// Both optional fields of a decentralized ack. Absent together on a normal ack.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AckJob {
    /// `ack.jobId`.
    pub job_id: String,
    /// Absolute `ack.url`.
    pub url: String,
}

fn absolute_http_url(value: &str) -> bool {
    let Some(rest) = value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("http://"))
    else {
        return false;
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    !host.is_empty() && !host.contains(char::is_whitespace)
}

fn failure_message<'a>(dialect: Dialect, id: RpcId, error: ErrorEnv<'a>) -> FailureMessage<'a> {
    FailureMessage {
        dialect,
        id,
        code: error.code,
        message: error.message,
        title: error.title,
        data: error.data.map(|data| RawJson::borrowed(data.get())),
    }
}

fn parse_options(raw: &str) -> Result<Options, RpcError> {
    let wire: OptionsWire = serde_json::from_str(raw).map_err(|error| {
        if error.to_string().contains("unknown field") {
            with_reason(RpcError::invalid_params(), "unknown_option")
        } else {
            invalid_option()
        }
    })?;
    let stream = match wire.stream {
        Some(StreamWire::Flag(true)) => {
            if wire.abort == Some(true) {
                return Err(invalid_option());
            }
            StreamOption::On
        }
        Some(StreamWire::Flag(false)) => StreamOption::Off,
        Some(StreamWire::Id(RpcId::Null)) => return Err(invalid_option()),
        Some(StreamWire::Id(id)) => {
            if wire.abort != Some(true) {
                return Err(invalid_option());
            }
            StreamOption::Abort(id)
        }
        None => {
            if wire.abort == Some(true) {
                return Err(invalid_option());
            }
            StreamOption::Off
        }
    };
    let ack = match wire.ack {
        None | Some(AckWire::Flag(false)) => AckMode::Off,
        Some(AckWire::Flag(true)) => AckMode::Once,
        Some(AckWire::Mode(text)) if text == "progress" => AckMode::Progress,
        Some(AckWire::Mode(_)) => return Err(invalid_option()),
    };
    Ok(Options {
        stream,
        ack,
        idempotency_key: wire
            .idempotency_key
            .as_deref()
            .map(IdempotencyKey::try_from)
            .transpose()?,
        timeout: wire.timeout_ms.map(Duration::from_millis),
        trace_id: wire
            .trace_id
            .as_deref()
            .map(TraceId::try_from)
            .transpose()?,
    })
}

fn encode_request(buf: &mut Buf, message: &RequestMessage<'_>) -> Result<(), RpcError> {
    buf.key("jsonrpc");
    buf.string(message.dialect.as_str())?;
    if let Some(method) = message.method.as_deref() {
        buf.key("method");
        buf.string(method)?;
    } else if !matches!(message.options.stream(), StreamOption::Abort(_)) {
        return Err(RpcError::invalid_request());
    }
    if let Some(params) = &message.params {
        buf.key("params");
        buf.raw(params.as_str());
    }
    if let Some(id) = &message.id {
        buf.key("id");
        buf.serialized(id)?;
    }
    if !message.options.is_default() {
        if message.dialect == Dialect::V2 {
            return Err(RpcError::invalid_request());
        }
        buf.key("options");
        encode_options(buf, message.options())?;
    }
    Ok(())
}

fn encode_notification(buf: &mut Buf, message: &NotificationMessage<'_>) -> Result<(), RpcError> {
    buf.key("jsonrpc");
    buf.string(message.dialect.as_str())?;
    buf.key("method");
    buf.string(&message.method)?;
    if let Some(params) = &message.params {
        buf.key("params");
        buf.raw(params.as_str());
    }
    Ok(())
}

fn encode_success(buf: &mut Buf, message: &SuccessMessage<'_>) -> Result<(), RpcError> {
    buf.key("jsonrpc");
    buf.string(message.dialect.as_str())?;
    buf.key("result");
    buf.raw(message.result.as_str());
    buf.key("id");
    buf.serialized(&message.id)?;
    Ok(())
}

fn encode_failure(buf: &mut Buf, message: &FailureMessage<'_>) -> Result<(), RpcError> {
    buf.key("jsonrpc");
    buf.string(message.dialect.as_str())?;
    buf.key("error");
    encode_error_object(buf, message)?;
    buf.key("id");
    buf.serialized(&message.id)?;
    Ok(())
}

fn encode_ack(buf: &mut Buf, message: &AckMessage<'_>) -> Result<(), RpcError> {
    if message.dialect == Dialect::V2 {
        return Err(RpcError::invalid_request());
    }
    buf.key("jsonrpc");
    buf.string(message.dialect.as_str())?;
    buf.key("ack");
    buf.raw(message.body.as_str());
    buf.key("id");
    buf.serialized(&message.id)?;
    Ok(())
}

fn encode_chunk(buf: &mut Buf, message: &StreamChunk<'_>) -> Result<(), RpcError> {
    buf.key("jsonrpc");
    buf.string(message.dialect.as_str())?;
    buf.key("stream");
    buf.begin_object();
    buf.key("id");
    buf.serialized(&message.id)?;
    if let Some(seq) = &message.seq {
        buf.key("seq");
        buf.serialized(seq)?;
    }
    buf.key("data");
    buf.raw(message.data.as_str());
    buf.end_object();
    Ok(())
}

fn encode_end(buf: &mut Buf, message: &StreamEnd<'_>) -> Result<(), RpcError> {
    buf.key("jsonrpc");
    buf.string(message.dialect.as_str())?;
    buf.key("stream");
    buf.begin_object();
    buf.key("id");
    buf.serialized(&message.id)?;
    if let Some(seq) = &message.seq {
        buf.key("seq");
        buf.serialized(seq)?;
    }
    buf.end_object();
    match (&message.result, &message.error) {
        (Some(result), None) => {
            buf.key("result");
            buf.raw(result.as_str());
        }
        (None, Some(error)) => {
            buf.key("error");
            encode_error_object(buf, error)?;
        }
        _ => return Err(RpcError::invalid_request()),
    }
    Ok(())
}

fn encode_error_object(buf: &mut Buf, message: &FailureMessage<'_>) -> Result<(), RpcError> {
    buf.begin_object();
    buf.key("code");
    buf.serialized(&message.code)?;
    if message.dialect == Dialect::V3 {
        buf.key("title");
        buf.string(message.title.as_deref().unwrap_or(message.message.as_ref()))?;
    }
    buf.key("message");
    buf.string(&message.message)?;
    if let Some(data) = &message.data {
        buf.key("data");
        buf.raw(data.as_str());
    }
    buf.end_object();
    Ok(())
}

fn encode_options(buf: &mut Buf, options: &Options) -> Result<(), RpcError> {
    buf.begin_object();
    match options.stream() {
        StreamOption::Off => {}
        StreamOption::On => {
            buf.key("stream");
            buf.raw("true");
        }
        StreamOption::Abort(id) => {
            buf.key("stream");
            buf.serialized(id)?;
            buf.key("abort");
            buf.raw("true");
        }
    }
    match options.ack() {
        AckMode::Off => {}
        AckMode::Once => {
            buf.key("ack");
            buf.raw("true");
        }
        AckMode::Progress => {
            buf.key("ack");
            buf.string("progress")?;
        }
    }
    if let Some(key) = options.idempotency_key() {
        buf.key("idempotencyKey");
        buf.string(key.as_str())?;
    }
    if let Some(timeout) = options.timeout() {
        buf.key("timeoutMs");
        buf.serialized(&u64::try_from(timeout.as_millis()).map_err(|_| invalid_option())?)?;
    }
    if let Some(trace_id) = options.trace_id() {
        buf.key("traceId");
        buf.string(trace_id.as_str())?;
    }
    buf.end_object();
    Ok(())
}

fn invalid_option() -> RpcError {
    with_reason(RpcError::invalid_params(), "invalid_option")
}

fn with_reason(mut error: RpcError, reason: &str) -> RpcError {
    error.data = Some(serde_json::json!({ "reason": reason }));
    error
}

fn map_serde(error: serde_json::Error) -> RpcError {
    if error.is_syntax() || error.is_eof() || error.is_io() {
        RpcError::parse_error()
    } else {
        RpcError::invalid_request()
    }
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |index| index + 1);
    &bytes[start..end]
}

struct Buf {
    bytes: Vec<u8>,
}

impl Buf {
    fn new() -> Self {
        Self { bytes: Vec::new() }
    }

    fn begin_object(&mut self) {
        self.bytes.push(b'{');
    }

    fn end_object(&mut self) {
        self.bytes.push(b'}');
    }

    fn key(&mut self, key: &str) {
        if self
            .bytes
            .last()
            .is_some_and(|byte| *byte != b'{' && *byte != b'[')
        {
            self.bytes.push(b',');
        }
        self.bytes.push(b'"');
        self.bytes.extend_from_slice(key.as_bytes());
        self.bytes.extend_from_slice(br#"":"#);
    }

    fn raw(&mut self, raw: &str) {
        self.bytes.extend_from_slice(raw.as_bytes());
    }

    fn string(&mut self, value: &str) -> Result<(), RpcError> {
        self.serialized(value)
    }

    fn serialized<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), RpcError> {
        serde_json::to_writer(&mut self.bytes, value).map_err(|_| RpcError::internal_error())
    }
}

struct Envelope<'a> {
    jsonrpc: &'a str,
    method: Option<Cow<'a, str>>,
    params: Option<&'a RawValue>,
    id: Option<RpcId>,
    result: Option<&'a RawValue>,
    error: Option<ErrorEnv<'a>>,
    ack: Option<&'a RawValue>,
    stream: Option<StreamEnv<'a>>,
    options: Option<&'a RawValue>,
}

/// JSON null is a present id. [`Option`] would drop it and turn the call into a notification.
#[derive(Default)]
struct IdField {
    id: Option<RpcId>,
}

impl<'de> Deserialize<'de> for IdField {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = <&RawValue>::deserialize(deserializer)?;
        if raw.get() == "null" {
            return Ok(Self {
                id: Some(RpcId::Null),
            });
        }
        let id = serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
        Ok(Self { id: Some(id) })
    }
}

/// A present raw value, including JSON null. Missing and null are different.
/// `params` and `result` both use this so null stays on the message.
#[derive(Default)]
struct ParamsField<'a> {
    raw: Option<&'a RawValue>,
}

impl<'de: 'a, 'a> Deserialize<'de> for ParamsField<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self {
            raw: Some(<&RawValue>::deserialize(deserializer)?),
        })
    }
}

struct ErrorEnv<'a> {
    code: i64,
    message: Cow<'a, str>,
    title: Option<Cow<'a, str>>,
    data: Option<&'a RawValue>,
}

struct StreamEnv<'a> {
    id: RpcId,
    seq: Option<Number>,
    data: Option<&'a RawValue>,
}

struct BatchProbe<'a> {
    options: Option<ProbeOptions<'a>>,
}

struct ProbeOptions<'a> {
    stream: Option<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct OptionsWire {
    #[serde(default)]
    stream: Option<StreamWire>,
    #[serde(default)]
    ack: Option<AckWire>,
    #[serde(default)]
    abort: Option<bool>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    trace_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StreamWire {
    Flag(bool),
    Id(RpcId),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AckWire {
    Flag(bool),
    Mode(String),
}

impl<'de: 'a, 'a> Deserialize<'de> for Envelope<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw<'a> {
            #[serde(borrow)]
            jsonrpc: &'a str,
            #[serde(borrow, default)]
            method: Option<Cow<'a, str>>,
            #[serde(borrow, default)]
            params: ParamsField<'a>,
            #[serde(default)]
            id: IdField,
            #[serde(borrow, default)]
            result: ParamsField<'a>,
            #[serde(borrow, default)]
            error: Option<ErrorEnv<'a>>,
            #[serde(borrow, default)]
            ack: Option<&'a RawValue>,
            #[serde(borrow, default)]
            stream: Option<StreamEnv<'a>>,
            #[serde(borrow, default)]
            options: Option<&'a RawValue>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            jsonrpc: raw.jsonrpc,
            method: raw.method,
            params: raw.params.raw,
            id: raw.id.id,
            result: raw.result.raw,
            error: raw.error,
            ack: raw.ack,
            stream: raw.stream,
            options: raw.options,
        })
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for ErrorEnv<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw<'a> {
            code: i64,
            #[serde(borrow)]
            message: Cow<'a, str>,
            #[serde(borrow, default)]
            title: Option<Cow<'a, str>>,
            #[serde(borrow, default)]
            data: Option<&'a RawValue>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            code: raw.code,
            message: raw.message,
            title: raw.title,
            data: raw.data,
        })
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for StreamEnv<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw<'a> {
            id: RpcId,
            #[serde(default)]
            seq: Option<Number>,
            #[serde(borrow, default)]
            data: Option<&'a RawValue>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            id: raw.id,
            seq: raw.seq,
            data: raw.data,
        })
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for BatchProbe<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw<'a> {
            #[serde(borrow, default)]
            options: Option<ProbeOptions<'a>>,
        }
        Ok(Self {
            options: Raw::deserialize(deserializer)?.options,
        })
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for ProbeOptions<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw<'a> {
            #[serde(borrow, default)]
            stream: Option<&'a RawValue>,
        }
        Ok(Self {
            stream: Raw::deserialize(deserializer)?.stream,
        })
    }
}

#[cfg(test)]
mod tests;
