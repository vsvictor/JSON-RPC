//! Wire types for JSON-RPC. No runtime and no sockets.
//!
//! Dialect `"2.0"` keeps [`RpcRequest`], [`RpcSuccess`], and [`RpcFailure`].
//! Dialects `"3.0"` and `"4.0"` are parsed by [`dialect`].

pub mod dialect;

pub use dialect::{
    AckJob, AckMessage, AckMode, Dialect, DialectPreference, DialectSet, FailureMessage, Feature,
    FeatureSet, IdempotencyKey, Message, NotificationMessage, Options, RawJson, RequestMessage,
    StreamChunk, StreamEnd, StreamOption, SuccessMessage, TraceId, WireKind, decode_message,
    encode_message, read_ack_job,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Dialect `"2.0"`. This constant does not change when 3.0 or 4.0 is enabled.
pub const VERSION: &str = "2.0";

/// Dialect `"3.0"`.
pub const VERSION_3: &str = "3.0";

/// Dialect `"4.0"`.
pub const VERSION_4: &str = "4.0";

/// Largest accepted JSON message, in bytes.
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Application storage failure on dialect `"2.0"`.
pub const STORAGE_ERROR_CODE: i64 = -32000;

/// Application rate limit on dialect `"2.0"`.
pub const RATE_LIMIT_ERROR_CODE: i64 = -32004;

/// Storage error in the dialect `"2.0"` shape: code and message, no `data`.
pub fn storage_error(message: &'static str) -> RpcError {
    RpcError::new(STORAGE_ERROR_CODE, message)
}

/// JSON-RPC id: string, number, or null. Numbers are not narrowed to `u64`.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(untagged)]
pub enum RpcId {
    /// JSON string.
    String(String),
    /// Any JSON number, including fractions.
    Number(serde_json::Number),
    /// JSON `null`.
    Null,
}

impl RpcId {
    /// Integral id. Fractions stay [`RpcId::Number`] via deserialization.
    pub fn number(value: u64) -> Self {
        Self::Number(value.into())
    }
}

/// How far a call has got. The handler builds this value; the session decides whether to send it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    current: u64,
    total: Option<u64>,
}

impl Progress {
    /// `total` is absent when the handler does not know the end.
    pub fn new(current: u64, total: Option<u64>) -> Self {
        Self { current, total }
    }

    /// Units completed so far.
    pub fn current(self) -> u64 {
        self.current
    }

    /// Units expected, when the handler knows the end.
    pub fn total(self) -> Option<u64> {
        self.total
    }
}

/// Request object. Omit `id` to create a notification.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct RpcRequest {
    /// Always `"2.0"` for values built by [`RpcRequest::call`].
    pub jsonrpc: String,
    /// Method name.
    pub method: String,
    /// Omitted on the wire when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
    /// Omitted on the wire when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<RpcId>,
}

impl RpcRequest {
    /// Request with an id.
    pub fn call(method: impl Into<String>, params: Option<Value>, id: RpcId) -> Self {
        Self {
            jsonrpc: VERSION.to_owned(),
            method: method.into(),
            params,
            id: Some(id),
        }
    }

    /// Notification. The `id` field is omitted.
    pub fn notification(method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: VERSION.to_owned(),
            method: method.into(),
            params,
            id: None,
        }
    }
}

/// JSON-RPC error object. `title` is not a field: dialect 3.0 writes it at encode time.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct RpcError {
    /// Numeric code.
    pub code: i64,
    /// Human-readable text.
    pub message: String,
    /// Optional structured data. Absent on historical 2.0 storage and rate-limit errors.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// Result of a call that fails with an [`RpcError`].
pub type RpcResult<T> = Result<T, RpcError>;

impl RpcError {
    /// Error with no `data`.
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    /// Attaches `data`.
    pub fn with_data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }

    /// `-32700`.
    pub fn parse_error() -> Self {
        Self::new(-32700, "Parse error")
    }

    /// `-32600`.
    pub fn invalid_request() -> Self {
        Self::new(-32600, "Invalid Request")
    }

    /// `-32601`.
    pub fn method_not_found() -> Self {
        Self::new(-32601, "Method not found")
    }

    /// `-32602`.
    pub fn invalid_params() -> Self {
        Self::new(-32602, "Invalid params")
    }

    /// `-32603`.
    pub fn internal_error() -> Self {
        Self::new(-32603, "Internal error")
    }
}

/// Successful response.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct RpcSuccess {
    /// `"2.0"`.
    pub jsonrpc: String,
    /// Method result.
    pub result: Value,
    /// Echo of the request id.
    pub id: RpcId,
}

/// Failed response.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct RpcFailure {
    /// `"2.0"`.
    pub jsonrpc: String,
    /// Error object.
    pub error: RpcError,
    /// Echo of the request id.
    pub id: RpcId,
}
