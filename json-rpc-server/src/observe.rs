//! Request fields for `tracing`.
//!
//! `info` carries `dialect`, `method`, `rpc_id`, and, when they exist,
//! `trace_id`, `seq`, and `error_code`. `params` and `result` stay off that
//! level. A `debug` body is redacted and then cut to fewer than 1024 bytes.

use serde_json::Value;

use crate::{Dialect, IdempotencyKey, RequestMessage, RpcId};

const REDACTED: &str = "<redacted>";
const BODY_LIMIT: usize = 1023;
const SECRET_KEYS: [&str; 8] = [
    "authorization",
    "access_token",
    "refresh_token",
    "passphrase",
    "password",
    "secret",
    "apiKey",
    "api_key",
];

pub(crate) struct CallTrace {
    pub(crate) dialect: Dialect,
    pub(crate) method: String,
    pub(crate) rpc_id: RpcId,
    pub(crate) trace_id: Option<String>,
    pub(crate) params_raw: Option<String>,
    pub(crate) key: Option<IdempotencyKey>,
    pub(crate) seq: Option<u64>,
}

impl CallTrace {
    pub(crate) fn capture(request: &RequestMessage<'_>) -> Self {
        Self {
            dialect: request.dialect,
            method: request.method.as_deref().unwrap_or("").to_owned(),
            rpc_id: request.id.clone().unwrap_or(RpcId::Null),
            trace_id: request
                .options()
                .trace_id()
                .map(|trace_id| trace_id.as_str().to_owned()),
            params_raw: request
                .params
                .as_ref()
                .map(|params| params.as_str().to_owned()),
            key: request.options().idempotency_key().cloned(),
            seq: None,
        }
    }
}

pub(crate) fn emit(trace: &CallTrace, error_code: Option<i64>) {
    let rpc_id = serde_json::to_string(&trace.rpc_id).unwrap_or_else(|_| "null".to_owned());
    if tracing::enabled!(tracing::Level::DEBUG) {
        let body = redacted_body(trace.params_raw.as_deref());
        tracing::debug!(
            method = %trace.method,
            rpc_id = %rpc_id,
            body = %body,
            "method={} id={} body={}",
            trace.method,
            rpc_id,
            body
        );
    }
    info_event(
        trace.dialect.as_str(),
        &trace.method,
        &rpc_id,
        trace.trace_id.as_deref(),
        trace.seq,
        error_code,
    );
}

pub(crate) fn error_code(bytes: &[u8]) -> Option<i64> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    value.get("error")?.get("code")?.as_i64()
}

fn info_event(
    dialect: &str,
    method: &str,
    rpc_id: &str,
    trace_id: Option<&str>,
    seq: Option<u64>,
    error_code: Option<i64>,
) {
    match (trace_id, seq, error_code) {
        (None, None, None) => tracing::info!(dialect, method, rpc_id, "rpc"),
        (Some(trace_id), None, None) => {
            tracing::info!(dialect, method, rpc_id, trace_id, "rpc");
        }
        (None, Some(seq), None) => tracing::info!(dialect, method, rpc_id, seq, "rpc"),
        (None, None, Some(error_code)) => {
            tracing::info!(dialect, method, rpc_id, error_code, "rpc");
        }
        (Some(trace_id), Some(seq), None) => {
            tracing::info!(dialect, method, rpc_id, trace_id, seq, "rpc");
        }
        (Some(trace_id), None, Some(error_code)) => {
            tracing::info!(dialect, method, rpc_id, trace_id, error_code, "rpc");
        }
        (None, Some(seq), Some(error_code)) => {
            tracing::info!(dialect, method, rpc_id, seq, error_code, "rpc");
        }
        (Some(trace_id), Some(seq), Some(error_code)) => {
            tracing::info!(dialect, method, rpc_id, trace_id, seq, error_code, "rpc");
        }
    }
}

fn redacted_body(params: Option<&str>) -> String {
    let Some(params) = params else {
        return String::new();
    };
    let text = match serde_json::from_str::<Value>(params) {
        Ok(mut value) => {
            redact_value(&mut value);
            serde_json::to_string(&value).unwrap_or_else(|_| params.to_owned())
        }
        Err(_) => params.to_owned(),
    };
    truncate(&text)
}

fn redact_value(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, child) in map.iter_mut() {
                if SECRET_KEYS.contains(&key.as_str()) {
                    *child = Value::String(REDACTED.to_owned());
                } else {
                    redact_value(child);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                redact_value(item);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn truncate(text: &str) -> String {
    if text.len() <= BODY_LIMIT {
        return text.to_owned();
    }
    let mut end = 0;
    for (index, character) in text.char_indices() {
        let next = index + character.len_utf8();
        if next > BODY_LIMIT {
            break;
        }
        end = next;
    }
    text[..end].to_owned()
}
