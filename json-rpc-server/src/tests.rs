use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::{
    AckSink, Dialect, Egress, JsonRpcProtocol, NonBlank, NonNull, Progress, RATE_LIMIT_ERROR_CODE,
    RateLimitConfig, RateLimiter, RegistrationError, RpcError, RpcId, RpcServer, RpcSuccess,
    ServerLimits, ServerMetricsSnapshot, SessionProtocol, StreamSink, TransportContext, WireKind,
    keep_null, parse_params, storage_error,
};

fn echo_server() -> RpcServer {
    RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build()
}

fn value_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

#[tokio::test]
async fn disabled_dialect_3_is_invalid_request_and_skips_the_handler() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = RpcServer::new();
    server
        .register("echo", move |params| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap();
    let response = server
        .handle_bytes(br#"{"jsonrpc":"3.0","method":"echo","params":[1],"id":1}"#)
        .await
        .unwrap();
    let response = value_of(&response);
    assert_eq!(response["jsonrpc"], "2.0");
    assert_eq!(response["error"]["code"], -32600);
    assert!(response["error"].get("title").is_none());
    assert!(response["error"].get("data").is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn enabled_dialect_3_replies_in_3_and_keeps_2_without_title() {
    let server = echo_server();
    server
        .register("fail", |_params| async {
            Err(RpcError::method_not_found())
        })
        .unwrap();
    server.enable_dialect_3();

    let success = server
        .handle_bytes(br#"{"jsonrpc":"3.0","method":"echo","params":[1,2],"id":1}"#)
        .await
        .unwrap();
    let success = value_of(&success);
    assert_eq!(success["jsonrpc"], "3.0");
    assert_eq!(success["result"], json!([1, 2]));
    assert!(success.get("title").is_none());

    let failure = server
        .handle_bytes(br#"{"jsonrpc":"3.0","method":"fail","id":7}"#)
        .await
        .unwrap();
    let failure = value_of(&failure);
    assert_eq!(failure["jsonrpc"], "3.0");
    assert_eq!(failure["error"]["code"], -32601);
    assert_eq!(failure["error"]["title"], failure["error"]["message"]);

    let legacy = server
        .handle_bytes(br#"{"jsonrpc":"2.0","method":"fail","id":7}"#)
        .await
        .unwrap();
    let legacy = value_of(&legacy);
    assert_eq!(legacy["jsonrpc"], "2.0");
    assert_eq!(legacy["error"]["code"], -32601);
    assert!(legacy["error"].get("title").is_none());
    let expected = serde_json::to_vec(&json_rpc_core::RpcFailure {
        jsonrpc: "2.0".to_owned(),
        error: RpcError::method_not_found(),
        id: RpcId::number(7),
    })
    .unwrap();
    assert_eq!(legacy_bytes(&server).await, expected);
}

async fn legacy_bytes(server: &RpcServer) -> Vec<u8> {
    server
        .handle_bytes(br#"{"jsonrpc":"2.0","method":"fail","id":7}"#)
        .await
        .unwrap()
        .to_vec()
}

#[tokio::test]
async fn v2_success_bytes_match_the_legacy_struct() {
    let server = echo_server();
    let bytes = server
        .handle_bytes(br#"{"jsonrpc":"2.0","method":"echo","params":[1],"id":1}"#)
        .await
        .unwrap();
    let expected = serde_json::to_vec(&RpcSuccess {
        jsonrpc: "2.0".to_owned(),
        result: json!([1]),
        id: RpcId::number(1),
    })
    .unwrap();
    assert_eq!(bytes.as_ref(), expected.as_slice());
}

#[tokio::test]
async fn oversized_batch_runs_nothing() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = RpcServer::builder()
        .set_limits(ServerLimits {
            max_batch_items: 2,
            ..Default::default()
        })
        .register("echo", move |params| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap()
        .build();
    let batch = json!([
        {"jsonrpc":"2.0","method":"echo","params":[1],"id":1},
        {"jsonrpc":"2.0","method":"echo","params":[2],"id":2},
        {"jsonrpc":"2.0","method":"echo","params":[3],"id":3}
    ]);
    let response = server
        .handle_bytes(&serde_json::to_vec(&batch).unwrap())
        .await
        .unwrap();
    assert!(!response.starts_with(b"["));
    let response = value_of(&response);
    assert_eq!(response["error"]["code"], -32600);
    assert_eq!(response["error"]["data"]["reason"], "batch_too_large");
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(server.limits().max_batch_items, 2);
    assert_eq!(server.limits().max_stream_chunks, 1024);
    assert_eq!(server.limits().max_inflight_streams, 64);
}

#[tokio::test]
async fn mixed_dialect_batch_runs_nothing() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = RpcServer::new();
    server.enable_dialect_3();
    server
        .register("echo", move |params| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap();
    let mixed = json!([
        {"jsonrpc":"2.0","method":"echo","params":[1],"id":1},
        {"jsonrpc":"3.0","method":"echo","params":[2],"id":2}
    ]);
    let response = value_of(
        &server
            .handle_bytes(&serde_json::to_vec(&mixed).unwrap())
            .await
            .unwrap(),
    );
    assert_eq!(response["error"]["data"]["reason"], "mixed_dialect");
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let foreign = json!([
        {"jsonrpc":"3.0","method":"echo","params":[1],"id":1},
        {"jsonrpc":"3.0","method":"echo","params":[2],"id":2}
    ]);
    let plain = RpcServer::new();
    plain
        .register("echo", |_| async { Ok(Value::Null) })
        .unwrap();
    let response = value_of(
        &plain
            .handle_bytes(&serde_json::to_vec(&foreign).unwrap())
            .await
            .unwrap(),
    );
    assert_eq!(response["error"]["data"]["reason"], "mixed_dialect");
}

#[tokio::test]
async fn duplicate_live_id_keeps_the_first_call() {
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let entered = Arc::new(std::sync::Mutex::new(Some(entered_tx)));
    let release = Arc::new(std::sync::Mutex::new(Some(release_rx)));
    let server = RpcServer::new();
    server
        .register("block", move |params| {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                let entered = entered.lock().unwrap().take();
                if let Some(tx) = entered {
                    tx.send(()).ok();
                }
                let release = release.lock().unwrap().take();
                if let Some(rx) = release {
                    rx.await.ok();
                }
                Ok(params)
            }
        })
        .unwrap();
    let first = br#"{"jsonrpc":"2.0","method":"block","params":[1],"id":null}"#;
    let second = br#"{"jsonrpc":"2.0","method":"block","params":[2],"id":null}"#;
    let server_first = server.clone();
    let running = tokio::spawn(async move { server_first.handle_bytes(first).await });
    entered_rx.await.unwrap();
    let duplicate = value_of(&server.handle_bytes(second).await.unwrap());
    assert_eq!(duplicate["error"]["code"], -32600);
    assert_eq!(duplicate["error"]["data"]["reason"], "duplicate_id");
    assert_eq!(duplicate["id"], Value::Null);
    release_tx.send(()).unwrap();
    let first = value_of(&running.await.unwrap().unwrap());
    assert_eq!(first["result"], json!([1]));
    assert_eq!(first["id"], Value::Null);
}

#[tokio::test]
async fn ack_sink_fails_and_the_handler_can_still_succeed() {
    let server = RpcServer::new();
    server
        .register_with_ack("ack", |params, sink: AckSink| async move {
            let error = sink
                .send(Some(Progress::new(1, Some(2))))
                .await
                .unwrap_err();
            assert_eq!(error.code, -32005);
            assert_eq!(error.data.unwrap()["reason"], "ack_unsupported");
            Ok(params)
        })
        .unwrap();
    let response = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"ack","params":{"n":1},"id":4}"#)
            .await
            .unwrap(),
    );
    assert_eq!(response["result"], json!({"n": 1}));
    assert!(response.get("ack").is_none());
}

#[tokio::test]
async fn stream_request_is_one_error_and_does_not_call_the_handler() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = RpcServer::new();
    server.enable_dialect_3();
    server
        .register("listen.logs", move |params| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap();
    let response = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"3.0","method":"listen.logs","params":{},"id":2,"options":{"stream":true}}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(response["jsonrpc"], "3.0");
    assert_eq!(response["error"]["code"], -32005);
    assert_eq!(response["error"]["data"]["reason"], "stream_unsupported");
    assert_eq!(response["error"]["title"], response["error"]["message"]);
    assert!(response.get("result").is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

fn context(id: &str) -> TransportContext {
    TransportContext {
        transport: "test".to_owned(),
        connection_id: id.to_owned(),
    }
}

async fn session_value(server: &RpcServer, context: &TransportContext, body: &[u8]) -> Value {
    value_of(
        &server
            .handle_message_with_context(body, context)
            .await
            .expect("response"),
    )
}

const FULL_OFFER: &[u8] = br#"{"jsonrpc":"2.0","id":1,"method":"rpc.negotiate","params":{"dialects":["2.0","3.0","4.0"],"features":["stream","ack","progress","bidirectional","idempotency","abort","events"]}}"#;

#[tokio::test]
async fn register_cannot_replace_negotiate() {
    let server = echo_server();
    assert_eq!(
        server.register("rpc.negotiate", |_| async { Ok(Value::Null) }),
        Err(RegistrationError::ReservedMethod)
    );
    assert_eq!(
        server.register_with_ack("rpc.negotiate", |_, _| async { Ok(Value::Null) }),
        Err(RegistrationError::ReservedMethod)
    );
    let response = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"rpc.negotiate","id":1}"#)
            .await
            .unwrap(),
    );
    assert_eq!(response["jsonrpc"], "2.0");
    assert_eq!(response["error"]["code"], -32602);
    assert!(response["error"].get("data").is_none());
}

#[tokio::test]
async fn negotiate_follows_the_server_flags_and_repeat_is_stable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = RpcServer::new();
    server.stay_dialect_2();
    server
        .register("echo", move |params| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap();
    let plain = context("plain");
    server.session_opened(&plain);
    let v2 = session_value(&server, &plain, FULL_OFFER).await;
    assert_eq!(v2["jsonrpc"], "2.0");
    assert_eq!(v2["result"]["dialect"], "2.0");
    assert_eq!(v2["result"]["features"], json!(["stream", "ack", "abort"]));
    assert_eq!(v2["result"]["maxMessageBytes"], 16 * 1024 * 1024);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let rejected = session_value(
        &server,
        &plain,
        br#"{"jsonrpc":"4.0","method":"echo","params":[1],"id":2}"#,
    )
    .await;
    assert_eq!(rejected["error"]["code"], -32600);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let v3_server = echo_server();
    v3_server.stay_dialect_2();
    v3_server.enable_dialect_3();
    let v3_context = context("v3");
    v3_server.session_opened(&v3_context);
    let v3 = session_value(&v3_server, &v3_context, FULL_OFFER).await;
    assert_eq!(v3["result"]["dialect"], "3.0");
    let again = session_value(
        &v3_server,
        &v3_context,
        br#"{"jsonrpc":"2.0","id":9,"method":"rpc.negotiate","params":{"dialects":["4.0"],"features":["nope"]}}"#,
    )
    .await;
    assert_eq!(again["id"], 9);
    assert_eq!(again["result"], v3["result"]);
    let still_v3 = session_value(
        &v3_server,
        &v3_context,
        br#"{"jsonrpc":"3.0","method":"echo","params":[1],"id":3}"#,
    )
    .await;
    assert_eq!(still_v3["jsonrpc"], "3.0");
    assert_eq!(still_v3["result"], json!([1]));
    let narrowed = session_value(
        &v3_server,
        &v3_context,
        br#"{"jsonrpc":"2.0","method":"echo","params":[1],"id":4}"#,
    )
    .await;
    assert_eq!(narrowed["error"]["code"], -32600);

    let v4_server = echo_server();
    v4_server.enable_dialect_4();
    let v4_context = context("v4");
    v4_server.session_opened(&v4_context);
    let before = session_value(
        &v4_server,
        &v4_context,
        br#"{"jsonrpc":"4.0","method":"echo","params":[1],"id":2}"#,
    )
    .await;
    assert_eq!(before["jsonrpc"], "2.0");
    assert_eq!(before["error"]["code"], -32600);
    assert!(before["error"].get("data").is_none());
    let v4 = session_value(&v4_server, &v4_context, FULL_OFFER).await;
    assert_eq!(v4["jsonrpc"], "2.0");
    assert_eq!(v4["result"]["dialect"], "4.0");
    assert_eq!(v4["result"]["features"], json!(["stream", "ack", "abort"]));
    let repeat = session_value(&v4_server, &v4_context, FULL_OFFER).await;
    assert_eq!(repeat["result"], v4["result"]);
    let accepted = session_value(
        &v4_server,
        &v4_context,
        br#"{"jsonrpc":"4.0","method":"echo","params":[1],"id":8}"#,
    )
    .await;
    assert_eq!(accepted["jsonrpc"], "4.0");
    assert_eq!(accepted["result"], json!([1]));
}

#[tokio::test]
async fn stock_server_offers_4_and_stay_dialect_2_stops_at_2() {
    let server = RpcServer::new();
    server
        .register("echo", |params| async move { Ok(params) })
        .unwrap();
    let open = context("stock");
    server.session_opened(&open);
    let blocked = session_value(
        &server,
        &open,
        br#"{"jsonrpc":"4.0","method":"echo","params":[1],"id":2}"#,
    )
    .await;
    assert_eq!(blocked["error"]["code"], -32600);
    let options = session_value(
        &server,
        &open,
        br#"{"jsonrpc":"2.0","method":"echo","params":[1],"id":3,"options":{"idempotencyKey":"k"}}"#,
    )
    .await;
    assert_eq!(options["error"]["code"], -32600);

    let held = context("held");
    server.session_opened(&held);
    let negotiated = session_value(&server, &open, FULL_OFFER).await;
    assert_eq!(negotiated["jsonrpc"], "2.0");
    assert_eq!(negotiated["result"]["dialect"], "4.0");

    server.stay_dialect_2();
    let kept = session_value(&server, &held, FULL_OFFER).await;
    assert_eq!(kept["jsonrpc"], "2.0");
    assert_eq!(kept["result"]["dialect"], "4.0");
    let later = context("later");
    server.session_opened(&later);
    let stopped = session_value(&server, &later, FULL_OFFER).await;
    assert_eq!(stopped["result"]["dialect"], "2.0");
}

#[tokio::test]
async fn unknown_feature_does_not_change_the_session() {
    let server = echo_server();
    server.enable_dialect_3();
    server.enable_dialect_4();
    let context = context("features");
    server.session_opened(&context);
    let response = session_value(
        &server,
        &context,
        br#"{"jsonrpc":"2.0","id":1,"method":"rpc.negotiate","params":{"dialects":["2.0","4.0"],"features":["ack","nope"]}}"#,
    )
    .await;
    assert_eq!(response["error"]["code"], -32602);
    assert_eq!(response["error"]["data"]["reason"], "unknown_feature");
    let echo = session_value(
        &server,
        &context,
        br#"{"jsonrpc":"2.0","method":"echo","params":[1],"id":2}"#,
    )
    .await;
    assert_eq!(echo["result"], json!([1]));
    let still_blocked = session_value(
        &server,
        &context,
        br#"{"jsonrpc":"4.0","method":"echo","params":[1],"id":3}"#,
    )
    .await;
    assert_eq!(still_blocked["error"]["code"], -32600);
    let only_ack = session_value(
        &server,
        &context,
        br#"{"jsonrpc":"2.0","id":4,"method":"rpc.negotiate","params":{"dialects":["2.0"],"features":["ack"]}}"#,
    )
    .await;
    assert_eq!(only_ack["result"]["dialect"], "2.0");
    assert_eq!(only_ack["result"]["features"], json!(["ack"]));
}

#[tokio::test]
async fn open_session_keeps_its_negotiate_policy() {
    let server = echo_server();
    server.stay_dialect_2();
    let early = context("early");
    server.session_opened(&early);
    server.enable_dialect_3();
    server.enable_dialect_4();
    let early_result = session_value(&server, &early, FULL_OFFER).await;
    assert_eq!(early_result["result"]["dialect"], "2.0");
    let late = context("late");
    server.session_opened(&late);
    let late_result = session_value(&server, &late, FULL_OFFER).await;
    assert_eq!(late_result["result"]["dialect"], "4.0");
    server.session_closed(&late);
    let fresh = context("fresh");
    server.session_opened(&fresh);
    let blocked = session_value(
        &server,
        &fresh,
        br#"{"jsonrpc":"4.0","method":"echo","params":[1],"id":2}"#,
    )
    .await;
    assert_eq!(blocked["error"]["code"], -32600);
}

#[tokio::test]
async fn list_methods_uses_the_request_dialect() {
    let server = echo_server();
    server.enable_dialect_3();
    let response = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"3.0","method":"rpc.list_methods","id":1}"#)
            .await
            .unwrap(),
    );
    assert_eq!(response["jsonrpc"], "3.0");
    assert_eq!(response["result"], json!(server.method_names()));
    assert!(
        server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"rpc.list_methods"}"#)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn storage_and_rate_limit_follow_the_dialect() {
    let server = RpcServer::new();
    server.enable_dialect_3();
    server
        .register("store", |_| async {
            Err(storage_error("Internal storage error"))
        })
        .unwrap();
    server
        .register("limit", |_| async {
            Err(RpcError::new(RATE_LIMIT_ERROR_CODE, "Too many requests"))
        })
        .unwrap();
    let v2 = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"store","id":1}"#)
            .await
            .unwrap(),
    );
    assert_eq!(v2["error"]["code"], -32000);
    assert_eq!(v2["error"]["message"], "Internal storage error");
    assert!(v2["error"].get("data").is_none());
    assert!(v2["error"].get("title").is_none());

    let v3 = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"3.0","method":"store","id":1}"#)
            .await
            .unwrap(),
    );
    assert_eq!(v3["error"]["code"], -32100);
    assert_eq!(v3["error"]["data"]["reason"], "storage");
    assert_eq!(v3["error"]["title"], "Internal storage error");
    assert_eq!(
        RpcError::for_dialect(Dialect::V4, WireKind::Storage).code,
        -32100
    );

    let limited = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"3.0","method":"limit","id":2}"#)
            .await
            .unwrap(),
    );
    assert_eq!(limited["error"]["code"], -32029);
    assert_eq!(limited["error"]["data"]["reason"], "rate_limited");
    let legacy = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"limit","id":2}"#)
            .await
            .unwrap(),
    );
    assert_eq!(legacy["error"]["code"], -32004);
    assert!(legacy["error"].get("data").is_none());
}

#[tokio::test]
async fn open_session_keeps_the_dialect_it_captured() {
    let server = echo_server();
    let early = TransportContext {
        transport: "test".to_owned(),
        connection_id: "early".to_owned(),
    };
    let late = TransportContext {
        transport: "test".to_owned(),
        connection_id: "late".to_owned(),
    };
    server.session_opened(&early);
    server.enable_dialect_3();
    server.session_opened(&late);
    let body = br#"{"jsonrpc":"3.0","method":"echo","params":[1],"id":1}"#;
    let early_response = server
        .handle_message_with_context(body, &early)
        .await
        .unwrap();
    assert_eq!(value_of(&early_response)["error"]["code"], -32600);
    let late_response = server
        .handle_message_with_context(body, &late)
        .await
        .unwrap();
    assert_eq!(value_of(&late_response)["jsonrpc"], "3.0");
    assert_eq!(value_of(&late_response)["result"], json!([1]));
}

#[tokio::test]
async fn notification_is_empty_and_batch_omits_it() {
    let server = echo_server();
    assert!(
        server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"echo","params":[1]}"#)
            .await
            .is_none()
    );
    let batch = json!([
        {"jsonrpc":"2.0","method":"echo","params":[1],"id":"a"},
        {"jsonrpc":"2.0","method":"echo","params":[2]},
        {"jsonrpc":"2.0","method":"missing","id":"b"}
    ]);
    let response = value_of(
        &server
            .handle_bytes(&serde_json::to_vec(&batch).unwrap())
            .await
            .unwrap(),
    );
    let items = response.as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(
        items
            .iter()
            .any(|item| item["id"] == "a" && item["result"] == json!([1]))
    );
    assert!(
        items
            .iter()
            .any(|item| item["id"] == "b" && item["error"]["code"] == -32601)
    );
}

#[tokio::test]
async fn bad_notification_params_stay_silent_and_a_call_still_fails() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = RpcServer::new();
    server
        .register("echo", move |params| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap();

    for body in [
        br#"{"jsonrpc":"2.0","method":"echo","params":null}"#.as_slice(),
        br#"{"jsonrpc":"2.0","method":"echo","params":1}"#.as_slice(),
        br#"{"jsonrpc":"2.0","method":"echo","params":"x"}"#.as_slice(),
    ] {
        assert!(server.handle_bytes(body).await.is_none());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let only_notifications = json!([
        {"jsonrpc":"2.0","method":"echo","params":null},
        {"jsonrpc":"2.0","method":"echo","params":false}
    ]);
    assert!(
        server
            .handle_bytes(&serde_json::to_vec(&only_notifications).unwrap())
            .await
            .is_none()
    );

    let batch = json!([
        {"jsonrpc":"2.0","method":"echo","params":[1],"id":"a"},
        {"jsonrpc":"2.0","method":"echo","params":null},
        {"jsonrpc":"2.0","method":"echo","params":1}
    ]);
    let response = value_of(
        &server
            .handle_bytes(&serde_json::to_vec(&batch).unwrap())
            .await
            .unwrap(),
    );
    let items = response.as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], "a");
    assert_eq!(items[0]["result"], json!([1]));
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    for body in [
        br#"{"jsonrpc":"2.0","method":"echo","params":null,"id":1}"#.as_slice(),
        br#"{"jsonrpc":"2.0","method":"echo","params":1,"id":null}"#.as_slice(),
    ] {
        let failure = value_of(&server.handle_bytes(body).await.unwrap());
        assert_eq!(failure["error"]["code"], -32600);
        assert!(failure.get("result").is_none());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

async fn session_response(server: &RpcServer, context: &TransportContext, body: &[u8]) -> Value {
    value_of(&session_bytes(server, context, body).await)
}

async fn session_bytes(server: &RpcServer, context: &TransportContext, body: &[u8]) -> Vec<u8> {
    let (egress, _frames) = Egress::channel(4);
    SessionProtocol::on_message(server, body, &egress, context)
        .await
        .expect("session")
        .expect("response")
        .to_vec()
}

#[tokio::test]
async fn events_subscription_over_the_inflight_limit_does_not_run() {
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(tokio::sync::Notify::new());
    let server = RpcServer::builder()
        .set_limits(ServerLimits {
            max_inflight_streams: 1,
            ..ServerLimits::default()
        })
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .register("events.subscribe", {
            let calls = Arc::clone(&calls);
            let release = Arc::clone(&release);
            move |_params| {
                let calls = Arc::clone(&calls);
                let release = Arc::clone(&release);
                async move {
                    let wait = release.notified();
                    calls.fetch_add(1, Ordering::SeqCst);
                    wait.await;
                    Ok(json!({ "ok": true }))
                }
            }
        })
        .unwrap()
        .register("events.tick", {
            let calls = Arc::clone(&calls);
            move |_params| {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(json!("tick"))
                }
            }
        })
        .unwrap()
        .build();
    server.enable_dialect_3();
    let logs = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&logs);
    server
        .register_stream("logs", move |_params, sink| {
            let seen = Arc::clone(&seen);
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                let out = sink.accept().await.unwrap();
                out.finish(json!("x")).await.unwrap();
            }
        })
        .unwrap();
    let ctx = context("events-limit");
    server.session_opened(&ctx);

    let running = server.clone();
    let running_ctx = ctx.clone();
    let first = tokio::spawn(async move {
        session_response(
            &running,
            &running_ctx,
            br#"{"jsonrpc":"2.0","method":"events.subscribe","params":{},"id":1}"#,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("subscription admitted");

    let denied = session_response(
        &server,
        &ctx,
        br#"{"jsonrpc":"2.0","method":"events.tick","params":{},"id":2}"#,
    )
    .await;
    assert_eq!(denied["error"]["code"], -32004);
    assert!(denied["error"].get("data").is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let echo = session_response(
        &server,
        &ctx,
        br#"{"jsonrpc":"2.0","method":"echo","params":[1],"id":3}"#,
    )
    .await;
    assert_eq!(echo["result"], json!([1]));

    let stream = session_response(
        &server,
        &ctx,
        br#"{"jsonrpc":"3.0","method":"logs","params":{},"id":4,"options":{"stream":true}}"#,
    )
    .await;
    assert_eq!(stream["jsonrpc"], "3.0");
    assert_eq!(stream["error"]["code"], -32029);
    assert_eq!(stream["error"]["data"]["reason"], "rate_limited");
    assert_eq!(logs.load(Ordering::SeqCst), 0);

    release.notify_waiters();
    let admitted = first.await.unwrap();
    assert_eq!(admitted["result"]["ok"], true);

    let next = session_response(
        &server,
        &ctx,
        br#"{"jsonrpc":"2.0","method":"events.tick","params":{},"id":5}"#,
    )
    .await;
    assert_eq!(next["result"], "tick");
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let zero_calls = Arc::new(AtomicUsize::new(0));
    let zero = RpcServer::builder()
        .set_limits(ServerLimits {
            max_inflight_streams: 0,
            ..ServerLimits::default()
        })
        .register("events.subscribe", {
            let zero_calls = Arc::clone(&zero_calls);
            move |_params| {
                let zero_calls = Arc::clone(&zero_calls);
                async move {
                    zero_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(json!(null))
                }
            }
        })
        .unwrap()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build();
    zero.enable_dialect_3();
    zero.enable_dialect_4();
    let zero_ctx = context("events-zero");
    zero.session_opened(&zero_ctx);
    let v2 = session_response(
        &zero,
        &zero_ctx,
        br#"{"jsonrpc":"2.0","method":"events.subscribe","params":{},"id":1}"#,
    )
    .await;
    assert_eq!(v2["error"]["code"], -32004);
    let v3 = session_response(
        &zero,
        &zero_ctx,
        br#"{"jsonrpc":"3.0","method":"events.subscribe","params":{},"id":2}"#,
    )
    .await;
    assert_eq!(v3["error"]["code"], -32029);
    assert_eq!(v3["error"]["data"]["reason"], "rate_limited");
    assert_eq!(v3["error"]["title"], v3["error"]["message"]);
    let negotiated = session_response(
        &zero,
        &zero_ctx,
        br#"{"jsonrpc":"2.0","id":3,"method":"rpc.negotiate","params":{"dialects":["2.0","3.0","4.0"],"features":["stream","ack","abort"]}}"#,
    )
    .await;
    assert_eq!(negotiated["result"]["dialect"], "4.0");
    let v4 = session_response(
        &zero,
        &zero_ctx,
        br#"{"jsonrpc":"4.0","method":"events.subscribe","params":{},"id":4}"#,
    )
    .await;
    assert_eq!(v4["jsonrpc"], "4.0");
    assert_eq!(v4["error"]["code"], -32029);
    assert_eq!(v4["error"]["data"]["reason"], "rate_limited");
    assert!(v4["error"].get("title").is_none());
    let echo = session_response(
        &zero,
        &zero_ctx,
        br#"{"jsonrpc":"4.0","method":"echo","params":[1],"id":5}"#,
    )
    .await;
    assert_eq!(echo["result"], json!([1]));
    assert_eq!(zero_calls.load(Ordering::SeqCst), 0);
}

fn list_methods_schema() -> Value {
    json!({
        "oneOf": [
            {
                "type": "object",
                "properties": { "describe": { "type": "boolean" } },
                "additionalProperties": false
            },
            { "type": "array", "maxItems": 0 }
        ]
    })
}

fn description_named<'a>(descriptions: &'a [Value], name: &str) -> &'a Value {
    descriptions
        .iter()
        .find(|item| item["name"] == name)
        .unwrap_or_else(|| panic!("missing description {name}"))
}

#[tokio::test]
async fn document_method_is_listed_and_describe_true_returns_it() {
    let server = echo_server();
    let descriptions = server.method_descriptions();
    let listed = description_named(&descriptions, "rpc.list_methods");
    assert_eq!(listed["params_schema"], list_methods_schema());
    assert_eq!(
        listed["example_request"],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "rpc.list_methods",
            "params": { "describe": true }
        })
    );
    let negotiate = description_named(&descriptions, "rpc.negotiate");
    assert!(negotiate.get("params_schema").is_none());
    assert!(negotiate.get("example_request").is_none());
    let echo = description_named(&descriptions, "echo");
    assert!(echo.get("params_schema").is_none());

    let schema = json!({ "type": "object", "properties": { "left": { "type": "integer" } } });
    let example = json!({ "left": 2 });
    server
        .document_method("echo", schema.clone(), example.clone())
        .unwrap();
    let descriptions = server.method_descriptions();
    let documented = description_named(&descriptions, "echo");
    assert_eq!(documented["params_schema"], schema);
    assert_eq!(
        documented["example_request"],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "echo",
            "params": example
        })
    );

    let replaced = json!({ "type": "array" });
    server
        .document_method("echo", replaced.clone(), json!([1]))
        .unwrap();
    assert_eq!(
        description_named(&server.method_descriptions(), "echo")["params_schema"],
        replaced
    );
    server
        .document_method("rpc.negotiate", json!({ "type": "object" }), json!({}))
        .unwrap();

    let names = json!(server.method_names());
    for params in [
        br#"{"jsonrpc":"2.0","method":"rpc.list_methods","id":1}"#.as_slice(),
        br#"{"jsonrpc":"2.0","method":"rpc.list_methods","params":null,"id":2}"#,
        br#"{"jsonrpc":"2.0","method":"rpc.list_methods","params":{},"id":3}"#,
        br#"{"jsonrpc":"2.0","method":"rpc.list_methods","params":[],"id":4}"#,
        br#"{"jsonrpc":"2.0","method":"rpc.list_methods","params":{"describe":false},"id":5}"#,
    ] {
        let response = value_of(&server.handle_bytes(params).await.unwrap());
        assert_eq!(response["result"], names);
    }

    server.enable_dialect_3();
    let described = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"3.0","method":"rpc.list_methods","params":{"describe":true},"id":6}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(described["jsonrpc"], "3.0");
    assert_eq!(described["result"], json!(server.method_descriptions()));
    assert_eq!(
        description_named(described["result"].as_array().unwrap(), "echo")["example_request"]["jsonrpc"],
        "2.0"
    );

    let invalid = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"rpc.list_methods","params":{"describe":true,"extra":1},"id":7}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(invalid["error"]["code"], -32602);
    assert_eq!(invalid["error"]["message"], "Invalid params");
}

#[test]
fn document_method_rejects_an_unknown_name() {
    let server = RpcServer::new();
    let before = server.method_descriptions();
    let error = server
        .document_method("missing", json!({}), json!({}))
        .unwrap_err();
    assert_eq!(error, RegistrationError::UnknownMethod);
    assert!(error.to_string().contains("not registered"));
    assert_eq!(server.method_descriptions(), before);
}

#[tokio::test]
async fn metrics_follow_success_and_error_and_ignore_unknown_and_broken_input() {
    let server = RpcServer::new();
    assert_eq!(server.metrics(), ServerMetricsSnapshot::default());
    server
        .register("ok", |_params| async { Ok(json!(true)) })
        .unwrap();
    server
        .register("bad", |_params| async { Err(RpcError::internal_error()) })
        .unwrap();
    server
        .register_with_ack("note", |_params, _sink| async { Ok(json!(1)) })
        .unwrap();

    let ok = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"ok","id":1}"#)
            .await
            .unwrap(),
    );
    assert_eq!(ok["result"], true);
    assert_eq!(server.metrics().rpc_calls_total, 1);
    assert_eq!(server.metrics().rpc_errors_total, 0);
    assert_eq!(server.metrics().active_requests, 0);

    let note = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"note","id":2}"#)
            .await
            .unwrap(),
    );
    assert_eq!(note["result"], 1);
    assert_eq!(server.metrics().rpc_calls_total, 2);
    assert_eq!(server.metrics().rpc_errors_total, 0);

    let bad = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"bad","id":3}"#)
            .await
            .unwrap(),
    );
    assert_eq!(bad["error"]["code"], -32603);
    assert_eq!(server.metrics().rpc_calls_total, 3);
    assert_eq!(server.metrics().rpc_errors_total, 1);
    assert_eq!(server.metrics().active_requests, 0);

    let before_unknown = server.metrics();
    let unknown = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"missing","id":4}"#)
            .await
            .unwrap(),
    );
    assert_eq!(unknown["error"]["code"], -32601);
    assert_eq!(server.metrics(), before_unknown);

    let before_broken = server.metrics();
    let broken = value_of(&server.handle_bytes(b"not-json").await.unwrap());
    assert_eq!(broken["error"]["code"], -32600);
    assert_eq!(server.metrics(), before_broken);

    let negotiated = value_of(&server.handle_bytes(FULL_OFFER).await.unwrap());
    assert_eq!(negotiated["result"]["dialect"], "4.0");
    assert_eq!(
        server.metrics().rpc_calls_total,
        before_broken.rpc_calls_total + 1
    );
    assert_eq!(
        server.metrics().rpc_errors_total,
        before_broken.rpc_errors_total
    );
    assert_eq!(server.metrics().active_requests, 0);
}

#[tokio::test]
async fn repeated_negotiate_in_a_session_counts_another_call() {
    let server = RpcServer::new();
    let ctx = context("negotiate-repeat");
    server.session_opened(&ctx);
    let first = session_value(&server, &ctx, FULL_OFFER).await;
    assert!(first.get("result").is_some());
    assert_eq!(server.metrics().rpc_calls_total, 1);
    assert_eq!(server.metrics().rpc_errors_total, 0);
    assert_eq!(server.metrics().active_requests, 0);

    let second = session_value(&server, &ctx, FULL_OFFER).await;
    assert_eq!(second["result"], first["result"]);
    assert_eq!(server.metrics().rpc_calls_total, 2);
    assert_eq!(server.metrics().rpc_errors_total, 0);
    assert_eq!(server.metrics().active_requests, 0);
}

#[tokio::test]
async fn overlapping_calls_report_two_active_requests() {
    let server = RpcServer::new();
    let gate = Arc::new(tokio::sync::Barrier::new(3));
    let release = Arc::new(tokio::sync::Barrier::new(3));
    let entered = Arc::clone(&gate);
    let stay = Arc::clone(&release);
    server
        .register("hold", move |_params| {
            let entered = Arc::clone(&entered);
            let stay = Arc::clone(&stay);
            async move {
                entered.wait().await;
                stay.wait().await;
                Ok(json!(true))
            }
        })
        .unwrap();
    let first_server = server.clone();
    let second_server = server.clone();
    let first = tokio::spawn(async move {
        first_server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"hold","id":1}"#)
            .await
    });
    let second = tokio::spawn(async move {
        second_server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"hold","id":2}"#)
            .await
    });
    gate.wait().await;
    let during = server.metrics();
    assert_eq!(during.active_requests, 2);
    assert_eq!(during.rpc_calls_total, 2);
    assert_eq!(during.rpc_errors_total, 0);
    release.wait().await;
    let first = value_of(&first.await.unwrap().unwrap());
    let second = value_of(&second.await.unwrap().unwrap());
    assert_eq!(first["result"], true);
    assert_eq!(second["result"], true);
    assert_eq!(server.metrics().active_requests, 0);
    assert_eq!(server.metrics().rpc_calls_total, 2);
    assert_eq!(server.metrics().rpc_errors_total, 0);
}

#[tokio::test]
async fn stream_call_counts_and_does_not_count_an_error() {
    let server = RpcServer::new();
    server.enable_dialect_3();
    server
        .register_stream("flag", |_params, sink: StreamSink| async move {
            let out = sink.accept().await.unwrap();
            out.finish(json!(true)).await.unwrap();
        })
        .unwrap();
    let context = context("stream-metrics");
    server.session_opened(&context);
    let (egress, _frames) = Egress::channel(4);
    let outcome = SessionProtocol::on_message(
        &server,
        br#"{"jsonrpc":"3.0","method":"flag","params":{},"id":1,"options":{"stream":true}}"#,
        &egress,
        &context,
    )
    .await
    .expect("session");
    assert!(outcome.is_none());
    assert_eq!(server.metrics().rpc_calls_total, 1);
    assert_eq!(server.metrics().rpc_errors_total, 0);
    assert_eq!(server.metrics().active_requests, 0);
}

fn key_of(params: &Value) -> Option<String> {
    params.get("k").and_then(Value::as_str).map(str::to_owned)
}

async fn call_v2(server: &RpcServer, method: &str, params: Value, id: i64) -> Value {
    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    }))
    .unwrap();
    value_of(&server.handle_bytes(&body).await.unwrap())
}

#[test]
fn rate_limit_config_defaults_to_ten_per_minute_and_burst_five() {
    assert_eq!(
        RateLimitConfig::default(),
        RateLimitConfig {
            per_minute: 10,
            burst: 5,
        }
    );
}

#[test]
fn alias_rejects_reserved_unknown_and_duplicate_names() {
    let server = RpcServer::new();
    let missing_reserved = server.alias("missing", "rpc.alias").unwrap_err();
    assert_eq!(missing_reserved, RegistrationError::ReservedMethod);
    assert_eq!(
        missing_reserved.to_string(),
        "method names beginning with `rpc.` are reserved"
    );
    assert!(!server.method_names().iter().any(|name| name == "rpc.alias"));

    let missing = server.alias("missing", "other").unwrap_err();
    assert_eq!(missing, RegistrationError::UnknownMethod);
    assert_eq!(
        missing.to_string(),
        "method or alias target is not registered"
    );

    server
        .register("echo", |params| async move { Ok(params) })
        .unwrap();
    let duplicate = server.alias("echo", "echo").unwrap_err();
    assert_eq!(duplicate, RegistrationError::DuplicateMethod);
    assert_eq!(duplicate.to_string(), "method is already registered");
    assert_eq!(
        server.alias("rpc.list_methods", "listed"),
        Err(RegistrationError::UnknownMethod)
    );
    assert_eq!(
        server.alias("rpc.negotiate", "talk"),
        Err(RegistrationError::UnknownMethod)
    );

    let limiter = Arc::new(RateLimiter::new(RateLimitConfig::default()));
    assert_eq!(
        server.register_with_limit(
            "rpc.limited",
            Arc::clone(&limiter),
            key_of,
            |params| async move { Ok(params) },
        ),
        Err(RegistrationError::ReservedMethod)
    );
    assert_eq!(
        server.register_with_limit("echo", limiter, key_of, |params| async move { Ok(params) },),
        Err(RegistrationError::DuplicateMethod)
    );
    let names = server.method_names();
    for absent in ["rpc.alias", "rpc.limited", "listed", "talk", "other"] {
        assert!(!names.iter().any(|name| name == absent));
    }
}

#[test]
fn alias_copies_the_recorded_schema_and_keeps_that_copy() {
    let server = RpcServer::new();
    server
        .register("echo", |params| async move { Ok(params) })
        .unwrap();
    server.alias("echo", "echo.early").unwrap();
    let descriptions = server.method_descriptions();
    let early = description_named(&descriptions, "echo.early");
    assert!(early.get("params_schema").is_none());
    assert!(early.get("example_request").is_none());

    let schema = json!({ "type": "object", "properties": { "n": { "type": "integer" } } });
    let example = json!({ "n": 1 });
    server
        .document_method("echo", schema.clone(), example.clone())
        .unwrap();
    server.alias("echo", "echo.also").unwrap();
    let descriptions = server.method_descriptions();
    let copied = description_named(&descriptions, "echo.also");
    assert_eq!(copied["params_schema"], schema);
    assert_eq!(
        copied["example_request"],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "echo.also",
            "params": example
        })
    );

    let replaced = json!({ "type": "array" });
    server
        .document_method("echo", replaced.clone(), json!([9]))
        .unwrap();
    let descriptions = server.method_descriptions();
    assert_eq!(
        description_named(&descriptions, "echo")["params_schema"],
        replaced
    );
    assert_eq!(
        description_named(&descriptions, "echo.also")["params_schema"],
        schema
    );
    assert_eq!(
        description_named(&descriptions, "echo.also")["example_request"]["method"],
        "echo.also"
    );
    assert_eq!(
        description_named(&descriptions, "echo.also")["example_request"]["params"],
        example
    );
    let still_early = description_named(&descriptions, "echo.early");
    assert!(still_early.get("params_schema").is_none());
    assert!(still_early.get("example_request").is_none());
}

#[tokio::test]
async fn alias_calls_one_unary_and_ack_body() {
    let unary_calls = Arc::new(AtomicUsize::new(0));
    let ack_calls = Arc::new(AtomicUsize::new(0));
    let unary = Arc::clone(&unary_calls);
    let ack = Arc::clone(&ack_calls);
    let server = RpcServer::new();
    server
        .register("echo", move |params| {
            unary.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap();
    server
        .register_with_ack("note", move |params, _sink: AckSink| {
            ack.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap();
    server.alias("echo", "echo.also").unwrap();
    server.alias("note", "note.also").unwrap();
    let names = server.method_names();
    assert!(names.iter().any(|name| name == "echo"));
    assert!(names.iter().any(|name| name == "echo.also"));
    assert!(names.iter().any(|name| name == "note"));
    assert!(names.iter().any(|name| name == "note.also"));

    let echo = call_v2(&server, "echo", json!([1]), 1).await;
    let echo_also = call_v2(&server, "echo.also", json!([2]), 2).await;
    assert_eq!(echo["result"], json!([1]));
    assert_eq!(echo_also["result"], json!([2]));
    let note = call_v2(&server, "note", json!({"n": 1}), 3).await;
    let note_also = call_v2(&server, "note.also", json!({"n": 2}), 4).await;
    assert_eq!(note["result"], json!({"n": 1}));
    assert_eq!(note_also["result"], json!({"n": 2}));
    assert_eq!(unary_calls.load(Ordering::Relaxed), 2);
    assert_eq!(ack_calls.load(Ordering::Relaxed), 2);
    assert_eq!(server.metrics().rpc_calls_total, 4);
    assert_eq!(server.metrics().rpc_errors_total, 0);
    assert_eq!(server.metrics().active_requests, 0);
}

#[tokio::test]
async fn alias_calls_one_stream_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let server = RpcServer::new();
    server.enable_dialect_3();
    server
        .register_stream("flag", move |_params, sink: StreamSink| {
            let seen = Arc::clone(&seen);
            async move {
                seen.fetch_add(1, Ordering::Relaxed);
                let out = sink.accept().await.unwrap();
                out.finish(json!(true)).await.unwrap();
            }
        })
        .unwrap();
    server.alias("flag", "flag.also").unwrap();
    let context = context("stream-alias");
    server.session_opened(&context);
    for (method, id) in [("flag", 1), ("flag.also", 2)] {
        let body = format!(
            r#"{{"jsonrpc":"3.0","method":"{method}","params":{{}},"id":{id},"options":{{"stream":true}}}}"#
        );
        let (egress, _frames) = Egress::channel(4);
        let outcome = SessionProtocol::on_message(&server, body.as_bytes(), &egress, &context)
            .await
            .expect("session");
        assert!(outcome.is_none());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(server.metrics().rpc_calls_total, 2);
    assert_eq!(server.metrics().rpc_errors_total, 0);
    assert_eq!(server.metrics().active_requests, 0);
}

#[tokio::test]
async fn limited_method_shares_one_bucket_across_names() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = RpcServer::new();
    let limiter = Arc::new(RateLimiter::new(RateLimitConfig {
        per_minute: 10,
        burst: 2,
    }));
    server
        .register_with_limit("limited", limiter, key_of, move |params| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move { Ok(params) }
        })
        .unwrap();
    server.alias("limited", "limited.also").unwrap();

    let first = call_v2(&server, "limited", json!({"k": " id "}), 1).await;
    let second = call_v2(&server, "limited.also", json!({"k": "id"}), 2).await;
    assert_eq!(first["result"]["k"], " id ");
    assert_eq!(second["result"]["k"], "id");
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(server.metrics().rpc_calls_total, 2);
    assert_eq!(server.metrics().rpc_errors_total, 0);

    let third = call_v2(&server, "limited", json!({"k": "id"}), 3).await;
    assert_eq!(third["error"]["code"], -32004);
    assert_eq!(third["error"]["message"], "Rate limit exceeded");
    assert!(third["error"].get("data").is_none());
    assert!(third.get("result").is_none());
    let fourth = call_v2(&server, "limited.also", json!({"k": " id "}), 4).await;
    assert_eq!(fourth["error"]["code"], -32004);
    assert_eq!(fourth["error"]["message"], "Rate limit exceeded");
    assert!(fourth["error"].get("data").is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(server.metrics().rpc_calls_total, 4);
    assert_eq!(server.metrics().rpc_errors_total, 2);
    assert_eq!(server.metrics().active_requests, 0);

    let blank = call_v2(&server, "limited", json!({"k": "  "}), 5).await;
    let empty = call_v2(&server, "limited.also", json!({"k": ""}), 6).await;
    let missing = call_v2(&server, "limited", json!({}), 7).await;
    let other = call_v2(&server, "limited.also", json!({"k": "other"}), 8).await;
    assert_eq!(blank["result"]["k"], "  ");
    assert_eq!(empty["result"]["k"], "");
    assert_eq!(missing["result"], json!({}));
    assert_eq!(other["result"]["k"], "other");
    assert_eq!(calls.load(Ordering::Relaxed), 6);
    assert_eq!(server.metrics().rpc_calls_total, 8);
    assert_eq!(server.metrics().rpc_errors_total, 2);

    server.enable_dialect_3();
    let before = server.metrics();
    for (method, id) in [("limited", 9_i64), ("limited.also", 10)] {
        let body = serde_json::to_vec(&json!({
            "jsonrpc": "3.0",
            "id": id,
            "method": method,
            "params": { "k": "fresh" },
        }))
        .unwrap();
        let ok = value_of(&server.handle_bytes(&body).await.unwrap());
        assert_eq!(ok["jsonrpc"], "3.0");
        assert_eq!(ok["result"]["k"], "fresh");
    }
    let denied_body = serde_json::to_vec(&json!({
        "jsonrpc": "3.0",
        "id": 11,
        "method": "limited",
        "params": { "k": "fresh" },
    }))
    .unwrap();
    let denied = value_of(&server.handle_bytes(&denied_body).await.unwrap());
    assert_eq!(denied["jsonrpc"], "3.0");
    assert_eq!(denied["error"]["code"], -32029);
    assert_eq!(denied["error"]["message"], "Rate limit exceeded");
    assert_eq!(denied["error"]["data"]["reason"], "rate_limited");
    assert_eq!(denied["error"]["title"], denied["error"]["message"]);
    assert_eq!(calls.load(Ordering::Relaxed), 8);
    assert_eq!(server.metrics().rpc_calls_total, before.rpc_calls_total + 3);
    assert_eq!(
        server.metrics().rpc_errors_total,
        before.rpc_errors_total + 1
    );
    assert_eq!(server.metrics().active_requests, 0);
}

#[tokio::test]
async fn limited_dialect_4_reports_32029() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = RpcServer::new();
    server
        .register_with_limit(
            "limited",
            Arc::new(RateLimiter::new(RateLimitConfig {
                per_minute: 10,
                burst: 2,
            })),
            key_of,
            move |params| {
                counter.fetch_add(1, Ordering::Relaxed);
                async move { Ok(params) }
            },
        )
        .unwrap();
    server.enable_dialect_4();
    let ctx = context("limit-v4");
    server.session_opened(&ctx);
    let negotiated = session_value(&server, &ctx, FULL_OFFER).await;
    assert_eq!(negotiated["result"]["dialect"], "4.0");
    let before = server.metrics();

    for id in [2_i64, 3] {
        let body =
            format!(r#"{{"jsonrpc":"4.0","method":"limited","params":{{"k":"same"}},"id":{id}}}"#);
        let response = session_value(&server, &ctx, body.as_bytes()).await;
        assert_eq!(response["jsonrpc"], "4.0");
        assert_eq!(response["result"]["k"], "same");
    }
    let denied = session_value(
        &server,
        &ctx,
        br#"{"jsonrpc":"4.0","method":"limited","params":{"k":"same"},"id":4}"#,
    )
    .await;
    assert_eq!(denied["jsonrpc"], "4.0");
    assert_eq!(denied["error"]["code"], -32029);
    assert_eq!(denied["error"]["message"], "Rate limit exceeded");
    assert_eq!(denied["error"]["data"]["reason"], "rate_limited");
    assert!(denied["error"].get("title").is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(server.metrics().rpc_calls_total, before.rpc_calls_total + 3);
    assert_eq!(
        server.metrics().rpc_errors_total,
        before.rpc_errors_total + 1
    );
    assert_eq!(server.metrics().active_requests, 0);
}

#[tokio::test]
async fn zero_rate_fields_do_not_limit() {
    for config in [
        RateLimitConfig {
            per_minute: 0,
            burst: 2,
        },
        RateLimitConfig {
            per_minute: 10,
            burst: 0,
        },
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let server = RpcServer::new();
        server
            .register_with_limit(
                "open",
                Arc::new(RateLimiter::new(config)),
                key_of,
                move |params| {
                    counter.fetch_add(1, Ordering::Relaxed);
                    async move { Ok(params) }
                },
            )
            .unwrap();
        for id in 1..=4 {
            let response = call_v2(&server, "open", json!({"k": "same"}), id).await;
            assert_eq!(response["result"]["k"], "same");
        }
        assert_eq!(calls.load(Ordering::Relaxed), 4);
        assert_eq!(server.metrics().rpc_calls_total, 4);
        assert_eq!(server.metrics().rpc_errors_total, 0);
        assert_eq!(server.metrics().active_requests, 0);
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(example = label_example())]
struct LabelParams {
    label: NonBlank,
}

fn label_example() -> Value {
    json!({"label": " a "})
}

#[derive(Debug, Deserialize, JsonSchema)]
struct BareCount {
    n: i32,
}

#[derive(Debug, Deserialize)]
struct PresentValue {
    value: NonNull,
}

#[derive(Debug, Deserialize)]
struct KeptNull {
    #[serde(default, deserialize_with = "keep_null")]
    value: Option<Value>,
}

#[test]
fn non_blank_keeps_surrounding_spaces_and_rejects_blank_text() {
    let empty = serde_json::from_str::<NonBlank>("\"\"").unwrap_err();
    let spaces = serde_json::from_str::<NonBlank>("\"   \"").unwrap_err();
    assert!(empty.to_string().contains("string must not be blank"));
    assert!(spaces.to_string().contains("string must not be blank"));

    let kept: NonBlank = serde_json::from_str("\" a \"").unwrap();
    assert_eq!(kept.as_str(), " a ");
    assert_eq!(&*kept, " a ");
    assert_eq!(String::from(kept), " a ");

    for params in [
        json!({"label": ""}),
        json!({"label": "   "}),
        json!({"label": 1}),
    ] {
        let error = parse_params::<LabelParams>(params).unwrap_err();
        assert_eq!(error.code, -32602);
        assert_eq!(error.message, "Invalid params");
        assert!(error.data.is_none());
    }
    let parsed = parse_params::<LabelParams>(json!({"label": " a "})).unwrap();
    assert_eq!(parsed.label.into_inner(), " a ");
}

#[test]
fn non_null_rejects_null_and_keeps_other_json() {
    let null = serde_json::from_value::<NonNull>(Value::Null).unwrap_err();
    assert!(null.to_string().contains("value must not be null"));

    let zero = serde_json::from_value::<NonNull>(json!(0)).unwrap();
    assert_eq!(zero.into_inner(), json!(0));
    for value in [json!("a"), json!(true), json!({"n": 1}), json!([1])] {
        let parsed = serde_json::from_value::<NonNull>(value.clone()).unwrap();
        assert_eq!(Value::from(parsed), value);
    }

    for params in [json!({}), json!({"value": null})] {
        let error = parse_params::<PresentValue>(params).unwrap_err();
        assert_eq!(error.code, -32602);
        assert_eq!(error.message, "Invalid params");
    }
    let parsed = parse_params::<PresentValue>(json!({"value": 0})).unwrap();
    assert_eq!(parsed.value.into_inner(), json!(0));
}

struct StreamStop(Arc<AtomicUsize>);

impl Drop for StreamStop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

async fn finish_stream(server: RpcServer, context: TransportContext, body: &'static str) {
    let (egress, _frames) = Egress::channel(4);
    let outcome = SessionProtocol::on_message(&server, body.as_bytes(), &egress, &context)
        .await
        .expect("session");
    assert!(outcome.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn closed_cancel_gate_holds_the_leader_before_cancel() {
    let _turn = super::cancel_gate::turn();
    let entered = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    server.enable_dialect_3();
    let entered_handler = Arc::clone(&entered);
    let stops_handler = Arc::clone(&stops);
    server
        .register_stream("logs", move |_params, sink| {
            let entered_handler = Arc::clone(&entered_handler);
            let stops_handler = Arc::clone(&stops_handler);
            async move {
                let _stop = StreamStop(stops_handler);
                let out = sink.accept().await.expect("accept");
                entered_handler.fetch_add(1, Ordering::SeqCst);
                out.cancellation().cancelled().await;
            }
        })
        .expect("register stream");
    let context = context("cancel-gate");
    server.session_opened(&context);
    let plain = session_response(
        &server,
        &context,
        br#"{"jsonrpc":"3.0","method":"logs","params":{},"id":9}"#,
    )
    .await;
    assert_eq!(plain["error"]["code"], -32005);
    assert_eq!(plain["error"]["data"]["reason"], "stream_unsupported");
    assert_eq!(entered.load(Ordering::SeqCst), 0);

    let stream = tokio::spawn(finish_stream(
        server.clone(),
        context.clone(),
        r#"{"jsonrpc":"3.0","method":"logs","params":{},"id":7,"options":{"stream":true}}"#,
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        while entered.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stream entered");

    let gate = super::cancel_gate::Closed::new();
    let leader_server = server.clone();
    let leader_context = context.clone();
    let leader = tokio::spawn(async move {
        session_response(
            &leader_server,
            &leader_context,
            br#"{"jsonrpc":"3.0","method":"request.cancel","params":{"id":7},"id":1,"options":{"idempotencyKey":"retry-1"}}"#,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while super::cancel_gate::held() < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("leader held");
    assert_eq!(
        stops.load(Ordering::SeqCst),
        0,
        "cancel ran before the waiter"
    );
    assert!(!leader.is_finished(), "leader finished before the waiter");

    let waiter_server = server.clone();
    let waiter_context = context.clone();
    let mut waiter = tokio::spawn(async move {
        session_response(
            &waiter_server,
            &waiter_context,
            br#"{"jsonrpc":"3.0","method":"request.cancel","params":{"id":7},"id":2,"options":{"idempotencyKey":"retry-1"}}"#,
        )
        .await
    });
    for _ in 0..64 {
        tokio::select! {
            biased;
            _ = &mut waiter => panic!("waiter finished while the gate is closed"),
            _ = tokio::task::yield_now() => {}
        }
    }
    assert_eq!(stops.load(Ordering::SeqCst), 0, "cancel ran before release");
    assert!(!leader.is_finished(), "leader finished before release");
    assert!(!waiter.is_finished(), "waiter finished before release");
    drop(gate);

    let first = leader.await.expect("leader");
    let second = waiter.await.expect("waiter");
    assert_eq!(first["result"], Value::Null);
    assert!(first.get("error").is_none());
    assert_eq!(second, first);
    stream.await.expect("stream");
    assert_eq!(stops.load(Ordering::SeqCst), 1);

    let stream = tokio::spawn(finish_stream(
        server.clone(),
        context.clone(),
        r#"{"jsonrpc":"3.0","method":"logs","params":{},"id":7,"options":{"stream":true}}"#,
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        while entered.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("replacement entered");
    let third = session_response(
        &server,
        &context,
        br#"{"jsonrpc":"3.0","method":"request.cancel","params":{"id":7},"id":1,"options":{"idempotencyKey":"retry-1"}}"#,
    )
    .await;
    assert_eq!(third, first);
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    assert_eq!(stops.load(Ordering::SeqCst), 1);
    server.session_closed(&context);
    tokio::time::timeout(Duration::from_secs(2), async {
        while stops.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("replacement cancelled by session close");
    stream.await.expect("replacement");
}

#[tokio::test(flavor = "current_thread")]
async fn closed_cancel_gate_releases_both_waiters() {
    let _turn = super::cancel_gate::turn();
    let entered = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    server.enable_dialect_3();
    let entered_handler = Arc::clone(&entered);
    let stops_handler = Arc::clone(&stops);
    server
        .register_stream("logs", move |_params, sink| {
            let entered_handler = Arc::clone(&entered_handler);
            let stops_handler = Arc::clone(&stops_handler);
            async move {
                let _stop = StreamStop(stops_handler);
                let out = sink.accept().await.expect("accept");
                entered_handler.fetch_add(1, Ordering::SeqCst);
                out.cancellation().cancelled().await;
            }
        })
        .expect("register stream");
    let context = context("cancel-gate-both");
    server.session_opened(&context);
    let stream = tokio::spawn(finish_stream(
        server.clone(),
        context.clone(),
        r#"{"jsonrpc":"3.0","method":"logs","params":{},"id":7,"options":{"stream":true}}"#,
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        while entered.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stream entered");

    let gate = super::cancel_gate::Closed::new();
    let keyed_server = server.clone();
    let keyed_context = context.clone();
    let mut keyed = tokio::spawn(async move {
        session_response(
            &keyed_server,
            &keyed_context,
            br#"{"jsonrpc":"3.0","method":"request.cancel","params":{"id":7},"id":1,"options":{"idempotencyKey":"gate-a"}}"#,
        )
        .await
    });
    let plain_server = server.clone();
    let plain_context = context.clone();
    let mut plain = tokio::spawn(async move {
        session_response(
            &plain_server,
            &plain_context,
            br#"{"jsonrpc":"3.0","method":"request.cancel","params":{"id":7},"id":2}"#,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while super::cancel_gate::held() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both held");
    assert_eq!(stops.load(Ordering::SeqCst), 0, "cancel ran before release");
    assert!(!keyed.is_finished(), "keyed cancel finished before release");
    assert!(
        !plain.is_finished(),
        "unkeyed cancel finished before release"
    );
    drop(gate);

    let keyed_done = tokio::time::timeout(Duration::from_secs(2), &mut keyed).await;
    let plain_done = tokio::time::timeout(Duration::from_secs(2), &mut plain).await;
    if keyed_done.is_err() || plain_done.is_err() {
        keyed.abort();
        plain.abort();
        panic!("request.cancel stayed on the gate");
    }
    let keyed = keyed_done.expect("keyed").expect("keyed join");
    let plain = plain_done.expect("plain").expect("plain join");
    assert_eq!(keyed["id"], 1);
    assert_eq!(keyed["result"], Value::Null);
    assert!(keyed.get("error").is_none());
    assert_eq!(plain["id"], 2);
    assert_eq!(plain["result"], Value::Null);
    assert!(plain.get("error").is_none());
    assert_eq!(super::cancel_gate::held(), 0);
    stream.await.expect("stream");
    assert_eq!(stops.load(Ordering::SeqCst), 1);
}

#[test]
fn keep_null_preserves_a_present_null() {
    let missing: KeptNull = serde_json::from_value(json!({})).unwrap();
    assert!(missing.value.is_none());
    let present: KeptNull = serde_json::from_value(json!({"value": null})).unwrap();
    assert_eq!(present.value, Some(Value::Null));
    let number: KeptNull = serde_json::from_value(json!({"value": 4})).unwrap();
    assert_eq!(number.value, Some(json!(4)));
}

#[tokio::test]
async fn document_params_fills_the_description_of_a_registered_method() {
    let server = RpcServer::new();
    server
        .register("label", |params| async move { Ok(params) })
        .unwrap();
    server
        .register("count", |params| async move { Ok(params) })
        .unwrap();
    let before_unknown = server.method_descriptions();
    let unknown = server.document_params::<BareCount>("missing").unwrap_err();
    assert_eq!(unknown, RegistrationError::UnknownMethod);
    assert_eq!(
        unknown.to_string(),
        "method or alias target is not registered"
    );
    assert_eq!(server.method_descriptions(), before_unknown);

    assert_eq!(parse_params::<BareCount>(json!({"n": 1})).unwrap().n, 1);
    server.document_params::<LabelParams>("label").unwrap();
    server.document_params::<BareCount>("count").unwrap();
    let descriptions = server.method_descriptions();
    let label = description_named(&descriptions, "label");
    assert_eq!(
        label["params_schema"]["properties"]["label"],
        json!({"type": "string", "pattern": "\\S"})
    );
    assert_eq!(label["params_schema"]["examples"][0], label_example());
    assert_eq!(label["example_request"]["jsonrpc"], "2.0");
    assert_eq!(label["example_request"]["id"], 1);
    assert_eq!(label["example_request"]["method"], "label");
    assert_eq!(label["example_request"]["params"], label_example());
    let count = description_named(&descriptions, "count");
    assert!(count.get("params_schema").is_some());
    assert!(count.get("example_request").is_some());
    assert_eq!(count["example_request"]["params"], Value::Null);
    assert_eq!(count["example_request"]["method"], "count");
    assert_eq!(count["example_request"]["jsonrpc"], "2.0");

    let described = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"rpc.list_methods","params":{"describe":true},"id":1}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(described["jsonrpc"], "2.0");
    assert_eq!(described["result"], json!(descriptions));

    server.alias("label", "label.also").unwrap();
    server.document_params::<BareCount>("label").unwrap();
    let replaced = server.method_descriptions();
    let label = description_named(&replaced, "label");
    assert_eq!(label["example_request"]["params"], Value::Null);
    let alias = description_named(&replaced, "label.also");
    assert_eq!(
        alias["params_schema"]["properties"]["label"],
        json!({"type": "string", "pattern": "\\S"})
    );
    assert_eq!(alias["example_request"]["method"], "label.also");
    assert_eq!(alias["example_request"]["jsonrpc"], "2.0");
    assert_eq!(alias["example_request"]["params"], label_example());
}

#[tokio::test]
async fn parse_params_error_counts_like_any_method_error() {
    let server = RpcServer::new();
    server
        .register("label", |params| async move {
            let parsed = parse_params::<LabelParams>(params)?;
            Ok(json!(parsed.label.as_str()))
        })
        .unwrap();
    let denied = call_v2(&server, "label", json!({"label": "   "}), 1).await;
    assert_eq!(denied["error"]["code"], -32602);
    assert_eq!(denied["error"]["message"], "Invalid params");
    assert_eq!(server.metrics().rpc_calls_total, 1);
    assert_eq!(server.metrics().rpc_errors_total, 1);
    assert_eq!(server.metrics().active_requests, 0);
    let accepted = call_v2(&server, "label", json!({"label": " a "}), 2).await;
    assert_eq!(accepted["result"], " a ");
    assert_eq!(server.metrics().rpc_calls_total, 2);
    assert_eq!(server.metrics().rpc_errors_total, 1);
}

#[test]
#[should_panic(expected = "server limits must be greater than zero")]
fn zero_max_connections_still_panics() {
    let _server = RpcServer::new_with_limits(ServerLimits {
        max_connections: 0,
        ..ServerLimits::default()
    });
}

const SAME_ID_1: &[u8] = br#"{"jsonrpc":"3.0","method":"charge","params":{"a":1},"id":1,"options":{"idempotencyKey":"retry-1"}}"#;
const SAME_ID_2: &[u8] = br#"{"jsonrpc":"3.0","method":"charge","params":{"a":1},"id":2,"options":{"idempotencyKey":"retry-1"}}"#;
const SAME_ID_4: &[u8] = br#"{"jsonrpc":"3.0","method":"charge","params":{"a":1},"id":4,"options":{"idempotencyKey":"retry-1"}}"#;
const OTHER_BODY: &[u8] = br#"{"jsonrpc":"3.0","method":"charge","params":{"a":2},"id":3,"options":{"idempotencyKey":"retry-1"}}"#;
const V2_WITH_OPTIONS: &[u8] = br#"{"jsonrpc":"2.0","method":"charge","params":{"a":1},"id":9,"options":{"idempotencyKey":"retry-1"}}"#;

fn bind_charge(server: &RpcServer, calls: Arc<AtomicUsize>) {
    server.enable_dialect_3();
    server
        .register("charge", move |_params| {
            let calls = Arc::clone(&calls);
            async move {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(json!({ "n": n }))
            }
        })
        .unwrap();
}

fn counting_charge(calls: Arc<AtomicUsize>) -> RpcServer {
    let server = RpcServer::new();
    bind_charge(&server, calls);
    server
}

fn http_context(transport: &str, id: &str) -> TransportContext {
    TransportContext {
        transport: transport.to_owned(),
        connection_id: id.to_owned(),
    }
}

async fn unary_body(server: &RpcServer, context: &TransportContext, body: &[u8]) -> Vec<u8> {
    server
        .handle_message_with_context(body, context)
        .await
        .expect("unary response")
        .to_vec()
}

fn gating_charge(calls: Arc<AtomicUsize>, gate: tokio::sync::watch::Receiver<bool>) -> RpcServer {
    let server = RpcServer::new();
    server.enable_dialect_3();
    server
        .register("charge", move |_params| {
            let calls = Arc::clone(&calls);
            let mut gate = gate.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                while !*gate.borrow() {
                    if gate.changed().await.is_err() {
                        break;
                    }
                }
                Ok(json!("leader"))
            }
        })
        .unwrap();
    server
}

async fn entered(calls: &AtomicUsize) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("handler entered");
}

async fn still_parked(task: &mut tokio::task::JoinHandle<Value>) {
    for _ in 0..64 {
        tokio::select! {
            biased;
            _ = &mut *task => panic!("waiter finished while the leader is inside the handler"),
            _ = tokio::task::yield_now() => {}
        }
    }
}

#[tokio::test]
async fn two_sessions_share_one_execution() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = counting_charge(Arc::clone(&calls));
    let first_ctx = context("conn-a");
    let second_ctx = context("conn-b");
    server.session_opened(&first_ctx);
    server.session_opened(&second_ctx);
    let first = session_response(&server, &first_ctx, SAME_ID_1).await;
    let second = session_response(&server, &second_ctx, SAME_ID_2).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(second, first);
    assert_eq!(first["id"], 1);
}

#[tokio::test]
async fn other_connection_other_body_is_conflict() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = counting_charge(Arc::clone(&calls));
    let first_ctx = context("conn-a");
    let second_ctx = context("conn-b");
    server.session_opened(&first_ctx);
    server.session_opened(&second_ctx);
    let _first = session_response(&server, &first_ctx, SAME_ID_1).await;
    let conflict = session_response(&server, &second_ctx, OTHER_BODY).await;
    assert_eq!(conflict["error"]["code"], -32602);
    assert_eq!(conflict["error"]["data"]["reason"], "idempotency_conflict");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn session_closed_keeps_the_stored_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = counting_charge(Arc::clone(&calls));
    let first_ctx = context("conn-a");
    server.session_opened(&first_ctx);
    let first = session_response(&server, &first_ctx, SAME_ID_1).await;
    server.session_closed(&first_ctx);
    let next_ctx = context("conn-c");
    server.session_opened(&next_ctx);
    let again = session_response(&server, &next_ctx, SAME_ID_2).await;
    assert_eq!(again, first);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn handle_bytes_does_not_share_the_cache() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = counting_charge(Arc::clone(&calls));
    let first = value_of(&server.handle_bytes(SAME_ID_1).await.unwrap());
    let second = value_of(&server.handle_bytes(SAME_ID_2).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(first["result"]["n"], 1);
    assert_eq!(second["result"]["n"], 2);
}

#[tokio::test]
async fn unary_http_repeat_returns_the_stored_bytes() {
    for transport in ["http1", "http3"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let server = counting_charge(Arc::clone(&calls));
        let ctx = http_context(transport, "conn-a");
        server.session_opened(&ctx);
        let first = unary_body(&server, &ctx, SAME_ID_1).await;
        let second = unary_body(&server, &ctx, SAME_ID_2).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{transport}");
        assert_eq!(second, first, "{transport}");
        assert_eq!(value_of(&first)["id"], 1, "{transport}");
    }
}

#[tokio::test]
async fn unary_http_two_connections_share_one_execution() {
    for transport in ["http1", "http3"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let server = counting_charge(Arc::clone(&calls));
        let first_ctx = http_context(transport, "conn-a");
        let second_ctx = http_context(transport, "conn-b");
        server.session_opened(&first_ctx);
        server.session_opened(&second_ctx);
        let first = unary_body(&server, &first_ctx, SAME_ID_1).await;
        let second = unary_body(&server, &second_ctx, SAME_ID_2).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{transport}");
        assert_eq!(second, first, "{transport}");
        assert_eq!(value_of(&first)["id"], 1, "{transport}");
    }
}

#[tokio::test]
async fn unary_http_other_params_is_conflict() {
    for transport in ["http1", "http3"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let server = counting_charge(Arc::clone(&calls));
        let ctx = http_context(transport, "conn-a");
        server.session_opened(&ctx);
        let _first = unary_body(&server, &ctx, SAME_ID_1).await;
        let conflict = value_of(&unary_body(&server, &ctx, OTHER_BODY).await);
        assert_eq!(conflict["error"]["code"], -32602, "{transport}");
        assert_eq!(
            conflict["error"]["data"]["reason"],
            "idempotency_conflict",
            "{transport}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{transport}");
    }
}

#[tokio::test]
async fn unary_http_without_session_runs_the_handler_twice() {
    for transport in ["http1", "http3"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let server = counting_charge(Arc::clone(&calls));
        let ctx = http_context(transport, "conn-a");
        let first = value_of(&unary_body(&server, &ctx, SAME_ID_1).await);
        let second = value_of(&unary_body(&server, &ctx, SAME_ID_2).await);
        assert_eq!(calls.load(Ordering::SeqCst), 2, "{transport}");
        assert_eq!(first["result"]["n"], 1, "{transport}");
        assert_eq!(second["result"]["n"], 2, "{transport}");
        server.session_opened(&ctx);
        let opened = value_of(&unary_body(&server, &ctx, SAME_ID_4).await);
        assert_eq!(calls.load(Ordering::SeqCst), 3, "{transport}");
        assert_eq!(opened["result"]["n"], 3, "{transport}");
        assert_eq!(opened["id"], 4, "{transport}");
    }
}

#[tokio::test]
async fn unary_coap_open_session_does_not_use_the_cache() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = counting_charge(Arc::clone(&calls));
    let ctx = http_context("coap", "conn-a");
    server.session_opened(&ctx);
    let first = value_of(&unary_body(&server, &ctx, SAME_ID_1).await);
    let second = value_of(&unary_body(&server, &ctx, SAME_ID_2).await);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(first["result"]["n"], 1);
    assert_eq!(second["result"]["n"], 2);
}

#[tokio::test]
async fn unary_http_v2_options_is_not_stored() {
    for transport in ["http1", "http3"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let server = counting_charge(Arc::clone(&calls));
        let ctx = http_context(transport, "conn-a");
        server.session_opened(&ctx);
        let rejected = value_of(&unary_body(&server, &ctx, V2_WITH_OPTIONS).await);
        assert_eq!(rejected["error"]["code"], -32600, "{transport}");
        assert!(rejected.get("result").is_none(), "{transport}");
        assert_eq!(calls.load(Ordering::SeqCst), 0, "{transport}");
        let fresh = value_of(&unary_body(&server, &ctx, SAME_ID_1).await);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{transport}");
        assert_eq!(fresh["result"]["n"], 1, "{transport}");
        assert_eq!(fresh["id"], 1, "{transport}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn waiter_does_not_run_the_handler() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let server = gating_charge(Arc::clone(&calls), gate_rx);
    let first_ctx = context("conn-a");
    let second_ctx = context("conn-b");
    server.session_opened(&first_ctx);
    server.session_opened(&second_ctx);
    let leader_server = server.clone();
    let leader_ctx = first_ctx.clone();
    let leader =
        tokio::spawn(async move { session_response(&leader_server, &leader_ctx, SAME_ID_1).await });
    entered(&calls).await;
    let waiter_server = server.clone();
    let waiter_ctx = second_ctx.clone();
    let mut waiter =
        tokio::spawn(async move { session_response(&waiter_server, &waiter_ctx, SAME_ID_2).await });
    still_parked(&mut waiter).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    gate_tx.send(true).expect("release");
    let first = leader.await.expect("leader");
    let second = waiter.await.expect("waiter");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(second, first);
}

#[tokio::test(flavor = "current_thread")]
async fn finish_after_session_closed_wakes_the_waiter() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let server = gating_charge(Arc::clone(&calls), gate_rx);
    let leader_ctx = context("conn-a");
    let waiter_ctx = context("conn-b");
    server.session_opened(&leader_ctx);
    server.session_opened(&waiter_ctx);
    let leader_server = server.clone();
    let leader_call = leader_ctx.clone();
    let leader =
        tokio::spawn(
            async move { session_response(&leader_server, &leader_call, SAME_ID_1).await },
        );
    entered(&calls).await;
    let waiter_server = server.clone();
    let waiter_call = waiter_ctx.clone();
    let mut waiter =
        tokio::spawn(
            async move { session_response(&waiter_server, &waiter_call, SAME_ID_2).await },
        );
    still_parked(&mut waiter).await;
    server.session_closed(&leader_ctx);
    still_parked(&mut waiter).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    gate_tx.send(true).expect("release");
    let first = leader.await.expect("leader");
    let second = waiter.await.expect("waiter");
    assert_eq!(second, first);
    assert_eq!(first["result"], "leader");
    let next_ctx = context("conn-c");
    server.session_opened(&next_ctx);
    let again = session_response(&server, &next_ctx, SAME_ID_4).await;
    assert_eq!(again, first);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_leader_wakes_lost_and_the_next_call_runs() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let server = gating_charge(Arc::clone(&calls), gate_rx);
    let leader_ctx = context("conn-a");
    let waiter_ctx = context("conn-b");
    server.session_opened(&leader_ctx);
    server.session_opened(&waiter_ctx);
    let leader_server = server.clone();
    let leader_call = leader_ctx.clone();
    let leader =
        tokio::spawn(
            async move { session_response(&leader_server, &leader_call, SAME_ID_1).await },
        );
    entered(&calls).await;
    let waiter_server = server.clone();
    let waiter_call = waiter_ctx.clone();
    let mut waiter =
        tokio::spawn(
            async move { session_response(&waiter_server, &waiter_call, SAME_ID_2).await },
        );
    still_parked(&mut waiter).await;
    leader.abort();
    let woken = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("waiter")
        .expect("join");
    assert_eq!(woken["error"]["code"], -32030);
    assert_eq!(woken["error"]["data"]["reason"], "connection_failure");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    gate_tx.send(true).expect("release");
    let again = session_response(&server, &waiter_ctx, SAME_ID_4).await;
    assert_eq!(again["result"], "leader");
    assert_eq!(again["id"], 4);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "json-rpc-idempotency-{}-{nanos}-{n}",
            std::process::id()
        ));
        let scratch = Self(dir);
        fs::create_dir_all(&scratch.0).expect("scratch dir");
        scratch
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn new_does_not_create_an_idempotency_file() {
    let scratch = Scratch::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    bind_charge(&server, Arc::clone(&calls));
    let ctx = context("conn-mem");
    server.session_opened(&ctx);
    let response = session_bytes(&server, &ctx, SAME_ID_1).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(value_of(&response)["result"]["n"], 1);
    assert!(fs::read_dir(&scratch.0).unwrap().next().is_none());
}

#[tokio::test]
async fn default_server_does_not_share_a_file() {
    let calls = Arc::new(AtomicUsize::new(0));
    let first = RpcServer::new();
    let second = RpcServer::new();
    bind_charge(&first, Arc::clone(&calls));
    bind_charge(&second, Arc::clone(&calls));
    let first_ctx = context("conn-a");
    let second_ctx = context("conn-b");
    first.session_opened(&first_ctx);
    second.session_opened(&second_ctx);
    let left = session_response(&first, &first_ctx, SAME_ID_1).await;
    let right = session_response(&second, &second_ctx, SAME_ID_1).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(left["result"]["n"], 1);
    assert_eq!(right["result"]["n"], 2);
}

#[tokio::test]
async fn second_server_replays_from_the_file() {
    let scratch = Scratch::new();
    let path = scratch.join("cache.json");
    let calls = Arc::new(AtomicUsize::new(0));
    let first = RpcServer::with_idempotency_file(&path).expect("first server");
    assert!(!path.exists());
    bind_charge(&first, Arc::clone(&calls));
    let ctx = context("file-conn-marker");
    first.session_opened(&ctx);
    let stored = session_bytes(&first, &ctx, SAME_ID_1).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(path.is_file());
    drop(first);

    let text = fs::read_to_string(&path).expect("idempotency file");
    assert!(!text.contains("connection_id"));
    assert!(!text.contains("file-conn-marker"));

    let replay_calls = Arc::new(AtomicUsize::new(0));
    let second = RpcServer::with_idempotency_file(&path).expect("second server");
    bind_charge(&second, Arc::clone(&replay_calls));
    let next = context("conn-next");
    second.session_opened(&next);
    let replay = session_bytes(&second, &next, SAME_ID_2).await;
    assert_eq!(replay, stored);
    assert_eq!(value_of(&replay)["id"], 1);
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
    let conflict = session_response(&second, &next, OTHER_BODY).await;
    assert_eq!(conflict["error"]["code"], -32602);
    assert_eq!(conflict["error"]["data"]["reason"], "idempotency_conflict");
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn corrupt_idempotency_file_is_rejected() {
    let scratch = Scratch::new();
    let path = scratch.join("cache.json");
    let bytes = b"{not-json secret-body retry-1";
    fs::write(&path, bytes).expect("write");
    let Err(error) = RpcServer::with_idempotency_file(&path) else {
        panic!("corrupt file returned a server");
    };
    let text = error.to_string();
    assert_eq!(text, "idempotency file is corrupt");
    assert!(!text.contains("secret-body"));
    assert!(!text.contains("retry-1"));
    assert_eq!(fs::read(&path).expect("still there"), bytes);
}

#[test]
fn handler_waits_while_the_idempotency_lock_is_held() {
    let scratch = Scratch::new();
    let path = scratch.join("cache.json");
    let seed = br#"{"version":1,"entries":[]}"#;
    fs::write(&path, seed).expect("seed");
    let calls = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::with_idempotency_file(&path).expect("server");
    bind_charge(&server, Arc::clone(&calls));
    let ctx = context("conn-lock");
    server.session_opened(&ctx);
    let hold = super::idempotency::hold_idempotency_lock(&path).expect("lock");
    let (tx, rx) = std::sync::mpsc::channel();
    let worker_server = server.clone();
    let worker_ctx = ctx.clone();
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let bytes = runtime.block_on(session_bytes(&worker_server, &worker_ctx, SAME_ID_1));
        tx.send(bytes).expect("send");
    });
    let watch = std::time::Instant::now();
    while watch.elapsed() < Duration::from_millis(200) {
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(fs::read(&path).expect("target"), seed);
        assert!(
            rx.try_recv().is_err(),
            "handler finished while the lock was held"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(hold);
    let bytes = rx.recv_timeout(Duration::from_secs(2)).expect("stored");
    worker.join().expect("worker");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let written = fs::read(&path).expect("written");
    assert_ne!(written, seed);
    let text = String::from_utf8(written).expect("utf8");
    assert!(text.contains("retry-1"));
    assert!(!text.contains("InFlight"));
    assert!(!text.contains("conn-lock"));
    assert!(!text.contains("connection_id"));
    assert_eq!(value_of(&bytes)["result"]["n"], 1);
}

#[tokio::test]
async fn full_map_and_expired_key_do_not_run_the_handler() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let server = gating_charge(Arc::clone(&calls), gate_rx);
    let ctx = context("conn-full");
    server.session_opened(&ctx);
    let mut tasks = Vec::with_capacity(1024);
    for index in 0..1024 {
        let server = server.clone();
        let ctx = ctx.clone();
        let body = format!(
            r#"{{"jsonrpc":"3.0","method":"charge","params":{{"a":1}},"id":{index},"options":{{"idempotencyKey":"k{index}"}}}}"#
        );
        tasks.push(tokio::spawn(async move {
            session_bytes(&server, &ctx, body.as_bytes()).await
        }));
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while calls.load(Ordering::SeqCst) < 1024 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("1024 handlers entered");
    let overflow = value_of(
        &session_bytes(
            &server,
            &ctx,
            br#"{"jsonrpc":"3.0","method":"charge","params":{"a":1},"id":2000,"options":{"idempotencyKey":"overflow"}}"#,
        )
        .await,
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1024);
    assert_eq!(overflow["error"]["code"], -32603);
    assert_eq!(overflow["error"]["data"]["reason"], "idempotency_full");
    assert_eq!(overflow["id"], 2000);
    gate_tx.send(true).expect("release");
    for task in tasks {
        task.await.expect("join");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1024);
    let stored_full = value_of(
        &session_bytes(
            &server,
            &ctx,
            br#"{"jsonrpc":"3.0","method":"charge","params":{"a":1},"id":2001,"options":{"idempotencyKey":"after-full"}}"#,
        )
        .await,
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1024);
    assert_eq!(stored_full["error"]["code"], -32100);
    assert_eq!(stored_full["error"]["data"]["reason"], "storage");
    assert_eq!(stored_full["id"], 2001);
    assert!(stored_full.get("result").is_none());

    let scratch = Scratch::new();
    let path = scratch.join("cache.json");
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis();
    let now_ms = u64::try_from(now_ms).expect("millis");
    let fresh_body = r#"{"jsonrpc":"3.0","id":8,"result":{"kept":true}}"#;
    let expired_body = r#"{"jsonrpc":"3.0","id":7,"result":{"n":9}}"#;
    let document = json!({
        "version": 1,
        "entries": [
            {
                "key": "retry-old",
                "method": "charge",
                "params": r#"{"a":1}"#,
                "stored_ms": now_ms.saturating_sub(60_000),
                "body": expired_body,
            },
            {
                "key": "retry-fresh",
                "method": "charge",
                "params": r#"{"a":1}"#,
                "stored_ms": now_ms.saturating_sub(1_000),
                "body": fresh_body,
            }
        ]
    });
    fs::write(&path, serde_json::to_vec(&document).expect("document")).expect("write");
    let seeded = fs::read(&path).expect("seeded");
    let file_calls = Arc::new(AtomicUsize::new(0));
    let file_server = RpcServer::with_idempotency_file(&path).expect("server");
    bind_charge(&file_server, Arc::clone(&file_calls));
    let file_ctx = context("conn-age");
    file_server.session_opened(&file_ctx);
    let fresh = br#"{"jsonrpc":"3.0","method":"charge","params":{"a":1},"id":2,"options":{"idempotencyKey":"retry-fresh"}}"#;
    let old = br#"{"jsonrpc":"3.0","method":"charge","params":{"a":1},"id":1,"options":{"idempotencyKey":"retry-old"}}"#;
    let replay = session_bytes(&file_server, &file_ctx, fresh).await;
    assert_eq!(file_calls.load(Ordering::SeqCst), 0);
    assert_eq!(replay, fresh_body.as_bytes());
    let refused = session_bytes(&file_server, &file_ctx, old).await;
    assert_eq!(file_calls.load(Ordering::SeqCst), 0);
    let refused_json = value_of(&refused);
    assert_eq!(refused_json["error"]["code"], -32100);
    assert_eq!(refused_json["error"]["data"]["reason"], "storage");
    assert_eq!(refused_json["id"], 1);
    assert_ne!(refused, expired_body.as_bytes());
    assert_eq!(fs::read(&path).expect("unchanged"), seeded);

    let second_calls = Arc::new(AtomicUsize::new(0));
    let second = RpcServer::with_idempotency_file(&path).expect("second reader");
    bind_charge(&second, Arc::clone(&second_calls));
    let second_ctx = context("conn-age-2");
    second.session_opened(&second_ctx);
    let second_fresh = session_bytes(&second, &second_ctx, fresh).await;
    assert_eq!(second_calls.load(Ordering::SeqCst), 0);
    assert_eq!(second_fresh, fresh_body.as_bytes());
    let second_old = value_of(&session_bytes(&second, &second_ctx, old).await);
    assert_eq!(second_calls.load(Ordering::SeqCst), 0);
    assert_eq!(second_old["error"]["code"], -32100);
    assert_eq!(second_old["error"]["data"]["reason"], "storage");
    assert_eq!(second_old["id"], 1);
    assert_eq!(fs::read(&path).expect("still seeded"), seeded);
}
