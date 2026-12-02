//! Normative vectors from `docs/JSON-RPC-3.md` and `docs/JSON-RPC-4.md`.

use json_rpc_core::dialect::{
    AckMode, Dialect, DialectSet, Message, StreamOption, decode_message, encode_message,
};
use json_rpc_core::{
    RATE_LIMIT_ERROR_CODE, RpcError, RpcFailure, RpcId, RpcRequest, RpcSuccess, STORAGE_ERROR_CODE,
    VERSION, WireKind, storage_error,
};
use serde_json::json;

fn allow(dialects: &[Dialect]) -> DialectSet {
    let mut set = DialectSet::v2_only();
    for dialect in dialects {
        set.insert(*dialect);
    }
    set
}

fn decode<'a>(bytes: &'a [u8], dialects: &[Dialect]) -> Message<'a> {
    decode_message(bytes, allow(dialects)).unwrap_or_else(|error| panic!("{error:?}"))
}

#[test]
fn profile_3_request_success_and_error() {
    let request = decode(
        br#"{"jsonrpc":"3.0","method":"add","params":[1,2],"id":1}"#,
        &[Dialect::V3],
    );
    let Message::Request(request) = request else {
        panic!("request");
    };
    assert_eq!(request.method.as_deref(), Some("add"));
    assert_eq!(request.params.unwrap().as_str(), "[1,2]");
    assert_eq!(request.id, Some(RpcId::number(1)));

    let success = decode(br#"{"jsonrpc":"3.0","result":3,"id":1}"#, &[Dialect::V3]);
    let Message::Success(success) = success else {
        panic!("success");
    };
    assert_eq!(success.result.as_str(), "3");
    assert_eq!(success.id, RpcId::number(1));

    let failure = decode(
        br#"{"jsonrpc":"3.0","id":1,"error":{"code":-32601,"title":"Method not found","message":"Method not found"}}"#,
        &[Dialect::V3],
    );
    let Message::Failure(failure) = failure else {
        panic!("failure");
    };
    assert_eq!(failure.code, -32601);
    assert_eq!(failure.title.as_deref(), Some("Method not found"));
    assert_eq!(failure.message, "Method not found");
}

#[test]
fn profile_3_ack_stream_cancel_and_abort() {
    let ack = decode(br#"{"jsonrpc":"3.0","ack":{},"id":1}"#, &[Dialect::V3]);
    let Message::Ack(ack) = ack else {
        panic!("ack")
    };
    assert_eq!(ack.body.as_str(), "{}");

    let progress = decode(
        br#"{"jsonrpc":"3.0","ack":{"progress":10,"total":20},"id":1}"#,
        &[Dialect::V3],
    );
    let Message::Ack(progress) = progress else {
        panic!("progress");
    };
    assert_eq!(progress.body.as_str(), r#"{"progress":10,"total":20}"#);
    assert!(progress.job_id.is_none());
    assert!(progress.url.is_none());

    let paired = decode(
        br#"{"jsonrpc":"4.0","ack":{"jobId":"job-1","url":"http://127.0.0.1:9/ack"},"id":1}"#,
        &[Dialect::V4],
    );
    let Message::Ack(paired) = paired else {
        panic!("paired ack");
    };
    assert_eq!(paired.id, RpcId::number(1));
    assert_eq!(paired.job_id.as_deref(), Some("job-1"));
    assert_eq!(paired.url.as_deref(), Some("http://127.0.0.1:9/ack"));

    let half = decode_message(
        br#"{"jsonrpc":"3.0","ack":{"url":"http://127.0.0.1:9/ack"},"id":1}"#,
        allow(&[Dialect::V3]),
    )
    .unwrap_err();
    assert_eq!(half.code, -32602);
    assert_eq!(half.data.unwrap()["reason"], "invalid_option");

    let opened = decode(
        br#"{"jsonrpc":"3.0","method":"listen.logs","params":{},"id":2,"options":{"stream":true}}"#,
        &[Dialect::V3],
    );
    let Message::Request(opened) = opened else {
        panic!("stream request");
    };
    assert_eq!(opened.options().stream(), &StreamOption::On);

    let chunk = decode(
        br#"{"jsonrpc":"3.0","stream":{"id":2,"data":"Log entry 1"}}"#,
        &[Dialect::V3],
    );
    let Message::StreamChunk(chunk) = chunk else {
        panic!("chunk");
    };
    assert_eq!(chunk.id, RpcId::number(2));
    assert!(chunk.seq.is_none());
    assert_eq!(chunk.data.as_str(), r#""Log entry 1""#);

    let end = decode(
        br#"{"jsonrpc":"3.0","stream":{"id":2},"result":"End of logs"}"#,
        &[Dialect::V3],
    );
    let Message::StreamEnd(end) = end else {
        panic!("end")
    };
    assert_eq!(end.result.unwrap().as_str(), r#""End of logs""#);
    assert!(end.error.is_none());

    let failed = decode(
        br#"{"jsonrpc":"3.0","stream":{"id":2},"error":{"code":-32800,"title":"Client cancelled","message":"Request cancelled by client."}}"#,
        &[Dialect::V3],
    );
    let Message::StreamEnd(failed) = failed else {
        panic!("failed stream");
    };
    let error = failed.error.unwrap();
    assert_eq!(error.code, -32800);
    assert_eq!(error.title.as_deref(), Some("Client cancelled"));

    let cancel = decode(
        br#"{"jsonrpc":"3.0","method":"request.cancel","params":{"id":2}}"#,
        &[Dialect::V3],
    );
    let Message::Notification(cancel) = cancel else {
        panic!("cancel");
    };
    assert_eq!(cancel.method, "request.cancel");
    assert_eq!(cancel.params.unwrap().as_str(), r#"{"id":2}"#);

    let abort = decode(
        br#"{"jsonrpc":"4.0","options":{"stream":2,"abort":true}}"#,
        &[Dialect::V4],
    );
    let Message::Request(abort) = abort else {
        panic!("abort")
    };
    assert!(abort.method.is_none());
    assert_eq!(
        abort.options().stream(),
        &StreamOption::Abort(RpcId::number(2))
    );
}

#[test]
fn profile_4_negotiate_and_sequenced_stream() {
    let negotiate = decode(
        br#"{"jsonrpc":"2.0","id":1,"method":"rpc.negotiate","params":{"dialects":["2.0","3.0","4.0"],"features":["stream","ack","progress","bidirectional","idempotency","abort","events"]}}"#,
        &[],
    );
    let Message::Request(negotiate) = negotiate else {
        panic!("negotiate");
    };
    assert_eq!(negotiate.dialect, Dialect::V2);
    assert_eq!(negotiate.method.as_deref(), Some("rpc.negotiate"));
    assert_eq!(
        negotiate.params.unwrap().as_str(),
        r#"{"dialects":["2.0","3.0","4.0"],"features":["stream","ack","progress","bidirectional","idempotency","abort","events"]}"#
    );

    let chosen = decode(
        br#"{"jsonrpc":"2.0","id":1,"result":{"dialect":"4.0","features":["stream","ack","abort"],"maxMessageBytes":16777216}}"#,
        &[],
    );
    let Message::Success(chosen) = chosen else {
        panic!("chosen");
    };
    assert_eq!(
        chosen.result.as_str(),
        r#"{"dialect":"4.0","features":["stream","ack","abort"],"maxMessageBytes":16777216}"#
    );

    let frame = decode(
        br#"{"jsonrpc":"4.0","stream":{"id":2,"seq":0,"data":"Log entry 1"}}"#,
        &[Dialect::V4],
    );
    let Message::StreamChunk(frame) = frame else {
        panic!("seq 0");
    };
    assert_eq!(frame.seq.unwrap().as_u64(), Some(0));

    let terminal = decode(
        br#"{"jsonrpc":"4.0","stream":{"id":2,"seq":2},"result":"End of logs"}"#,
        &[Dialect::V4],
    );
    let Message::StreamEnd(terminal) = terminal else {
        panic!("seq 2");
    };
    assert_eq!(terminal.seq.unwrap().as_u64(), Some(2));
}

#[test]
fn any_seq_is_accepted() {
    for bytes in [
        br#"{"jsonrpc":"4.0","stream":{"id":2,"seq":0,"data":"a"}}"#.as_slice(),
        br#"{"jsonrpc":"4.0","stream":{"id":2,"seq":5,"data":"gap"}}"#,
        br#"{"jsonrpc":"4.0","stream":{"id":2,"seq":5,"data":"dup"}}"#,
        br#"{"jsonrpc":"4.0","stream":{"id":2,"seq":1},"result":"end"}"#,
        br#"{"jsonrpc":"4.0","stream":{"id":2,"seq":9,"data":"after"}}"#,
    ] {
        assert!(decode_message(bytes, allow(&[Dialect::V4])).is_ok());
    }
}

#[test]
fn fractional_id_is_not_narrowed() {
    let message = decode(
        br#"{"jsonrpc":"2.0","method":"add","params":[1],"id":1.5}"#,
        &[],
    );
    let Message::Request(request) = message else {
        panic!("request");
    };
    let Some(RpcId::Number(number)) = request.id else {
        panic!("number");
    };
    assert_eq!(number.as_u64(), None);
    assert_eq!(number.as_f64(), Some(1.5));
}

#[test]
fn fractional_id_is_not_narrowed_on_3_and_4() {
    for (bytes, dialect) in [
        (
            br#"{"jsonrpc":"3.0","method":"add","params":[1],"id":1.5}"#.as_slice(),
            Dialect::V3,
        ),
        (
            br#"{"jsonrpc":"4.0","method":"add","params":[1],"id":1.5}"#.as_slice(),
            Dialect::V4,
        ),
    ] {
        let message = decode(bytes, &[dialect]);
        let Message::Request(request) = message else {
            panic!("request");
        };
        let Some(RpcId::Number(number)) = request.id else {
            panic!("number");
        };
        assert_eq!(number.as_u64(), None);
        assert_eq!(number.as_f64(), Some(1.5));
    }
}

#[test]
fn rejects_two_terminal_fields_stream_batch_unknown_option_and_dialect() {
    let both = br#"{"jsonrpc":"3.0","id":1,"result":1,"error":{"code":-32603,"message":"no"}}"#;
    let error = decode_message(both, allow(&[Dialect::V3])).unwrap_err();
    assert_eq!(error.code, -32600);

    let ack_and_result = br#"{"jsonrpc":"3.0","id":1,"result":1,"ack":{}}"#;
    assert_eq!(
        decode_message(ack_and_result, allow(&[Dialect::V3]))
            .unwrap_err()
            .code,
        -32600
    );

    let batch = br#"[{"jsonrpc":"3.0","method":"add","id":1},{"jsonrpc":"3.0","method":"listen.logs","id":2,"options":{"stream":true}}]"#;
    let error = decode_message(batch, allow(&[Dialect::V3])).unwrap_err();
    assert_eq!(error.code, -32600);
    assert_eq!(error.data.unwrap()["reason"], "stream_in_batch");

    let unknown = br#"{"jsonrpc":"4.0","method":"add","id":1,"options":{"extra":true}}"#;
    let error = decode_message(unknown, allow(&[Dialect::V4])).unwrap_err();
    assert_eq!(error.code, -32602);
    assert_eq!(error.data.unwrap()["reason"], "unknown_option");

    let denied = br#"{"jsonrpc":"3.0","method":"add","id":1}"#;
    assert_eq!(
        decode_message(denied, DialectSet::v2_only())
            .unwrap_err()
            .code,
        -32600
    );
    let unknown_version = br#"{"jsonrpc":"9.9","method":"add","id":1}"#;
    assert_eq!(
        decode_message(unknown_version, allow(&[Dialect::V3, Dialect::V4]))
            .unwrap_err()
            .code,
        -32600
    );
}

#[test]
fn invalid_option_key_is_rejected() {
    let bytes =
        br#"{"jsonrpc":"4.0","method":"add","id":1,"options":{"idempotencyKey":"bad key"}}"#;
    let error = decode_message(bytes, allow(&[Dialect::V4])).unwrap_err();
    assert_eq!(error.code, -32602);
    assert_eq!(error.data.unwrap()["reason"], "invalid_option");
}

#[test]
fn v2_encoding_matches_legacy_structs() {
    let allowed = DialectSet::v2_only();
    let request = RpcRequest::call("add", Some(json!([1, 2])), RpcId::number(1));
    let notification = RpcRequest::notification("ping", None);
    let success = RpcSuccess {
        jsonrpc: VERSION.to_owned(),
        result: json!(3),
        id: RpcId::number(1),
    };
    let failure = RpcFailure {
        jsonrpc: VERSION.to_owned(),
        error: RpcError::method_not_found(),
        id: RpcId::number(7),
    };
    for value in [
        serde_json::to_vec(&request).unwrap(),
        serde_json::to_vec(&notification).unwrap(),
        serde_json::to_vec(&success).unwrap(),
        serde_json::to_vec(&failure).unwrap(),
    ] {
        let encoded = encode_message(&decode_message(&value, allowed).unwrap()).unwrap();
        assert_eq!(encoded, value);
    }

    let batch_legacy = serde_json::to_vec(&vec![request.clone(), notification.clone()]).unwrap();
    let first =
        encode_message(&decode_message(&serde_json::to_vec(&request).unwrap(), allowed).unwrap())
            .unwrap();
    let second = encode_message(
        &decode_message(&serde_json::to_vec(&notification).unwrap(), allowed).unwrap(),
    )
    .unwrap();
    let mut batch = Vec::from(&b"["[..]);
    batch.extend(first);
    batch.push(b',');
    batch.extend(second);
    batch.push(b']');
    assert_eq!(batch, batch_legacy);
}

#[test]
fn v3_failure_writes_title_and_v2_does_not() {
    let failure = decode(
        br#"{"jsonrpc":"3.0","id":1,"error":{"code":-32601,"title":"Method not found","message":"Method not found"}}"#,
        &[Dialect::V3],
    );
    let encoded = encode_message(&failure).unwrap();
    let text = String::from_utf8(encoded).unwrap();
    assert!(text.contains("\"title\":\"Method not found\""));

    let v2 = RpcFailure {
        jsonrpc: VERSION.to_owned(),
        error: RpcError::method_not_found(),
        id: RpcId::number(1),
    };
    let encoded = encode_message(
        &decode_message(&serde_json::to_vec(&v2).unwrap(), DialectSet::v2_only()).unwrap(),
    )
    .unwrap();
    assert!(!String::from_utf8(encoded).unwrap().contains("title"));
}

#[test]
fn for_dialect_storage_codes_and_legacy_storage_error() {
    assert_eq!(
        RpcError::for_dialect(Dialect::V2, WireKind::Storage).code,
        -32000
    );
    assert_eq!(
        RpcError::for_dialect(Dialect::V4, WireKind::Storage).code,
        -32100
    );
    let error = storage_error("Internal storage error");
    assert_eq!(error.code, STORAGE_ERROR_CODE);
    assert_eq!(
        serde_json::to_vec(&error).unwrap(),
        br#"{"code":-32000,"message":"Internal storage error"}"#
    );
    assert_eq!(
        RpcError::for_dialect(Dialect::V2, WireKind::RateLimited).code,
        RATE_LIMIT_ERROR_CODE
    );
}

#[test]
fn progress_ack_mode_parses() {
    let message = decode(
        br#"{"jsonrpc":"4.0","method":"listen.logs","id":2,"options":{"stream":true,"ack":"progress"}}"#,
        &[Dialect::V4],
    );
    let Message::Request(request) = message else {
        panic!("request");
    };
    assert_eq!(request.options().ack(), AckMode::Progress);
    assert_eq!(request.options().stream(), &StreamOption::On);
}
