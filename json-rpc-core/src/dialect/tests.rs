use super::*;

#[test]
fn dialect_and_feature_names_roundtrip() {
    for (dialect, text) in [
        (Dialect::V2, "2.0"),
        (Dialect::V3, "3.0"),
        (Dialect::V4, "4.0"),
    ] {
        assert_eq!(dialect.as_str(), text);
        assert_eq!(Dialect::from_wire(text), Some(dialect));
        assert_eq!(
            serde_json::to_string(&dialect).unwrap(),
            format!("\"{text}\"")
        );
    }
    assert_eq!(Dialect::from_wire("1.0"), None);
    for feature in [
        Feature::Stream,
        Feature::Ack,
        Feature::Progress,
        Feature::Bidirectional,
        Feature::Idempotency,
        Feature::Abort,
        Feature::Events,
    ] {
        assert_eq!(Feature::from_wire(feature.as_str()), Some(feature));
    }
    assert_eq!(Feature::from_wire("encrypt"), None);
}

#[test]
fn dialect_set_starts_at_v2_and_inserts() {
    let mut allowed = DialectSet::v2_only();
    assert!(allowed.contains(Dialect::V2));
    assert!(!allowed.contains(Dialect::V3));
    allowed.insert(Dialect::V3);
    assert!(allowed.contains(Dialect::V3));
    assert!(!DialectSet::empty().contains(Dialect::V2));
    let only_v4 = DialectSet::only(Dialect::V4);
    assert!(only_v4.contains(Dialect::V4));
    assert!(!only_v4.contains(Dialect::V2));
    assert!(!only_v4.contains(Dialect::V3));
    let mut features = FeatureSet::default();
    features.insert(Feature::Ack);
    assert!(features.contains(Feature::Ack));
    assert!(!features.contains(Feature::Events));
    let _offer = DialectPreference::Offer {
        dialects: allowed,
        features,
    };
}

#[test]
fn idempotency_key_and_trace_id_reject_bad_alphabet() {
    assert!(IdempotencyKey::try_from("a").is_ok());
    assert!(IdempotencyKey::try_from("~".repeat(128).as_str()).is_ok());
    assert!(IdempotencyKey::try_from("").is_err());
    assert!(IdempotencyKey::try_from("a".repeat(129).as_str()).is_err());
    assert!(IdempotencyKey::try_from("has space").is_err());
    assert!(TraceId::try_from("Az9_-").is_ok());
    assert!(TraceId::try_from("a".repeat(64).as_str()).is_ok());
    assert!(TraceId::try_from("").is_err());
    assert!(TraceId::try_from("a".repeat(65).as_str()).is_err());
    assert!(TraceId::try_from("has space").is_err());
    let error = IdempotencyKey::try_from("").unwrap_err();
    assert_eq!(error.code, -32602);
    assert_eq!(
        error.data.unwrap()["reason"].as_str(),
        Some("invalid_option")
    );
}

#[test]
fn params_borrow_the_input_and_into_owned_detaches() {
    let bytes = br#"{"jsonrpc":"2.0","method":"add","params":[1,2],"id":1}"#;
    let message = decode_message(bytes, DialectSet::v2_only()).unwrap();
    let Message::Request(request) = message else {
        panic!("request");
    };
    let params = request.params.unwrap().as_str();
    let start = bytes.as_ptr() as usize;
    let end = start + bytes.len();
    let ptr = params.as_ptr() as usize;
    assert!(ptr >= start && ptr + params.len() <= end);

    let owned = {
        let buffer = br#"{"jsonrpc":"2.0","method":"ping","id":1}"#.to_vec();
        decode_message(&buffer, DialectSet::v2_only())
            .unwrap()
            .into_owned()
    };
    let Message::Request(request) = owned else {
        panic!("owned request");
    };
    assert_eq!(request.method.as_deref(), Some("ping"));
}

#[test]
fn for_dialect_keeps_v2_storage_and_remaps_v4() {
    let v2 = RpcError::for_dialect(Dialect::V2, WireKind::Storage);
    let v4 = RpcError::for_dialect(Dialect::V4, WireKind::Storage);
    assert_eq!(v2.code, crate::STORAGE_ERROR_CODE);
    assert!(v2.data.is_none());
    assert_eq!(v4.code, -32100);
    assert_eq!(v4.data.unwrap()["reason"], "storage");
    assert_eq!(
        RpcError::for_dialect(Dialect::V2, WireKind::RateLimited).code,
        crate::RATE_LIMIT_ERROR_CODE
    );
    assert_eq!(
        RpcError::for_dialect(Dialect::V3, WireKind::RateLimited).code,
        -32029
    );
    assert_eq!(
        RpcError::for_dialect(Dialect::V2, WireKind::Forbidden).code,
        -32000
    );
    assert_eq!(
        RpcError::for_dialect(Dialect::V4, WireKind::NotFound).code,
        -32004
    );
    assert_eq!(
        RpcError::for_dialect(Dialect::V3, WireKind::Disconnected).code,
        -32030
    );
}

#[test]
fn null_id_is_a_request_and_null_params_stay_present() {
    let message = decode_message(
        br#"{"jsonrpc":"2.0","method":"echo","id":null}"#,
        DialectSet::v2_only(),
    )
    .unwrap();
    let Message::Request(request) = message else {
        panic!("null id is a call");
    };
    assert_eq!(request.id, Some(crate::RpcId::Null));

    let message = decode_message(
        br#"{"jsonrpc":"2.0","method":"echo","params":null,"id":1}"#,
        DialectSet::v2_only(),
    )
    .unwrap();
    let Message::Request(request) = message else {
        panic!("request");
    };
    assert_eq!(request.params.unwrap().as_str(), "null");
}

#[test]
fn null_result_is_success_with_raw_null() {
    let message = decode_message(
        br#"{"jsonrpc":"2.0","result":null,"id":1}"#,
        DialectSet::v2_only(),
    )
    .unwrap();
    let Message::Success(success) = message else {
        panic!("null result is a success");
    };
    assert_eq!(success.result.as_str(), "null");
    assert_eq!(success.id, crate::RpcId::number(1));

    let error = decode_message(
        br#"{"jsonrpc":"2.0","method":"echo","result":null,"id":1}"#,
        DialectSet::v2_only(),
    )
    .unwrap_err();
    assert_eq!(error.code, -32600);
}
