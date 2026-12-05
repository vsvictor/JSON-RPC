//! The dialect broker test names the same images as the phase I compose file.
//!
//! This witness reads that source. It does not start Docker.

use std::path::PathBuf;

#[test]
fn dialect_broker_images_are_the_pinned_tags() {
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/dialects_on_brokers.rs");
    let text = std::fs::read_to_string(&source).expect("dialect broker test is missing");
    assert!(
        text.contains("\"eclipse-mosquitto:2.1.4-alpine\""),
        "mosquitto image argument is not the pinned tag"
    );
    assert!(
        text.contains("\"rabbitmq:3.13.7\""),
        "rabbitmq image argument is not the pinned tag"
    );
    assert!(
        !text.contains("\"eclipse-mosquitto:2\""),
        "floating mosquitto tag is still a quoted argument"
    );
    assert!(
        !text.contains("\"rabbitmq:3\""),
        "floating rabbitmq tag is still a quoted argument"
    );
    assert!(text.contains("RABBITMQ_DEFAULT_USER=rpc"));
    assert!(text.contains("RABBITMQ_DEFAULT_PASS=rpc"));
    assert!(text.contains("json-rpc/requests"));
    assert!(text.contains("json-rpc.requests"));
}
