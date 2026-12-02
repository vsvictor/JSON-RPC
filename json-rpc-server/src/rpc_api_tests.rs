use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use serde::Deserialize;
use serde_json::{Value, json};

use json_rpc_server::{
    AckSink, Egress, JsonRpcProtocol, PluginError, PluginHandle, RateLimitConfig, RateLimiter,
    RpcError, RpcServer, ServerPlugin, SessionProtocol, StreamSink, TransportContext, rpc_api,
};

#[derive(Deserialize)]
struct AddParams {
    left: i64,
    right: i64,
}

#[derive(Deserialize)]
struct FlagParams {
    value: i64,
}

struct AddPlugin;

impl ServerPlugin for AddPlugin {
    const NAME: &'static str = "demo";

    async fn install(self, server: &RpcServer) -> Result<PluginHandle, PluginError> {
        Arc::new(self).register_methods(server)?;
        Ok(PluginHandle::new())
    }
}

#[rpc_api]
impl AddPlugin {
    #[rpc(name = "demo.add")]
    async fn add(&self, params: AddParams) -> Result<i64, RpcError> {
        Ok(params.left + params.right)
    }

    fn hidden(&self) -> i64 {
        7
    }
}

struct AckPlugin;

#[rpc_api]
impl AckPlugin {
    #[rpc(name = "demo.note", ack)]
    async fn note(&self, params: AddParams, sink: AckSink) -> Result<i64, RpcError> {
        let error = sink.send(None).await.unwrap_err();
        assert_eq!(error.code, -32005);
        assert_eq!(error.data.unwrap()["reason"], "ack_unsupported");
        Ok(params.left + params.right)
    }
}

struct StreamPlugin {
    calls: Arc<AtomicUsize>,
}

#[rpc_api]
impl StreamPlugin {
    #[rpc(name = "demo.flag", stream)]
    async fn flag(&self, params: FlagParams, sink: StreamSink) {
        let _parsed = params.value;
        self.calls.fetch_add(1, Ordering::SeqCst);
        let out = sink.accept().await.unwrap();
        out.finish(json!(true)).await.unwrap();
    }
}

struct PartialPlugin;

#[rpc_api]
impl PartialPlugin {
    #[rpc(name = "demo.add")]
    async fn add(&self, params: AddParams) -> Result<i64, RpcError> {
        Ok(params.left + params.right)
    }

    #[rpc(name = "demo.next")]
    async fn next(&self, params: AddParams) -> Result<i64, RpcError> {
        Ok(params.left + params.right)
    }
}

fn value_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

#[tokio::test]
async fn unary_add_returns_the_sum_and_rejects_empty_params() {
    assert_ne!(AddPlugin::NAME, "demo.add");
    assert_eq!(AddPlugin.hidden(), 7);
    let server = RpcServer::new();
    AddPlugin.install(&server).await.unwrap();
    assert!(
        !server
            .method_names()
            .iter()
            .any(|name| name == "hidden" || name == "add")
    );

    let response = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"demo.add","params":{"left":2,"right":3},"id":1}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(response["result"], json!(5));

    let invalid = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"demo.add","params":{},"id":2}"#)
            .await
            .unwrap(),
    );
    assert_eq!(invalid["error"]["code"], -32602);
    assert_eq!(invalid["error"]["message"], "Invalid params");
}

#[tokio::test]
async fn ack_method_sends_on_the_unary_path_and_still_returns_ok() {
    let server = RpcServer::new();
    Arc::new(AckPlugin).register_methods(&server).unwrap();
    let response = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"demo.note","params":{"left":2,"right":3},"id":4}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(response["result"], json!(5));
    assert!(response.get("ack").is_none());
}

#[tokio::test]
async fn stream_method_finishes_true_and_bad_params_skip_the_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    server.enable_dialect_3();
    Arc::new(StreamPlugin {
        calls: Arc::clone(&calls),
    })
    .register_methods(&server)
    .unwrap();
    let context = TransportContext {
        transport: "test".to_owned(),
        connection_id: "stream-macro".to_owned(),
    };
    server.session_opened(&context);

    let (egress, mut frames) = Egress::channel(4);
    let outcome = SessionProtocol::on_message(
        &server,
        br#"{"jsonrpc":"3.0","method":"demo.flag","params":{"value":1},"id":1,"options":{"stream":true}}"#,
        &egress,
        &context,
    )
    .await
    .expect("session");
    assert!(outcome.is_none());
    assert!(frames_include(&mut frames, |value| value.get("result")
        == Some(&json!(true))));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let (egress, mut frames) = Egress::channel(4);
    let outcome = SessionProtocol::on_message(
        &server,
        br#"{"jsonrpc":"3.0","method":"demo.flag","params":{},"id":2,"options":{"stream":true}}"#,
        &egress,
        &context,
    )
    .await
    .expect("session");
    assert!(outcome.is_none());
    assert!(frames_include(&mut frames, |value| {
        value.get("error").and_then(|error| error.get("code")) == Some(&json!(-32602))
    }));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

fn frames_include(
    frames: &mut tokio::sync::mpsc::Receiver<bytes::Bytes>,
    mut predicate: impl FnMut(&Value) -> bool,
) -> bool {
    let mut found = false;
    while let Ok(frame) = frames.try_recv() {
        let value = value_of(&frame);
        if predicate(&value) {
            found = true;
        }
    }
    found
}

#[test]
fn register_methods_stops_after_a_duplicate_and_keeps_the_recorded_name() {
    let server = RpcServer::new();
    server
        .register("demo.add", |_params| async { Ok(json!(0)) })
        .unwrap();
    let error = Arc::new(PartialPlugin)
        .register_methods(&server)
        .unwrap_err();
    assert!(error.to_string().contains("already registered"));
    assert!(!server.method_names().iter().any(|name| name == "demo.next"));
    assert!(server.method_names().iter().any(|name| name == "demo.add"));
}

struct AliasPlugin {
    calls: Arc<AtomicUsize>,
}

#[rpc_api]
impl AliasPlugin {
    #[rpc(name = "demo.add", alias = "demo.sum")]
    async fn add(&self, params: AddParams) -> Result<i64, RpcError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(params.left + params.right)
    }
}

struct AckAliasPlugin;

#[rpc_api]
impl AckAliasPlugin {
    #[rpc(name = "demo.note", ack, alias = "demo.note.also")]
    async fn note(&self, params: FlagParams, _sink: AckSink) -> Result<i64, RpcError> {
        Ok(params.value)
    }
}

struct StreamAliasPlugin {
    calls: Arc<AtomicUsize>,
}

#[rpc_api]
impl StreamAliasPlugin {
    #[rpc(name = "demo.flag", stream, alias = "demo.flag.also")]
    async fn flag(&self, params: FlagParams, sink: StreamSink) {
        let _parsed = params.value;
        self.calls.fetch_add(1, Ordering::SeqCst);
        let out = sink.accept().await.unwrap();
        out.finish(json!(true)).await.unwrap();
    }
}

#[derive(Deserialize)]
struct PhoneParams {
    phone: Option<String>,
}

struct LimitPlugin {
    calls: Arc<AtomicUsize>,
}

#[rpc_api]
impl LimitPlugin {
    #[rpc(name = "demo.call", alias = "demo.ring", limit = "phone")]
    async fn call(&self, params: PhoneParams) -> Result<Option<String>, RpcError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(params.phone)
    }
}

#[rpc_api]
mod camel {
    #[params(method = "demo.left", result = i64)]
    pub struct LeftParams {
        pub left_value: i64,
    }
}

struct CamelPlugin;

impl camel::Api for CamelPlugin {
    async fn demo_left(&self, params: camel::LeftParams) -> Result<i64, RpcError> {
        Ok(params.left_value)
    }
}

#[rpc_api]
mod snake {
    #[params(method = "demo.snake", result = i64)]
    #[serde(rename_all = "snake_case")]
    pub struct SnakeParams {
        pub left_value: i64,
    }
}

struct SnakePlugin;

impl snake::Api for SnakePlugin {
    async fn demo_snake(&self, params: snake::SnakeParams) -> Result<i64, RpcError> {
        Ok(params.left_value)
    }
}

#[rpc_api(alias_prefix = "ext.")]
mod prefixed {
    #[params(method = "demo.add", result = i64)]
    pub struct AddParams {
        pub left: i64,
        pub right: i64,
    }
}

struct PrefixPlugin {
    calls: Arc<AtomicUsize>,
}

impl prefixed::Api for PrefixPlugin {
    async fn demo_add(&self, params: prefixed::AddParams) -> Result<i64, RpcError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(params.left + params.right)
    }
}

#[tokio::test]
async fn alias_calls_the_same_unary_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    Arc::new(AliasPlugin {
        calls: Arc::clone(&calls),
    })
    .register_methods(&server)
    .unwrap();
    for (method, id) in [("demo.add", 1), ("demo.sum", 2)] {
        let body = format!(
            r#"{{"jsonrpc":"2.0","method":"{method}","params":{{"left":2,"right":3}},"id":{id}}}"#
        );
        let response = value_of(&server.handle_bytes(body.as_bytes()).await.unwrap());
        assert_eq!(response["result"], json!(5));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn ack_alias_calls_the_same_body() {
    let server = RpcServer::new();
    Arc::new(AckAliasPlugin).register_methods(&server).unwrap();
    for (method, id) in [("demo.note", 1), ("demo.note.also", 2)] {
        let body =
            format!(r#"{{"jsonrpc":"2.0","method":"{method}","params":{{"value":9}},"id":{id}}}"#);
        let response = value_of(&server.handle_bytes(body.as_bytes()).await.unwrap());
        assert_eq!(response["result"], json!(9));
    }
}

#[tokio::test]
async fn stream_alias_calls_the_same_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    server.enable_dialect_3();
    Arc::new(StreamAliasPlugin {
        calls: Arc::clone(&calls),
    })
    .register_methods(&server)
    .unwrap();
    let context = TransportContext {
        transport: "test".to_owned(),
        connection_id: "stream-alias".to_owned(),
    };
    server.session_opened(&context);
    for (method, id) in [("demo.flag", 1), ("demo.flag.also", 2)] {
        let body = format!(
            r#"{{"jsonrpc":"3.0","method":"{method}","params":{{"value":1}},"id":{id},"options":{{"stream":true}}}}"#
        );
        let (egress, mut frames) = Egress::channel(4);
        let outcome = SessionProtocol::on_message(&server, body.as_bytes(), &egress, &context)
            .await
            .expect("session");
        assert!(outcome.is_none());
        assert!(frames_include(&mut frames, |value| value.get("result")
            == Some(&json!(true))));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn limit_shares_one_bucket_and_a_missing_field_runs_the_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    let limiter = Arc::new(RateLimiter::new(RateLimitConfig {
        per_minute: 10,
        burst: 1,
    }));
    Arc::new(LimitPlugin {
        calls: Arc::clone(&calls),
    })
    .register_methods_limited(&server, &limiter)
    .unwrap();

    let first = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"demo.call","params":{"phone":"555"},"id":1}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(first["result"], json!("555"));

    let denied = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"demo.ring","params":{"phone":"555"},"id":2}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(denied["error"]["code"], -32004);
    assert_eq!(denied["error"]["message"], "Rate limit exceeded");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let missing = value_of(
        &server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"demo.call","params":{},"id":3}"#)
            .await
            .unwrap(),
    );
    assert_eq!(missing["result"], json!(null));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn module_field_accepts_camel_case_and_rejects_the_snake_key() {
    use camel::Api as _;
    let server = RpcServer::new();
    Arc::new(CamelPlugin).register_methods(&server).unwrap();
    let response = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"demo.left","params":{"leftValue":4},"id":1}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(response["result"], json!(4));

    let invalid = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"demo.left","params":{"left_value":4},"id":2}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(invalid["error"]["code"], -32602);
}

#[tokio::test]
async fn module_keeps_an_author_rename_all() {
    use snake::Api as _;
    let server = RpcServer::new();
    Arc::new(SnakePlugin).register_methods(&server).unwrap();
    let response = value_of(
        &server
            .handle_bytes(
                br#"{"jsonrpc":"2.0","method":"demo.snake","params":{"left_value":4},"id":1}"#,
            )
            .await
            .unwrap(),
    );
    assert_eq!(response["result"], json!(4));
}

#[tokio::test]
async fn alias_prefix_registers_a_second_name_on_the_same_body() {
    use prefixed::Api as _;
    let calls = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    Arc::new(PrefixPlugin {
        calls: Arc::clone(&calls),
    })
    .register_methods(&server)
    .unwrap();
    for (method, id) in [("demo.add", 1), ("ext.demo.add", 2)] {
        let body = format!(
            r#"{{"jsonrpc":"2.0","method":"{method}","params":{{"left":2,"right":3}},"id":{id}}}"#
        );
        let response = value_of(&server.handle_bytes(body.as_bytes()).await.unwrap());
        assert_eq!(response["result"], json!(5));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
