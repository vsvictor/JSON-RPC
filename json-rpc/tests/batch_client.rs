//! Client batch on one TCP connection.
//!
//! The server finishes the second call first. The client returns results in
//! request order. The session observer does not see the response array. A
//! unary call with another id keeps its own response.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use json_rpc::{
    BatchElement, Dialect, DialectPreference, DialectSet, FeatureSet, IdempotencyKey, Options,
    RpcClient, RpcClientConfig, RpcServer,
};
use json_rpc_tcp::{TcpClientTransport, serve};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};

fn element(method: &str) -> BatchElement {
    BatchElement {
        method: method.to_owned(),
        params: None,
        options: None,
        notification: false,
    }
}

fn offer_v3() -> DialectPreference {
    let mut dialects = DialectSet::v2_only();
    dialects.insert(Dialect::V3);
    DialectPreference::Offer {
        dialects,
        features: FeatureSet::default(),
    }
}

#[tokio::test]
async fn tcp_batch_returns_request_order_and_keeps_the_unary_call() {
    let fast_done = Arc::new(AtomicBool::new(false));
    let fast_notify = Arc::new(Notify::new());
    let slow_release = Arc::new(AtomicBool::new(false));
    let slow_notify = Arc::new(Notify::new());
    let hold_release = Arc::new(AtomicBool::new(false));
    let hold_notify = Arc::new(Notify::new());
    let hold_entered = Arc::new(AtomicBool::new(false));
    let hold_entered_notify = Arc::new(Notify::new());

    let fast_flag = Arc::clone(&fast_done);
    let fast_ping = Arc::clone(&fast_notify);
    let slow_flag = Arc::clone(&slow_release);
    let slow_ping = Arc::clone(&slow_notify);
    let hold_flag = Arc::clone(&hold_release);
    let hold_ping = Arc::clone(&hold_notify);
    let entered_flag = Arc::clone(&hold_entered);
    let entered_ping = Arc::clone(&hold_entered_notify);

    let server = RpcServer::builder()
        .register("slow", move |_params| {
            let slow_flag = Arc::clone(&slow_flag);
            let slow_ping = Arc::clone(&slow_ping);
            async move {
                loop {
                    if slow_flag.load(Ordering::SeqCst) {
                        break;
                    }
                    slow_ping.notified().await;
                }
                Ok(json!("slow"))
            }
        })
        .expect("slow")
        .register("fast", move |_params| {
            let fast_flag = Arc::clone(&fast_flag);
            let fast_ping = Arc::clone(&fast_ping);
            async move {
                fast_flag.store(true, Ordering::SeqCst);
                fast_ping.notify_waiters();
                Ok(json!("fast"))
            }
        })
        .expect("fast")
        .register("hold", move |params| {
            let hold_flag = Arc::clone(&hold_flag);
            let hold_ping = Arc::clone(&hold_ping);
            let entered_flag = Arc::clone(&entered_flag);
            let entered_ping = Arc::clone(&entered_ping);
            async move {
                entered_flag.store(true, Ordering::SeqCst);
                entered_ping.notify_waiters();
                loop {
                    if hold_flag.load(Ordering::SeqCst) {
                        break;
                    }
                    hold_ping.notified().await;
                }
                Ok(params)
            }
        })
        .expect("hold")
        .build();
    let server = Arc::new(server);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = serve(listener, Arc::clone(&server)).unwrap();
    let transport = TcpClientTransport::connect(address).await.unwrap();
    let rpc = RpcClient::new(transport);
    let (tx, mut rx) = mpsc::channel(4);
    rpc.set_session_observer(move |bytes| {
        let tx = tx.clone();
        async move {
            let _ = tx.send(bytes).await;
        }
    });

    let hold = rpc.request_value("hold", Some(json!(["stay"])));
    tokio::pin!(hold);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let entered = hold_entered_notify.notified();
            if hold_entered.load(Ordering::SeqCst) {
                return;
            }
            tokio::select! {
                result = &mut hold => panic!("unary finished before the batch: {result:?}"),
                _ = entered => {}
            }
        }
    })
    .await
    .expect("hold entered");

    let elements = [element("slow"), element("fast")];
    let batch = rpc.batch(&elements);
    tokio::pin!(batch);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let finished = fast_notify.notified();
            if fast_done.load(Ordering::SeqCst) {
                return;
            }
            tokio::select! {
                result = &mut batch => panic!("batch finished before fast was released: {result:?}"),
                _ = finished => {}
            }
        }
    })
    .await
    .expect("fast finished first");

    tokio::select! {
        result = &mut hold => panic!("unary finished with the batch: {result:?}"),
        _ = tokio::task::yield_now() => {}
    };

    slow_release.store(true, Ordering::SeqCst);
    slow_notify.notify_waiters();
    let values = tokio::time::timeout(Duration::from_secs(2), batch)
        .await
        .expect("batch")
        .expect("batch result");
    assert_eq!(values[0]["result"], "slow");
    assert_eq!(values[1]["result"], "fast");
    assert!(values[0]["id"].as_u64().unwrap() < values[1]["id"].as_u64().unwrap());
    assert!(rx.try_recv().is_err());

    hold_release.store(true, Ordering::SeqCst);
    hold_notify.notify_waiters();
    let held = tokio::time::timeout(Duration::from_secs(2), hold)
        .await
        .expect("hold")
        .expect("hold result");
    assert_eq!(held, json!(["stay"]));
    assert!(rx.try_recv().is_err());
    running.shutdown().await;
}

#[tokio::test]
async fn tcp_batch_idempotency_reuses_the_result_and_a_different_body_conflicts() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = RpcServer::new();
    server.enable_dialect_3();
    let recorded = Arc::clone(&calls);
    server
        .register("charge", move |params| {
            let recorded = Arc::clone(&recorded);
            async move {
                recorded.fetch_add(1, Ordering::SeqCst);
                Ok(params)
            }
        })
        .expect("charge");
    let server = Arc::new(server);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = serve(listener, Arc::clone(&server)).unwrap();
    let transport = TcpClientTransport::connect(address).await.unwrap();
    let rpc = RpcClient::new_with_config(
        transport,
        RpcClientConfig {
            dialect: offer_v3(),
            ..RpcClientConfig::default()
        },
    )
    .unwrap();
    let options = Options::with_idempotency_key(IdempotencyKey::try_from("retry-1").unwrap());
    let same = BatchElement {
        method: "charge".to_owned(),
        params: Some(json!({"n": 1})),
        options: Some(options.clone()),
        notification: false,
    };
    let other = BatchElement {
        method: "charge".to_owned(),
        params: Some(json!({"n": 2})),
        options: Some(options),
        notification: false,
    };
    let first = rpc.batch(&[same.clone()]).await.expect("first");
    let second = rpc.batch(&[same]).await.expect("replay");
    assert_eq!(first[0]["result"], json!({"n": 1}));
    assert_eq!(second[0]["result"], first[0]["result"]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let conflict = rpc.batch(&[other]).await.expect("conflict");
    assert_eq!(conflict[0]["error"]["code"], -32602);
    assert_eq!(conflict[0]["error"]["data"]["reason"], "idempotency_conflict");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    running.shutdown().await;
}

#[tokio::test]
async fn a_2_0_element_with_options_is_invalid_request_on_the_server() {
    let server = RpcServer::new();
    let body = br#"[{"jsonrpc":"2.0","method":"echo","id":1,"options":{"idempotencyKey":"k"}}]"#;
    let response = server.handle_bytes(body).await.expect("response");
    let value: Value = serde_json::from_slice(&response).unwrap();
    assert_eq!(value[0]["error"]["code"], -32600);
}
