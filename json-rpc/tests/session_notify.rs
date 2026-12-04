//! Server notifications on a live TCP association.
//!
//! A document without `id` reaches the session observer. An open call with a
//! different `id` still completes on its own reply. The 33rd document, while
//! the first 32 have not been taken, is refused. Those 32 stay in order.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use json_rpc::server::NotifyRefusal;
use json_rpc::{RpcClient, RpcServer};
use json_rpc_tcp::{TcpClientTransport, serve};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};

#[tokio::test]
async fn tcp_notification_leaves_an_open_request_on_its_own_id() {
    let entered = Arc::new(AtomicBool::new(false));
    let entered_notify = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_flag = Arc::clone(&entered);
    let entered_ping = Arc::clone(&entered_notify);
    let release_wait = Arc::clone(&release);
    let server = RpcServer::builder()
        .register("echo", move |params| {
            let entered_flag = Arc::clone(&entered_flag);
            let entered_ping = Arc::clone(&entered_ping);
            let release_wait = Arc::clone(&release_wait);
            async move {
                entered_flag.store(true, Ordering::SeqCst);
                entered_ping.notify_waiters();
                release_wait.notified().await;
                Ok(params)
            }
        })
        .expect("echo")
        .build();
    let server = Arc::new(server);
    let document = br#"{"jsonrpc":"2.0","method":"note","params":{"k":"v"}}"#;
    assert_eq!(
        server.try_notify("missing", document).unwrap_err(),
        NotifyRefusal::Unbound
    );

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

    let request = rpc.request_value("echo", Some(json!(["one"])));
    tokio::pin!(request);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if entered.load(Ordering::SeqCst) {
                return;
            }
            tokio::select! {
                _ = entered_notify.notified() => {}
                result = &mut request => panic!("request finished before the notification: {result:?}"),
            }
        }
    })
    .await
    .expect("handler entered");

    let id = server
        .session_ids()
        .into_iter()
        .next()
        .expect("tcp session");
    server.try_notify(&id, document).expect("queued");
    let observed = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("observer")
        .expect("document");
    let value: Value = serde_json::from_slice(&observed).unwrap();
    assert!(value.get("id").is_none());
    assert_eq!(value["method"], "note");
    assert_eq!(value["params"], json!({"k": "v"}));

    release.notify_one();
    let echoed = tokio::time::timeout(Duration::from_secs(2), request)
        .await
        .expect("request")
        .expect("echo");
    assert_eq!(echoed, json!(["one"]));
    running.shutdown().await;
    assert_eq!(
        server.try_notify(&id, document).unwrap_err(),
        NotifyRefusal::Unbound
    );
}

#[tokio::test(flavor = "current_thread")]
async fn thirty_third_unread_document_is_refused_and_the_first_thirty_two_stay_ordered() {
    let server = Arc::new(RpcServer::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = serve(listener, Arc::clone(&server)).unwrap();
    let transport = TcpClientTransport::connect(address).await.unwrap();
    let rpc = RpcClient::new(transport);
    let (tx, mut rx) = mpsc::channel(64);
    rpc.set_session_observer(move |bytes| {
        let tx = tx.clone();
        async move {
            let _ = tx.send(bytes).await;
        }
    });
    let id = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(id) = server.session_ids().into_iter().next() {
                return id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("session");

    let mut refused = None;
    for n in 0..33 {
        let document = format!(r#"{{"jsonrpc":"2.0","method":"tick","params":{{"n":{n}}}}}"#);
        match server.try_notify(&id, document.as_bytes()) {
            Ok(()) => assert!(n < 32, "document {n} was accepted past the buffer"),
            Err(error) => {
                assert_eq!(n, 32);
                refused = Some(error);
            }
        }
    }
    assert_eq!(refused, Some(NotifyRefusal::Full));

    for n in 0..32 {
        let observed = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("delivery")
            .expect("document");
        let value: Value = serde_json::from_slice(&observed).unwrap();
        assert!(value.get("id").is_none());
        assert_eq!(value["method"], "tick");
        assert_eq!(value["params"]["n"], n);
    }
    let extra = tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
    assert!(extra.is_err());
    running.shutdown().await;
}
