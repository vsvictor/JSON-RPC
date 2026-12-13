//! Association admission and the listener shutdown deadline.
//!
//! One `RpcServer` budget covers every listener. A second association is
//! closed without `session_opened`. A later datagram of an open peer does not
//! take another slot. An unknown SRT stream id never calls the accept hook.
//! Off Linux and Android, DCCP returns before that hook.

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use json_rpc::{JsonRpcProtocol, RpcClient, RpcServer, ServerLimits};
use json_rpc_datagram::{DCCP_UNAVAILABLE, UdpClientTransport, serve_dccp_with, serve_udp};
use json_rpc_tcp::serve;
use json_rpc_transport::{AcceptHook, AssociationLease};
use serde_json::json;
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
};

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

fn limited(max_connections: usize) -> RpcServer {
    let server = RpcServer::new_with_limits(ServerLimits {
        max_connections,
        ..ServerLimits::default()
    });
    server
        .register("echo", |params| async move { Ok(params) })
        .unwrap();
    server
}

async fn wait_sessions(server: &RpcServer, count: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if server.session_ids().len() == count {
            return;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("sessions {:?} wanted {count}", server.session_ids());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn one_connection_refuses_the_second_and_admits_the_next() {
    let server = Arc::new(limited(1));
    let listener = TcpListener::bind(loopback()).await.unwrap();
    let running = serve(listener, Arc::clone(&server)).unwrap();
    let address = running.local_addr();

    let first = TcpStream::connect(address).await.unwrap();
    wait_sessions(&server, 1).await;
    let open = server.session_ids();

    let mut second = TcpStream::connect(address).await.unwrap();
    let mut buf = [0u8; 16];
    match tokio::time::timeout(Duration::from_secs(2), second.read(&mut buf)).await {
        Ok(Ok(0)) | Ok(Err(_)) => {}
        Ok(Ok(n)) => panic!("refused connection delivered {n} bytes"),
        Err(_) => panic!("refused connection stayed open"),
    }
    assert_eq!(server.session_ids(), open);

    drop(first);
    wait_sessions(&server, 0).await;

    let third = TcpStream::connect(address).await.unwrap();
    wait_sessions(&server, 1).await;
    assert_eq!(server.session_ids().len(), 1);
    drop(third);
    running.shutdown().await;
}

#[tokio::test]
async fn shutdown_aborts_a_task_that_ignores_the_token() {
    let server = Arc::new(limited(1));
    let listener = TcpListener::bind(loopback()).await.unwrap();
    let running = serve(listener, Arc::clone(&server)).unwrap();
    let permit = server.try_admit().expect("slot");
    running.spawn_unpolled(permit);
    assert!(server.try_admit().is_none());

    let deadline = Duration::from_millis(200);
    let started = std::time::Instant::now();
    running.shutdown_within(deadline).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(800),
        "shutdown returned after {elapsed:?}"
    );
    assert!(server.try_admit().is_some());
}

#[tokio::test]
async fn a_datagram_into_an_open_session_does_not_take_a_slot() {
    let server = Arc::new(limited(1));
    let running = serve_udp(loopback(), Arc::clone(&server)).await.unwrap();
    let address = running.local_addr();
    let client = RpcClient::new(UdpClientTransport::connect(address).await.unwrap());
    let one = client
        .request_value("echo", Some(json!(["one"])))
        .await
        .unwrap();
    assert_eq!(one, json!(["one"]));
    assert_eq!(server.session_ids().len(), 1);
    let two = client
        .request_value("echo", Some(json!(["two"])))
        .await
        .unwrap();
    assert_eq!(two, json!(["two"]));
    let open = server.session_ids();
    assert_eq!(open.len(), 1);

    let other = RpcClient::new(UdpClientTransport::connect(address).await.unwrap());
    let refused = tokio::time::timeout(
        Duration::from_secs(2),
        other.request_value("echo", Some(json!(["other"]))),
    )
    .await;
    match refused {
        Ok(Ok(value)) => panic!("refused datagram echoed {value}"),
        Ok(Err(_)) | Err(_) => {}
    }
    assert_eq!(server.session_ids(), open);
    running.shutdown().await;
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
#[tokio::test]
async fn dccp_unavailable_does_not_call_the_hook() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let hook = AcceptHook::new(move || {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(AssociationLease::empty())
    });
    match serve_dccp_with(loopback(), Arc::new(RpcServer::new()), hook).await {
        Err(error) => assert_eq!(error.to_string(), DCCP_UNAVAILABLE),
        Ok(_) => panic!("DCCP listener opened"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[cfg(feature = "srt")]
mod srt_hook {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use json_rpc::RpcServer;
    use json_rpc_datagram::{SrtListener, SrtProfile, SrtStream};
    use json_rpc_transport::{AcceptHook, AssociationLease};
    use json_rpc_websockets::serve_srt_with_hook;

    use super::loopback;

    const PASSPHRASE: &str = "json-rpc-srt-test";

    #[tokio::test]
    async fn unknown_stream_id_does_not_call_the_hook() {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&calls);
        let hook = AcceptHook::new(move || {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(AssociationLease::empty())
        });
        let listener = SrtListener::bind(loopback(), PASSPHRASE).unwrap();
        let address = listener.local_addr();
        let running = serve_srt_with_hook(listener, Arc::new(RpcServer::new()), hook);

        let unknown = SrtStream::connect_with(address, PASSPHRASE, &SrtProfile::default(), "other")
            .await;
        drop(unknown);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // The empty id is raw. A handshake that closes before accept reports
        // failure and does not call the hook, so the caller tries again until
        // the listener takes the socket.
        let mut known = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while calls.load(Ordering::SeqCst) == 0 {
            if tokio::time::Instant::now() > deadline {
                panic!("accepted stream id did not call the hook");
            }
            if known.is_none() {
                match SrtStream::connect_with(address, PASSPHRASE, &SrtProfile::default(), "")
                    .await
                {
                    Ok(stream) => known = Some(stream),
                    Err(error) => {
                        let text = error.to_string();
                        assert!(
                            text.contains("libsrt handshake failed"),
                            "empty stream id is raw srt: {text}"
                        );
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        drop(known);
        running.shutdown().await;
    }
}
