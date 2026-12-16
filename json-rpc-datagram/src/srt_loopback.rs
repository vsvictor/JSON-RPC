//! One JSON document on a libsrt loopback. The passphrase goes through `connect`.

use std::future::poll_fn;
use std::net::SocketAddr;

use super::{SrtListener, SrtRead, SrtStream, SrtWrite};

const PASSPHRASE: &str = "json-rpc-srt-test";
const DOCUMENT: &[u8] = br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}"#;

#[tokio::test]
async fn one_json_document_round_trips() {
    if let Some(reason) = super::srt_unavailable() {
        panic!("libsrt is linked and startup failed: {reason}");
    }
    let listener = SrtListener::bind(loopback(), PASSPHRASE).expect("bind");
    let address = listener.local_addr();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let accepted = listener.accept().await.expect("accept");
        let (mut read, mut write) = accepted.into_split();
        let message = read_message(&mut read).await.expect("server read");
        let message = message.expect("server document");
        write_message(&mut write, &message)
            .await
            .expect("server write");
        // Keep the socket until the caller has read the message. Closing
        // here drops an unacknowledged libsrt payload.
        let _ = release_rx.await;
    });
    let (stream, _report) = SrtStream::connect(address, PASSPHRASE)
        .await
        .expect("connect");
    let (mut read, mut write) = stream.into_split();
    write_message(&mut write, DOCUMENT)
        .await
        .expect("client write");
    let back = tokio::time::timeout(std::time::Duration::from_secs(2), read_message(&mut read))
        .await
        .expect("client read timed out")
        .expect("client read")
        .expect("client document");
    assert_eq!(back, DOCUMENT);
    let _ = release_tx.send(());
    accepted.await.expect("server");
}

#[tokio::test]
async fn trailing_cr_returns_the_document_and_a_foreign_secret_does_not() {
    if let Some(reason) = super::srt_unavailable() {
        panic!("libsrt is linked and startup failed: {reason}");
    }
    let listener = SrtListener::bind(loopback(), PASSPHRASE).expect("bind");
    let address = listener.local_addr();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let accepted = listener.accept().await.expect("accept");
        let (mut read, mut write) = accepted.into_split();
        let message = read_message(&mut read).await.expect("server read");
        let message = message.expect("server document");
        write_message(&mut write, &message)
            .await
            .expect("server write");
        let _ = release_rx.await;
    });
    let (stream, _report) = SrtStream::connect(address, &format!("{PASSPHRASE}\r"))
        .await
        .expect("connect with a trailing CR");
    let (mut read, mut write) = stream.into_split();
    write_message(&mut write, DOCUMENT)
        .await
        .expect("client write");
    let back = tokio::time::timeout(std::time::Duration::from_secs(2), read_message(&mut read))
        .await
        .expect("client read timed out")
        .expect("client read")
        .expect("client document");
    assert_eq!(back, DOCUMENT);
    let message = match SrtStream::connect(address, "0123456789ZZ").await {
        Ok(_) => panic!("foreign secret opened a session"),
        Err(error) => error.to_string(),
    };
    assert!(
        message.contains("socket state 6"),
        "{message}"
    );
    assert!(!message.contains("must be 10 to 79"));
    let _ = release_tx.send(());
    accepted.await.expect("server");
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

async fn write_message(write: &mut SrtWrite, bytes: &[u8]) -> std::io::Result<()> {
    poll_fn(|context| write.poll_message(context, bytes)).await
}

async fn read_message(read: &mut SrtRead) -> std::io::Result<Option<Vec<u8>>> {
    poll_fn(|context| read.poll_message(context)).await
}
