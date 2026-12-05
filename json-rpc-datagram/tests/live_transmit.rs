//! Encrypted libsrt witness. Compiled only on Linux with feature `srt`.
//! macOS, Windows, and Android do not include this test.

#![cfg(all(target_os = "linux", feature = "srt"))]

use std::future::poll_fn;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use json_rpc_datagram::{SrtListener, SrtRead};

const GOOD: &str = "json-rpc-live";
const FOREIGN: &str = "json-rpc-other";
const DATA: &[u8] = b"json-rpc-srt-ok";
const FOREIGN_DATA: &[u8] = b"json-rpc-srt-foreign";

struct StopChild(Option<Child>);

impl Drop for StopChild {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn transmit_binary() -> PathBuf {
    if let Some(raw) = std::env::var_os("SRT_LIVE_TRANSMIT") {
        let path = PathBuf::from(raw);
        if path.is_file() {
            return path;
        }
        panic!("srt-live-transmit is missing");
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for directory in std::env::split_paths(&path_var) {
            let candidate = directory.join("srt-live-transmit");
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    panic!("srt-live-transmit is missing");
}

fn free_udp() -> u16 {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("udp bind");
    socket.local_addr().expect("udp addr").port()
}

fn send_udp(port: u16, payload: &[u8]) {
    let socket = match std::net::UdpSocket::bind("127.0.0.1:0") {
        Ok(socket) => socket,
        Err(error) => panic!("udp bind failed: {error}"),
    };
    let sent = match socket.send_to(payload, SocketAddr::from(([127, 0, 0, 1], port))) {
        Ok(sent) => sent,
        Err(error) => panic!("udp send failed: {error}"),
    };
    assert_eq!(sent, payload.len(), "udp send was short");
}

fn spawn_transmit(binary: &PathBuf, udp_port: u16, srt_port: u16, passphrase: &str) -> StopChild {
    let source = format!("udp://:{udp_port}");
    let destination = format!(
        "srt://127.0.0.1:{srt_port}?mode=caller&passphrase={passphrase}&pbkeylen=32&enforcedencryption=1"
    );
    match Command::new(binary)
        .arg(source)
        .arg(destination)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(child) => StopChild(Some(child)),
        Err(_) => panic!("srt-live-transmit failed to start"),
    }
}

async fn read_message(read: &mut SrtRead) -> std::io::Result<Option<Vec<u8>>> {
    poll_fn(|context| read.poll_message(context)).await
}

#[tokio::test]
async fn srt_live_transmit_delivers_with_the_listener_passphrase() {
    if let Some(reason) = json_rpc_datagram::srt_unavailable() {
        panic!("libsrt is linked and startup failed: {reason}");
    }
    let binary = transmit_binary();
    let listener = match SrtListener::bind("127.0.0.1:0".parse().expect("loopback"), GOOD) {
        Ok(listener) => listener,
        Err(_) => panic!("listener rejected the passphrase"),
    };
    let srt_port = listener.local_addr().port();
    let udp_port = free_udp();
    let _good = spawn_transmit(&binary, udp_port, srt_port, GOOD);
    let accepted = match tokio::time::timeout(Duration::from_secs(10), listener.accept()).await {
        Ok(Ok(accepted)) => accepted,
        Ok(Err(_)) => panic!("listener did not accept the encrypted stream"),
        Err(_) => panic!("listener did not accept the encrypted stream"),
    };
    let (mut read, _write) = accepted.into_split();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        send_udp(udp_port, DATA);
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            panic!("listener did not see the encrypted payload");
        }
        match tokio::time::timeout(Duration::from_millis(200), read_message(&mut read)).await {
            Ok(Ok(Some(bytes))) if bytes == DATA => break,
            Ok(Ok(Some(_))) => panic!("listener saw an unexpected payload"),
            Ok(Ok(None)) => panic!("listener closed before the payload"),
            Ok(Err(_)) => panic!("listener read failed"),
            Err(_) => {}
        }
    }
    let foreign_udp = free_udp();
    let _foreign = spawn_transmit(&binary, foreign_udp, srt_port, FOREIGN);
    for _ in 0..5 {
        send_udp(foreign_udp, FOREIGN_DATA);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    match tokio::time::timeout(Duration::from_secs(2), listener.accept()).await {
        Ok(Ok(_)) => panic!("foreign passphrase was accepted"),
        Ok(Err(_)) => panic!("listener failed during the foreign passphrase"),
        Err(_) => {}
    }
    match tokio::time::timeout(Duration::from_secs(1), read_message(&mut read)).await {
        Ok(Ok(Some(bytes)))
            if bytes
                .windows(FOREIGN_DATA.len())
                .any(|window| window == FOREIGN_DATA) =>
        {
            panic!("foreign passphrase delivered data");
        }
        Ok(Ok(Some(_))) | Err(_) => {}
        Ok(Ok(None)) | Ok(Err(_)) => panic!("listener failed during the foreign passphrase"),
    }
}
