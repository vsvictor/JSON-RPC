//! `connect` when feature `srt` is off.
//!
//! The socket and the frame adapters stay behind the feature. These types
//! exist so a build without libsrt still has `connect`, and that call
//! returns the missing-link error.

use std::net::SocketAddr;

use json_rpc_datagram::srt_unavailable;
use json_rpc_transport::TransportError;

/// One `srt` connection. Without feature `srt` the socket is not linked.
#[derive(Debug)]
pub struct SrtClientTransport;

impl SrtClientTransport {
    /// Connect to `address` with `passphrase`.
    ///
    /// # Errors
    ///
    /// Always fails. The message contains `libsrt is not linked`.
    pub async fn connect(_address: SocketAddr, _passphrase: &str) -> Result<Self, TransportError> {
        Err(missing_link())
    }
}

/// One `ws-srt` connection. Without feature `srt` the socket is not linked.
#[derive(Debug)]
pub struct WsSrtClientTransport;

impl WsSrtClientTransport {
    /// Connect to `address` with `passphrase` and speak `WSU2`.
    ///
    /// # Errors
    ///
    /// Always fails. The message contains `libsrt is not linked`.
    pub async fn connect(_address: SocketAddr, _passphrase: &str) -> Result<Self, TransportError> {
        Err(missing_link())
    }
}

fn missing_link() -> TransportError {
    match srt_unavailable() {
        Some(reason) => TransportError::new(reason),
        None => TransportError::new("libsrt is not linked"),
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::{SrtClientTransport, WsSrtClientTransport};

    #[tokio::test]
    async fn connect_names_the_missing_libsrt_link() {
        let address: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let raw = SrtClientTransport::connect(address, "json-rpc-srt-test")
            .await
            .expect_err("raw srt connect without libsrt");
        assert!(raw.to_string().contains("libsrt is not linked"), "{raw}");
        let framed = WsSrtClientTransport::connect(address, "json-rpc-srt-test")
            .await
            .expect_err("ws-srt connect without libsrt");
        assert!(
            framed.to_string().contains("libsrt is not linked"),
            "{framed}"
        );
    }
}
