//! Opt-in DTLS for one CoAP datagram.
//!
//! Records come from the `dtls` crate. This module does not parse them.
//! After the handshake the bytes are a datagram already encoded by the
//! existing CoAP header. `serve_coap` and `serve_ws_coap` stay cleartext.

use std::{
    any::Any,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex, Once},
    time::Duration,
};

use async_trait::async_trait;
use dtls::{
    config::{ClientAuthType, Config},
    conn::DTLSConn,
    crypto::Certificate,
};
use tokio::net::UdpSocket;
use webrtc_util::Conn;

const HANDSHAKE: Duration = Duration::from_secs(15);
const IO_WAIT: Duration = Duration::from_secs(5);
const READ_CAP: usize = 8192;
const PREFIX: usize = 16;

/// One finished DTLS session. The cleartext CoAP functions do not build it.
pub struct CoapDtlsSession {
    conn: DTLSConn,
    outbound: Arc<Mutex<Vec<u8>>>,
}

impl CoapDtlsSession {
    /// Handshake a pair of connected UDP sockets.
    ///
    /// # Errors
    ///
    /// Returns the handshake error. No CoAP header is written here.
    pub async fn loopback() -> io::Result<(Self, Self)> {
        let server = UdpSocket::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let client = UdpSocket::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let server_addr = server.local_addr()?;
        let client_addr = client.local_addr()?;
        client.connect(server_addr).await?;
        server.connect(client_addr).await?;
        let client_prefix = Arc::new(Mutex::new(Vec::new()));
        let server_prefix = Arc::new(Mutex::new(Vec::new()));
        let client_conn: Arc<dyn Conn + Send + Sync> = Arc::new(RecordedUdp {
            socket: client,
            outbound: Arc::clone(&client_prefix),
            local: client_addr,
            remote: server_addr,
        });
        let server_conn: Arc<dyn Conn + Send + Sync> = Arc::new(RecordedUdp {
            socket: server,
            outbound: Arc::clone(&server_prefix),
            local: server_addr,
            remote: client_addr,
        });
        let (client_conn, server_conn) = handshake(client_conn, server_conn).await?;
        Ok((
            Self {
                conn: client_conn,
                outbound: client_prefix,
            },
            Self {
                conn: server_conn,
                outbound: server_prefix,
            },
        ))
    }

    /// Send one datagram. The caller passes bytes from the CoAP encoder.
    ///
    /// # Errors
    ///
    /// Returns a short write or the `dtls` error. An empty slice writes nothing.
    pub async fn send(&self, datagram: &[u8]) -> io::Result<()> {
        if datagram.is_empty() {
            return Ok(());
        }
        let written = self
            .conn
            .write(datagram, Some(IO_WAIT))
            .await
            .map_err(io_error)?;
        if written != datagram.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "DTLS write was short",
            ));
        }
        Ok(())
    }

    /// Read one decrypted datagram.
    ///
    /// # Errors
    ///
    /// Returns the `dtls` error when the datagram does not fit in 8192 bytes.
    pub async fn recv(&self) -> io::Result<Vec<u8>> {
        let mut buffer = vec![0_u8; READ_CAP];
        let size = self
            .conn
            .read(&mut buffer, Some(IO_WAIT))
            .await
            .map_err(io_error)?;
        buffer.truncate(size);
        Ok(buffer)
    }

    /// First outbound datagram, capped at 16 bytes.
    pub fn outbound_prefix(&self) -> Vec<u8> {
        lock_prefix(&self.outbound).clone()
    }
}

fn install_ring() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

async fn handshake(
    client: Arc<dyn Conn + Send + Sync>,
    server: Arc<dyn Conn + Send + Sync>,
) -> io::Result<(DTLSConn, DTLSConn)> {
    install_ring();
    let certificate =
        Certificate::generate_self_signed(vec!["localhost".to_owned()]).map_err(io_error)?;
    let server_config = Config {
        certificates: vec![certificate],
        client_auth: ClientAuthType::NoClientCert,
        ..Config::default()
    };
    let client_config = Config {
        insecure_skip_verify: true,
        server_name: "localhost".to_owned(),
        ..Config::default()
    };
    let joined = tokio::time::timeout(HANDSHAKE, async {
        tokio::try_join!(
            DTLSConn::new(client, client_config, true, None),
            DTLSConn::new(server, server_config, false, None),
        )
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DTLS handshake timed out"))?
    .map_err(io_error)?;
    Ok(joined)
}

fn io_error(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

fn lock_prefix(slot: &Mutex<Vec<u8>>) -> std::sync::MutexGuard<'_, Vec<u8>> {
    slot.lock().unwrap_or_else(|error| error.into_inner())
}

fn note_outbound(slot: &Mutex<Vec<u8>>, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    let mut guard = lock_prefix(slot);
    if guard.is_empty() {
        let end = bytes.len().min(PREFIX);
        guard.extend_from_slice(&bytes[..end]);
    }
}

struct RecordedUdp {
    socket: UdpSocket,
    outbound: Arc<Mutex<Vec<u8>>>,
    local: SocketAddr,
    remote: SocketAddr,
}

#[async_trait]
impl Conn for RecordedUdp {
    async fn connect(&self, addr: SocketAddr) -> webrtc_util::Result<()> {
        self.socket
            .connect(addr)
            .await
            .map_err(webrtc_util::Error::from)
    }

    async fn recv(&self, buf: &mut [u8]) -> webrtc_util::Result<usize> {
        self.socket
            .recv(buf)
            .await
            .map_err(webrtc_util::Error::from)
    }

    async fn recv_from(&self, buf: &mut [u8]) -> webrtc_util::Result<(usize, SocketAddr)> {
        self.socket
            .recv_from(buf)
            .await
            .map_err(webrtc_util::Error::from)
    }

    async fn send(&self, buf: &[u8]) -> webrtc_util::Result<usize> {
        note_outbound(&self.outbound, buf);
        self.socket
            .send(buf)
            .await
            .map_err(webrtc_util::Error::from)
    }

    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> webrtc_util::Result<usize> {
        note_outbound(&self.outbound, buf);
        self.socket
            .send_to(buf, target)
            .await
            .map_err(webrtc_util::Error::from)
    }

    fn local_addr(&self) -> webrtc_util::Result<SocketAddr> {
        Ok(self.local)
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        Some(self.remote)
    }

    async fn close(&self) -> webrtc_util::Result<()> {
        Ok(())
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::UdpSocket;

    use crate::{
        coap::{self, CODE_POST, TYPE_CON},
        wsu2,
    };

    use super::CoapDtlsSession;

    const DOCUMENT: &[u8] = br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}"#;

    #[tokio::test(flavor = "current_thread")]
    async fn coap_dtls_handshake_carries_one_document() {
        let packet = coap::encode(TYPE_CON, CODE_POST, 1, &[], DOCUMENT).unwrap();
        assert_eq!(packet[0], 0x40);
        let (client, server) = CoapDtlsSession::loopback().await.unwrap();
        let prefix = client.outbound_prefix();
        assert!(!prefix.is_empty());
        assert_ne!(prefix.first().copied(), Some(0x40));
        assert!(!prefix.starts_with(DOCUMENT));
        assert!(!prefix.starts_with(&packet));
        assert_eq!(prefix.first().copied(), Some(0x16));
        client.send(&packet).await.unwrap();
        let got = server.recv().await.unwrap();
        assert_eq!(got, packet);
        let decoded = coap::decode(&got).unwrap();
        assert_eq!(decoded.payload, DOCUMENT);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disabled_coap_and_ws_coap_stay_cleartext() {
        let packet = coap::encode(TYPE_CON, CODE_POST, 1, &[], DOCUMENT).unwrap();
        assert_eq!(packet[0], 0x40);
        let frame = wsu2::encode_document(DOCUMENT).unwrap();
        assert!(frame.starts_with(b"WSU2"));
        let ws_packet = coap::encode(TYPE_CON, CODE_POST, 2, &[], &frame).unwrap();
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        client.connect(server.local_addr().unwrap()).await.unwrap();
        client.send(&packet).await.unwrap();
        let mut buffer = [0_u8; 2048];
        let size = server.recv(&mut buffer).await.unwrap();
        assert_eq!(&buffer[..size], packet.as_slice());
        client.send(&ws_packet).await.unwrap();
        let size = server.recv(&mut buffer).await.unwrap();
        assert_eq!(&buffer[..size], ws_packet.as_slice());
        let decoded = coap::decode(&ws_packet).unwrap();
        assert_eq!(decoded.payload, frame);
        assert!(decoded.payload.starts_with(b"WSU2"));
    }
}
