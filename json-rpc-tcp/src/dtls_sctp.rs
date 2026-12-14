//! Opt-in DTLS for one SCTP association.
//!
//! Records come from the `dtls` crate. This module does not parse them.
//! RFC 6083 puts one `Conn::send` into one user message of the kernel
//! socket. RFC 8261 carries opaque bytes over DTLS on UDP. Those bytes are
//! not built here: the caller supplies an SCTP packet, and this crate does
//! not write INIT, DATA, or SACK. Both modes stay off `SctpListener::bind`
//! and `SctpStream::connect`. RFC 6951 is a separate module (`sctp_udp`) and
//! runs only when `sctp_unavailable` is `Some`. A name leaves the report only
//! after `DTLSConn::new` returns.

use std::{
    any::Any,
    future::poll_fn,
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

use crate::{
    SctpExtension, SctpListener, SctpProfile, SctpRead, SctpSocketReport, SctpStream, SctpWrite,
    sctp_profile::{ZERO_CHECKSUM_NEEDS_LOWER_LAYER, request_zero_checksum},
};

const HANDSHAKE: Duration = Duration::from_secs(15);
const IO_WAIT: Duration = Duration::from_secs(5);
const READ_CAP: usize = 8192;
const PREFIX: usize = 16;

/// Which DTLS arrangement this session finished.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DtlsSctpMode {
    /// RFC 6083. One DTLS flight is one user message.
    ForSctp,
    /// RFC 8261. Application data is an opaque SCTP packet.
    Encapsulation,
}

/// One finished DTLS session beside the cleartext SCTP socket.
///
/// The catalog names `sctp` and `ws-sctp` do not construct this type.
pub struct DtlsSctpSession {
    conn: DTLSConn,
    mode: DtlsSctpMode,
    report: SctpSocketReport,
    outbound: Arc<Mutex<Vec<u8>>>,
}

impl DtlsSctpSession {
    /// RFC 8261 loop on two connected UDP sockets.
    ///
    /// # Errors
    ///
    /// Returns the handshake error. No SCTP socket is opened.
    pub async fn loopback_over_udp() -> io::Result<(Self, Self)> {
        let (client, server, client_prefix, server_prefix) = udp_pair().await?;
        let (client_conn, server_conn) = handshake(client, server).await?;
        let mut report = SctpSocketReport::seeded();
        report.complete_dtls(SctpExtension::DtlsEncapsulation);
        Ok((
            Self {
                conn: client_conn,
                mode: DtlsSctpMode::Encapsulation,
                report: report.clone(),
                outbound: client_prefix,
            },
            Self {
                conn: server_conn,
                mode: DtlsSctpMode::Encapsulation,
                report,
                outbound: server_prefix,
            },
        ))
    }

    /// RFC 6083 loop on one kernel association.
    ///
    /// # Errors
    ///
    /// Returns `SCTP is not available` when the kernel rejects the socket,
    /// or the handshake error. The report is left unchanged on that error.
    pub async fn loopback_over_sctp() -> io::Result<(Self, Self)> {
        let (client, server) = open_sctp_pair().await?;
        sessions_from_sctp(client, server).await
    }

    /// Write application data. One slice is one DTLS payload.
    ///
    /// # Errors
    ///
    /// Returns a short write or the `dtls` error. An empty slice writes nothing.
    pub async fn write(&self, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        let written = self
            .conn
            .write(bytes, Some(IO_WAIT))
            .await
            .map_err(io_error)?;
        if written != bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "DTLS write was short",
            ));
        }
        Ok(())
    }

    /// Read one decrypted payload.
    ///
    /// # Errors
    ///
    /// Returns the `dtls` error when the payload does not fit in 8192 bytes.
    pub async fn read(&self) -> io::Result<Vec<u8>> {
        let mut buffer = vec![0_u8; READ_CAP];
        let size = self
            .conn
            .read(&mut buffer, Some(IO_WAIT))
            .await
            .map_err(io_error)?;
        buffer.truncate(size);
        Ok(buffer)
    }

    /// Report after this handshake. Only this mode's name has left.
    pub fn socket_report(&self) -> &SctpSocketReport {
        &self.report
    }

    /// First outbound datagram or user message, capped at 16 bytes.
    ///
    /// Empty until the first send. Later application data does not replace it.
    pub fn outbound_prefix(&self) -> Vec<u8> {
        lock_prefix(&self.outbound).clone()
    }

    /// Ask for a zero checksum after this RFC 8261 handshake.
    ///
    /// The call does not open a socket and does not call `setsockopt`.
    /// The option number still comes only from the platform header.
    /// RFC 6083 is not a lower layer that protects the packet, so that mode
    /// keeps [`ZERO_CHECKSUM_NEEDS_LOWER_LAYER`].
    ///
    /// # Errors
    ///
    /// Returns the existing gate error. A missing macro stays
    /// `SCTP zero checksum option is absent from the platform header`.
    pub fn request_zero_checksum(&self, profile: &SctpProfile) -> io::Result<()> {
        if self.mode != DtlsSctpMode::Encapsulation {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                ZERO_CHECKSUM_NEEDS_LOWER_LAYER,
            ));
        }
        request_zero_checksum(profile)
    }
}

async fn sessions_from_sctp(
    client: SctpStream,
    server: SctpStream,
) -> io::Result<(DtlsSctpSession, DtlsSctpSession)> {
    let mut client_report = client.socket_report();
    let mut server_report = server.socket_report();
    let client_local = association_addr(&client);
    let server_local = association_addr(&server);
    let (client_read, client_write) = client.into_split();
    let (server_read, server_write) = server.into_split();
    let client_prefix = Arc::new(Mutex::new(Vec::new()));
    let server_prefix = Arc::new(Mutex::new(Vec::new()));
    let client_conn = user_message(
        client_read,
        client_write,
        client_local,
        server_local,
        Arc::clone(&client_prefix),
    );
    let server_conn = user_message(
        server_read,
        server_write,
        server_local,
        client_local,
        Arc::clone(&server_prefix),
    );
    let (client_conn, server_conn) = handshake(client_conn, server_conn).await?;
    client_report.complete_dtls(SctpExtension::DtlsForSctp);
    server_report.complete_dtls(SctpExtension::DtlsForSctp);
    Ok((
        DtlsSctpSession {
            conn: client_conn,
            mode: DtlsSctpMode::ForSctp,
            report: client_report,
            outbound: client_prefix,
        },
        DtlsSctpSession {
            conn: server_conn,
            mode: DtlsSctpMode::ForSctp,
            report: server_report,
            outbound: server_prefix,
        },
    ))
}

async fn open_sctp_pair() -> io::Result<(SctpStream, SctpStream)> {
    let listener = SctpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let address = listener.local_addr();
    let accepted = tokio::spawn(async move { listener.accept().await });
    let client = SctpStream::connect(address).await?;
    let server = match accepted.await {
        Ok(stream) => stream?,
        Err(error) => return Err(io_error(error)),
    };
    Ok((client, server))
}

fn association_addr(stream: &SctpStream) -> SocketAddr {
    stream
        .local_addresses()
        .ok()
        .and_then(|list| list.into_iter().next())
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)))
}

async fn udp_pair() -> io::Result<(
    Arc<dyn Conn + Send + Sync>,
    Arc<dyn Conn + Send + Sync>,
    Arc<Mutex<Vec<u8>>>,
    Arc<Mutex<Vec<u8>>>,
)> {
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
    Ok((client_conn, server_conn, client_prefix, server_prefix))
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

fn user_message(
    read: SctpRead,
    write: SctpWrite,
    local: SocketAddr,
    remote: SocketAddr,
    outbound: Arc<Mutex<Vec<u8>>>,
) -> Arc<dyn Conn + Send + Sync> {
    Arc::new(UserMessage {
        read: tokio::sync::Mutex::new(read),
        write: tokio::sync::Mutex::new(write),
        local,
        remote,
        outbound,
    })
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

struct UserMessage {
    read: tokio::sync::Mutex<SctpRead>,
    write: tokio::sync::Mutex<SctpWrite>,
    local: SocketAddr,
    remote: SocketAddr,
    outbound: Arc<Mutex<Vec<u8>>>,
}

#[async_trait]
impl Conn for UserMessage {
    async fn connect(&self, _addr: SocketAddr) -> webrtc_util::Result<()> {
        Ok(())
    }

    async fn recv(&self, buf: &mut [u8]) -> webrtc_util::Result<usize> {
        let mut read = self.read.lock().await;
        let message = poll_fn(|cx| read.poll_record(cx))
            .await
            .map_err(webrtc_util::Error::from)?;
        let Some(message) = message else {
            return Err(webrtc_util::Error::from(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "SCTP association closed",
            )));
        };
        if message.len() > buf.len() {
            return Err(webrtc_util::Error::ErrBufferShort);
        }
        buf[..message.len()].copy_from_slice(&message);
        Ok(message.len())
    }

    async fn recv_from(&self, buf: &mut [u8]) -> webrtc_util::Result<(usize, SocketAddr)> {
        let size = self.recv(buf).await?;
        Ok((size, self.remote))
    }

    async fn send(&self, buf: &[u8]) -> webrtc_util::Result<usize> {
        note_outbound(&self.outbound, buf);
        let mut write = self.write.lock().await;
        poll_fn(|cx| write.poll_record(cx, buf))
            .await
            .map_err(webrtc_util::Error::from)?;
        Ok(buf.len())
    }

    async fn send_to(&self, buf: &[u8], _target: SocketAddr) -> webrtc_util::Result<usize> {
        self.send(buf).await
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
    use std::future::poll_fn;

    use crate::{
        SctpExtension, SctpListener, SctpLowerLayer, SctpProfile, SctpStream,
        sctp_profile::{ZERO_CHECKSUM_OPTION_ABSENT, accept_zero_checksum_option},
        sctp_unavailable,
    };

    use super::{DtlsSctpSession, open_sctp_pair, sessions_from_sctp};

    const DOCUMENT: &[u8] = br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}"#;

    const REMAINS: [SctpExtension; 9] = [
        SctpExtension::TlsOverSctp,
        SctpExtension::SdpOfferAnswer,
        SctpExtension::ClueDataChannel,
        SctpExtension::Sigtran,
        SctpExtension::Gist,
        SctpExtension::Forces,
        SctpExtension::Sip,
        SctpExtension::DirectDataPlacement,
        SctpExtension::WebRtcDataChannel,
    ];

    #[tokio::test(flavor = "current_thread")]
    async fn rfc6083_handshake_carries_one_document() {
        if let Some(reason) = sctp_unavailable() {
            eprintln!("{reason}");
            return;
        }
        let (client, server) = open_sctp_pair().await.unwrap();
        let before_client = client.socket_report().unsupported().len();
        let before_server = server.socket_report().unsupported().len();
        assert!(
            client
                .socket_report()
                .unsupported()
                .contains(&SctpExtension::DtlsForSctp)
        );
        assert!(
            client
                .socket_report()
                .unsupported()
                .contains(&SctpExtension::DtlsEncapsulation)
        );
        let (client, server) = sessions_from_sctp(client, server).await.unwrap();
        assert_eq!(
            client.socket_report().unsupported().len(),
            before_client - 1
        );
        assert_eq!(
            server.socket_report().unsupported().len(),
            before_server - 1
        );
        assert_finished(
            client.socket_report(),
            SctpExtension::DtlsForSctp,
            SctpExtension::DtlsEncapsulation,
        );
        assert_finished(
            server.socket_report(),
            SctpExtension::DtlsForSctp,
            SctpExtension::DtlsEncapsulation,
        );
        assert_not_cleartext(&client.outbound_prefix());
        client.write(DOCUMENT).await.unwrap();
        let got = server.read().await.unwrap();
        assert_eq!(got, DOCUMENT);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn rfc8261_handshake_carries_one_sctp_packet() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        let (client, server) = DtlsSctpSession::loopback_over_udp().await.unwrap();
        assert_eq!(client.socket_report().unsupported().len(), 10);
        assert_eq!(server.socket_report().unsupported().len(), 10);
        assert_finished(
            client.socket_report(),
            SctpExtension::DtlsEncapsulation,
            SctpExtension::DtlsForSctp,
        );
        let packet = packet(1, 2, 0, &[chunk(0, &data_body(0, DOCUMENT))]);
        assert_not_cleartext(&client.outbound_prefix());
        assert!(
            !client
                .outbound_prefix()
                .starts_with(&packet[..16.min(packet.len())])
        );
        client.write(&packet).await.unwrap();
        let got = server.read().await.unwrap();
        assert_eq!(got, packet);
        assert_eq!(data_payload(&got), DOCUMENT);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disabled_sctp_and_ws_sctp_stay_cleartext() {
        if let Some(reason) = sctp_unavailable() {
            eprintln!("{reason}");
            return;
        }
        let listener = SctpListener::bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
        let address = listener.local_addr();
        let frame = wsu2_frame(DOCUMENT);
        let accepted = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            let report = stream.socket_report();
            assert!(report.unsupported().contains(&SctpExtension::DtlsForSctp));
            assert!(
                report
                    .unsupported()
                    .contains(&SctpExtension::DtlsEncapsulation)
            );
            echo_records(stream, 2).await;
        });
        let stream = SctpStream::connect(address).await.unwrap();
        assert!(
            stream
                .socket_report()
                .unsupported()
                .contains(&SctpExtension::DtlsForSctp)
        );
        assert!(
            stream
                .socket_report()
                .unsupported()
                .contains(&SctpExtension::DtlsEncapsulation)
        );
        let (mut read, mut write) = stream.into_split();
        for payload in [DOCUMENT, frame.as_slice()] {
            poll_fn(|cx| write.poll_record(cx, payload)).await.unwrap();
            let got = poll_fn(|cx| read.poll_record(cx)).await.unwrap().unwrap();
            assert_eq!(got, payload);
        }
        accepted.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn zero_checksum_after_rfc8261_prints_the_absent_option() {
        let (client, _server) = DtlsSctpSession::loopback_over_udp().await.unwrap();
        let profile = SctpProfile {
            zero_checksum: true,
            lower_layer: SctpLowerLayer::Dtls,
            ..SctpProfile::default()
        };
        match client.request_zero_checksum(&profile) {
            Err(error) => {
                let text = error.to_string();
                println!("{text}");
                assert_eq!(text, ZERO_CHECKSUM_OPTION_ABSENT);
                assert_ne!(text, "SCTP is not available");
            }
            Ok(()) => assert!(accept_zero_checksum_option().is_some()),
        }
    }

    fn assert_finished(
        report: &crate::SctpSocketReport,
        dropped: SctpExtension,
        kept: SctpExtension,
    ) {
        assert!(!report.unsupported().contains(&dropped));
        assert!(report.unsupported().contains(&kept));
        for name in REMAINS {
            assert!(report.unsupported().contains(&name));
        }
    }

    fn assert_not_cleartext(prefix: &[u8]) {
        assert!(!prefix.is_empty());
        assert!(!prefix.starts_with(DOCUMENT));
        assert_ne!(prefix.first().copied(), Some(b'{'));
        assert_eq!(prefix.first().copied(), Some(0x16));
    }

    async fn echo_records(stream: SctpStream, count: usize) {
        let (mut read, mut write) = stream.into_split();
        for _ in 0..count {
            let record = poll_fn(|cx| read.poll_record(cx)).await.unwrap().unwrap();
            poll_fn(|cx| write.poll_record(cx, &record)).await.unwrap();
        }
    }

    fn wsu2_frame(document: &[u8]) -> Vec<u8> {
        let mut frame = Vec::with_capacity(10 + document.len());
        frame.extend_from_slice(b"WSU2");
        frame.push(1);
        frame.push(1);
        let len = u32::try_from(document.len()).unwrap();
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(document);
        frame
    }

    fn packet(source: u16, destination: u16, verification: u32, chunks: &[Vec<u8>]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&source.to_be_bytes());
        bytes.extend_from_slice(&destination.to_be_bytes());
        bytes.extend_from_slice(&verification.to_be_bytes());
        bytes.extend_from_slice(&0_u32.to_be_bytes());
        for chunk in chunks {
            bytes.extend_from_slice(chunk);
        }
        let sum = crc32c(&bytes);
        bytes[8..12].copy_from_slice(&sum.to_le_bytes());
        bytes
    }

    fn chunk(kind: u8, body: &[u8]) -> Vec<u8> {
        let length = u16::try_from(4 + body.len()).unwrap();
        let pad = (4 - (body.len() % 4)) % 4;
        let mut bytes = Vec::with_capacity(4 + body.len() + pad);
        bytes.push(kind);
        bytes.push(0);
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(body);
        bytes.extend(std::iter::repeat_n(0, pad));
        bytes
    }

    fn data_body(tsn: u32, payload: &[u8]) -> Vec<u8> {
        let mut body = vec![0_u8; 12 + payload.len()];
        body[0..4].copy_from_slice(&tsn.to_be_bytes());
        body[12..].copy_from_slice(payload);
        body
    }

    fn data_payload(bytes: &[u8]) -> &[u8] {
        assert!(bytes.len() >= 28);
        assert_eq!(bytes[12], 0);
        let length = usize::from(u16::from_be_bytes([bytes[14], bytes[15]]));
        assert!(length >= 16);
        &bytes[28..12 + length]
    }

    fn crc32c(bytes: &[u8]) -> u32 {
        let mut crc = 0xffff_ffff_u32;
        for byte in bytes {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0x82f6_3b78 & mask);
            }
        }
        !crc
    }
}
