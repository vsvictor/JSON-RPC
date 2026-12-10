//! `coap+tcp` and `coaps+tcp` sockets.
//!
//! Both sides write CSM `00 e1` before they read. The next frame is one
//! length-prefixed CoAP message. `coaps+tcp` speaks those bytes after TLS
//! with ALPN `coap`. The length prefix does not replace a `ws-coap` frame.

use std::{
    io::{self, Read, Write},
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use json_rpc_transport::{CancellationToken, JsonRpcProtocol, TransportContext, TransportError};
use rustls::{
    ClientConfig, DigitallySignedStruct, ServerConfig, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
};
use crate::coap::{CODE_CONTENT, CODE_POST, MAX_PACKET, decode_coap_tcp, encode_coap_tcp, tcp_frame_len};
use crate::coap_udp::{EchoSlot, RunningCoap};

const CSM: &[u8] = &[0x00, 0xE1];

fn failed(error: impl std::fmt::Display) -> TransportError {
    TransportError::new(error.to_string())
}

fn install_ring() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn identity() -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), TransportError> {
    let issued =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).map_err(failed)?;
    let cert = CertificateDer::from(issued.cert);
    let key = PrivateKeyDer::Pkcs8(issued.key_pair.serialize_der().into());
    Ok((vec![cert], key))
}

/// `alpn_coap` is set only for `coaps+tcp`.
pub(crate) fn server_config(alpn_coap: bool) -> Result<Arc<ServerConfig>, TransportError> {
    install_ring();
    let (certs, key) = identity()?;
    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(failed)?;
    if alpn_coap {
        config.alpn_protocols = vec![b"coap".to_vec()];
    }
    Ok(Arc::new(config))
}

/// `alpn_coap` is set only for `coaps+tcp`. The name check is skipped.
/// The handshake signature is still verified.
pub(crate) fn client_config(alpn_coap: bool) -> Result<Arc<ClientConfig>, TransportError> {
    install_ring();
    let mut config = ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(LocalhostVerifier))
        .with_no_client_auth();
    if alpn_coap {
        config.alpn_protocols = vec![b"coap".to_vec()];
    }
    Ok(Arc::new(config))
}

#[derive(Debug)]
struct LocalhostVerifier;

impl ServerCertVerifier for LocalhostVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// One TCP socket plus a rustls connection. Plaintext is not returned while
/// bytes already decrypted are still buffered.
pub(crate) struct TlsStream {
    tcp: TcpStream,
    conn: rustls::Connection,
    incoming: Vec<u8>,
    outgoing: std::collections::VecDeque<u8>,
    shutdown_sent: bool,
}

impl TlsStream {
    fn new(tcp: TcpStream, conn: rustls::Connection) -> Self {
        Self {
            tcp,
            conn,
            incoming: Vec::new(),
            outgoing: std::collections::VecDeque::new(),
            shutdown_sent: false,
        }
    }

    pub(crate) fn server(tcp: TcpStream, config: Arc<ServerConfig>) -> Result<Self, TransportError> {
        let conn = rustls::ServerConnection::new(config).map_err(failed)?;
        Ok(Self::new(tcp, rustls::Connection::Server(conn)))
    }

    pub(crate) fn client(tcp: TcpStream, config: Arc<ClientConfig>) -> Result<Self, TransportError> {
        let name = ServerName::try_from("localhost").map_err(failed)?;
        let conn = rustls::ClientConnection::new(config, name).map_err(failed)?;
        Ok(Self::new(tcp, rustls::Connection::Client(conn)))
    }

    pub(crate) fn alpn(&self) -> Option<&[u8]> {
        self.conn.alpn_protocol()
    }

    pub(crate) async fn finish_handshake(&mut self) -> Result<(), TransportError> {
        std::future::poll_fn(|cx| self.poll_handshake(cx)).await
    }

    fn poll_handshake(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), TransportError>> {
        loop {
            if let Err(error) = self.queue_tls() {
                return Poll::Ready(Err(failed(error)));
            }
            match self.poll_send(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(failed(error))),
                Poll::Ready(Ok(())) => {}
            }
            if !self.conn.is_handshaking() {
                return Poll::Ready(Ok(()));
            }
            let mut tmp = [0_u8; 8192];
            let mut buf = ReadBuf::new(&mut tmp);
            match Pin::new(&mut self.tcp).poll_read(cx, &mut buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(failed(error))),
                Poll::Ready(Ok(())) => {
                    let filled = buf.filled().to_vec();
                    if filled.is_empty() {
                        return Poll::Ready(Err(TransportError::new("tls handshake closed")));
                    }
                    if let Err(error) = self.ingest(&filled) {
                        return Poll::Ready(Err(failed(error)));
                    }
                }
            }
        }
    }

    fn queue_tls(&mut self) -> io::Result<()> {
        if !self.conn.wants_write() {
            return Ok(());
        }
        let mut buf = Vec::new();
        self.conn.write_tls(&mut buf)?;
        self.outgoing.extend(buf);
        Ok(())
    }

    fn poll_send(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.outgoing.is_empty() {
            let n = {
                let (chunk, _) = self.outgoing.as_slices();
                match Pin::new(&mut self.tcp).poll_write(cx, chunk) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Ready(Ok(0)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "tls write stalled",
                        )));
                    }
                    Poll::Ready(Ok(n)) => n,
                }
            };
            self.outgoing.drain(..n);
        }
        Poll::Ready(Ok(()))
    }

    fn ingest(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let before = bytes.len();
            let n = self.conn.read_tls(&mut bytes)?;
            if n == 0 || bytes.len() == before {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "tls record was not consumed",
                ));
            }
        }
        let state = self
            .conn
            .process_new_packets()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
        let count = state.plaintext_bytes_to_read();
        if count == 0 {
            return Ok(());
        }
        let mut plain = vec![0_u8; count];
        let n = self.conn.reader().read(&mut plain)?;
        self.incoming.extend_from_slice(&plain[..n]);
        Ok(())
    }

    fn take_plain(&mut self, buf: &mut ReadBuf<'_>) {
        let n = buf.remaining().min(self.incoming.len());
        buf.put_slice(&self.incoming[..n]);
        self.incoming.drain(..n);
    }
}

impl AsyncRead for TlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if !this.incoming.is_empty() {
                this.take_plain(buf);
                return Poll::Ready(Ok(()));
            }
            if let Err(error) = this.queue_tls() {
                return Poll::Ready(Err(error));
            }
            match this.poll_send(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {}
            }
            if !this.incoming.is_empty() {
                continue;
            }
            if !this.conn.is_handshaking() && !this.conn.wants_read() {
                return Poll::Ready(Ok(()));
            }
            let mut tmp = [0_u8; 8192];
            let mut tcp_buf = ReadBuf::new(&mut tmp);
            match Pin::new(&mut this.tcp).poll_read(cx, &mut tcp_buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {
                    let filled = tcp_buf.filled().to_vec();
                    if filled.is_empty() {
                        return Poll::Ready(Ok(()));
                    }
                    this.ingest(&filled)?;
                }
            }
        }
    }
}

impl AsyncWrite for TlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let n = match this.conn.writer().write(buf) {
            Ok(n) => n,
            Err(error) => return Poll::Ready(Err(error)),
        };
        if n == 0 && !buf.is_empty() {
            if let Err(error) = this.queue_tls() {
                return Poll::Ready(Err(error));
            }
            match this.poll_send(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {}
            }
            let n = match this.conn.writer().write(buf) {
                Ok(n) => n,
                Err(error) => return Poll::Ready(Err(error)),
            };
            if n == 0 {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if let Err(error) = this.queue_tls() {
                return Poll::Ready(Err(error));
            }
            return match this.poll_send(cx) {
                Poll::Pending => Poll::Ready(Ok(n)),
                Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => Poll::Ready(Ok(n)),
            };
        }
        if let Err(error) = this.queue_tls() {
            return Poll::Ready(Err(error));
        }
        match this.poll_send(cx) {
            Poll::Pending => Poll::Ready(Ok(n)),
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => Poll::Ready(Ok(n)),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Err(error) = this.queue_tls() {
            return Poll::Ready(Err(error));
        }
        match this.poll_send(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => Pin::new(&mut this.tcp).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.shutdown_sent {
            this.conn.send_close_notify();
            this.shutdown_sent = true;
        }
        if let Err(error) = this.queue_tls() {
            return Poll::Ready(Err(error));
        }
        match this.poll_send(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut this.tcp).poll_shutdown(cx)
    }
}

struct SessionEnd<'a, P: JsonRpcProtocol> {
    protocol: &'a P,
    context: TransportContext,
}

impl<P: JsonRpcProtocol> Drop for SessionEnd<'_, P> {
    fn drop(&mut self) {
        self.protocol.session_closed(&self.context);
    }
}

async fn read_frame<S>(io: &mut S) -> Result<Vec<u8>, TransportError>
where
    S: AsyncRead + Unpin,
{
    let mut buf = Vec::new();
    loop {
        match tcp_frame_len(&buf)? {
            Some(total) => {
                if total > MAX_PACKET {
                    return Err(TransportError::new(format!(
                        "CoAP packet exceeds {MAX_PACKET} bytes"
                    )));
                }
                if buf.len() > total {
                    return Err(TransportError::new("CoAP TCP length is rejected"));
                }
                let need = total - buf.len();
                if need > 0 {
                    let start = buf.len();
                    buf.resize(total, 0);
                    io.read_exact(&mut buf[start..]).await.map_err(failed)?;
                }
                return Ok(buf);
            }
            None => {
                if buf.len() >= 5 {
                    return Err(TransportError::new("CoAP TCP length is rejected"));
                }
                let mut byte = [0_u8; 1];
                io.read_exact(&mut byte).await.map_err(failed)?;
                buf.push(byte[0]);
            }
        }
    }
}

async fn coap_tcp_session<S, P>(
    mut io: S,
    peer: SocketAddr,
    protocol: Arc<P>,
    stop: CancellationToken,
    transport: &'static str,
) where
    S: AsyncRead + AsyncWrite + Unpin,
    P: JsonRpcProtocol,
{
    if io.write_all(CSM).await.is_err() {
        return;
    }
    let peer_csm = tokio::select! {
        biased;
        _ = stop.cancelled() => return,
        frame = read_frame(&mut io) => frame,
    };
    let Ok(peer_csm) = peer_csm else {
        return;
    };
    if peer_csm.as_slice() != CSM {
        return;
    }
    let Some(permit) = protocol.try_admit() else {
        return;
    };
    let context = TransportContext {
        transport: transport.to_owned(),
        connection_id: peer.to_string(),
    };
    protocol.session_opened(&context);
    let _permit = permit;
    let _end = SessionEnd {
        protocol: protocol.as_ref(),
        context: context.clone(),
    };
    loop {
        let frame = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            frame = read_frame(&mut io) => frame,
        };
        let Ok(frame) = frame else {
            break;
        };
        let Ok((code, token, body)) = decode_coap_tcp(&frame) else {
            break;
        };
        if code != CODE_POST {
            continue;
        }
        let Some(reply) = protocol.handle_message_with_context(&body, &context).await else {
            continue;
        };
        let Ok(bytes) = encode_coap_tcp(CODE_CONTENT, &token, &reply) else {
            break;
        };
        if io.write_all(&bytes).await.is_err() {
            break;
        }
    }
}

async fn serve_listener<P>(
    address: SocketAddr,
    protocol: Arc<P>,
    tls: Option<Arc<ServerConfig>>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + 'static,
{
    let listener = TcpListener::bind(address).await.map_err(failed)?;
    let local_addr = listener.local_addr().map_err(failed)?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let echo = Arc::new(Mutex::new(EchoSlot::default()));
    let task = tokio::spawn(async move {
        let mut children = Vec::new();
        loop {
            let accepted = tokio::select! {
                biased;
                _ = task_stop.cancelled() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((tcp, peer)) = accepted else {
                break;
            };
            let protocol = Arc::clone(&protocol);
            let stop = task_stop.clone();
            let tls = tls.clone();
            children.push(tokio::spawn(async move {
                if let Some(config) = tls {
                    let Ok(mut stream) = TlsStream::server(tcp, config) else {
                        return;
                    };
                    if stream.finish_handshake().await.is_err() || stream.alpn() != Some(b"coap".as_slice())
                    {
                        return;
                    }
                    coap_tcp_session(stream, peer, protocol, stop, "coaps+tcp").await;
                } else {
                    coap_tcp_session(tcp, peer, protocol, stop, "coap+tcp").await;
                }
            }));
        }
        for child in children {
            child.abort();
        }
    });
    Ok(RunningCoap::from_parts(local_addr, stop, task, echo))
}

/// Accept `coap+tcp` until [`RunningCoap::shutdown`].
///
/// # Errors
///
/// Returns the bind error.
pub async fn serve_coap_tcp<P>(
    address: SocketAddr,
    protocol: Arc<P>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + 'static,
{
    serve_listener(address, protocol, None).await
}

/// Accept `coaps+tcp` until [`RunningCoap::shutdown`].
///
/// ALPN is `coap`. A handshake that does not select it is dropped.
///
/// # Errors
///
/// Returns the bind error or a certificate error.
pub async fn serve_coaps_tcp<P>(
    address: SocketAddr,
    protocol: Arc<P>,
) -> Result<RunningCoap, TransportError>
where
    P: JsonRpcProtocol + 'static,
{
    let config = server_config(true)?;
    serve_listener(address, protocol, Some(config)).await
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration;

    use bytes::Bytes;
    use json_rpc_transport::{JsonRpcProtocol, ProtocolFuture};
    use tokio::{
        io::{AsyncRead, AsyncWrite, AsyncWriteExt},
        net::TcpStream,
        time::timeout,
    };

    use super::{CSM, client_config, read_frame, serve_coap_tcp, serve_coaps_tcp};
    use crate::coap::{CODE_CONTENT, CODE_POST, decode_coap_tcp, encode_coap_tcp};
    use crate::coap_tcp::TlsStream;

    struct Counted {
        hits: Arc<AtomicUsize>,
    }

    impl JsonRpcProtocol for Counted {
        fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a> {
            self.hits.fetch_add(1, Ordering::Relaxed);
            let echo = input.to_vec();
            Box::pin(async move { Some(Bytes::from(echo)) })
        }
    }

    async fn exchange<S>(io: &mut S, body: &[u8]) -> (u8, Vec<u8>, Vec<u8>)
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        timeout(Duration::from_secs(2), io.write_all(CSM))
            .await
            .unwrap()
            .unwrap();
        let csm = timeout(Duration::from_secs(2), read_frame(&mut *io))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(csm, CSM);
        let post = encode_coap_tcp(CODE_POST, &[0x42], body).unwrap();
        timeout(Duration::from_secs(2), io.write_all(&post))
            .await
            .unwrap()
            .unwrap();
        let reply = timeout(Duration::from_secs(2), read_frame(io))
            .await
            .unwrap()
            .unwrap();
        decode_coap_tcp(&reply).unwrap()
    }

    #[tokio::test]
    async fn coap_tcp_socket_exchanges_csm_then_one_post() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coap_tcp(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
        let body = br#"{"method":"rpc"}"#;
        let (code, token, payload) = exchange(&mut stream, body).await;
        assert_eq!(code, CODE_CONTENT);
        assert_eq!(token, [0x42]);
        assert_eq!(payload, body);
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        println!("witness coap+tcp: csm 00 e1, content {}", payload.len());
        server.shutdown().await;
    }

    #[tokio::test]
    async fn coap_tcp_over_tls_exchanges_csm_then_one_post() {
        let hits = Arc::new(AtomicUsize::new(0));
        let server = serve_coaps_tcp(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Counted {
                hits: Arc::clone(&hits),
            }),
        )
        .await
        .unwrap();
        let tcp = TcpStream::connect(server.local_addr()).await.unwrap();
        let mut stream = TlsStream::client(tcp, client_config(true).unwrap()).unwrap();
        timeout(Duration::from_secs(2), stream.finish_handshake())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stream.alpn(), Some(b"coap".as_slice()));
        let body = br#"{"method":"rpc"}"#;
        let (code, token, payload) = exchange(&mut stream, body).await;
        assert_eq!(code, CODE_CONTENT);
        assert_eq!(token, [0x42]);
        assert_eq!(payload, body);
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        println!("witness coaps+tcp: alpn coap, csm 00 e1");
        server.shutdown().await;
    }
}
