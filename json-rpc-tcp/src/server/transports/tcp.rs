//! TCP and TLS listeners. Both use newline documents.

use std::sync::Arc;

use json_rpc_transport::{JsonRpcProtocol, SessionProtocol};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::{TcpListener, TcpStream};

use crate::TLS_ALPN;
use crate::duplex::{Handshake, LineCodec, PlainTcp, RunningTcp, serve_framed};
use crate::profile::{TcpProfile, TcpSocketEnd, apply_tcp_profile};

/// Accept newline-framed JSON-RPC connections.
///
/// # Errors
///
/// Returns the socket error when the listener has no local address.
pub fn serve<P>(listener: TcpListener, protocol: Arc<P>) -> std::io::Result<RunningTcp>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_framed(listener, protocol, LineCodec, PlainTcp, "tcp")
}

/// Accept the same newline framing inside TLS.
///
/// `acceptor` carries the certificate and ALPN. Use [`crate::TLS_ALPN`].
///
/// # Errors
///
/// Returns the socket error when the listener has no local address.
pub fn serve_tls<P>(
    listener: TcpListener,
    protocol: Arc<P>,
    acceptor: tokio_rustls::TlsAcceptor,
) -> std::io::Result<RunningTcp>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_framed(
        listener,
        protocol,
        LineCodec,
        RustlsAccept { acceptor },
        "tls",
    )
}

/// PEM bytes that could not become a [`tokio_rustls::TlsAcceptor`].
#[derive(Debug)]
pub struct TlsPemError {
    message: String,
}

impl TlsPemError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for TlsPemError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for TlsPemError {}

/// Build a [`tokio_rustls::TlsAcceptor`] from PEM bytes.
///
/// `cert_pem` holds one or more `CERTIFICATE` blocks. `key_pem` holds one
/// private key. The acceptor advertises [`TLS_ALPN`]. The bytes stay in
/// memory: this function has no socket argument.
///
/// # Errors
///
/// An empty slice, a PEM document with no certificate or no key, or a
/// certificate the TLS stack refuses.
pub fn tls_acceptor_from_pem(
    cert_pem: &[u8],
    key_pem: &[u8],
) -> Result<tokio_rustls::TlsAcceptor, TlsPemError> {
    tls_acceptor_from_pem_with_alpn(cert_pem, key_pem, TLS_ALPN)
}

/// Build a [`tokio_rustls::TlsAcceptor`] that advertises `alpn`.
///
/// `ws-tls` passes `http/1.1`. Raw `tls` keeps [`TLS_ALPN`] through
/// [`tls_acceptor_from_pem`]. The bytes stay in memory.
///
/// # Errors
///
/// An empty slice, an empty `alpn`, a PEM document with no certificate or no
/// key, or a certificate the TLS stack refuses.
pub fn tls_acceptor_from_pem_with_alpn(
    cert_pem: &[u8],
    key_pem: &[u8],
    alpn: &[u8],
) -> Result<tokio_rustls::TlsAcceptor, TlsPemError> {
    if alpn.is_empty() {
        return Err(TlsPemError::new("empty ALPN"));
    }
    let certs = certificates(cert_pem)?;
    let key = private_key(key_pem)?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let versions: &[&rustls::SupportedProtocolVersion] =
        &[&rustls::version::TLS12, &rustls::version::TLS13];
    let mut server = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|error| TlsPemError::new(error.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|error| TlsPemError::new(error.to_string()))?;
    server.alpn_protocols = vec![alpn.to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(server)))
}

fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, TlsPemError> {
    if pem.is_empty() {
        return Err(TlsPemError::new("empty PEM"));
    }
    let mut certs = Vec::new();
    for item in CertificateDer::pem_slice_iter(pem) {
        certs.push(item.map_err(|error| TlsPemError::new(error.to_string()))?);
    }
    if certs.is_empty() {
        return Err(TlsPemError::new("empty PEM"));
    }
    Ok(certs)
}

fn private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, TlsPemError> {
    if pem.is_empty() {
        return Err(TlsPemError::new("empty PEM"));
    }
    PrivateKeyDer::from_pem_slice(pem).map_err(|error| TlsPemError::new(error.to_string()))
}

#[derive(Clone)]
struct RustlsAccept {
    acceptor: tokio_rustls::TlsAcceptor,
}

impl Handshake for RustlsAccept {
    type Io = tokio_rustls::server::TlsStream<TcpStream>;

    async fn handshake(&self, stream: TcpStream) -> std::io::Result<Self::Io> {
        apply_tcp_profile(
            &socket2::SockRef::from(&stream),
            &TcpProfile::default(),
            TcpSocketEnd::Established,
        )?;
        self.acceptor.accept(stream).await
    }
}

#[cfg(test)]
mod tests {
    use super::tls_acceptor_from_pem;

    #[test]
    fn empty_pem_is_an_error_before_a_socket() {
        assert_empty(b"", b"");
        assert_empty(b"", b"not-empty");
        assert_empty(b"not-empty", b"");
    }

    fn assert_empty(cert_pem: &[u8], key_pem: &[u8]) {
        match tls_acceptor_from_pem(cert_pem, key_pem) {
            Ok(_) => panic!("empty PEM"),
            Err(error) => assert!(error.to_string().contains("empty PEM")),
        }
    }
}
