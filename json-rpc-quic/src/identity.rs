//! PEM identity and the profiled server endpoint.
//!
//! [`quic_identity_from_pem`] reads bytes and returns the certificate chain
//! and the private key. [`quic_endpoint`] is the step that binds a UDP socket.

use std::{net::SocketAddr, sync::Arc};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::QUIC_ALPN;
use crate::profile::{QuicProfile, apply_quic_profile};

/// Owned QUIC certificate chain and private key.
pub struct QuicIdentity {
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

/// PEM or endpoint setup that could not finish.
#[derive(Debug)]
pub struct QuicPemError {
    message: String,
}

impl QuicPemError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for QuicPemError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for QuicPemError {}

/// Read a QUIC identity from PEM bytes.
///
/// `cert_pem` holds one or more `CERTIFICATE` blocks. `key_pem` holds one
/// private key. This function has no socket argument.
///
/// # Errors
///
/// An empty slice, or a PEM document with no certificate or no private key.
pub fn quic_identity_from_pem(
    cert_pem: &[u8],
    key_pem: &[u8],
) -> Result<QuicIdentity, QuicPemError> {
    Ok(QuicIdentity {
        certs: certificates(cert_pem)?,
        key: private_key(key_pem)?,
    })
}

/// Bind `addr` and build a server [`quinn::Endpoint`] for [`crate::serve`].
///
/// This calls [`quic_endpoint_with_alpn`] with [`QUIC_ALPN`].
///
/// # Errors
///
/// The profile, the TLS stack, the runtime, or the UDP socket refused the endpoint.
pub fn quic_endpoint(
    addr: SocketAddr,
    identity: QuicIdentity,
) -> Result<quinn::Endpoint, QuicPemError> {
    quic_endpoint_with_alpn(addr, identity, QUIC_ALPN)
}

/// Bind `addr` and build a server [`quinn::Endpoint`] that advertises `alpn`.
///
/// [`apply_quic_profile`] runs with [`QuicProfile::default`] before
/// [`quinn::Endpoint::new`]. That profile leaves early data off, so the TLS
/// config sets `max_early_data_size` to 0. `u32::MAX` is used only when the
/// profile that builds the endpoint has `zero_rtt` set. TLS 1.3 is the only
/// protocol version. The socket is a nonblocking [`std::net::UdpSocket`]
/// passed to [`quinn::Endpoint::new`].
///
/// # Errors
///
/// `alpn` is empty, the certificate chain is empty, or the profile, the TLS
/// stack, the runtime, or the UDP socket refused the endpoint. An empty `alpn`
/// returns before a socket is opened.
pub fn quic_endpoint_with_alpn(
    addr: SocketAddr,
    identity: QuicIdentity,
    alpn: &[u8],
) -> Result<quinn::Endpoint, QuicPemError> {
    if alpn.is_empty() {
        return Err(QuicPemError::new("empty ALPN"));
    }
    if identity.certs.is_empty() {
        return Err(QuicPemError::new("empty PEM"));
    }
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(|error| QuicPemError::new(error.to_string()))?
    .with_no_client_auth()
    .with_single_cert(identity.certs, identity.key)
    .map_err(|error| QuicPemError::new(error.to_string()))?;
    tls.alpn_protocols = vec![alpn.to_vec()];
    let profile = QuicProfile::default();
    tls.max_early_data_size = early_data_limit(profile.zero_rtt);

    let mut endpoint_config = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    apply_quic_profile(&mut endpoint_config, &mut transport, &profile)
        .map_err(|error| QuicPemError::new(error.to_string()))?;
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
        .map_err(|error| QuicPemError::new(error.to_string()))?;
    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    server_config.transport_config(Arc::new(transport));

    let runtime = quinn::default_runtime()
        .ok_or_else(|| QuicPemError::new("tokio runtime is not running"))?;
    let socket =
        std::net::UdpSocket::bind(addr).map_err(|error| QuicPemError::new(error.to_string()))?;
    socket
        .set_nonblocking(true)
        .map_err(|error| QuicPemError::new(error.to_string()))?;
    quinn::Endpoint::new(endpoint_config, Some(server_config), socket, runtime)
        .map_err(|error| QuicPemError::new(error.to_string()))
}

fn early_data_limit(zero_rtt: bool) -> u32 {
    if zero_rtt { u32::MAX } else { 0 }
}

fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, QuicPemError> {
    if pem.is_empty() {
        return Err(QuicPemError::new("empty PEM"));
    }
    let mut certs = Vec::new();
    for item in CertificateDer::pem_slice_iter(pem) {
        certs.push(item.map_err(|error| QuicPemError::new(error.to_string()))?);
    }
    if certs.is_empty() {
        return Err(QuicPemError::new("empty PEM"));
    }
    Ok(certs)
}

fn private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, QuicPemError> {
    if pem.is_empty() {
        return Err(QuicPemError::new("empty PEM"));
    }
    PrivateKeyDer::from_pem_slice(pem).map_err(|error| QuicPemError::new(error.to_string()))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    use super::{QuicIdentity, early_data_limit, quic_endpoint_with_alpn, quic_identity_from_pem};
    use crate::QuicProfile;

    #[test]
    fn empty_pem_is_an_error_before_a_socket() {
        assert_empty(b"", b"");
        assert_empty(b"", b"not-empty");
        assert_empty(b"not-empty", b"");
    }

    #[test]
    fn default_profile_sets_early_data_limit_to_zero() {
        let profile = QuicProfile::default();
        assert!(!profile.zero_rtt);
        assert_eq!(early_data_limit(profile.zero_rtt), 0);
        assert_eq!(early_data_limit(true), u32::MAX);
    }

    #[test]
    fn empty_alpn_is_an_error_before_a_socket() {
        let identity = QuicIdentity {
            certs: Vec::new(),
            key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(vec![1_u8])),
        };
        let addr = SocketAddr::from(([127, 0, 0, 1], 9));
        match quic_endpoint_with_alpn(addr, identity, b"") {
            Ok(_) => panic!("empty ALPN"),
            Err(error) => assert!(error.to_string().contains("empty ALPN")),
        }
    }

    fn assert_empty(cert_pem: &[u8], key_pem: &[u8]) {
        match quic_identity_from_pem(cert_pem, key_pem) {
            Ok(_) => panic!("empty PEM"),
            Err(error) => assert!(error.to_string().contains("empty PEM")),
        }
    }
}
