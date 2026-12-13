//! PEM identity and the profiled server endpoint.
//!
//! [`quic_identity_from_pem`] reads bytes and returns the certificate chain
//! and the private key. [`quic_endpoint`] is the step that binds a UDP socket.
//! [`quic_endpoint_with_client_roots`] is that same endpoint and also requires
//! a client certificate that chains to the supplied roots.

use std::{net::SocketAddr, sync::Arc};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::QUIC_ALPN;
use crate::profile::{
    QuicCongestion, QuicProfile, apply_quic_profile, bbr_endpoint, cubic_endpoint,
};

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

/// Bind `addr` and build a server endpoint for [`crate::serve`].
///
/// This calls [`quic_endpoint_with_alpn`] with [`QUIC_ALPN`].
///
/// # Errors
///
/// The profile, the TLS stack, or the UDP socket refused the endpoint.
pub fn quic_endpoint(
    addr: SocketAddr,
    identity: QuicIdentity,
) -> Result<crate::engine::Endpoint, QuicPemError> {
    quic_endpoint_with_alpn(addr, identity, QUIC_ALPN)
}

/// Bind `addr` and build a server endpoint that advertises `alpn`.
///
/// [`apply_quic_profile`] runs with [`QuicProfile::default`] before the
/// engine starts. That profile turns early data on, so the TLS config sets
/// `max_early_data_size` to [`u32::MAX`]. The limit is 0 when `zero_rtt` is
/// clear. TLS 1.3 is the only protocol version.
///
/// # Errors
///
/// `alpn` is empty, the certificate chain is empty, or the profile, the TLS
/// stack, or the UDP socket refused the endpoint. An empty `alpn` returns
/// before a socket is opened.
pub fn quic_endpoint_with_alpn(
    addr: SocketAddr,
    identity: QuicIdentity,
    alpn: &[u8],
) -> Result<crate::engine::Endpoint, QuicPemError> {
    quic_endpoint_with_profile(addr, identity, alpn, &QuicProfile::default())
}

/// Bind `addr` with `profile` and advertise `alpn`.
///
/// [`quic_endpoint_with_alpn`] is this function with [`QuicProfile::default`].
///
/// # Errors
///
/// `alpn` is empty, the certificate chain is empty, or the profile, the TLS
/// stack, or the UDP socket refused the endpoint.
pub fn quic_endpoint_with_profile(
    addr: SocketAddr,
    identity: QuicIdentity,
    alpn: &[u8],
    profile: &QuicProfile,
) -> Result<crate::engine::Endpoint, QuicPemError> {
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
    open_profiled_server(addr, tls, profile.clone())
}

/// Bind `addr` and require a client certificate that chains to `roots_pem`.
///
/// `roots_pem` is one or more `CERTIFICATE` blocks. [`quic_endpoint_with_alpn`]
/// does not ask for a client certificate. This function uses
/// `WebPkiClientVerifier` on the `ring` provider and TLS 1.3 only.
/// `allow_unauthenticated` is not called, so a client without a certificate
/// does not finish the handshake. [`apply_quic_profile`] runs once with
/// [`QuicProfile::default`] before the engine starts. Early data is on:
/// `max_early_data_size` is [`u32::MAX`]. The PEM bytes are not copied into the error.
///
/// # Errors
///
/// `empty ALPN` when `alpn` is empty. `empty PEM` when the server chain is
/// empty, or when `roots_pem` is empty, holds no certificate, or does not
/// parse. Those checks return before a socket is opened.
pub fn quic_endpoint_with_client_roots(
    addr: SocketAddr,
    identity: QuicIdentity,
    alpn: &[u8],
    roots_pem: &[u8],
) -> Result<crate::engine::Endpoint, QuicPemError> {
    if alpn.is_empty() {
        return Err(QuicPemError::new("empty ALPN"));
    }
    if identity.certs.is_empty() {
        return Err(QuicPemError::new("empty PEM"));
    }
    let roots = client_root_store(roots_pem)?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::clone(&provider),
    )
    .build()
    .map_err(|error| QuicPemError::new(error.to_string()))?;
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|error| QuicPemError::new(error.to_string()))?
        .with_client_cert_verifier(verifier)
        .with_single_cert(identity.certs, identity.key)
        .map_err(|error| QuicPemError::new(error.to_string()))?;
    tls.alpn_protocols = vec![alpn.to_vec()];
    open_profiled_server(addr, tls, QuicProfile::default())
}

/// Bind `addr` with a caller-built TLS config and `profile`.
///
/// The TLS config keeps the early-data limit the caller set.
///
/// # Errors
///
/// The profile, the TLS stack, or the UDP socket refused the endpoint.
pub fn quic_server_from_tls(
    addr: SocketAddr,
    tls: rustls::ServerConfig,
    profile: &QuicProfile,
) -> Result<crate::engine::Endpoint, QuicPemError> {
    start_server(addr, tls, profile.clone())
}

fn open_profiled_server(
    addr: SocketAddr,
    mut tls: rustls::ServerConfig,
    profile: QuicProfile,
) -> Result<crate::engine::Endpoint, QuicPemError> {
    tls.max_early_data_size = early_data_limit(profile.zero_rtt);
    start_server(addr, tls, profile)
}

fn start_server(
    addr: SocketAddr,
    tls: rustls::ServerConfig,
    profile: QuicProfile,
) -> Result<crate::engine::Endpoint, QuicPemError> {
    let report = apply_quic_profile(&profile).map_err(|error| QuicPemError::new(error.to_string()))?;
    s2n_quic::path_witness::set_server_offers_v2(profile.version_2);
    s2n_quic::path_witness::set_ack_frequency(profile.ack_frequency);
    s2n_quic::path_witness::set_server_multipath(profile.multipath);
    let builder = s2n_quic::Server::builder()
        .with_tls(s2n_quic::provider::tls::rustls::Server::from(tls))
        .map_err(|error| QuicPemError::new(error.to_string()))?
        .with_io(addr)
        .map_err(|error| QuicPemError::new(error.to_string()))?;
    let server = match report.congestion() {
        QuicCongestion::Bbr => {
            let builder = builder
                .with_congestion_controller(bbr_endpoint())
                .map_err(|error| QuicPemError::new(error.to_string()))?;
            if profile.datagrams {
                builder
                    .with_datagram(s2n_quic::provider::datagram::default::Endpoint::default())
                    .map_err(|error| QuicPemError::new(error.to_string()))?
                    .start()
                    .map_err(|error| QuicPemError::new(error.to_string()))?
            } else {
                builder
                    .start()
                    .map_err(|error| QuicPemError::new(error.to_string()))?
            }
        }
        QuicCongestion::Cubic | QuicCongestion::NewReno => {
            let builder = builder
                .with_congestion_controller(cubic_endpoint())
                .map_err(|error| QuicPemError::new(error.to_string()))?;
            if profile.datagrams {
                builder
                    .with_datagram(s2n_quic::provider::datagram::default::Endpoint::default())
                    .map_err(|error| QuicPemError::new(error.to_string()))?
                    .start()
                    .map_err(|error| QuicPemError::new(error.to_string()))?
            } else {
                builder
                    .start()
                    .map_err(|error| QuicPemError::new(error.to_string()))?
            }
        }
    };
    Ok(crate::engine::Endpoint::server(server, profile))
}

/// Trust anchors for client certificates. A bad document is `empty PEM` and
/// the bytes are not part of the error.
fn client_root_store(pem: &[u8]) -> Result<rustls::RootCertStore, QuicPemError> {
    if pem.is_empty() {
        return Err(QuicPemError::new("empty PEM"));
    }
    let mut roots = rustls::RootCertStore::empty();
    let mut found = false;
    for item in CertificateDer::pem_slice_iter(pem) {
        let cert = item.map_err(|_| QuicPemError::new("empty PEM"))?;
        found = true;
        if roots.add(cert).is_err() {
            return Err(QuicPemError::new("empty PEM"));
        }
    }
    if !found || roots.is_empty() {
        return Err(QuicPemError::new("empty PEM"));
    }
    Ok(roots)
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

    use super::{
        QuicIdentity, early_data_limit, quic_endpoint_with_alpn, quic_endpoint_with_client_roots,
        quic_identity_from_pem,
    };
    use crate::QuicProfile;

    #[test]
    fn empty_pem_is_an_error_before_a_socket() {
        assert_empty(b"", b"");
        assert_empty(b"", b"not-empty");
        assert_empty(b"not-empty", b"");
    }

    #[test]
    fn default_profile_sets_early_data_limit_to_the_maximum() {
        let profile = QuicProfile::default();
        assert!(profile.zero_rtt);
        assert_eq!(early_data_limit(profile.zero_rtt), u32::MAX);
        assert_eq!(early_data_limit(false), 0);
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

    #[test]
    fn client_roots_empty_inputs_return_before_a_socket() {
        let addr = SocketAddr::from(([127, 0, 0, 1], 9));
        let empty = || QuicIdentity {
            certs: Vec::new(),
            key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(vec![1_u8])),
        };
        match quic_endpoint_with_client_roots(addr, empty(), b"", b"") {
            Ok(_) => panic!("empty ALPN"),
            Err(error) => assert_eq!(error.to_string(), "empty ALPN"),
        }
        match quic_endpoint_with_client_roots(addr, empty(), b"json-rpc", b"") {
            Ok(_) => panic!("empty PEM"),
            Err(error) => assert_eq!(error.to_string(), "empty PEM"),
        }
    }

    fn assert_empty(cert_pem: &[u8], key_pem: &[u8]) {
        match quic_identity_from_pem(cert_pem, key_pem) {
            Ok(_) => panic!("empty PEM"),
            Err(error) => assert!(error.to_string().contains("empty PEM")),
        }
    }
}
