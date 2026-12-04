//! Client roots and the profiled client endpoint.
//!
//! [`QuicClientTrust`] holds the accepted CA certificates and builds a
//! [`quinn::Endpoint`] from that set. Server [`crate::quic_endpoint`] stays a
//! separate constructor: it takes a certificate and a key, not a CA set.

use std::net::Ipv4Addr;
use std::sync::Arc;

use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

use crate::identity::QuicPemError;
use crate::profile::{QuicEndpointReport, QuicProfile, apply_quic_profile};

/// Accepted CA certificates for one QUIC client.
///
/// The empty value has no roots. [`Self::replace_roots`] installs a new set
/// only after every PEM block has been parsed and added. [`Self::endpoint`]
/// binds `0.0.0.0:0` after the profile has been applied.
#[derive(Debug)]
pub struct QuicClientTrust {
    roots: RootCertStore,
}

impl Default for QuicClientTrust {
    fn default() -> Self {
        Self::new()
    }
}

impl QuicClientTrust {
    /// No roots. [`Self::endpoint`] returns `empty PEM` until a replacement succeeds.
    pub fn new() -> Self {
        Self {
            roots: RootCertStore::empty(),
        }
    }

    /// Replace the accepted roots with every certificate in `pem`.
    ///
    /// Success installs that set and drops the previous one. An empty slice,
    /// a document with no certificate, a broken block, or a certificate the
    /// store rejects leaves the previous set in place. Nothing is written
    /// until every block has been added and the new store is non-empty.
    ///
    /// # Errors
    ///
    /// [`QuicPemError`] for an empty slice, no certificate, a PEM block that
    /// does not parse, or a certificate [`RootCertStore::add`] refuses.
    pub fn replace_roots(&mut self, pem: &[u8]) -> Result<(), QuicPemError> {
        if pem.is_empty() {
            return Err(QuicPemError::new("empty PEM"));
        }
        let mut roots = RootCertStore::empty();
        let mut count = 0_usize;
        for item in CertificateDer::pem_slice_iter(pem) {
            let cert = item.map_err(|error| QuicPemError::new(error.to_string()))?;
            roots
                .add(cert)
                .map_err(|error| QuicPemError::new(error.to_string()))?;
            count += 1;
        }
        if count == 0 {
            return Err(QuicPemError::new("empty PEM"));
        }
        self.roots = roots;
        Ok(())
    }

    /// Bind a client endpoint that trusts the accepted roots and advertises `alpn`.
    ///
    /// [`apply_quic_profile`] runs once, with `profile`, before
    /// [`quinn::Endpoint::new`]. The returned report is that call. TLS is 1.3
    /// only, with the `ring` provider. `enable_early_data` is set only when
    /// `profile.zero_rtt` is set. The client does not present a certificate.
    /// The server name stays with [`crate::QuicClientTransport::connect`].
    ///
    /// # Errors
    ///
    /// `empty PEM` when no certificate has been accepted, `empty ALPN` when
    /// `alpn` is empty, or the profile, the TLS stack, the runtime, or the UDP
    /// socket refused the endpoint. Those checks run before [`std::net::UdpSocket::bind`].
    /// A refusal does not clear the roots.
    pub fn endpoint(
        &self,
        alpn: &[u8],
        profile: &QuicProfile,
    ) -> Result<(quinn::Endpoint, QuicEndpointReport), QuicPemError> {
        if self.roots.is_empty() {
            return Err(QuicPemError::new("empty PEM"));
        }
        if alpn.is_empty() {
            return Err(QuicPemError::new("empty ALPN"));
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|error| QuicPemError::new(error.to_string()))?
            .with_root_certificates(self.roots.clone())
            .with_no_client_auth();
        tls.alpn_protocols = vec![alpn.to_vec()];
        if profile.zero_rtt {
            tls.enable_early_data = true;
        }
        let mut endpoint_config = quinn::EndpointConfig::default();
        let mut transport = quinn::TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint_config, &mut transport, profile)
            .map_err(|error| QuicPemError::new(error.to_string()))?;
        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
            .map_err(|error| QuicPemError::new(error.to_string()))?;
        let mut client_config = quinn::ClientConfig::new(Arc::new(crypto));
        client_config.transport_config(Arc::new(transport));
        let runtime = quinn::default_runtime()
            .ok_or_else(|| QuicPemError::new("quic runtime is missing"))?;
        let socket = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
            .map_err(|error| QuicPemError::new(error.to_string()))?;
        socket
            .set_nonblocking(true)
            .map_err(|error| QuicPemError::new(error.to_string()))?;
        let mut endpoint = quinn::Endpoint::new(endpoint_config, None, socket, runtime)
            .map_err(|error| QuicPemError::new(error.to_string()))?;
        endpoint.set_default_client_config(client_config);
        Ok((endpoint, report))
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::time::Duration;

    use super::QuicClientTrust;
    use crate::{
        QUIC_ALPN, QuicClientTransport, QuicExtension, QuicProfile, quic_endpoint,
        quic_identity_from_pem,
    };

    #[tokio::test]
    async fn empty_roots_empty_alpn_and_a_refused_profile_return_before_the_socket() {
        let trust = QuicClientTrust::new();
        assert_eq!(
            trust
                .endpoint(QUIC_ALPN, &QuicProfile::default())
                .unwrap_err()
                .to_string(),
            "empty PEM"
        );
        let mut trust = QuicClientTrust::new();
        assert_eq!(
            trust.replace_roots(b"").unwrap_err().to_string(),
            "empty PEM"
        );
        assert_eq!(
            trust
                .endpoint(QUIC_ALPN, &QuicProfile::default())
                .unwrap_err()
                .to_string(),
            "empty PEM"
        );

        let first = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        trust.replace_roots(first.cert.pem().as_bytes()).unwrap();
        assert_eq!(
            trust
                .endpoint(b"", &QuicProfile::default())
                .unwrap_err()
                .to_string(),
            "empty ALPN"
        );
        let mut refused = QuicProfile::default();
        refused.keep_alive = Some(Duration::from_secs(1));
        let error = trust.endpoint(QUIC_ALPN, &refused).unwrap_err();
        assert!(error.to_string().contains("keep-alive"), "{error}");

        let (_endpoint, report) = trust.endpoint(QUIC_ALPN, &QuicProfile::default()).unwrap();
        assert!(report.unsupported().contains(&QuicExtension::ZeroRtt));
        assert!(report.unsupported().contains(&QuicExtension::Multipath));
    }

    #[tokio::test]
    async fn a_bad_pem_keeps_the_first_ca_and_the_server_name_is_checked() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let first = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
            let other = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
            let mut trust = QuicClientTrust::new();
            trust.replace_roots(first.cert.pem().as_bytes()).unwrap();
            let mut broken = other.cert.pem().into_bytes();
            broken.extend_from_slice(
                b"-----BEGIN CERTIFICATE-----\n****\n-----END CERTIFICATE-----\n",
            );
            assert!(trust.replace_roots(&broken).is_err());
            assert!(trust.replace_roots(b"not-a-certificate").is_err());

            let cert_pem = first.cert.pem();
            let key_pem = first.key_pair.serialize_pem();
            attempt(&cert_pem, &key_pem, &trust, "localhost")
                .await
                .expect("own name");
            let foreign = attempt(&cert_pem, &key_pem, &trust, "other.example").await;
            assert!(foreign.is_err(), "{foreign:?}");

            trust.replace_roots(other.cert.pem().as_bytes()).unwrap();
            let shifted = attempt(&cert_pem, &key_pem, &trust, "localhost").await;
            assert!(shifted.is_err(), "{shifted:?}");
        })
        .await
        .expect("trust");
    }

    async fn attempt(
        cert_pem: &str,
        key_pem: &str,
        trust: &QuicClientTrust,
        name: &str,
    ) -> Result<(), String> {
        let identity = quic_identity_from_pem(cert_pem.as_bytes(), key_pem.as_bytes())
            .map_err(|error| error.to_string())?;
        let server = quic_endpoint(SocketAddr::from(([127, 0, 0, 1], 0)), identity)
            .map_err(|error| error.to_string())?;
        let address = server.local_addr().map_err(|error| error.to_string())?;
        let (endpoint, _report) = trust
            .endpoint(QUIC_ALPN, &QuicProfile::default())
            .map_err(|error| error.to_string())?;
        let incoming = tokio::spawn(async move {
            let Some(incoming) = server.accept().await else {
                return;
            };
            let _ = incoming.await;
        });
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            QuicClientTransport::connect(endpoint, address, name),
        )
        .await;
        incoming.abort();
        match result {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("handshake timed out".to_owned()),
        }
    }
}
