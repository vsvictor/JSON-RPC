//! Client roots and the profiled client endpoint.
//!
//! [`QuicClientTrust`] holds the accepted CA certificates and builds a
//! client endpoint from that set. Server [`crate::quic_endpoint`] stays a
//! separate constructor: it takes a certificate and a key, not a CA set.
//! A client certificate is optional and does not replace the CA set.

use std::net::Ipv4Addr;
use std::sync::Arc;

use rustls::RootCertStore;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::identity::QuicPemError;
use crate::profile::{
    QuicCongestion, QuicEndpointReport, QuicProfile, apply_quic_profile, bbr_endpoint,
    cubic_endpoint,
};

/// Accepted CA certificates for one QUIC client.
///
/// The empty value has no roots and no client certificate. [`Self::replace_roots`]
/// installs a new CA set only after every PEM block has been parsed and added.
/// [`Self::set_client_identity`] installs a client certificate only after both
/// PEM inputs parse and rustls accepts the key. [`Self::endpoint`] binds
/// `0.0.0.0:0` after the profile has been applied.
pub struct QuicClientTrust {
    roots: RootCertStore,
    identity: Option<ClientIdentity>,
}

struct ClientIdentity {
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

impl std::fmt::Debug for QuicClientTrust {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("QuicClientTrust")
            .field("roots", &self.roots)
            .field("identity", &self.identity.is_some())
            .finish()
    }
}

impl Default for QuicClientTrust {
    fn default() -> Self {
        Self::new()
    }
}

impl QuicClientTrust {
    /// No roots and no client certificate.
    ///
    /// [`Self::endpoint`] returns `empty PEM` until a replacement succeeds.
    /// This does not read the operating-system trust store.
    pub fn new() -> Self {
        Self {
            roots: RootCertStore::empty(),
            identity: None,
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

    /// Install a client certificate chain and its private key.
    ///
    /// Both PEM inputs are parsed, and rustls must accept the key, before the
    /// previous identity is replaced. An empty slice, a broken block, or a key
    /// rustls rejects leaves the previous identity in place. [`Self::new`]
    /// starts without an identity. The PEM bytes are not logged.
    ///
    /// # Errors
    ///
    /// [`QuicPemError`] when either slice is empty, a block does not parse, or
    /// rustls rejects the key.
    pub fn set_client_identity(
        &mut self,
        cert_pem: &[u8],
        key_pem: &[u8],
    ) -> Result<(), QuicPemError> {
        let certs = client_certificates(cert_pem)?;
        let key = client_key(key_pem)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        rustls::sign::CertifiedKey::from_der(certs.clone(), key.clone_key(), &provider)
            .map_err(|error| QuicPemError::new(error.to_string()))?;
        self.identity = Some(ClientIdentity { certs, key });
        Ok(())
    }

    /// Add operating-system trust anchors to the accepted set.
    ///
    /// [`Self::new`] and [`Self::endpoint`] do not call this. An empty answer
    /// from the system is an error and leaves the current set in place.
    /// Certificates already accepted stay.
    ///
    /// # Errors
    ///
    /// The system store returned no certificate, or every returned certificate
    /// was refused by [`RootCertStore::add`].
    #[cfg(feature = "native-roots")]
    pub fn load_native_roots(&mut self) -> Result<(), QuicPemError> {
        let loaded = rustls_native_certs::load_native_certs();
        if loaded.certs.is_empty() {
            return Err(QuicPemError::new("empty PEM"));
        }
        let mut roots = self.roots.clone();
        let mut added = 0_usize;
        for cert in loaded.certs {
            if roots.add(cert).is_ok() {
                added += 1;
            }
        }
        if added == 0 {
            return Err(QuicPemError::new("empty PEM"));
        }
        self.roots = roots;
        Ok(())
    }

    /// Bind a client endpoint that trusts the accepted roots and advertises `alpn`.
    ///
    /// [`apply_quic_profile`] runs once, with `profile`, before the engine
    /// starts. The returned report is that call. TLS is 1.3 only, with the
    /// `ring` provider. `enable_early_data` is set only when `profile.zero_rtt`
    /// is set. Without an identity the client config calls `with_no_client_auth`.
    /// With an identity it calls `with_client_auth_cert`. An identity does not
    /// stand in for roots: an empty CA set is still `empty PEM` before the
    /// socket is opened. The server name stays with
    /// [`crate::QuicClientTransport::connect`].
    ///
    /// # Errors
    ///
    /// `empty PEM` when no certificate has been accepted, `empty ALPN` when
    /// `alpn` is empty, or the profile, the TLS stack, or the UDP socket
    /// refused the endpoint. Those checks run before the engine binds.
    /// A refusal does not clear the roots.
    pub fn endpoint(
        &self,
        alpn: &[u8],
        profile: &QuicProfile,
    ) -> Result<(crate::engine::Endpoint, QuicEndpointReport), QuicPemError> {
        if self.roots.is_empty() {
            return Err(QuicPemError::new("empty PEM"));
        }
        if alpn.is_empty() {
            return Err(QuicPemError::new("empty ALPN"));
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|error| QuicPemError::new(error.to_string()))?
            .with_root_certificates(self.roots.clone());
        let mut tls = match &self.identity {
            Some(identity) => builder
                .with_client_auth_cert(identity.certs.clone(), identity.key.clone_key())
                .map_err(|error| QuicPemError::new(error.to_string()))?,
            None => builder.with_no_client_auth(),
        };
        tls.alpn_protocols = vec![alpn.to_vec()];
        if profile.zero_rtt {
            tls.enable_early_data = true;
        }
        quic_client_from_tls(tls, profile)
    }
}

/// Bind `0.0.0.0:0` with a caller-built TLS config and `profile`.
///
/// The TLS config keeps `enable_early_data` as the caller set it.
///
/// # Errors
///
/// The profile, the TLS stack, or the UDP socket refused the endpoint.
pub fn quic_client_from_tls(
    tls: rustls::ClientConfig,
    profile: &QuicProfile,
) -> Result<(crate::engine::Endpoint, QuicEndpointReport), QuicPemError> {
    let report =
        apply_quic_profile(profile).map_err(|error| QuicPemError::new(error.to_string()))?;
    s2n_quic::path_witness::set_ack_frequency(profile.ack_frequency);
    let builder = s2n_quic::Client::builder()
        .with_tls(s2n_quic::provider::tls::rustls::Client::from(tls))
        .map_err(|error| QuicPemError::new(error.to_string()))?
        .with_io((Ipv4Addr::UNSPECIFIED, 0))
        .map_err(|error| QuicPemError::new(error.to_string()))?;
    let client = match report.congestion() {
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
    Ok((
        crate::engine::Endpoint::client(client, profile.clone()),
        report,
    ))
}

fn client_certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, QuicPemError> {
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

fn client_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, QuicPemError> {
    if pem.is_empty() {
        return Err(QuicPemError::new("empty PEM"));
    }
    PrivateKeyDer::from_pem_slice(pem).map_err(|error| QuicPemError::new(error.to_string()))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::path::Path;
    use std::time::Duration;

    use super::QuicClientTrust;
    use crate::{
        QUIC_ALPN, QuicClientTransport, QuicExtension, QuicProfile, quic_endpoint,
        quic_endpoint_with_client_roots, quic_identity_from_pem,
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
        assert!(!report.unsupported().contains(&QuicExtension::ZeroRtt));
        assert!(!report.unsupported().contains(&QuicExtension::Multipath));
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

    #[tokio::test]
    async fn client_identity_without_roots_is_still_empty_pem() {
        let issued = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let mut trust = QuicClientTrust::new();
        trust
            .set_client_identity(
                issued.cert.pem().as_bytes(),
                issued.key_pair.serialize_pem().as_bytes(),
            )
            .unwrap();
        assert_eq!(
            trust
                .endpoint(QUIC_ALPN, &QuicProfile::default())
                .unwrap_err()
                .to_string(),
            "empty PEM"
        );
    }

    #[tokio::test]
    async fn quic_endpoint_accepts_a_client_without_a_certificate() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let material = issued_material();
            let mut anonymous = QuicClientTrust::new();
            anonymous
                .replace_roots(material.ca_pem.as_bytes())
                .unwrap();
            let opened = attempt(
                &material.server_cert_pem,
                &material.server_key_pem,
                &anonymous,
                "localhost",
            )
            .await;
            assert!(opened.is_ok(), "{opened:?}");
        })
        .await
        .expect("anonymous client");
    }

    #[tokio::test]
    async fn client_cert_signed_by_another_root_is_rejected() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let material = issued_material();
            let other_key = rcgen::KeyPair::generate().unwrap();
            let mut other_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            other_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            other_params.key_usages = vec![
                rcgen::KeyUsagePurpose::KeyCertSign,
                rcgen::KeyUsagePurpose::CrlSign,
            ];
            let other_ca = other_params.self_signed(&other_key).unwrap();
            let client_key = rcgen::KeyPair::generate().unwrap();
            let mut client_params =
                rcgen::CertificateParams::new(vec!["other-client".into()]).unwrap();
            client_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
            client_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
            let client_cert = client_params
                .signed_by(&client_key, &other_ca, &other_key)
                .unwrap();
            let mut trust = QuicClientTrust::new();
            trust
                .replace_roots(material.ca_pem.as_bytes())
                .unwrap();
            trust
                .set_client_identity(
                    client_cert.pem().as_bytes(),
                    client_key.serialize_pem().as_bytes(),
                )
                .unwrap();
            let rejected = handshake(&trust, &material).await;
            assert!(rejected.is_err(), "{rejected:?}");
        })
        .await
        .expect("other root");
    }

    #[test]
    fn empty_client_roots_return_before_the_socket() {
        let material = issued_material();
        let addr = SocketAddr::from(([127, 0, 0, 1], 0));
        let identity = || {
            quic_identity_from_pem(
                material.server_cert_pem.as_bytes(),
                material.server_key_pem.as_bytes(),
            )
            .unwrap()
        };
        for roots in [
            &b""[..],
            b"not-a-certificate".as_slice(),
            b"-----BEGIN CERTIFICATE-----\n****\n-----END CERTIFICATE-----\n".as_slice(),
            b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n".as_slice(),
        ] {
            match quic_endpoint_with_client_roots(addr, identity(), QUIC_ALPN, roots) {
                Ok(_) => panic!("empty PEM"),
                Err(error) => assert_eq!(error.to_string(), "empty PEM"),
            }
        }
    }

    #[tokio::test]
    async fn client_identity_is_presented() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let material = issued_material();
            let mut presenting = QuicClientTrust::new();
            presenting
                .replace_roots(material.ca_pem.as_bytes())
                .unwrap();
            presenting
                .set_client_identity(
                    material.client_cert_pem.as_bytes(),
                    material.client_key_pem.as_bytes(),
                )
                .unwrap();
            let mut anonymous = QuicClientTrust::new();
            anonymous.replace_roots(material.ca_pem.as_bytes()).unwrap();
            let presented = handshake(&presenting, &material).await;
            assert!(presented.is_ok(), "{presented:?}");
            let missing = handshake(&anonymous, &material).await;
            assert!(missing.is_err(), "{missing:?}");
        })
        .await
        .expect("identity");
    }

    #[tokio::test]
    async fn broken_client_pem_keeps_the_previous_identity() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let material = issued_material();
            let mut trust = QuicClientTrust::new();
            trust.replace_roots(material.ca_pem.as_bytes()).unwrap();
            trust
                .set_client_identity(
                    material.client_cert_pem.as_bytes(),
                    material.client_key_pem.as_bytes(),
                )
                .unwrap();
            let first = handshake(&trust, &material).await;
            assert!(first.is_ok(), "{first:?}");

            let mut broken = material.client_cert_pem.clone().into_bytes();
            broken.extend_from_slice(
                b"-----BEGIN CERTIFICATE-----\n****\n-----END CERTIFICATE-----\n",
            );
            assert!(
                trust
                    .set_client_identity(&broken, material.client_key_pem.as_bytes())
                    .is_err()
            );
            assert!(
                trust
                    .set_client_identity(b"", material.client_key_pem.as_bytes())
                    .is_err()
            );
            assert!(
                trust
                    .set_client_identity(material.client_cert_pem.as_bytes(), b"")
                    .is_err()
            );
            let other = rcgen::KeyPair::generate().unwrap();
            assert!(
                trust
                    .set_client_identity(
                        material.client_cert_pem.as_bytes(),
                        other.serialize_pem().as_bytes(),
                    )
                    .is_err()
            );

            let again = handshake(&trust, &material).await;
            assert!(again.is_ok(), "{again:?}");
        })
        .await
        .expect("kept identity");
    }

    #[test]
    fn native_roots_are_off_by_default() {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let manifest = std::fs::read_to_string(manifest_dir.join("Cargo.toml")).unwrap();
        assert!(!default_feature_includes(&manifest, "native-roots"));
        assert!(dependency_is_optional(&manifest, "rustls-native-certs"));

        let mut source = String::new();
        read_sources(&manifest_dir.join("src"), &mut source);
        for banned in [
            format!("{}()", "dangerous"),
            format!("with_{}_verifier", "platform"),
            format!("rustls_{}_verifier", "platform"),
            format!("webpki_{}", "roots"),
        ] {
            assert!(!source.contains(&banned), "{banned}");
        }
        let native = format!("rustls_{}_certs", "native");
        assert!(source.contains(&native));
        assert!(!without_native_roots_items(&source).contains(&native));
    }

    struct Issued {
        ca_pem: String,
        server_cert_pem: String,
        server_key_pem: String,
        client_cert_pem: String,
        client_key_pem: String,
    }

    fn issued_material() -> Issued {
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::CrlSign,
        ];
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "json-rpc-ca");
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let server_key = rcgen::KeyPair::generate().unwrap();
        let mut server_params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        server_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        server_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        let server_cert = server_params
            .signed_by(&server_key, &ca_cert, &ca_key)
            .unwrap();

        let client_key = rcgen::KeyPair::generate().unwrap();
        let mut client_params =
            rcgen::CertificateParams::new(vec!["json-rpc-client".into()]).unwrap();
        client_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        client_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        let client_cert = client_params
            .signed_by(&client_key, &ca_cert, &ca_key)
            .unwrap();

        Issued {
            ca_pem: ca_cert.pem(),
            server_cert_pem: server_cert.pem(),
            server_key_pem: server_key.serialize_pem(),
            client_cert_pem: client_cert.pem(),
            client_key_pem: client_key.serialize_pem(),
        }
    }

    fn server_requiring_client(material: &Issued) -> crate::engine::Endpoint {
        let identity = quic_identity_from_pem(
            material.server_cert_pem.as_bytes(),
            material.server_key_pem.as_bytes(),
        )
        .expect("server identity");
        quic_endpoint_with_client_roots(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            identity,
            QUIC_ALPN,
            material.ca_pem.as_bytes(),
        )
        .expect("endpoint")
    }

    async fn handshake(trust: &QuicClientTrust, material: &Issued) -> Result<(), String> {
        let server = server_requiring_client(material);
        let address = server.local_addr().map_err(|error| error.to_string())?;
        let accepted = tokio::spawn(async move {
            let incoming = match tokio::time::timeout(Duration::from_secs(2), server.accept()).await
            {
                Ok(Some(incoming)) => incoming,
                Ok(None) => return Err("server closed".to_owned()),
                Err(_) => return Err("server timed out".to_owned()),
            };
            incoming
                .accept()
                .map_err(|error| error.to_string())?
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        });
        let client = connect(trust, address, "localhost").await;
        let server_result = accepted.await.map_err(|error| error.to_string())?;
        client?;
        server_result
    }

    async fn connect(
        trust: &QuicClientTrust,
        address: SocketAddr,
        name: &str,
    ) -> Result<(), String> {
        let (endpoint, _report) = trust
            .endpoint(QUIC_ALPN, &QuicProfile::default())
            .map_err(|error| error.to_string())?;
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            QuicClientTransport::connect(endpoint, address, name),
        )
        .await;
        match result {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("handshake timed out".to_owned()),
        }
    }

    fn default_feature_includes(manifest: &str, name: &str) -> bool {
        for line in manifest.lines() {
            let trimmed = line.split('#').next().unwrap_or("").trim();
            let Some(rest) = trimmed.strip_prefix("default") else {
                continue;
            };
            let rest = rest.trim_start();
            if !rest.starts_with('=') {
                continue;
            }
            if rest.contains(&format!("\"{name}\"")) {
                return true;
            }
        }
        false
    }

    fn dependency_is_optional(manifest: &str, name: &str) -> bool {
        manifest.lines().any(|line| {
            let trimmed = line.trim();
            (trimmed.starts_with(&format!("{name} ")) || trimmed.starts_with(&format!("{name}=")))
                && (trimmed.contains("optional = true") || trimmed.contains("optional=true"))
        })
    }

    fn read_sources(dir: &Path, out: &mut String) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                read_sources(&path, out);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                out.push_str(&std::fs::read_to_string(&path).unwrap());
                out.push('\n');
            }
        }
    }

    fn without_native_roots_items(source: &str) -> String {
        let lines: Vec<&str> = source.lines().collect();
        let mut index = 0;
        let mut kept = String::new();
        while index < lines.len() {
            if lines[index].contains("#[cfg(feature = \"native-roots\")]") {
                index += 1;
                let mut depth = 0_i32;
                let mut opened = false;
                while index < lines.len() {
                    let line = lines[index];
                    depth += line.matches('{').count() as i32;
                    depth -= line.matches('}').count() as i32;
                    if line.contains('{') {
                        opened = true;
                    }
                    index += 1;
                    if opened && depth <= 0 {
                        break;
                    }
                }
                continue;
            }
            kept.push_str(lines[index]);
            kept.push('\n');
            index += 1;
        }
        kept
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
            if let Ok(connecting) = incoming.accept() {
                let _ = connecting.await;
            }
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
