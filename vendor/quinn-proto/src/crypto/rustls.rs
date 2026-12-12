use std::{
    any::Any,
    collections::HashMap,
    io, str,
    sync::{Arc, Mutex},
};

#[cfg(all(feature = "aws-lc-rs", not(feature = "ring")))]
use aws_lc_rs::aead;
use bytes::BytesMut;
#[cfg(feature = "ring")]
use ring::aead;
pub use rustls::Error;
#[cfg(feature = "__rustls-post-quantum-test")]
use rustls::NamedGroup;
use rustls::{
    self, CipherSuite,
    client::danger::ServerCertVerifier,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
    quic::{Connection, HeaderProtectionKey, KeyChange, PacketKey, Secrets, Suite, Version},
};
#[cfg(feature = "platform-verifier")]
use rustls_platform_verifier::BuilderVerifierExt;

use crate::{
    ConnectError, ConnectionId, Side, TransportError, TransportErrorCode,
    crypto::{
        self, CryptoError, ExportKeyingMaterialError, HeaderKey, KeyPair, Keys, UnsupportedVersion,
    },
    transport_parameters::TransportParameters,
};

impl From<Side> for rustls::Side {
    fn from(s: Side) -> Self {
        match s {
            Side::Client => Self::Client,
            Side::Server => Self::Server,
        }
    }
}

/// A rustls TLS session
pub struct TlsSession {
    /// Version passed to rustls. Handshake and 1-RTT labels follow it.
    version: Version,
    /// Version used for Initial salt. Compatible negotiation keeps this on the
    /// original version while `version` is QUIC version 2.
    initial_version: Version,
    got_handshake_data: bool,
    next_secrets: Option<Secrets>,
    inner: Connection,
    suite: Suite,
    /// Client session cache that records the QUIC version of each ticket.
    /// `None` on the server.
    tickets: Option<Arc<VersionedSessionStore>>,
}

impl TlsSession {
    fn side(&self) -> Side {
        match self.inner {
            Connection::Client(_) => Side::Client,
            Connection::Server(_) => Side::Server,
        }
    }
}

impl crypto::Session for TlsSession {
    fn initial_keys(&self, dst_cid: &ConnectionId, side: Side) -> Keys {
        // `version` stays the rustls session version. Initial salt uses
        // `initial_version`, which compatible negotiation can move independently.
        let _ = self.version;
        initial_keys(self.initial_version, *dst_cid, side, &self.suite)
    }

    fn set_initial_version(&mut self, version: u32) {
        if let Ok(version) = interpret_version(version) {
            self.initial_version = version;
        }
    }

    fn set_ticket_version(&mut self, version: u32) {
        if let Some(tickets) = &self.tickets {
            tickets.set_active(version);
        }
    }

    fn handshake_data(&self) -> Option<Box<dyn Any>> {
        if !self.got_handshake_data {
            return None;
        }
        Some(Box::new(HandshakeData {
            protocol: self.inner.alpn_protocol().map(|x| x.into()),
            server_name: match self.inner {
                Connection::Client(_) => None,
                Connection::Server(ref session) => session.server_name().map(|x| x.into()),
            },
            #[cfg(feature = "__rustls-post-quantum-test")]
            negotiated_key_exchange_group: self
                .inner
                .negotiated_key_exchange_group()
                .expect("key exchange group is negotiated")
                .name(),
        }))
    }

    /// For the rustls `TlsSession`, the `Any` type is `Vec<rustls::pki_types::CertificateDer>`
    fn peer_identity(&self) -> Option<Box<dyn Any>> {
        self.inner.peer_certificates().map(|v| -> Box<dyn Any> {
            Box::new(
                v.iter()
                    .map(|v| v.clone().into_owned())
                    .collect::<Vec<CertificateDer<'static>>>(),
            )
        })
    }

    fn early_crypto(&self) -> Option<(Box<dyn HeaderKey>, Box<dyn crypto::PacketKey>)> {
        let keys = self.inner.zero_rtt_keys()?;
        Some((Box::new(keys.header), Box::new(keys.packet)))
    }

    fn early_data_accepted(&self) -> Option<bool> {
        match self.inner {
            Connection::Client(ref session) => Some(session.is_early_data_accepted()),
            _ => None,
        }
    }

    fn is_handshaking(&self) -> bool {
        self.inner.is_handshaking()
    }

    fn read_handshake(&mut self, buf: &[u8]) -> Result<bool, TransportError> {
        self.inner.read_hs(buf).map_err(|e| {
            if let Some(alert) = self.inner.alert() {
                TransportError {
                    code: TransportErrorCode::crypto(alert.into()),
                    frame: None,
                    reason: e.to_string(),
                }
            } else {
                TransportError::PROTOCOL_VIOLATION(format!("TLS error: {e}"))
            }
        })?;
        if !self.got_handshake_data {
            // Hack around the lack of an explicit signal from rustls to reflect ClientHello being
            // ready on incoming connections, or ALPN negotiation completing on outgoing
            // connections.
            let have_server_name = match self.inner {
                Connection::Client(_) => false,
                Connection::Server(ref session) => session.server_name().is_some(),
            };
            if self.inner.alpn_protocol().is_some() || have_server_name || !self.is_handshaking() {
                self.got_handshake_data = true;
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn transport_parameters(&self) -> Result<Option<TransportParameters>, TransportError> {
        match self.inner.quic_transport_parameters() {
            None => Ok(None),
            Some(buf) => match TransportParameters::read(self.side(), &mut io::Cursor::new(buf)) {
                Ok(params) => Ok(Some(params)),
                Err(e) => Err(e.into()),
            },
        }
    }

    fn write_handshake(&mut self, buf: &mut Vec<u8>) -> Option<Keys> {
        let keys = match self.inner.write_hs(buf)? {
            KeyChange::Handshake { keys } => keys,
            KeyChange::OneRtt { keys, next } => {
                self.next_secrets = Some(next);
                keys
            }
        };

        Some(Keys {
            header: KeyPair {
                local: Box::new(keys.local.header),
                remote: Box::new(keys.remote.header),
            },
            packet: KeyPair {
                local: Box::new(keys.local.packet),
                remote: Box::new(keys.remote.packet),
            },
        })
    }

    fn next_1rtt_keys(&mut self) -> Option<KeyPair<Box<dyn crypto::PacketKey>>> {
        let secrets = self.next_secrets.as_mut()?;
        let keys = secrets.next_packet_keys();
        Some(KeyPair {
            local: Box::new(keys.local),
            remote: Box::new(keys.remote),
        })
    }

    fn is_valid_retry(&self, orig_dst_cid: &ConnectionId, header: &[u8], payload: &[u8]) -> bool {
        let tag_start = match payload.len().checked_sub(16) {
            Some(x) => x,
            None => return false,
        };

        let mut pseudo_packet =
            Vec::with_capacity(header.len() + payload.len() + orig_dst_cid.len() + 1);
        pseudo_packet.push(orig_dst_cid.len() as u8);
        pseudo_packet.extend_from_slice(orig_dst_cid);
        pseudo_packet.extend_from_slice(header);
        let tag_start = tag_start + pseudo_packet.len();
        pseudo_packet.extend_from_slice(payload);

        let (nonce, key) = retry_integrity(self.initial_version);

        let nonce = aead::Nonce::assume_unique_for_key(nonce);
        let key = aead::LessSafeKey::new(aead::UnboundKey::new(&aead::AES_128_GCM, &key).unwrap());

        let (aad, tag) = pseudo_packet.split_at_mut(tag_start);
        key.open_in_place(nonce, aead::Aad::from(aad), tag).is_ok()
    }

    fn export_keying_material(
        &self,
        output: &mut [u8],
        label: &[u8],
        context: &[u8],
    ) -> Result<(), ExportKeyingMaterialError> {
        self.inner
            .export_keying_material(output, label, Some(context))
            .map_err(|_| ExportKeyingMaterialError)?;
        Ok(())
    }
}

const RETRY_INTEGRITY_KEY_DRAFT: [u8; 16] = [
    0xcc, 0xce, 0x18, 0x7e, 0xd0, 0x9a, 0x09, 0xd0, 0x57, 0x28, 0x15, 0x5a, 0x6c, 0xb9, 0x6b, 0xe1,
];
const RETRY_INTEGRITY_NONCE_DRAFT: [u8; 12] = [
    0xe5, 0x49, 0x30, 0xf9, 0x7f, 0x21, 0x36, 0xf0, 0x53, 0x0a, 0x8c, 0x1c,
];

const RETRY_INTEGRITY_KEY_V1: [u8; 16] = [
    0xbe, 0x0c, 0x69, 0x0b, 0x9f, 0x66, 0x57, 0x5a, 0x1d, 0x76, 0x6b, 0x54, 0xe3, 0x68, 0xc8, 0x4e,
];
const RETRY_INTEGRITY_NONCE_V1: [u8; 12] = [
    0x46, 0x15, 0x99, 0xd3, 0x5d, 0x63, 0x2b, 0xf2, 0x23, 0x98, 0x25, 0xbb,
];

/// RFC 9369 §3.3.3 Retry integrity key.
const RETRY_INTEGRITY_KEY_V2: [u8; 16] = [
    0x8f, 0xb4, 0xb0, 0x1b, 0x56, 0xac, 0x48, 0xe2, 0x60, 0xfb, 0xcb, 0xce, 0xad, 0x7c, 0xcc, 0x92,
];
/// RFC 9369 §3.3.3 Retry integrity nonce.
const RETRY_INTEGRITY_NONCE_V2: [u8; 12] = [
    0xd8, 0x69, 0x69, 0xbc, 0x2d, 0x7c, 0x6d, 0x99, 0x90, 0xef, 0xb0, 0x4a,
];

fn retry_integrity(version: Version) -> ([u8; 12], [u8; 16]) {
    match version {
        Version::V1 => (RETRY_INTEGRITY_NONCE_V1, RETRY_INTEGRITY_KEY_V1),
        Version::V1Draft => (RETRY_INTEGRITY_NONCE_DRAFT, RETRY_INTEGRITY_KEY_DRAFT),
        Version::V2 => (RETRY_INTEGRITY_NONCE_V2, RETRY_INTEGRITY_KEY_V2),
        _ => (RETRY_INTEGRITY_NONCE_V1, RETRY_INTEGRITY_KEY_V1),
    }
}

impl crypto::HeaderKey for Box<dyn HeaderProtectionKey> {
    fn decrypt(&self, pn_offset: usize, packet: &mut [u8]) {
        let (header, sample) = packet.split_at_mut(pn_offset + 4);
        let (first, rest) = header.split_at_mut(1);
        let pn_end = Ord::min(pn_offset + 3, rest.len());
        self.decrypt_in_place(
            &sample[..self.sample_size()],
            &mut first[0],
            &mut rest[pn_offset - 1..pn_end],
        )
        .unwrap();
    }

    fn encrypt(&self, pn_offset: usize, packet: &mut [u8]) {
        let (header, sample) = packet.split_at_mut(pn_offset + 4);
        let (first, rest) = header.split_at_mut(1);
        let pn_end = Ord::min(pn_offset + 3, rest.len());
        self.encrypt_in_place(
            &sample[..self.sample_size()],
            &mut first[0],
            &mut rest[pn_offset - 1..pn_end],
        )
        .unwrap();
    }

    fn sample_size(&self) -> usize {
        self.sample_len()
    }
}

/// Authentication data for (rustls) TLS session
pub struct HandshakeData {
    /// The negotiated application protocol, if ALPN is in use
    ///
    /// Guaranteed to be set if a nonempty list of protocols was specified for this connection.
    pub protocol: Option<Vec<u8>>,
    /// The server name specified by the client, if any
    ///
    /// Always `None` for outgoing connections
    pub server_name: Option<String>,
    /// The key exchange group negotiated with the peer
    #[cfg(feature = "__rustls-post-quantum-test")]
    pub negotiated_key_exchange_group: NamedGroup,
}

/// A QUIC-compatible TLS client configuration
///
/// Quinn implicitly constructs a `QuicClientConfig` with reasonable defaults within
/// [`ClientConfig::with_root_certificates()`][root_certs] and [`ClientConfig::with_platform_verifier()`][platform].
/// Alternatively, `QuicClientConfig`'s [`TryFrom`] implementation can be used to wrap around a
/// custom [`rustls::ClientConfig`], in which case care should be taken around certain points:
///
/// - If `enable_early_data` is not set to true, then sending 0-RTT data will not be possible on
///   outgoing connections.
/// - The [`rustls::ClientConfig`] must have TLS 1.3 support enabled for conversion to succeed.
///
/// The object in the `resumption` field of the inner [`rustls::ClientConfig`] determines whether
/// calling `into_0rtt` on outgoing connections returns `Ok` or `Err`. It typically allows
/// `into_0rtt` to proceed if it recognizes the server name, and defaults to an in-memory cache of
/// 256 server names.
///
/// [root_certs]: crate::config::ClientConfig::with_root_certificates()
/// [platform]: crate::config::ClientConfig::with_platform_verifier()
pub struct QuicClientConfig {
    pub(crate) inner: Arc<rustls::ClientConfig>,
    initial: Suite,
    tickets: Arc<VersionedSessionStore>,
}

impl QuicClientConfig {
    #[cfg(feature = "platform-verifier")]
    pub(crate) fn with_platform_verifier() -> Result<Self, Error> {
        // Keep in sync with `inner()` below
        let mut inner = rustls::ClientConfig::builder_with_provider(configured_provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap() // The default providers support TLS 1.3
            .with_platform_verifier()?
            .with_no_client_auth();

        inner.enable_early_data = true;
        let tickets = VersionedSessionStore::new();
        inner.resumption = rustls::client::Resumption::store(tickets.clone());
        Ok(Self {
            // We're confident that the *ring* default provider contains TLS13_AES_128_GCM_SHA256
            initial: initial_suite_from_provider(inner.crypto_provider())
                .expect("no initial cipher suite found"),
            inner: Arc::new(inner),
            tickets,
        })
    }

    /// Initialize a sane QUIC-compatible TLS client configuration
    ///
    /// QUIC requires that TLS 1.3 be enabled. Advanced users can use any [`rustls::ClientConfig`] that
    /// satisfies this requirement.
    pub(crate) fn new(verifier: Arc<dyn ServerCertVerifier>) -> Self {
        let mut inner = Self::inner(verifier);
        let tickets = VersionedSessionStore::new();
        inner.resumption = rustls::client::Resumption::store(tickets.clone());
        Self {
            // We're confident that the *ring* default provider contains TLS13_AES_128_GCM_SHA256
            initial: initial_suite_from_provider(inner.crypto_provider())
                .expect("no initial cipher suite found"),
            inner: Arc::new(inner),
            tickets,
        }
    }

    /// Initialize a QUIC-compatible TLS client configuration with a separate initial cipher suite
    ///
    /// This is useful if you want to avoid the initial cipher suite for traffic encryption.
    pub fn with_initial(
        inner: Arc<rustls::ClientConfig>,
        initial: Suite,
    ) -> Result<Self, NoInitialCipherSuite> {
        match initial.suite.common.suite {
            CipherSuite::TLS13_AES_128_GCM_SHA256 => {
                // Clone so the caller's Arc keeps its own resumption store.
                let mut owned = inner.as_ref().clone();
                let tickets = VersionedSessionStore::new();
                owned.resumption = rustls::client::Resumption::store(tickets.clone());
                Ok(Self {
                    inner: Arc::new(owned),
                    initial,
                    tickets,
                })
            }
            _ => Err(NoInitialCipherSuite { specific: true }),
        }
    }

    pub(crate) fn inner(verifier: Arc<dyn ServerCertVerifier>) -> rustls::ClientConfig {
        // Keep in sync with `with_platform_verifier()` above
        let mut config = rustls::ClientConfig::builder_with_provider(configured_provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap() // The default providers support TLS 1.3
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth();

        config.enable_early_data = true;
        config
    }
}

impl crypto::ClientConfig for QuicClientConfig {
    fn start_session(
        self: Arc<Self>,
        version: u32,
        server_name: &str,
        params: &TransportParameters,
    ) -> Result<Box<dyn crypto::Session>, ConnectError> {
        // Record the active QUIC version before rustls takes a ticket.
        self.tickets.set_active(version);
        let version = interpret_version(version)?;
        Ok(Box::new(TlsSession {
            version,
            initial_version: version,
            got_handshake_data: false,
            next_secrets: None,
            inner: rustls::quic::Connection::Client(
                rustls::quic::ClientConnection::new(
                    self.inner.clone(),
                    version,
                    ServerName::try_from(server_name)
                        .map_err(|_| ConnectError::InvalidServerName(server_name.into()))?
                        .to_owned(),
                    to_vec(params),
                )
                .unwrap(),
            ),
            suite: self.initial,
            tickets: Some(Arc::clone(&self.tickets)),
        }))
    }

    fn ticket_version(&self, server_name: &str) -> Option<u32> {
        self.tickets
            .recorded
            .lock()
            .unwrap()
            .get(server_name)
            .copied()
    }
}

impl TryFrom<rustls::ClientConfig> for QuicClientConfig {
    type Error = NoInitialCipherSuite;

    fn try_from(mut inner: rustls::ClientConfig) -> Result<Self, Self::Error> {
        let tickets = VersionedSessionStore::new();
        inner.resumption = rustls::client::Resumption::store(tickets.clone());
        let initial = initial_suite_from_provider(inner.crypto_provider())
            .ok_or(NoInitialCipherSuite { specific: false })?;
        Ok(Self {
            initial,
            inner: Arc::new(inner),
            tickets,
        })
    }
}

impl TryFrom<Arc<rustls::ClientConfig>> for QuicClientConfig {
    type Error = NoInitialCipherSuite;

    fn try_from(inner: Arc<rustls::ClientConfig>) -> Result<Self, Self::Error> {
        inner.as_ref().clone().try_into()
    }
}

/// The initial cipher suite (AES-128-GCM-SHA256) is not available
///
/// When the cipher suite is supplied `with_initial()`, it must be
/// [`CipherSuite::TLS13_AES_128_GCM_SHA256`]. When the cipher suite is derived from a config's
/// [`CryptoProvider`][provider], that provider must reference a cipher suite with the same ID.
///
/// [provider]: rustls::crypto::CryptoProvider
#[derive(Clone, Debug)]
pub struct NoInitialCipherSuite {
    /// Whether the initial cipher suite was supplied by the caller
    specific: bool,
}

impl std::fmt::Display for NoInitialCipherSuite {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self.specific {
            true => "invalid cipher suite specified",
            false => "no initial cipher suite found",
        })
    }
}

impl std::error::Error for NoInitialCipherSuite {}

/// A QUIC-compatible TLS server configuration
///
/// Quinn implicitly constructs a `QuicServerConfig` with reasonable defaults within
/// [`ServerConfig::with_single_cert()`][single]. Alternatively, `QuicServerConfig`'s [`TryFrom`]
/// implementation or `with_initial` method can be used to wrap around a custom
/// [`rustls::ServerConfig`], in which case care should be taken around certain points:
///
/// - If `max_early_data_size` is not set to `u32::MAX`, the server will not be able to accept
///   incoming 0-RTT data. QUIC prohibits `max_early_data_size` values other than 0 or `u32::MAX`.
/// - The `rustls::ServerConfig` must have TLS 1.3 support enabled for conversion to succeed.
///
/// [single]: crate::config::ServerConfig::with_single_cert()
pub struct QuicServerConfig {
    inner: Arc<rustls::ServerConfig>,
    initial: Suite,
}

impl QuicServerConfig {
    pub(crate) fn new(
        cert_chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<Self, rustls::Error> {
        let inner = Self::inner(cert_chain, key)?;
        Ok(Self {
            // We're confident that the *ring* default provider contains TLS13_AES_128_GCM_SHA256
            initial: initial_suite_from_provider(inner.crypto_provider())
                .expect("no initial cipher suite found"),
            inner: Arc::new(inner),
        })
    }

    /// Initialize a QUIC-compatible TLS client configuration with a separate initial cipher suite
    ///
    /// This is useful if you want to avoid the initial cipher suite for traffic encryption.
    pub fn with_initial(
        inner: Arc<rustls::ServerConfig>,
        initial: Suite,
    ) -> Result<Self, NoInitialCipherSuite> {
        match initial.suite.common.suite {
            CipherSuite::TLS13_AES_128_GCM_SHA256 => Ok(Self { inner, initial }),
            _ => Err(NoInitialCipherSuite { specific: true }),
        }
    }

    /// Initialize a sane QUIC-compatible TLS server configuration
    ///
    /// QUIC requires that TLS 1.3 be enabled, and that the maximum early data size is either 0 or
    /// `u32::MAX`. Advanced users can use any [`rustls::ServerConfig`] that satisfies these
    /// requirements.
    pub(crate) fn inner(
        cert_chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<rustls::ServerConfig, rustls::Error> {
        let mut inner = rustls::ServerConfig::builder_with_provider(configured_provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap() // The *ring* default provider supports TLS 1.3
            .with_no_client_auth()
            .with_single_cert(cert_chain, key)?;

        inner.max_early_data_size = u32::MAX;
        Ok(inner)
    }
}

impl TryFrom<rustls::ServerConfig> for QuicServerConfig {
    type Error = NoInitialCipherSuite;

    fn try_from(inner: rustls::ServerConfig) -> Result<Self, Self::Error> {
        Arc::new(inner).try_into()
    }
}

impl TryFrom<Arc<rustls::ServerConfig>> for QuicServerConfig {
    type Error = NoInitialCipherSuite;

    fn try_from(inner: Arc<rustls::ServerConfig>) -> Result<Self, Self::Error> {
        Ok(Self {
            initial: initial_suite_from_provider(inner.crypto_provider())
                .ok_or(NoInitialCipherSuite { specific: false })?,
            inner,
        })
    }
}

impl crypto::ServerConfig for QuicServerConfig {
    fn start_session(
        self: Arc<Self>,
        version: u32,
        params: &TransportParameters,
    ) -> Box<dyn crypto::Session> {
        // Safe: `start_session()` is never called if `initial_keys()` rejected `version`
        let version = interpret_version(version).unwrap();
        Box::new(TlsSession {
            version,
            initial_version: version,
            got_handshake_data: false,
            next_secrets: None,
            inner: rustls::quic::Connection::Server(
                rustls::quic::ServerConnection::new(self.inner.clone(), version, to_vec(params))
                    .unwrap(),
            ),
            suite: self.initial,
            tickets: None,
        })
    }

    fn initial_keys(
        &self,
        version: u32,
        dst_cid: &ConnectionId,
    ) -> Result<Keys, UnsupportedVersion> {
        let version = interpret_version(version)?;
        Ok(initial_keys(version, *dst_cid, Side::Server, &self.initial))
    }

    fn retry_tag(&self, version: u32, orig_dst_cid: &ConnectionId, packet: &[u8]) -> [u8; 16] {
        // Safe: `start_session()` is never called if `initial_keys()` rejected `version`
        let version = interpret_version(version).unwrap();
        let (nonce, key) = retry_integrity(version);

        let mut pseudo_packet = Vec::with_capacity(packet.len() + orig_dst_cid.len() + 1);
        pseudo_packet.push(orig_dst_cid.len() as u8);
        pseudo_packet.extend_from_slice(orig_dst_cid);
        pseudo_packet.extend_from_slice(packet);

        let nonce = aead::Nonce::assume_unique_for_key(nonce);
        let key = aead::LessSafeKey::new(aead::UnboundKey::new(&aead::AES_128_GCM, &key).unwrap());

        let tag = key
            .seal_in_place_separate_tag(nonce, aead::Aad::from(pseudo_packet), &mut [])
            .unwrap();
        let mut result = [0; 16];
        result.copy_from_slice(tag.as_ref());
        result
    }
}

pub(crate) fn initial_suite_from_provider(
    provider: &Arc<rustls::crypto::CryptoProvider>,
) -> Option<Suite> {
    provider
        .cipher_suites
        .iter()
        .find_map(|cs| match (cs.suite(), cs.tls13()) {
            (rustls::CipherSuite::TLS13_AES_128_GCM_SHA256, Some(suite)) => {
                Some(suite.quic_suite())
            }
            _ => None,
        })
        .flatten()
}

pub(crate) fn configured_provider() -> Arc<rustls::crypto::CryptoProvider> {
    #[cfg(all(feature = "rustls-aws-lc-rs", not(feature = "rustls-ring")))]
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    #[cfg(feature = "rustls-ring")]
    let provider = rustls::crypto::ring::default_provider();
    Arc::new(provider)
}

fn to_vec(params: &TransportParameters) -> Vec<u8> {
    let mut bytes = Vec::new();
    params.write(&mut bytes);
    bytes
}

pub(crate) fn initial_keys(
    version: Version,
    dst_cid: ConnectionId,
    side: Side,
    suite: &Suite,
) -> Keys {
    let keys = suite.keys(&dst_cid, side.into(), version);
    Keys {
        header: KeyPair {
            local: Box::new(keys.local.header),
            remote: Box::new(keys.remote.header),
        },
        packet: KeyPair {
            local: Box::new(keys.local.packet),
            remote: Box::new(keys.remote.packet),
        },
    }
}

impl crypto::PacketKey for Box<dyn PacketKey> {
    fn encrypt(&self, packet: u64, buf: &mut [u8], header_len: usize) {
        self.encrypt_on_path(None, packet, buf, header_len);
    }

    fn encrypt_on_path(
        &self,
        path_id: Option<u32>,
        packet: u64,
        buf: &mut [u8],
        header_len: usize,
    ) {
        let (header, payload_tag) = buf.split_at_mut(header_len);
        let (payload, tag_storage) = payload_tag.split_at_mut(payload_tag.len() - self.tag_len());
        // rustls `Nonce::for_path` is the §2.4 XOR. A missing path id stays on
        // `Nonce::new`, which does not mix a path id in.
        let tag = match path_id {
            Some(path_id) => self
                .encrypt_in_place_for_path(path_id, packet, &*header, payload)
                .unwrap(),
            None => self.encrypt_in_place(packet, &*header, payload).unwrap(),
        };
        tag_storage.copy_from_slice(tag.as_ref());
    }

    fn decrypt(
        &self,
        packet: u64,
        header: &[u8],
        payload: &mut BytesMut,
    ) -> Result<(), CryptoError> {
        self.decrypt_on_path(None, packet, header, payload)
    }

    fn decrypt_on_path(
        &self,
        path_id: Option<u32>,
        packet: u64,
        header: &[u8],
        payload: &mut BytesMut,
    ) -> Result<(), CryptoError> {
        let plain = match path_id {
            Some(path_id) => self.decrypt_in_place_for_path(path_id, packet, header, payload.as_mut()),
            None => self.decrypt_in_place(packet, header, payload.as_mut()),
        }
        .map_err(|_| CryptoError)?;
        let plain_len = plain.len();
        payload.truncate(plain_len);
        Ok(())
    }

    fn tag_len(&self) -> usize {
        (**self).tag_len()
    }

    fn confidentiality_limit(&self) -> u64 {
        (**self).confidentiality_limit()
    }

    fn integrity_limit(&self) -> u64 {
        (**self).integrity_limit()
    }
}

/// Remembers which QUIC version issued each TLS 1.3 ticket.
///
/// A ticket taken for a different version is left in the inner cache, so rustls
/// performs a full handshake and does not install 0-RTT.
struct VersionedSessionStore {
    inner: Arc<rustls::client::ClientSessionMemoryCache>,
    active: Mutex<u32>,
    recorded: Mutex<HashMap<String, u32>>,
}

impl VersionedSessionStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(rustls::client::ClientSessionMemoryCache::new(256)),
            active: Mutex::new(0),
            recorded: Mutex::new(HashMap::new()),
        })
    }

    fn set_active(&self, version: u32) {
        *self.active.lock().unwrap() = version;
    }

    fn allows(&self, server_name: &str) -> bool {
        let recorded = self.recorded.lock().unwrap().get(server_name).copied();
        let active = *self.active.lock().unwrap();
        match recorded {
            Some(version) => version == active,
            None => true,
        }
    }
}

impl std::fmt::Debug for VersionedSessionStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VersionedSessionStore").finish_non_exhaustive()
    }
}

impl rustls::client::ClientSessionStore for VersionedSessionStore {
    fn set_kx_hint(&self, server_name: ServerName<'static>, group: rustls::NamedGroup) {
        self.inner.set_kx_hint(server_name, group);
    }

    fn kx_hint(&self, server_name: &ServerName<'_>) -> Option<rustls::NamedGroup> {
        self.inner.kx_hint(server_name)
    }

    fn set_tls12_session(
        &self,
        server_name: ServerName<'static>,
        value: rustls::client::Tls12ClientSessionValue,
    ) {
        self.inner.set_tls12_session(server_name, value);
    }

    fn tls12_session(
        &self,
        server_name: &ServerName<'_>,
    ) -> Option<rustls::client::Tls12ClientSessionValue> {
        self.inner.tls12_session(server_name)
    }

    fn remove_tls12_session(&self, server_name: &ServerName<'static>) {
        self.inner.remove_tls12_session(server_name);
    }

    fn insert_tls13_ticket(
        &self,
        server_name: ServerName<'static>,
        value: rustls::client::Tls13ClientSessionValue,
    ) {
        let active = *self.active.lock().unwrap();
        self.recorded
            .lock()
            .unwrap()
            .insert(server_name.to_str().into_owned(), active);
        self.inner.insert_tls13_ticket(server_name, value);
    }

    fn take_tls13_ticket(
        &self,
        server_name: &ServerName<'static>,
    ) -> Option<rustls::client::Tls13ClientSessionValue> {
        if !self.allows(&server_name.to_str()) {
            return None;
        }
        self.inner.take_tls13_ticket(server_name)
    }
}

fn interpret_version(version: u32) -> Result<Version, UnsupportedVersion> {
    match version {
        0xff00_001d..=0xff00_0020 => Ok(Version::V1Draft),
        0x0000_0001 | 0xff00_0021..=0xff00_0022 => Ok(Version::V1),
        // RFC 9369. rustls::quic::Version::V2 carries the version-2 Initial salt
        // and the `quicv2` HKDF labels. The provisional code 0x709a50c4 is absent.
        0x6b33_43cf => Ok(Version::V2),
        _ => Err(UnsupportedVersion),
    }
}

#[cfg(test)]
mod version_tests {
    use super::*;

    #[test]
    fn version_2_uses_the_rfc9369_initial_salt() {
        let version = interpret_version(0x6b33_43cf).expect("version 2");
        assert!(matches!(version, Version::V2));
        assert_eq!(RETRY_INTEGRITY_KEY_V2[0], 0x8f);
        assert_eq!(
            RETRY_INTEGRITY_KEY_V2,
            [
                0x8f, 0xb4, 0xb0, 0x1b, 0x56, 0xac, 0x48, 0xe2, 0x60, 0xfb, 0xcb, 0xce, 0xad, 0x7c,
                0xcc, 0x92,
            ]
        );
        assert_eq!(
            RETRY_INTEGRITY_NONCE_V2,
            [
                0xd8, 0x69, 0x69, 0xbc, 0x2d, 0x7c, 0x6d, 0x99, 0x90, 0xef, 0xb0, 0x4a,
            ]
        );

        // RFC 9369 Appendix A.2 client Initial. Header protection matches only
        // when the salt is 0x0dede3def700a6db819381be6e269dcbf9bd2ed9 and the
        // header-protection label is quicv2 hp.
        let cid = ConnectionId::new(&[0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08]);
        let suite = initial_suite_from_provider(&configured_provider()).expect("aes-128-gcm");
        let keys = initial_keys(version, cid, Side::Client, &suite);
        let mut packet = vec![
            0xd3, 0x6b, 0x33, 0x43, 0xcf, 0x08, 0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08,
            0x00, 0x00, 0x44, 0x9e, 0x00, 0x00, 0x00, 0x02, 0xff, 0xe6, 0x7b, 0x6a, 0xbc, 0xdb,
            0x42, 0x98, 0xb4, 0x85, 0xdd, 0x04, 0xde, 0x80, 0x60, 0x71,
        ];
        // 22-byte header; the 4-byte packet number starts at offset 18.
        keys.header.local.encrypt(18, &mut packet);
        assert_eq!(packet[0], 0xd7);
        assert_eq!(&packet[18..22], &[0xa0, 0xc9, 0x5e, 0x82]);
    }

    #[test]
    fn provisional_709a50c4_is_not_a_supported_version() {
        assert_eq!(crate::QUIC_VERSION_2, 0x6b33_43cf);
        assert!(!crate::DEFAULT_SUPPORTED_VERSIONS.contains(&0x709a_50c4));
        assert!(interpret_version(0x709a_50c4).is_err());
        assert!(matches!(
            interpret_version(0x6b33_43cf).unwrap(),
            Version::V2
        ));
    }

    #[test]
    fn path_nonce_round_trips_only_for_the_named_path() {
        let cid = ConnectionId::new(&[0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08]);
        let suite = initial_suite_from_provider(&configured_provider()).expect("aes-128-gcm");
        let client = initial_keys(Version::V1, cid, Side::Client, &suite);
        let server = initial_keys(Version::V1, cid, Side::Server, &suite);
        let header = [0x40u8, 0x01];
        let plain = b"path-nonce";

        let seal = |path: Option<u32>| {
            let mut buf = Vec::new();
            buf.extend_from_slice(&header);
            buf.extend_from_slice(plain);
            buf.resize(buf.len() + client.packet.local.tag_len(), 0);
            client
                .packet
                .local
                .encrypt_on_path(path, 54321, &mut buf, header.len());
            buf
        };

        let plain_ct = seal(None);
        let path0 = seal(Some(0));
        let path3 = seal(Some(3));
        // Path 0 does not change the RFC 9001 ciphertext. Path 3 does.
        assert_eq!(path0, plain_ct);
        assert_ne!(path3, plain_ct);

        let open = |bytes: &[u8], path: Option<u32>| {
            let mut payload = BytesMut::from(&bytes[header.len()..]);
            server
                .packet
                .remote
                .decrypt_on_path(path, 54321, &header, &mut payload)
                .map(|()| payload.to_vec())
        };
        assert_eq!(open(&plain_ct, None).unwrap(), plain);
        assert_eq!(open(&path0, Some(0)).unwrap(), plain);
        assert!(open(&path3, None).is_err());
        assert!(open(&path3, Some(0)).is_err());
        assert_eq!(open(&path3, Some(3)).unwrap(), plain);
    }

    fn client_rustls_config(cert: &CertificateDer<'static>) -> rustls::ClientConfig {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.clone()).unwrap();
        let mut inner = rustls::ClientConfig::builder_with_provider(configured_provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        inner.enable_early_data = true;
        inner
    }

    fn server_quic_config(cert: rcgen::CertifiedKey<rcgen::KeyPair>) -> QuicServerConfig {
        let key = PrivateKeyDer::Pkcs8(cert.signing_key.serialize_der().into());
        QuicServerConfig::new(vec![cert.cert.der().clone()], key).unwrap()
    }

    /// The caller's `Arc` keeps its resumption store. The constructed client
    /// installs the same `VersionedSessionStore` in `tickets` and `resumption`.
    fn caller_arc_keeps_its_store(arc: &Arc<rustls::ClientConfig>, built: &QuicClientConfig) {
        assert_eq!(Arc::strong_count(arc), 1);
        assert!(!format!("{:?}", arc.resumption).contains("VersionedSessionStore"));
        assert!(format!("{:?}", built.inner.resumption).contains("VersionedSessionStore"));
    }

    fn exchange(client: &mut dyn crypto::Session, server: &mut dyn crypto::Session) {
        for _ in 0..12 {
            let mut to_server = Vec::new();
            client.write_handshake(&mut to_server);
            let mut to_client = Vec::new();
            server.write_handshake(&mut to_client);
            if to_server.is_empty() && to_client.is_empty() {
                break;
            }
            if !to_server.is_empty() {
                server
                    .read_handshake(&to_server)
                    .expect("server reads the client flight");
            }
            if !to_client.is_empty() {
                client
                    .read_handshake(&to_client)
                    .expect("client reads the server flight");
            }
        }
    }

    fn ticket_stays_with_the_version_that_recorded_it(
        config: Arc<QuicClientConfig>,
        server: Arc<QuicServerConfig>,
    ) {
        let params = TransportParameters::default();
        let mut client = crypto::ClientConfig::start_session(
            Arc::clone(&config),
            crate::QUIC_VERSION_1,
            "localhost",
            &params,
        )
        .unwrap();
        let mut server_session =
            crypto::ServerConfig::start_session(server, crate::QUIC_VERSION_1, &params);
        exchange(&mut *client, &mut *server_session);
        assert_eq!(
            config
                .tickets
                .recorded
                .lock()
                .unwrap()
                .get("localhost")
                .copied(),
            Some(crate::QUIC_VERSION_1)
        );

        let name = ServerName::try_from("localhost").unwrap();
        config.tickets.set_active(crate::QUIC_VERSION_2);
        assert!(
            rustls::client::ClientSessionStore::take_tls13_ticket(config.tickets.as_ref(), &name)
                .is_none()
        );
        let rejected = crypto::ClientConfig::start_session(
            Arc::clone(&config),
            crate::QUIC_VERSION_2,
            "localhost",
            &params,
        )
        .unwrap();
        assert!(rejected.early_crypto().is_none());
        assert_eq!(
            config
                .tickets
                .recorded
                .lock()
                .unwrap()
                .get("localhost")
                .copied(),
            Some(crate::QUIC_VERSION_1)
        );

        let resumed = crypto::ClientConfig::start_session(
            Arc::clone(&config),
            crate::QUIC_VERSION_1,
            "localhost",
            &params,
        )
        .unwrap();
        assert!(resumed.early_crypto().is_some());
    }

    #[test]
    fn ticket_of_another_quic_version_is_not_taken() {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let der = cert.cert.der().clone();
        let server = Arc::new(server_quic_config(cert));
        let rustls_config = client_rustls_config(&der);
        let suite =
            initial_suite_from_provider(rustls_config.crypto_provider()).expect("aes-128-gcm");
        let arc = Arc::new(rustls_config);
        let via_initial =
            QuicClientConfig::with_initial(Arc::clone(&arc), suite).expect("with_initial");
        caller_arc_keeps_its_store(&arc, &via_initial);
        ticket_stays_with_the_version_that_recorded_it(Arc::new(via_initial), Arc::clone(&server));

        let rustls_config = client_rustls_config(&der);
        let arc = Arc::new(rustls_config);
        let via_arc = QuicClientConfig::try_from(Arc::clone(&arc)).expect("TryFrom<Arc>");
        caller_arc_keeps_its_store(&arc, &via_arc);
        ticket_stays_with_the_version_that_recorded_it(Arc::new(via_arc), server);
    }

    #[cfg(feature = "ring")]
    fn hkdf_label(length: usize, label: &str) -> Vec<u8> {
        let full = format!("tls13 {label}");
        let mut info = Vec::with_capacity(3 + full.len());
        info.extend_from_slice(&(length as u16).to_be_bytes());
        info.push(full.len() as u8);
        info.extend_from_slice(full.as_bytes());
        info.push(0);
        info
    }

    #[cfg(feature = "ring")]
    fn hkdf_expand(prk: &[u8], info: &[u8], out_len: usize) -> Vec<u8> {
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, prk);
        let mut data = Vec::with_capacity(info.len() + 1);
        data.extend_from_slice(info);
        data.push(0x01);
        ring::hmac::sign(&key, &data).as_ref()[..out_len].to_vec()
    }

    #[cfg(feature = "ring")]
    #[test]
    fn appendix_a1_initial_secrets_match_the_published_octets() {
        let salt = hex_literal::hex!("0dede3def700a6db819381be6e269dcbf9bd2ed9");
        let dcid = hex_literal::hex!("8394c8f03e515708");
        let client_in = hex_literal::hex!("00200f746c73313320636c69656e7420696e00");
        let server_in = hex_literal::hex!("00200f746c7331332073657276657220696e00");
        let quicv2_key = hex_literal::hex!("001010746c73313320717569637632206b657900");
        let quicv2_iv = hex_literal::hex!("000c0f746c7331332071756963763220697600");
        let quicv2_hp = hex_literal::hex!("00100f746c7331332071756963763220687000");
        assert_eq!(hkdf_label(32, "client in"), client_in);
        assert_eq!(hkdf_label(32, "server in"), server_in);
        assert_eq!(hkdf_label(16, "quicv2 key"), quicv2_key);
        assert_eq!(hkdf_label(12, "quicv2 iv"), quicv2_iv);
        assert_eq!(hkdf_label(16, "quicv2 hp"), quicv2_hp);

        let hmac_key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &salt);
        let initial = ring::hmac::sign(&hmac_key, &dcid);
        let initial_secret = hex_literal::hex!(
            "2062e8b3cd8d52092614b8071d0aa1fb7c2e3ac193f78b280e72d8f5751f6aba"
        );
        assert_eq!(initial.as_ref(), &initial_secret);

        let client_secret = hkdf_expand(initial.as_ref(), &client_in, 32);
        assert_eq!(
            client_secret,
            hex_literal::hex!(
                "14ec9d6eb9fd7af83bf5a668bc17a7e283766aade7ecd0891f70f9ff7f4bf47b"
            )
        );
        assert_eq!(
            hkdf_expand(&client_secret, &quicv2_key, 16),
            hex_literal::hex!("8b1a0bc121284290a29e0971b5cd045d")
        );
        assert_eq!(
            hkdf_expand(&client_secret, &quicv2_iv, 12),
            hex_literal::hex!("91f73e2351d8fa91660e909f")
        );
        assert_eq!(
            hkdf_expand(&client_secret, &quicv2_hp, 16),
            hex_literal::hex!("45b95e15235d6f45a6b19cbcb0294ba9")
        );

        let server_secret = hkdf_expand(initial.as_ref(), &server_in, 32);
        assert_eq!(
            server_secret,
            hex_literal::hex!(
                "0263db1782731bf4588e7e4d93b7463907cb8cd8200b5da55a8bd488eafc37c1"
            )
        );
        assert_eq!(
            hkdf_expand(&server_secret, &quicv2_key, 16),
            hex_literal::hex!("82db637861d55e1d011f19ea71d5d2a7")
        );
        assert_eq!(
            hkdf_expand(&server_secret, &quicv2_iv, 12),
            hex_literal::hex!("dd13c276499c0249d3310652")
        );
        assert_eq!(
            hkdf_expand(&server_secret, &quicv2_hp, 16),
            hex_literal::hex!("edf6d05c83121201b436e16877593c3a")
        );
    }

    #[cfg(feature = "ring")]
    #[test]
    fn appendix_a2_client_initial_header_matches_the_published_mask() {
        let sample = hex_literal::hex!("ffe67b6abcdb4298b485dd04de806071");
        let unprotected = hex_literal::hex!("d36b3343cf088394c8f03e5157080000449e00000002");
        let protected = hex_literal::hex!("d76b3343cf088394c8f03e5157080000449ea0c95e82");
        let hp = hex_literal::hex!("45b95e15235d6f45a6b19cbcb0294ba9");
        let mask = ring::aead::quic::HeaderProtectionKey::new(&ring::aead::quic::AES_128, &hp)
            .unwrap()
            .new_mask(&sample)
            .unwrap();
        assert_eq!(&mask[..], &hex_literal::hex!("94a0c95e80"));

        let cid = ConnectionId::new(&hex_literal::hex!("8394c8f03e515708"));
        let suite = initial_suite_from_provider(&configured_provider()).expect("aes-128-gcm");
        let keys = initial_keys(Version::V2, cid, Side::Client, &suite);
        let mut packet = unprotected.to_vec();
        packet.extend_from_slice(&sample);
        keys.header.local.encrypt(18, &mut packet);
        assert_eq!(&packet[..protected.len()], &protected);
        assert_eq!(&packet[protected.len()..], &sample);
    }

    #[cfg(feature = "ring")]
    #[test]
    fn appendix_a3_server_initial_matches_the_published_packet() {
        let unprotected = hex_literal::hex!("d16b3343cf0008f067a5502a4262b50040750001");
        let sample = hex_literal::hex!("6f05d8a4398c47089698baeea26b91eb");
        let protected_header = hex_literal::hex!("dc6b3343cf0008f067a5502a4262b5004075d92f");
        let plaintext = hex_literal::hex!(
            "02000000000600405a020000560303eefce7f7b37ba1d1632e96677825ddf73988cfc79825df566dc5430b9a045a1200130100002e00330024001d00209d3c940d89690b84d08a60993c144eca684d1081287c834d5311bcf32bb9da1a002b00020304"
        );
        let protected = hex_literal::hex!(
            "dc6b3343cf0008f067a5502a4262b5004075d92faaf16f05d8a4398c47089698baeea26b91eb761d9b89237bbf87263017915358230035f7fd3945d88965cf17f9af6e16886c61bfc703106fbaf3cb4cfa52382dd16a393e42757507698075b2c984c707f0a0812d8cd5a6881eaf21ceda98f4bd23f6fe1a3e2c43edd9ce7ca84bed8521e2e140"
        );
        let hp = hex_literal::hex!("edf6d05c83121201b436e16877593c3a");
        let mask = ring::aead::quic::HeaderProtectionKey::new(&ring::aead::quic::AES_128, &hp)
            .unwrap()
            .new_mask(&sample)
            .unwrap();
        assert_eq!(&mask[..], &hex_literal::hex!("4dd92e91ea"));

        let cid = ConnectionId::new(&hex_literal::hex!("8394c8f03e515708"));
        let suite = initial_suite_from_provider(&configured_provider()).expect("aes-128-gcm");
        let keys = initial_keys(Version::V2, cid, Side::Server, &suite);
        let mut packet = unprotected.to_vec();
        packet.extend_from_slice(&plaintext);
        packet.resize(packet.len() + keys.packet.local.tag_len(), 0);
        keys.packet.local.encrypt(1, &mut packet, unprotected.len());
        keys.header.local.encrypt(18, &mut packet);
        assert_eq!(&packet[..protected_header.len()], &protected_header);
        assert_eq!(packet, protected);
        assert_eq!(&packet[22..22 + sample.len()], &sample);
    }

    #[cfg(feature = "ring")]
    #[test]
    fn appendix_a4_retry_integrity_includes_the_original_dcid() {
        let packet = hex_literal::hex!(
            "cf6b3343cf0008f067a5502a4262b5746f6b656ec8646ce8bfe33952d955543665dcc7b6"
        );
        let (body, published_tag) = packet.split_at(packet.len() - 16);
        let odcid = ConnectionId::new(&hex_literal::hex!("8394c8f03e515708"));
        assert!(!body.windows(odcid.len()).any(|window| window == odcid.as_ref()));
        let secret = ring::digest::digest(&ring::digest::SHA256, b"QUICv2 retry secret");
        assert_eq!(
            secret.as_ref(),
            &hex_literal::hex!(
                "c4dd2484d681aefa4ff4d69c2c20299984a765a5d3c31982f38fc74162155e9f"
            )
        );
        let key = hkdf_expand(
            secret.as_ref(),
            &hex_literal::hex!("001010746c73313320717569637632206b657900"),
            16,
        );
        let nonce = hkdf_expand(
            secret.as_ref(),
            &hex_literal::hex!("000c0f746c7331332071756963763220697600"),
            12,
        );
        assert_eq!(key, RETRY_INTEGRITY_KEY_V2);
        assert_eq!(nonce, RETRY_INTEGRITY_NONCE_V2);

        let mut aad = Vec::with_capacity(1 + odcid.len() + body.len());
        aad.push(odcid.len() as u8);
        aad.extend_from_slice(&odcid);
        aad.extend_from_slice(body);
        let aead_key = aead::LessSafeKey::new(
            aead::UnboundKey::new(&aead::AES_128_GCM, &key).unwrap(),
        );
        let tag = aead_key
            .seal_in_place_separate_tag(
                aead::Nonce::assume_unique_for_key(nonce.as_slice().try_into().unwrap()),
                aead::Aad::from(aad),
                &mut [],
            )
            .unwrap();
        assert_eq!(tag.as_ref(), published_tag);

        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let signing_key =
            PrivateKeyDer::Pkcs8(cert.signing_key.serialize_der().into());
        let config =
            QuicServerConfig::new(vec![cert.cert.der().clone()], signing_key).unwrap();
        let production = crate::crypto::ServerConfig::retry_tag(
            &config,
            crate::QUIC_VERSION_2,
            &odcid,
            body,
        );
        assert_eq!(production, published_tag);
    }

    #[cfg(feature = "ring")]
    #[test]
    fn appendix_a5_chacha20_short_header_uses_the_quicv2_ku_label() {
        let secret = hex_literal::hex!(
            "9ac312a7f877468ebe69422748ad00a15443f18203a07d6060f688f30f21632b"
        );
        let key_label = hkdf_label(32, "quicv2 key");
        let iv_label = hkdf_label(12, "quicv2 iv");
        let hp_label = hkdf_label(32, "quicv2 hp");
        let ku_label = hkdf_label(32, "quicv2 ku");
        let key = hkdf_expand(&secret, &key_label, 32);
        let iv = hkdf_expand(&secret, &iv_label, 12);
        let hp = hkdf_expand(&secret, &hp_label, 32);
        let ku = hkdf_expand(&secret, &ku_label, 32);
        assert_eq!(
            key,
            hex_literal::hex!(
                "3bfcddd72bcf02541d7fa0dd1f5f9eeea817e09a6963a0e6c7df0f9a1bab90f2"
            )
        );
        assert_eq!(iv, hex_literal::hex!("a6b5bc6ab7dafce30ffff5dd"));
        assert_eq!(
            hp,
            hex_literal::hex!(
                "d659760d2ba434a226fd37b35c69e2da8211d10c4f12538787d65645d5d1b8e2"
            )
        );
        assert_eq!(
            ku,
            hex_literal::hex!(
                "c69374c49e3d2a9466fa689e49d476db5d0dfbc87d32ceeaa6343fd0ae4c7d88"
            )
        );

        let pn = 654360564u64;
        assert_eq!(pn, 0x2700_bff4);
        let mut nonce = [0u8; 12];
        nonce.copy_from_slice(&iv);
        let pn_bytes = (pn as u32).to_be_bytes();
        for (slot, byte) in nonce[8..].iter_mut().zip(pn_bytes) {
            *slot ^= byte;
        }
        assert_eq!(nonce, hex_literal::hex!("a6b5bc6ab7dafce328ff4a29"));

        let unprotected = hex_literal::hex!("4200bff4");
        let aead_key = aead::LessSafeKey::new(
            aead::UnboundKey::new(&aead::CHACHA20_POLY1305, &key).unwrap(),
        );
        let mut plaintext = vec![0x01];
        let tag = aead_key
            .seal_in_place_separate_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(&unprotected[..]),
                &mut plaintext,
            )
            .unwrap();
        let mut ciphertext = plaintext;
        ciphertext.extend_from_slice(tag.as_ref());
        assert_eq!(
            ciphertext,
            hex_literal::hex!("0ae7b6b932bc27d786f4bc2bb20f2162ba")
        );
        let sample = &ciphertext[1..17];
        let mask = ring::aead::quic::HeaderProtectionKey::new(&ring::aead::quic::CHACHA20, &hp)
            .unwrap()
            .new_mask(sample)
            .unwrap();
        assert_eq!(&mask[..], &hex_literal::hex!("97580e32bf"));
        let mut header = unprotected;
        header[0] ^= mask[0] & 0x1f;
        for (slot, byte) in header[1..].iter_mut().zip(&mask[1..]) {
            *slot ^= byte;
        }
        assert_eq!(header, hex_literal::hex!("5558b1c6"));
        let mut packet = header.to_vec();
        packet.extend_from_slice(&ciphertext);
        assert_eq!(
            packet,
            hex_literal::hex!("5558b1c60ae7b6b932bc27d786f4bc2bb20f2162ba")
        );
    }
}
