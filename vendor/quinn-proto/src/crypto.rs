//! Traits and implementations for the QUIC cryptography protocol
//!
//! The protocol logic in Quinn is contained in types that abstract over the actual
//! cryptographic protocol used. This module contains the traits used for this
//! abstraction layer as well as a single implementation of these traits that uses
//! *ring* and rustls to implement the TLS protocol support.
//!
//! Note that usage of any protocol (version) other than TLS 1.3 does not conform to any
//! published versions of the specification, and will not be supported in QUIC v1.

use std::{any::Any, str, sync::Arc};

use bytes::BytesMut;

use crate::{
    ConnectError, Side, TransportError, shared::ConnectionId,
    transport_parameters::TransportParameters,
};

/// Cryptography interface based on *ring*
#[cfg(any(feature = "aws-lc-rs", feature = "ring"))]
pub(crate) mod ring_like;
/// TLS interface based on rustls
#[cfg(any(feature = "rustls-aws-lc-rs", feature = "rustls-ring"))]
pub mod rustls;

/// A cryptographic session (commonly TLS)
pub trait Session: Send + Sync + 'static {
    /// Create the initial set of keys given the client's initial destination ConnectionId
    fn initial_keys(&self, dst_cid: &ConnectionId, side: Side) -> Keys;

    /// Use `version` for Initial salt and header protection.
    ///
    /// Compatible negotiation (RFC 9369 §4.1) starts the TLS session on the
    /// negotiated version and the first flight on the original version. The
    /// default keeps both on the session version.
    fn set_initial_version(&mut self, _version: u32) {}

    /// QUIC version a TLS ticket issued by this session belongs to (RFC 9369 §5).
    fn set_ticket_version(&mut self, _version: u32) {}

    /// Get data negotiated during the handshake, if available
    ///
    /// Returns `None` until the connection emits `HandshakeDataReady`.
    fn handshake_data(&self) -> Option<Box<dyn Any>>;

    /// Get the peer's identity, if available
    fn peer_identity(&self) -> Option<Box<dyn Any>>;

    /// Get the 0-RTT keys if available (clients only)
    ///
    /// On the client side, this method can be used to see if 0-RTT key material is available
    /// to start sending data before the protocol handshake has completed.
    ///
    /// Returns `None` if the key material is not available. This might happen if you have
    /// not connected to this server before.
    fn early_crypto(&self) -> Option<(Box<dyn HeaderKey>, Box<dyn PacketKey>)>;

    /// If the 0-RTT-encrypted data has been accepted by the peer
    fn early_data_accepted(&self) -> Option<bool>;

    /// Returns `true` until the connection is fully established.
    fn is_handshaking(&self) -> bool;

    /// Read bytes of handshake data
    ///
    /// This should be called with the contents of `CRYPTO` frames. If it returns `Ok`, the
    /// caller should call `write_handshake()` to check if the crypto protocol has anything
    /// to send to the peer. This method will only return `true` the first time that
    /// handshake data is available. Future calls will always return false.
    ///
    /// On success, returns `true` iff `self.handshake_data()` has been populated.
    fn read_handshake(&mut self, buf: &[u8]) -> Result<bool, TransportError>;

    /// The peer's QUIC transport parameters
    ///
    /// These are only available after the first flight from the peer has been received.
    fn transport_parameters(&self) -> Result<Option<TransportParameters>, TransportError>;

    /// Writes handshake bytes into the given buffer and optionally returns the negotiated keys
    ///
    /// When the handshake proceeds to the next phase, this method will return a new set of
    /// keys to encrypt data with.
    fn write_handshake(&mut self, buf: &mut Vec<u8>) -> Option<Keys>;

    /// Compute keys for the next key update
    fn next_1rtt_keys(&mut self) -> Option<KeyPair<Box<dyn PacketKey>>>;

    /// Verify the integrity of a retry packet
    fn is_valid_retry(&self, orig_dst_cid: &ConnectionId, header: &[u8], payload: &[u8]) -> bool;

    /// Fill `output` with `output.len()` bytes of keying material derived
    /// from the [Session]'s secrets, using `label` and `context` for domain
    /// separation.
    ///
    /// This function will fail, returning [ExportKeyingMaterialError],
    /// if the requested output length is too large.
    fn export_keying_material(
        &self,
        output: &mut [u8],
        label: &[u8],
        context: &[u8],
    ) -> Result<(), ExportKeyingMaterialError>;
}

/// A pair of keys for bidirectional communication
pub struct KeyPair<T> {
    /// Key for encrypting data
    pub local: T,
    /// Key for decrypting data
    pub remote: T,
}

/// A complete set of keys for a certain packet space
pub struct Keys {
    /// Header protection keys
    pub header: KeyPair<Box<dyn HeaderKey>>,
    /// Packet protection keys
    pub packet: KeyPair<Box<dyn PacketKey>>,
}

/// Client-side configuration for the crypto protocol
pub trait ClientConfig: Send + Sync {
    /// Start a client session with this configuration
    fn start_session(
        self: Arc<Self>,
        version: u32,
        server_name: &str,
        params: &TransportParameters,
    ) -> Result<Box<dyn Session>, ConnectError>;

    /// QUIC version recorded for a TLS 1.3 ticket of `server_name`.
    ///
    /// The lookup copies the version and does not take the ticket. The default
    /// is no recorded ticket.
    fn ticket_version(&self, _server_name: &str) -> Option<u32> {
        None
    }
}

/// Server-side configuration for the crypto protocol
pub trait ServerConfig: Send + Sync {
    /// Create the initial set of keys given the client's initial destination ConnectionId
    fn initial_keys(
        &self,
        version: u32,
        dst_cid: &ConnectionId,
    ) -> Result<Keys, UnsupportedVersion>;

    /// Generate the integrity tag for a retry packet
    ///
    /// Never called if `initial_keys` rejected `version`.
    fn retry_tag(&self, version: u32, orig_dst_cid: &ConnectionId, packet: &[u8]) -> [u8; 16];

    /// Start a server session with this configuration
    ///
    /// Never called if `initial_keys` rejected `version`.
    fn start_session(
        self: Arc<Self>,
        version: u32,
        params: &TransportParameters,
    ) -> Box<dyn Session>;
}

/// Keys used to protect packet payloads
pub trait PacketKey: Send + Sync {
    /// Encrypt the packet payload with the given packet number
    fn encrypt(&self, packet: u64, buf: &mut [u8], header_len: usize);
    /// Encrypt one 1-RTT packet.
    ///
    /// `path_id` of `None` keeps the RFC 9001 nonce. `Some` uses the RFC 10069
    /// §2.4 nonce. Path id 0 is the same XOR as RFC 9001.
    fn encrypt_on_path(
        &self,
        path_id: Option<u32>,
        packet: u64,
        buf: &mut [u8],
        header_len: usize,
    ) {
        let _ = path_id;
        self.encrypt(packet, buf, header_len);
    }
    /// Decrypt the packet payload with the given packet number
    fn decrypt(
        &self,
        packet: u64,
        header: &[u8],
        payload: &mut BytesMut,
    ) -> Result<(), CryptoError>;
    /// Decrypt one 1-RTT packet. `None` keeps the RFC 9001 nonce.
    fn decrypt_on_path(
        &self,
        path_id: Option<u32>,
        packet: u64,
        header: &[u8],
        payload: &mut BytesMut,
    ) -> Result<(), CryptoError> {
        let _ = path_id;
        self.decrypt(packet, header, payload)
    }
    /// The length of the AEAD tag appended to packets on encryption
    fn tag_len(&self) -> usize;
    /// Maximum number of packets that may be sent using a single key
    fn confidentiality_limit(&self) -> u64;
    /// Maximum number of incoming packets that may fail decryption before the connection must be
    /// abandoned
    fn integrity_limit(&self) -> u64;
}

/// Keys used to protect packet headers
pub trait HeaderKey: Send + Sync {
    /// Decrypt the given packet's header
    fn decrypt(&self, pn_offset: usize, packet: &mut [u8]);
    /// Encrypt the given packet's header
    fn encrypt(&self, pn_offset: usize, packet: &mut [u8]);
    /// The sample size used for this key's algorithm
    fn sample_size(&self) -> usize;
}

/// A key for signing with HMAC-based algorithms
pub trait HmacKey: Send + Sync {
    /// Method for signing a message
    fn sign(&self, data: &[u8], signature_out: &mut [u8]);
    /// Length of `sign`'s output
    fn signature_len(&self) -> usize;
    /// Method for verifying a message
    fn verify(&self, data: &[u8], signature: &[u8]) -> Result<(), CryptoError>;
}

/// Error returned by [Session::export_keying_material].
///
/// This error occurs if the requested output length is too large.
#[derive(Debug, PartialEq, Eq)]
pub struct ExportKeyingMaterialError;

/// A pseudo random key for HKDF
pub trait HandshakeTokenKey: Send + Sync {
    /// Derive AEAD using hkdf
    fn aead_from_hkdf(&self, random_bytes: &[u8]) -> Box<dyn AeadKey>;
}

/// A key for sealing data with AEAD-based algorithms
pub trait AeadKey {
    /// Method for sealing message `data`
    fn seal(&self, data: &mut Vec<u8>, additional_data: &[u8]) -> Result<(), CryptoError>;
    /// Method for opening a sealed message `data`
    fn open<'a>(
        &self,
        data: &'a mut [u8],
        additional_data: &[u8],
    ) -> Result<&'a mut [u8], CryptoError>;
}

/// RFC 9001 or RFC 10069 §2.4 AEAD nonce.
///
/// `multipath` is true only after both peers have advertised
/// `initial_max_path_id`. The 96-bit path-and-packet number is the 32-bit
/// path id, two zero bits, and the low 62 bits of the packet number. An IV
/// longer than 96 bits left-pads that block with zeros before the XOR.
/// Without `multipath` the path id is not mixed in, which is RFC 9001.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn aead_nonce(iv: &[u8], multipath: bool, path_id: u32, packet_number: u64) -> Vec<u8> {
    let pn = packet_number & ((1u64 << 62) - 1);
    let mut block = [0u8; 12];
    if multipath {
        block[..4].copy_from_slice(&path_id.to_be_bytes());
    }
    block[4..].copy_from_slice(&pn.to_be_bytes());
    let material: &[u8] = if multipath { &block } else { &block[4..] };
    let mut out = vec![0u8; iv.len()];
    let n = material.len().min(iv.len());
    if n > 0 {
        let out_at = iv.len() - n;
        let mat_at = material.len() - n;
        out[out_at..].copy_from_slice(&material[mat_at..]);
    }
    for (byte, iv_byte) in out.iter_mut().zip(iv) {
        *byte ^= iv_byte;
    }
    out
}

/// Generic crypto errors
#[derive(Debug)]
pub struct CryptoError;

/// Error indicating that the specified QUIC version is not supported
#[derive(Debug)]
pub struct UnsupportedVersion;

impl From<UnsupportedVersion> for ConnectError {
    fn from(_: UnsupportedVersion) -> Self {
        Self::UnsupportedVersion
    }
}

#[cfg(test)]
mod tests {
    use super::aead_nonce;

    /// RFC 10069 Figure 3. The same inputs without the extension leave the path id out.
    #[test]
    fn figure_3_nonce_mixes_the_path_id_only_when_multipath_is_negotiated() {
        let iv = [
            0x6b, 0x26, 0x11, 0x4b, 0x9c, 0xba, 0x2b, 0x63, 0xa9, 0xe8, 0xdd, 0x4f,
        ];
        let negotiated = aead_nonce(&iv, true, 3, 54321);
        assert_eq!(
            negotiated,
            [
                0x6b, 0x26, 0x11, 0x48, 0x9c, 0xba, 0x2b, 0x63, 0xa9, 0xe8, 0x09, 0x7e,
            ]
        );
        let plain = aead_nonce(&iv, false, 3, 54321);
        assert_eq!(
            plain,
            [
                0x6b, 0x26, 0x11, 0x4b, 0x9c, 0xba, 0x2b, 0x63, 0xa9, 0xe8, 0x09, 0x7e,
            ]
        );
        assert_ne!(negotiated, plain);
        // Path 0 under the extension is the RFC 9001 nonce.
        assert_eq!(aead_nonce(&iv, true, 0, 54321), plain);
        // The two bits between the path id and the packet number stay zero.
        assert_eq!(aead_nonce(&iv, true, 3, (1u64 << 62) | 54321), negotiated);

        let mut long_iv = [0u8; 16];
        long_iv[0..4].copy_from_slice(&[0xaa, 0xbb, 0xcc, 0xdd]);
        long_iv[4..].copy_from_slice(&iv);
        let long = aead_nonce(&long_iv, true, 3, 54321);
        assert_eq!(&long[..4], &[0xaa, 0xbb, 0xcc, 0xdd]);
        assert_eq!(&long[4..], negotiated.as_slice());
    }
}
