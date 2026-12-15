//! OSCORE for one `serve_coap_oscore` socket. RFC 8613, AES-CCM-16-64-128.
//!
//! The caller supplies the Master Secret, Master Salt, Sender ID, and
//! Recipient ID. [`OscoreContext::new`] leaves the ID Context absent, so
//! HKDF info uses one CBOR nil byte. [`OscoreContext::with_id_context`]
//! stores one context and writes it as a CBOR byte string. The replay
//! window records request Partial IV numbers only, and only after AEAD
//! succeeds.
//!
//! [`OscoreContext::pairwise`] derives one Group OSCORE pairwise context
//! from those group keys. It does not replace `derive`.
//! [`OscoreContext::group`] seals one group-mode POST with the group Sender
//! Key and an Ed25519 countersignature. It does not replace `derive` or
//! [`OscoreContext::pairwise`].

use aes::Aes128;
use ccm::aead::generic_array::GenericArray;
use ccm::aead::{Aead, KeyInit, Payload};
use ccm::{Ccm, consts::U13, consts::U8};
use ed25519_compact::{KeyPair, PublicKey as Ed25519Public, Seed, Signature};
use hkdf::Hkdf;
use json_rpc_transport::TransportError;
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};

use crate::coap::{OscoreOption, OscoreRequest, WireOptions, class_e_plaintext};

const KEY_LEN: usize = 16;
const IV_LEN: usize = 13;
const TAG_LEN: usize = 8;
const SIG_LEN: usize = 64;
const PIV_MAX: usize = 5;
const ID_MAX: usize = 7;
const WINDOW: u64 = 32;
const PIV_LIMIT: u64 = 0x00FF_FFFF_FFFF;

type AesCcm = Ccm<Aes128, U8, U13>;

/// Security context of one listener. Debug and Display do not show key material.
pub struct OscoreContext {
    sender_key: [u8; KEY_LEN],
    recipient_key: [u8; KEY_LEN],
    common_iv: [u8; IV_LEN],
    sender_id: Vec<u8>,
    recipient_id: Vec<u8>,
    /// Absent for [`Self::new`]. Never empty. Debug and Display omit these bytes.
    id_context: Option<Vec<u8>>,
    sender_seq: u64,
    replay: ReplayWindow,
}

impl std::fmt::Debug for OscoreContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OSCORE context")
    }
}

impl std::fmt::Display for OscoreContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OSCORE context")
    }
}

impl OscoreContext {
    /// Derives the sender key, recipient key, and Common IV.
    ///
    /// An empty Master Secret is refused. The salt may be empty. Either
    /// identifier may be empty. An identifier longer than 7 bytes is refused.
    /// ID Context is absent, so HKDF info uses CBOR nil.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the secret is empty, an identifier
    /// does not fit the nonce, or HKDF refuses the length.
    pub fn new(
        master_secret: &[u8],
        master_salt: &[u8],
        sender_id: &[u8],
        recipient_id: &[u8],
    ) -> Result<Self, TransportError> {
        Self::derive(master_secret, master_salt, sender_id, recipient_id, None)
    }

    /// Same derivation as [`Self::new`] with one ID Context in the HKDF info.
    ///
    /// An empty context and a context longer than 255 bytes are refused
    /// before HKDF. The info field is a CBOR byte string, not nil.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the context is empty or longer than
    /// 255 bytes, or when [`Self::new`] would refuse the other inputs.
    pub fn with_id_context(
        master_secret: &[u8],
        master_salt: &[u8],
        sender_id: &[u8],
        recipient_id: &[u8],
        id_context: &[u8],
    ) -> Result<Self, TransportError> {
        if id_context.is_empty() {
            return Err(TransportError::new("OSCORE ID Context is empty"));
        }
        if id_context.len() > 255 {
            return Err(TransportError::new("OSCORE ID Context is longer than 255 bytes"));
        }
        Self::derive(
            master_secret,
            master_salt,
            sender_id,
            recipient_id,
            Some(id_context),
        )
    }

    fn derive(
        master_secret: &[u8],
        master_salt: &[u8],
        sender_id: &[u8],
        recipient_id: &[u8],
        id_context: Option<&[u8]>,
    ) -> Result<Self, TransportError> {
        if master_secret.is_empty() {
            return Err(TransportError::new("OSCORE master secret is empty"));
        }
        if sender_id.len() > ID_MAX || recipient_id.len() > ID_MAX {
            return Err(TransportError::new("OSCORE identifier is longer than 7 bytes"));
        }
        let salt_zeros = [0_u8; 32];
        let salt = if master_salt.is_empty() {
            &salt_zeros[..]
        } else {
            master_salt
        };
        let sender_key = expand(
            master_secret,
            salt,
            &info_array(sender_id, id_context, b"Key", KEY_LEN as u8),
        )?;
        let recipient_key = expand(
            master_secret,
            salt,
            &info_array(recipient_id, id_context, b"Key", KEY_LEN as u8),
        )?;
        let common = expand(
            master_secret,
            salt,
            &info_array(&[], id_context, b"IV", IV_LEN as u8),
        )?;
        let mut sender_key_arr = [0_u8; KEY_LEN];
        let mut recipient_key_arr = [0_u8; KEY_LEN];
        let mut common_iv = [0_u8; IV_LEN];
        sender_key_arr.copy_from_slice(&sender_key);
        recipient_key_arr.copy_from_slice(&recipient_key);
        common_iv.copy_from_slice(&common);
        Ok(Self {
            sender_key: sender_key_arr,
            recipient_key: recipient_key_arr,
            common_iv,
            sender_id: sender_id.to_vec(),
            recipient_id: recipient_id.to_vec(),
            id_context: id_context.map(<[u8]>::to_vec),
            sender_seq: 0,
            replay: ReplayWindow::default(),
        })
    }

    /// Nonce for `id` and a Partial IV, XORed with this Common IV.
    pub(crate) fn nonce_for(&self, id: &[u8], piv: &[u8]) -> Result<[u8; IV_LEN], TransportError> {
        nonce_block(&self.common_iv, id, piv)
    }

    /// Opens a request. The window moves only after AEAD succeeds.
    /// Kid context is compared with this ID Context before AEAD.
    pub(crate) fn open_request(
        &mut self,
        option: &OscoreOption,
        ciphertext: &[u8],
    ) -> Result<OpenedRequest, TransportError> {
        let Some(kid) = &option.kid else {
            return Err(TransportError::new("OSCORE request has no kid"));
        };
        if kid.as_slice() != self.recipient_id.as_slice() {
            return Err(TransportError::new("OSCORE kid does not match"));
        }
        if !id_context_matches(&option.kid_context, &self.id_context) {
            return Err(TransportError::new("OSCORE ID Context does not match"));
        }
        let Some(piv) = &option.piv else {
            return Err(TransportError::new("OSCORE request has no partial IV"));
        };
        let seq = piv_u64(piv)?;
        if !self.replay.check(seq) {
            return Err(TransportError::new("OSCORE replay"));
        }
        let nonce = self.nonce_for(kid, piv)?;
        let aad = aad_bytes(kid, piv);
        let plaintext = aead_open(&self.recipient_key, &nonce, &aad, ciphertext)?;
        self.replay.commit(seq);
        Ok(OpenedRequest {
            plaintext,
            request: OscoreRequest {
                kid: kid.clone(),
                piv: piv.clone(),
            },
        })
    }

    /// Seals a response. `fresh` spends one Sender Sequence Number.
    /// Otherwise the request nonce is reused and the option value is empty.
    pub(crate) fn seal_response(
        &mut self,
        code: u8,
        options: &WireOptions,
        payload: &[u8],
        request: &OscoreRequest,
        fresh: bool,
    ) -> Result<Sealed, TransportError> {
        let aad = aad_bytes(&request.kid, &request.piv);
        let (nonce, header) = if fresh {
            let piv = self.take_piv()?;
            let nonce = self.nonce_for(&self.sender_id, &piv)?;
            (
                nonce,
                OscoreOption {
                    piv: Some(piv),
                    kid: None,
                    kid_context: None,
                },
            )
        } else {
            let nonce = self.nonce_for(&request.kid, &request.piv)?;
            (
                nonce,
                OscoreOption {
                    piv: None,
                    kid: None,
                    kid_context: None,
                },
            )
        };
        let plaintext = class_e_plaintext(code, options, payload)?;
        let ciphertext = aead_seal(&self.sender_key, &nonce, &aad, &plaintext)?;
        Ok(Sealed { header, ciphertext })
    }

    fn take_piv(&mut self) -> Result<Vec<u8>, TransportError> {
        let piv = piv_bytes(self.sender_seq)?;
        self.sender_seq = self.sender_seq.saturating_add(1);
        Ok(piv)
    }

    #[cfg(test)]
    pub(crate) fn set_sender_sequence(&mut self, n: u64) {
        self.sender_seq = n;
    }

    #[cfg(test)]
    pub(crate) fn sender_key(&self) -> &[u8; KEY_LEN] {
        &self.sender_key
    }

    #[cfg(test)]
    pub(crate) fn recipient_key(&self) -> &[u8; KEY_LEN] {
        &self.recipient_key
    }

    #[cfg(test)]
    pub(crate) fn common_iv(&self) -> &[u8; IV_LEN] {
        &self.common_iv
    }

    /// Seals a request with this sender id as the kid and spends one sequence number.
    #[cfg(test)]
    pub(crate) fn seal_request(
        &mut self,
        code: u8,
        options: &WireOptions,
        payload: &[u8],
    ) -> Result<Sealed, TransportError> {
        let plaintext = class_e_plaintext(code, options, payload)?;
        self.seal_request_plaintext(&plaintext)
    }

    /// Seals a caller-supplied plaintext and spends one sequence number.
    ///
    /// The nonce, AAD, option, and sequence spend match [`Self::seal_request`],
    /// including the kid context when this context has one.
    #[cfg(test)]
    pub(crate) fn seal_request_plaintext(
        &mut self,
        plaintext: &[u8],
    ) -> Result<Sealed, TransportError> {
        let piv = self.take_piv()?;
        let nonce = self.nonce_for(&self.sender_id, &piv)?;
        let aad = aad_bytes(&self.sender_id, &piv);
        let ciphertext = aead_seal(&self.sender_key, &nonce, &aad, plaintext)?;
        Ok(Sealed {
            header: self.request_header(piv),
            ciphertext,
        })
    }

    #[cfg(test)]
    fn request_header(&self, piv: Vec<u8>) -> OscoreOption {
        OscoreOption {
            piv: Some(piv),
            kid: Some(self.sender_id.clone()),
            kid_context: self.id_context.clone(),
        }
    }

    /// Opens a response bound to the request kid and Partial IV.
    #[cfg(test)]
    pub(crate) fn open_response(
        &self,
        option: &OscoreOption,
        ciphertext: &[u8],
        request: &OscoreRequest,
    ) -> Result<Vec<u8>, TransportError> {
        let nonce = if let Some(piv) = &option.piv {
            self.nonce_for(&self.recipient_id, piv)?
        } else {
            self.nonce_for(&request.kid, &request.piv)?
        };
        let aad = aad_bytes(&request.kid, &request.piv);
        aead_open(&self.recipient_key, &nonce, &aad, ciphertext)
    }

    /// Pairwise keys for one other group member. RFC 10021 §2.5.1 and §8.
    ///
    /// The group Sender Key and Recipient Key stay the HKDF salts. The IKM
    /// is the caller's Auth Cred, the other member's Auth Cred, and the
    /// X25519 shared secret. A public key that §13.16 does not accept does
    /// not produce a context. Group mode and a set Group Flag are not this
    /// path.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when this context has no ID Context, a key
    /// is not 32 bytes, the public key is not accepted, or HKDF refuses.
    pub(crate) fn pairwise(
        &self,
        own_private: &[u8],
        peer_public: &[u8],
        own_cred: &[u8],
        peer_cred: &[u8],
    ) -> Result<PairwiseContext, TransportError> {
        let Some(gid) = &self.id_context else {
            return Err(TransportError::new("OSCORE ID Context is empty"));
        };
        let shared = x25519_shared(own_private, peer_public)?;
        let sender_info = info_array(&self.sender_id, Some(gid), b"Key", KEY_LEN as u8);
        let recipient_info = info_array(&self.recipient_id, Some(gid), b"Key", KEY_LEN as u8);
        // `expand` takes the IKM, then the salt. The salt is the group key.
        let sender_key = expand(
            &pairwise_ikm(own_cred, peer_cred, &shared),
            &self.sender_key,
            &sender_info,
        )?;
        let recipient_key = expand(
            &pairwise_ikm(peer_cred, own_cred, &shared),
            &self.recipient_key,
            &recipient_info,
        )?;
        let mut sender_key_arr = [0_u8; KEY_LEN];
        let mut recipient_key_arr = [0_u8; KEY_LEN];
        sender_key_arr.copy_from_slice(&sender_key);
        recipient_key_arr.copy_from_slice(&recipient_key);
        Ok(PairwiseContext {
            sender_key: sender_key_arr,
            recipient_key: recipient_key_arr,
            common_iv: self.common_iv,
            sender_id: self.sender_id.clone(),
            recipient_id: self.recipient_id.clone(),
            gid: gid.clone(),
            own_cred: own_cred.to_vec(),
            peer_cred: peer_cred.to_vec(),
            sender_seq: 0,
            replay: ReplayWindow::default(),
        })
    }

    /// Group mode for one other member. RFC 10021 §7.
    ///
    /// Request encryption uses the group Sender Key from [`Self::derive`].
    /// The countersignature is Ed25519. The Signature Encryption Key is
    /// derived like a Sender Key with an empty id and type `SEKey`. A key
    /// that is not 32 bytes does not produce a context. This does not
    /// replace [`Self::derive`] or [`Self::pairwise`].
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when this context has no ID Context, a key
    /// is not 32 bytes, the public key is not accepted, or HKDF refuses.
    pub(crate) fn group(
        &self,
        master_secret: &[u8],
        master_salt: &[u8],
        own_private: &[u8],
        peer_public: &[u8],
        own_cred: &[u8],
        peer_cred: &[u8],
    ) -> Result<GroupContext, TransportError> {
        let Some(gid) = &self.id_context else {
            return Err(TransportError::new("OSCORE ID Context is empty"));
        };
        if own_private.len() != 32 || peer_public.len() != 32 {
            return Err(TransportError::new("OSCORE public key is not accepted"));
        }
        let mut own_seed = [0_u8; 32];
        let mut peer = [0_u8; 32];
        own_seed.copy_from_slice(own_private);
        peer.copy_from_slice(peer_public);
        accept_ed25519(&own_seed, &peer)?;
        if master_secret.is_empty() {
            return Err(TransportError::new("OSCORE master secret is empty"));
        }
        let salt_zeros = [0_u8; 32];
        let salt = if master_salt.is_empty() {
            &salt_zeros[..]
        } else {
            master_salt
        };
        let derived = expand(
            master_secret,
            salt,
            &info_array(&[], Some(gid), b"SEKey", KEY_LEN as u8),
        )?;
        let mut signature_key = [0_u8; KEY_LEN];
        signature_key.copy_from_slice(&derived);
        Ok(GroupContext {
            sender_key: self.sender_key,
            recipient_key: self.recipient_key,
            common_iv: self.common_iv,
            signature_key,
            sender_id: self.sender_id.clone(),
            recipient_id: self.recipient_id.clone(),
            gid: gid.clone(),
            own_seed,
            peer_public: peer,
            own_cred: own_cred.to_vec(),
            peer_cred: peer_cred.to_vec(),
            sender_seq: 0,
            replay: ReplayWindow::default(),
        })
    }
}

/// Plaintext of a request that passed AEAD, plus the binding for the response.
#[derive(Debug)]
pub(crate) struct OpenedRequest {
    pub plaintext: Vec<u8>,
    pub request: OscoreRequest,
}

/// OSCORE option value and ciphertext.
pub(crate) struct Sealed {
    pub header: OscoreOption,
    pub ciphertext: Vec<u8>,
}

/// One pairwise Group OSCORE context. Debug and Display do not show key material.
pub(crate) struct PairwiseContext {
    sender_key: [u8; KEY_LEN],
    recipient_key: [u8; KEY_LEN],
    common_iv: [u8; IV_LEN],
    sender_id: Vec<u8>,
    recipient_id: Vec<u8>,
    gid: Vec<u8>,
    own_cred: Vec<u8>,
    peer_cred: Vec<u8>,
    sender_seq: u64,
    replay: ReplayWindow,
}

impl std::fmt::Debug for PairwiseContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OSCORE context")
    }
}

impl std::fmt::Display for PairwiseContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OSCORE context")
    }
}

impl PairwiseContext {
    /// Seals one unicast request. The Group Flag stays clear.
    pub(crate) fn seal_request(
        &mut self,
        code: u8,
        options: &WireOptions,
        payload: &[u8],
    ) -> Result<Sealed, TransportError> {
        let plaintext = class_e_plaintext(code, options, payload)?;
        let piv = self.take_piv()?;
        let nonce = nonce_block(&self.common_iv, &self.sender_id, &piv)?;
        let header = OscoreOption {
            piv: Some(piv.clone()),
            kid: Some(self.sender_id.clone()),
            kid_context: Some(self.gid.clone()),
        };
        let aad = group_aad_bytes(
            &self.sender_id,
            &piv,
            &self.gid,
            &header.encode(),
            &self.own_cred,
        );
        let ciphertext = aead_seal(&self.sender_key, &nonce, &aad, &plaintext)?;
        Ok(Sealed { header, ciphertext })
    }

    /// Opens one unicast request. The window moves only after AEAD succeeds.
    pub(crate) fn open_request(
        &mut self,
        option: &OscoreOption,
        ciphertext: &[u8],
    ) -> Result<OpenedRequest, TransportError> {
        let Some(kid) = &option.kid else {
            return Err(TransportError::new("OSCORE request has no kid"));
        };
        if kid.as_slice() != self.recipient_id.as_slice() {
            return Err(TransportError::new("OSCORE kid does not match"));
        }
        if option.kid_context.as_deref() != Some(self.gid.as_slice()) {
            return Err(TransportError::new("OSCORE ID Context does not match"));
        }
        let Some(piv) = &option.piv else {
            return Err(TransportError::new("OSCORE request has no partial IV"));
        };
        let seq = piv_u64(piv)?;
        if !self.replay.check(seq) {
            return Err(TransportError::new("OSCORE replay"));
        }
        let nonce = nonce_block(&self.common_iv, kid, piv)?;
        let aad = group_aad_bytes(kid, piv, &self.gid, &option.encode(), &self.peer_cred);
        let plaintext = aead_open(&self.recipient_key, &nonce, &aad, ciphertext)?;
        self.replay.commit(seq);
        Ok(OpenedRequest {
            plaintext,
            request: OscoreRequest {
                kid: kid.clone(),
                piv: piv.clone(),
            },
        })
    }

    /// Seals one response on the request nonce. The option value stays empty,
    /// so the Group Flag stays clear.
    pub(crate) fn seal_response(
        &self,
        code: u8,
        options: &WireOptions,
        payload: &[u8],
        request: &OscoreRequest,
    ) -> Result<Sealed, TransportError> {
        let header = OscoreOption {
            piv: None,
            kid: None,
            kid_context: None,
        };
        let nonce = nonce_block(&self.common_iv, &request.kid, &request.piv)?;
        let aad = group_aad_bytes(
            &request.kid,
            &request.piv,
            &self.gid,
            &header.encode(),
            &self.own_cred,
        );
        let plaintext = class_e_plaintext(code, options, payload)?;
        let ciphertext = aead_seal(&self.sender_key, &nonce, &aad, &plaintext)?;
        Ok(Sealed { header, ciphertext })
    }

    /// Opens one response bound to the request kid and Partial IV.
    pub(crate) fn open_response(
        &self,
        option: &OscoreOption,
        ciphertext: &[u8],
        request: &OscoreRequest,
    ) -> Result<Vec<u8>, TransportError> {
        let nonce = if let Some(piv) = &option.piv {
            nonce_block(&self.common_iv, &self.recipient_id, piv)?
        } else {
            nonce_block(&self.common_iv, &request.kid, &request.piv)?
        };
        let aad = group_aad_bytes(
            &request.kid,
            &request.piv,
            &self.gid,
            &option.encode(),
            &self.peer_cred,
        );
        aead_open(&self.recipient_key, &nonce, &aad, ciphertext)
    }

    fn take_piv(&mut self) -> Result<Vec<u8>, TransportError> {
        let piv = piv_bytes(self.sender_seq)?;
        self.sender_seq = self.sender_seq.saturating_add(1);
        Ok(piv)
    }
}

/// One group-mode context toward one other member. Debug and Display do not
/// show the seed, the Signature Encryption Key, or the group keys.
pub(crate) struct GroupContext {
    sender_key: [u8; KEY_LEN],
    recipient_key: [u8; KEY_LEN],
    common_iv: [u8; IV_LEN],
    signature_key: [u8; KEY_LEN],
    sender_id: Vec<u8>,
    recipient_id: Vec<u8>,
    gid: Vec<u8>,
    own_seed: [u8; 32],
    peer_public: [u8; 32],
    own_cred: Vec<u8>,
    peer_cred: Vec<u8>,
    sender_seq: u64,
    replay: ReplayWindow,
}

impl std::fmt::Debug for GroupContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OSCORE context")
    }
}

impl std::fmt::Display for GroupContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OSCORE context")
    }
}

impl GroupContext {
    /// Seals one group request. Encryption uses the group Sender Key.
    /// The option value has the Group Flag set. The payload is the
    /// ciphertext followed by the encrypted countersignature.
    pub(crate) fn seal_request(
        &mut self,
        code: u8,
        options: &WireOptions,
        payload: &[u8],
    ) -> Result<Sealed, TransportError> {
        let plaintext = class_e_plaintext(code, options, payload)?;
        let piv = self.take_piv()?;
        let nonce = nonce_block(&self.common_iv, &self.sender_id, &piv)?;
        let header = OscoreOption {
            piv: Some(piv.clone()),
            kid: Some(self.sender_id.clone()),
            kid_context: Some(self.gid.clone()),
        };
        let option_bytes = header.encode_group();
        let (external, aad) = group_mode_external(
            &self.sender_id,
            &piv,
            &self.gid,
            &option_bytes,
            &self.own_cred,
        );
        let ciphertext = aead_seal(&self.sender_key, &nonce, &aad, &plaintext)?;
        let wire = attach_signature(
            ciphertext,
            &self.own_seed,
            &self.signature_key,
            &piv,
            &self.sender_id,
            &self.gid,
            true,
            &external,
        )?;
        Ok(Sealed { header, ciphertext: wire })
    }

    /// Opens one group request. The signature is checked before AEAD.
    /// The window moves only after both succeed.
    pub(crate) fn open_request(
        &mut self,
        option: &OscoreOption,
        payload: &[u8],
    ) -> Result<OpenedRequest, TransportError> {
        let Some(kid) = &option.kid else {
            return Err(TransportError::new("OSCORE request has no kid"));
        };
        if kid.as_slice() != self.recipient_id.as_slice() {
            return Err(TransportError::new("OSCORE kid does not match"));
        }
        if option.kid_context.as_deref() != Some(self.gid.as_slice()) {
            return Err(TransportError::new("OSCORE ID Context does not match"));
        }
        let Some(piv) = &option.piv else {
            return Err(TransportError::new("OSCORE request has no partial IV"));
        };
        let seq = piv_u64(piv)?;
        if !self.replay.check(seq) {
            return Err(TransportError::new("OSCORE replay"));
        }
        let (ciphertext, enc_sig) = split_enc_signature(payload)?;
        let option_bytes = option.encode_group();
        let (external, aad) =
            group_mode_external(kid, piv, &self.gid, &option_bytes, &self.peer_cred);
        verify_group_signature(
            &self.peer_public,
            &self.signature_key,
            piv,
            kid,
            &self.gid,
            true,
            &external,
            ciphertext,
            &enc_sig,
        )?;
        let nonce = nonce_block(&self.common_iv, kid, piv)?;
        let plaintext = aead_open(&self.recipient_key, &nonce, &aad, ciphertext)?;
        self.replay.commit(seq);
        Ok(OpenedRequest {
            plaintext,
            request: OscoreRequest {
                kid: kid.clone(),
                piv: piv.clone(),
            },
        })
    }

    /// Seals one response on the request nonce. The option has the Group Flag
    /// and this server's Sender ID. It has no new Partial IV and no kid context.
    pub(crate) fn seal_response(
        &self,
        code: u8,
        options: &WireOptions,
        payload: &[u8],
        request: &OscoreRequest,
    ) -> Result<Sealed, TransportError> {
        let header = OscoreOption {
            piv: None,
            kid: Some(self.sender_id.clone()),
            kid_context: None,
        };
        let option_bytes = header.encode_group();
        let nonce = nonce_block(&self.common_iv, &request.kid, &request.piv)?;
        let (external, aad) = group_mode_external(
            &request.kid,
            &request.piv,
            &self.gid,
            &option_bytes,
            &self.own_cred,
        );
        let plaintext = class_e_plaintext(code, options, payload)?;
        let ciphertext = aead_seal(&self.sender_key, &nonce, &aad, &plaintext)?;
        let wire = attach_signature(
            ciphertext,
            &self.own_seed,
            &self.signature_key,
            &request.piv,
            &request.kid,
            &self.gid,
            false,
            &external,
        )?;
        Ok(Sealed { header, ciphertext: wire })
    }

    /// Opens one response bound to the request kid and Partial IV.
    /// This does not move the request window.
    pub(crate) fn open_response(
        &self,
        option: &OscoreOption,
        payload: &[u8],
        request: &OscoreRequest,
    ) -> Result<Vec<u8>, TransportError> {
        let (ciphertext, enc_sig) = split_enc_signature(payload)?;
        let option_bytes = option.encode_group();
        let (external, aad) = group_mode_external(
            &request.kid,
            &request.piv,
            &self.gid,
            &option_bytes,
            &self.peer_cred,
        );
        verify_group_signature(
            &self.peer_public,
            &self.signature_key,
            &request.piv,
            &request.kid,
            &self.gid,
            false,
            &external,
            ciphertext,
            &enc_sig,
        )?;
        let nonce = nonce_block(&self.common_iv, &request.kid, &request.piv)?;
        aead_open(&self.recipient_key, &nonce, &aad, ciphertext)
    }

    /// Replaces the countersignature and keeps the ciphertext.
    /// The keystream still comes from this context's Signature Encryption Key.
    #[cfg(test)]
    fn replace_signature(
        &self,
        sealed: &Sealed,
        foreign_seed: &[u8; 32],
    ) -> Result<Vec<u8>, TransportError> {
        let Some(piv) = sealed.header.piv.as_deref() else {
            return Err(TransportError::new("OSCORE request has no partial IV"));
        };
        let (ciphertext, _) = split_enc_signature(&sealed.ciphertext)?;
        let option_bytes = sealed.header.encode_group();
        let (external, _) = group_mode_external(
            &self.sender_id,
            piv,
            &self.gid,
            &option_bytes,
            &self.own_cred,
        );
        attach_signature(
            ciphertext.to_vec(),
            foreign_seed,
            &self.signature_key,
            piv,
            &self.sender_id,
            &self.gid,
            true,
            &external,
        )
    }

    fn take_piv(&mut self) -> Result<Vec<u8>, TransportError> {
        let piv = piv_bytes(self.sender_seq)?;
        self.sender_seq = self.sender_seq.saturating_add(1);
        Ok(piv)
    }
}

#[derive(Default)]
struct ReplayWindow {
    edge: Option<u64>,
    seen: u32,
}

impl ReplayWindow {
    fn check(&self, n: u64) -> bool {
        let Some(edge) = self.edge else {
            return true;
        };
        if n > edge {
            return true;
        }
        let behind = edge - n;
        if behind >= WINDOW {
            return false;
        }
        let bit = 1_u32 << u32::try_from(behind).unwrap_or(0);
        self.seen & bit == 0
    }

    fn commit(&mut self, n: u64) {
        let Some(edge) = self.edge else {
            self.edge = Some(n);
            self.seen = 1;
            return;
        };
        if n > edge {
            let shift = n - edge;
            if shift >= WINDOW {
                self.seen = 1;
            } else {
                self.seen = (self.seen << u32::try_from(shift).unwrap_or(0)) | 1;
            }
            self.edge = Some(n);
            return;
        }
        let behind = edge - n;
        self.seen |= 1_u32 << u32::try_from(behind).unwrap_or(0);
    }
}

/// CBOR info array `[id, nil, 10, type, L]`.
pub(crate) fn info_bytes(id: &[u8], label: &[u8], length: u8) -> Vec<u8> {
    info_array(id, None, label, length)
}

/// `None` writes CBOR nil. `Some` writes a byte string. `L` stays the last byte.
fn info_array(id: &[u8], id_context: Option<&[u8]>, label: &[u8], length: u8) -> Vec<u8> {
    let extra = id_context.map(|bytes| bytes.len() + 2).unwrap_or(1);
    let mut out = Vec::with_capacity(8 + id.len() + extra + label.len());
    out.push(0x85);
    out.push(0x40 + u8::try_from(id.len()).unwrap_or(0));
    out.extend_from_slice(id);
    match id_context {
        None => out.push(0xf6),
        Some(bytes) => push_cbor_bstr(&mut out, bytes),
    }
    out.push(0x0a);
    out.push(0x60 + u8::try_from(label.len()).unwrap_or(0));
    out.extend_from_slice(label);
    out.push(length);
    out
}

fn push_cbor_bstr(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = bytes.len();
    if len < 24 {
        out.push(0x40 + u8::try_from(len).unwrap_or(0));
    } else if len <= 0xff {
        out.push(0x58);
        out.push(u8::try_from(len).unwrap_or(0));
    } else if len <= 0xffff {
        out.push(0x59);
        out.extend_from_slice(&u16::try_from(len).unwrap_or(0).to_be_bytes());
    } else {
        out.push(0x5a);
        let wide = u32::try_from(len).unwrap_or(u32::MAX);
        out.extend_from_slice(&wide.to_be_bytes());
    }
    out.extend_from_slice(bytes);
}

fn nonce_block(
    common_iv: &[u8; IV_LEN],
    id: &[u8],
    piv: &[u8],
) -> Result<[u8; IV_LEN], TransportError> {
    if id.len() > ID_MAX || piv.is_empty() || piv.len() > PIV_MAX {
        return Err(TransportError::new("OSCORE partial IV is not accepted"));
    }
    let mut block = [0_u8; IV_LEN];
    block[0] = u8::try_from(id.len()).unwrap_or(0);
    let id_at = 1 + (ID_MAX - id.len());
    block[id_at..8].copy_from_slice(id);
    let piv_at = 8 + (PIV_MAX - piv.len());
    block[piv_at..].copy_from_slice(piv);
    for (byte, iv) in block.iter_mut().zip(*common_iv) {
        *byte ^= iv;
    }
    Ok(block)
}

fn x25519_shared(own_private: &[u8], peer_public: &[u8]) -> Result<[u8; 32], TransportError> {
    if own_private.len() != 32 || peer_public.len() != 32 {
        return Err(TransportError::new("OSCORE public key is not accepted"));
    }
    let mut private = [0_u8; 32];
    let mut public = [0_u8; 32];
    private.copy_from_slice(own_private);
    public.copy_from_slice(peer_public);
    let secret = StaticSecret::from(private).diffie_hellman(&PublicKey::from(public));
    if !secret.was_contributory() {
        return Err(TransportError::new("OSCORE public key is not accepted"));
    }
    Ok(secret.to_bytes())
}

fn pairwise_ikm(first_cred: &[u8], second_cred: &[u8], shared: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(first_cred.len() + second_cred.len() + shared.len());
    out.extend_from_slice(first_cred);
    out.extend_from_slice(second_cred);
    out.extend_from_slice(shared);
    out
}

/// RFC 10021 §3.4 `aad_array`. Group encryption and the signature stay null.
/// The pairwise agreement algorithm is COSE −27. `gm_cred` is empty: this
/// path has no Group Manager credential.
fn group_aad_array(
    kid: &[u8],
    piv: &[u8],
    gid: &[u8],
    oscore_option: &[u8],
    sender_cred: &[u8],
) -> Vec<u8> {
    let mut array = Vec::with_capacity(24 + kid.len() + piv.len() + gid.len() + sender_cred.len());
    array.push(0x89);
    array.push(0x01);
    array.push(0x84);
    array.push(0x0a);
    array.push(0xf6);
    array.push(0xf6);
    array.extend_from_slice(&[0x38, 0x1a]);
    push_cbor_bstr(&mut array, kid);
    push_cbor_bstr(&mut array, piv);
    array.push(0x40);
    push_cbor_bstr(&mut array, gid);
    push_cbor_bstr(&mut array, oscore_option);
    push_cbor_bstr(&mut array, sender_cred);
    array.push(0x40);
    array
}

fn group_aad_bytes(
    kid: &[u8],
    piv: &[u8],
    gid: &[u8],
    oscore_option: &[u8],
    sender_cred: &[u8],
) -> Vec<u8> {
    let array = group_aad_array(kid, piv, gid, oscore_option, sender_cred);
    let mut external = Vec::with_capacity(3 + array.len());
    push_cbor_bstr(&mut external, &array);
    let mut aad = Vec::with_capacity(12 + external.len());
    aad.push(0x83);
    aad.push(0x68);
    aad.extend_from_slice(b"Encrypt0");
    aad.push(0x40);
    aad.extend_from_slice(&external);
    aad
}

/// Group-mode `aad_array`. Algorithms are `[10, 10, −8, null]`.
/// The pairwise array is not this function.
fn group_mode_aad_array(
    kid: &[u8],
    piv: &[u8],
    gid: &[u8],
    oscore_option: &[u8],
    sender_cred: &[u8],
) -> Vec<u8> {
    let mut array = Vec::with_capacity(24 + kid.len() + piv.len() + gid.len() + sender_cred.len());
    array.push(0x89);
    array.push(0x01);
    array.push(0x84);
    array.push(0x0a);
    array.push(0x0a);
    array.push(0x27);
    array.push(0xf6);
    push_cbor_bstr(&mut array, kid);
    push_cbor_bstr(&mut array, piv);
    array.push(0x40);
    push_cbor_bstr(&mut array, gid);
    push_cbor_bstr(&mut array, oscore_option);
    push_cbor_bstr(&mut array, sender_cred);
    array.push(0x40);
    array
}

/// One bstr of the nine-field array, and the `Encrypt0` AAD that wraps it.
fn group_mode_external(
    kid: &[u8],
    piv: &[u8],
    gid: &[u8],
    oscore_option: &[u8],
    sender_cred: &[u8],
) -> (Vec<u8>, Vec<u8>) {
    let array = group_mode_aad_array(kid, piv, gid, oscore_option, sender_cred);
    let mut external = Vec::with_capacity(3 + array.len());
    push_cbor_bstr(&mut external, &array);
    let mut aad = Vec::with_capacity(12 + external.len());
    aad.push(0x83);
    aad.push(0x68);
    aad.extend_from_slice(b"Encrypt0");
    aad.push(0x40);
    aad.extend_from_slice(&external);
    (external, aad)
}

/// `CounterSignature0` with an empty `body_protected`, an empty
/// `sign_protected`, the external AAD bstr, and the ciphertext.
fn countersign_bytes(external: &[u8], ciphertext: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(24 + external.len() + ciphertext.len());
    out.push(0x85);
    out.push(0x71);
    out.extend_from_slice(b"CounterSignature0");
    out.push(0x40);
    out.push(0x40);
    out.extend_from_slice(external);
    push_cbor_bstr(&mut out, ciphertext);
    out
}

/// Keystream info `[id, id_context, bool, 64]`. `L` is `0x18 0x40`, so the
/// last byte is 64. This does not call [`info_array`].
fn keystream_info(id: &[u8], gid: &[u8], request: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + id.len() + gid.len());
    out.push(0x84);
    push_cbor_bstr(&mut out, id);
    push_cbor_bstr(&mut out, gid);
    out.push(if request { 0xf5 } else { 0xf4 });
    out.push(0x18);
    out.push(0x40);
    out
}

fn keystream(
    sek: &[u8],
    piv: &[u8],
    id: &[u8],
    gid: &[u8],
    request: bool,
) -> Result<[u8; SIG_LEN], TransportError> {
    let derived = expand(sek, piv, &keystream_info(id, gid, request))?;
    let mut out = [0_u8; SIG_LEN];
    if derived.len() != out.len() {
        return Err(TransportError::new("OSCORE key derivation failed"));
    }
    out.copy_from_slice(&derived);
    Ok(out)
}

fn accept_ed25519(seed: &[u8; 32], peer: &[u8; 32]) -> Result<(), TransportError> {
    let seed = Seed::from_slice(seed)
        .map_err(|_| TransportError::new("OSCORE public key is not accepted"))?;
    KeyPair::try_from_seed(seed)
        .map_err(|_| TransportError::new("OSCORE public key is not accepted"))?;
    let public = Ed25519Public::from_slice(peer)
        .map_err(|_| TransportError::new("OSCORE public key is not accepted"))?;
    public
        .validate()
        .map_err(|_| TransportError::new("OSCORE public key is not accepted"))
}

fn sign_ed25519(seed: &[u8; 32], message: &[u8]) -> Result<[u8; SIG_LEN], TransportError> {
    let seed = Seed::from_slice(seed)
        .map_err(|_| TransportError::new("OSCORE decryption failed"))?;
    let pair = KeyPair::try_from_seed(seed)
        .map_err(|_| TransportError::new("OSCORE decryption failed"))?;
    let signature = pair.sk.sign(message, None);
    let mut out = [0_u8; SIG_LEN];
    out.copy_from_slice(signature.as_ref());
    Ok(out)
}

fn verify_ed25519(
    public: &[u8; 32],
    message: &[u8],
    signature: &[u8; SIG_LEN],
) -> Result<(), TransportError> {
    let public = Ed25519Public::from_slice(public)
        .map_err(|_| TransportError::new("OSCORE decryption failed"))?;
    let signature = Signature::from_slice(signature)
        .map_err(|_| TransportError::new("OSCORE decryption failed"))?;
    public
        .verify(message, &signature)
        .map_err(|_| TransportError::new("OSCORE decryption failed"))
}

fn split_enc_signature(payload: &[u8]) -> Result<(&[u8], [u8; SIG_LEN]), TransportError> {
    if payload.len() < TAG_LEN + SIG_LEN {
        return Err(TransportError::new("OSCORE decryption failed"));
    }
    let at = payload.len() - SIG_LEN;
    let mut enc = [0_u8; SIG_LEN];
    enc.copy_from_slice(&payload[at..]);
    Ok((&payload[..at], enc))
}

fn attach_signature(
    ciphertext: Vec<u8>,
    seed: &[u8; 32],
    sek: &[u8],
    piv: &[u8],
    id: &[u8],
    gid: &[u8],
    request: bool,
    external: &[u8],
) -> Result<Vec<u8>, TransportError> {
    let signature = sign_ed25519(seed, &countersign_bytes(external, &ciphertext))?;
    let stream = keystream(sek, piv, id, gid, request)?;
    let mut out = ciphertext;
    for (sig, mask) in signature.iter().zip(stream) {
        out.push(sig ^ mask);
    }
    Ok(out)
}

fn verify_group_signature(
    public: &[u8; 32],
    sek: &[u8],
    piv: &[u8],
    id: &[u8],
    gid: &[u8],
    request: bool,
    external: &[u8],
    ciphertext: &[u8],
    enc_sig: &[u8; SIG_LEN],
) -> Result<(), TransportError> {
    let stream = keystream(sek, piv, id, gid, request)?;
    let mut signature = [0_u8; SIG_LEN];
    for (slot, (enc, mask)) in signature.iter_mut().zip(enc_sig.iter().zip(stream)) {
        *slot = enc ^ mask;
    }
    verify_ed25519(public, &countersign_bytes(external, ciphertext), &signature)
}

fn id_context_matches(option: &Option<Vec<u8>>, stored: &Option<Vec<u8>>) -> bool {
    match (option, stored) {
        (None, None) => true,
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

fn expand(secret: &[u8], salt: &[u8], info: &[u8]) -> Result<Vec<u8>, TransportError> {
    let hk = Hkdf::<Sha256>::new(Some(salt), secret);
    let mut out = vec![0_u8; KEY_LEN.max(info_length(info))];
    let length = info_length(info);
    hk.expand(info, &mut out[..length])
        .map_err(|_| TransportError::new("OSCORE key derivation failed"))?;
    out.truncate(length);
    Ok(out)
}

fn info_length(info: &[u8]) -> usize {
    usize::from(*info.last().unwrap_or(&0))
}

fn aad_array(kid: &[u8], piv: &[u8]) -> Vec<u8> {
    let mut array = Vec::with_capacity(8 + kid.len() + piv.len());
    array.push(0x85);
    array.push(0x01);
    array.push(0x81);
    array.push(0x0a);
    push_bstr(&mut array, kid);
    push_bstr(&mut array, piv);
    array.push(0x40);
    array
}

fn aad_bytes(kid: &[u8], piv: &[u8]) -> Vec<u8> {
    let array = aad_array(kid, piv);
    let mut external = Vec::with_capacity(1 + array.len());
    push_bstr(&mut external, &array);
    let mut aad = Vec::with_capacity(12 + external.len());
    aad.push(0x83);
    aad.push(0x68);
    aad.extend_from_slice(b"Encrypt0");
    aad.push(0x40);
    aad.extend_from_slice(&external);
    aad
}

fn push_bstr(out: &mut Vec<u8>, bytes: &[u8]) {
    out.push(0x40 + u8::try_from(bytes.len()).unwrap_or(0));
    out.extend_from_slice(bytes);
}

fn piv_bytes(n: u64) -> Result<Vec<u8>, TransportError> {
    if n > PIV_LIMIT {
        return Err(TransportError::new("OSCORE partial IV is not accepted"));
    }
    if n == 0 {
        return Ok(vec![0]);
    }
    let raw = n.to_be_bytes();
    let start = raw.iter().position(|byte| *byte != 0).unwrap_or(0);
    Ok(raw[start..].to_vec())
}

fn piv_u64(piv: &[u8]) -> Result<u64, TransportError> {
    if piv.is_empty() || piv.len() > PIV_MAX {
        return Err(TransportError::new("OSCORE partial IV is not accepted"));
    }
    let mut n = 0_u64;
    for byte in piv {
        n = (n << 8) | u64::from(*byte);
    }
    Ok(n)
}

fn aead_seal(
    key: &[u8; KEY_LEN],
    nonce: &[u8; IV_LEN],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<Vec<u8>, TransportError> {
    let cipher = AesCcm::new_from_slice(key)
        .map_err(|_| TransportError::new("OSCORE decryption failed"))?;
    let nonce = GenericArray::from_slice(nonce);
    cipher
        .encrypt(nonce, Payload { msg: plaintext, aad })
        .map_err(|_| TransportError::new("OSCORE decryption failed"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coap::{CODE_CHANGED, TYPE_ACK, TYPE_CON, WireOptions, encode_with};

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect()
    }

    fn secret() -> Vec<u8> {
        hex("0102030405060708090a0b0c0d0e0f10")
    }

    fn salt() -> Vec<u8> {
        hex("9e7ca92223786340")
    }

    #[test]
    fn oscore_appendix_c_vectors() {
        let empty = OscoreContext::new(&[], &salt(), &[], &[0x01]).unwrap_err();
        assert_eq!(empty.to_string(), "OSCORE master secret is empty");

        assert_eq!(info_bytes(&[], b"Key", 16), hex("8540f60a634b657910"));
        assert_eq!(info_bytes(&[0x01], b"Key", 16), hex("854101f60a634b657910"));
        assert_eq!(info_bytes(&[], b"IV", 13), hex("8540f60a6249560d"));
        assert_eq!(info_bytes(&[0x00], b"Key", 16), hex("854100f60a634b657910"));

        let mut client = OscoreContext::new(&secret(), &salt(), &[], &[0x01]).unwrap();
        let server = OscoreContext::new(&secret(), &salt(), &[0x01], &[]).unwrap();
        assert_eq!(
            client.sender_key().as_slice(),
            hex("f0910ed7295e6ad4b54fc793154302ff")
        );
        assert_eq!(
            client.recipient_key().as_slice(),
            hex("ffb14e093c94c9cac9471648b4f98710")
        );
        assert_eq!(client.common_iv().as_slice(), hex("4622d4dd6d944168eefb54987c"));
        assert_eq!(
            client.nonce_for(&[], &[0x00]).unwrap().as_slice(),
            hex("4622d4dd6d944168eefb54987c")
        );
        assert_eq!(
            client.nonce_for(&[0x01], &[0x00]).unwrap().as_slice(),
            hex("4722d4dd6d944169eefb54987c")
        );
        assert_eq!(server.sender_key(), client.recipient_key());
        assert_eq!(server.recipient_key(), client.sender_key());
        assert_eq!(server.common_iv(), client.common_iv());
        assert_eq!(
            server.nonce_for(&[0x01], &[0x00]).unwrap().as_slice(),
            hex("4722d4dd6d944169eefb54987c")
        );
        assert_eq!(
            server.nonce_for(&[], &[0x00]).unwrap().as_slice(),
            hex("4622d4dd6d944168eefb54987c")
        );
        let shown = format!("{client:?} {client}");
        assert_eq!(shown, "OSCORE context OSCORE context");
        assert!(!shown.contains("0102030405060708090a0b0c0d0e0f10"));
        assert!(!shown.contains("f0910ed7295e6ad4b54fc793154302ff"));

        let unsalted = OscoreContext::new(&secret(), &[], &[0x00], &[0x01]).unwrap();
        assert_eq!(
            unsalted.sender_key().as_slice(),
            hex("321b26943253c7ffb6003b0b64d74041")
        );
        assert_eq!(
            unsalted.recipient_key().as_slice(),
            hex("e57b5635815177cd679ab4bcec9d7dda")
        );
        assert_eq!(unsalted.common_iv().as_slice(), hex("be35ae297d2dace910c52e99f9"));

        client.set_sender_sequence(20);
        let path = WireOptions {
            uri_path: Some(b"tv1".to_vec()),
            ..WireOptions::default()
        };
        let c4 = client.seal_request(0x01, &path, b"").unwrap();
        assert_eq!(c4.header.encode(), hex("0914"));
        assert_eq!(c4.ciphertext, hex("612f1092f1776f1c1668b3825e"));
        let mut request = hex("44025d1f00003974396c6f63616c686f7374");
        request.push(0x62);
        request.extend_from_slice(&c4.header.encode());
        request.push(0xff);
        request.extend_from_slice(&c4.ciphertext);
        assert_eq!(
            request,
            hex("44025d1f00003974396c6f63616c686f7374620914ff612f1092f1776f1c1668b3825e")
        );
        assert_eq!(request.len(), 35);

        let mut c2 = OscoreContext::new(&secret(), &[], &[0x00], &[0x01]).unwrap();
        c2.set_sender_sequence(20);
        let c5 = c2.seal_request(0x01, &path, b"").unwrap();
        assert_eq!(c5.header.encode(), hex("091400"));
        assert_eq!(c5.ciphertext, hex("4ed339a5a379b0b8bc731fffb0"));
        let mut second = hex("440271c30000b932396c6f63616c686f7374");
        second.push(0x63);
        second.extend_from_slice(&c5.header.encode());
        second.push(0xff);
        second.extend_from_slice(&c5.ciphertext);
        assert_eq!(
            second,
            hex("440271c30000b932396c6f63616c686f737463091400ff4ed339a5a379b0b8bc731fffb0")
        );
        assert_eq!(second.len(), 36);

        let mut server = OscoreContext::new(&secret(), &salt(), &[0x01], &[]).unwrap();
        let binding = OscoreRequest {
            kid: Vec::new(),
            piv: hex("14"),
        };
        let c7 = server
            .seal_response(0x45, &WireOptions::default(), b"Hello World!", &binding, false)
            .unwrap();
        assert!(c7.header.encode().is_empty());
        assert_eq!(c7.ciphertext, hex("dbaad1e9a7e7b2a813d3c31524378303cdafae119106"));
        let response = encode_with(
            TYPE_ACK,
            CODE_CHANGED,
            0x5d1f,
            &hex("00003974"),
            &WireOptions {
                oscore: Some(c7.header),
                ..WireOptions::default()
            },
            &c7.ciphertext,
        )
        .unwrap();
        assert_eq!(
            response,
            hex("64445d1f0000397490ffdbaad1e9a7e7b2a813d3c31524378303cdafae119106")
        );
        assert_eq!(response.len(), 32);

        let truncated = server
            .open_request(
                &OscoreOption::parse(&hex("0914")).unwrap(),
                &hex("612f1092"),
            )
            .unwrap_err()
            .to_string();
        assert!(!truncated.contains("0102030405060708090a0b0c0d0e0f10"));
        assert!(!truncated.contains("f0910ed7295e6ad4b54fc793154302ff"));

        let mut client = OscoreContext::new(&secret(), &salt(), &[], &[0x01]).unwrap();
        let mut server = OscoreContext::new(&secret(), &salt(), &[0x01], &[]).unwrap();
        client.set_sender_sequence(40);
        let first = client
            .seal_request(0x02, &WireOptions::default(), b"{}")
            .unwrap();
        server
            .open_request(&first.header, &first.ciphertext)
            .unwrap();
        client.set_sender_sequence(8);
        let stale = client
            .seal_request(0x02, &WireOptions::default(), b"{}")
            .unwrap();
        assert!(server.open_request(&stale.header, &stale.ciphertext).is_err());
        client.set_sender_sequence(41);
        let fresh = client
            .seal_request(0x02, &WireOptions::default(), b"{}")
            .unwrap();
        let mut damaged = fresh.ciphertext.clone();
        damaged[0] ^= 0xff;
        assert!(server.open_request(&fresh.header, &damaged).is_err());
        server.open_request(&fresh.header, &fresh.ciphertext).unwrap();
        assert!(server.open_request(&fresh.header, &fresh.ciphertext).is_err());
    }

    #[test]
    fn id_context_keys_and_c6_frame() {
        let empty = OscoreContext::with_id_context(&secret(), &salt(), &[], &[0x01], &[])
            .unwrap_err()
            .to_string();
        assert_eq!(empty, "OSCORE ID Context is empty");
        let over = OscoreContext::with_id_context(&secret(), &salt(), &[], &[0x01], &[0; 256])
            .unwrap_err()
            .to_string();
        assert_eq!(over, "OSCORE ID Context is longer than 255 bytes");

        assert_eq!(
            OscoreOption::parse(&[0x10]).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            OscoreOption::parse(&[0x10, 0x00]).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            OscoreOption::parse(&[0x06]).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            OscoreOption::parse(&[0xe0]).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            OscoreOption::parse(&[0x11, 0x14, 0x01, 0xaa, 0xff])
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );

        let ctx = hex("37cbf3210017a2d3");
        assert_eq!(
            info_array(&[], Some(&ctx), b"Key", 16),
            hex("85404837cbf3210017a2d30a634b657910")
        );
        assert_eq!(
            info_array(&[0x01], Some(&ctx), b"Key", 16),
            hex("8541014837cbf3210017a2d30a634b657910")
        );
        assert_eq!(
            info_array(&[], Some(&ctx), b"IV", 13),
            hex("85404837cbf3210017a2d30a6249560d")
        );
        let wide = vec![0xab; 24];
        let wide_info = info_array(&[], Some(&wide), b"Key", 16);
        assert_eq!(&wide_info[2..4], &[0x58, 24]);
        assert_eq!(&wide_info[4..28], wide.as_slice());
        assert!(
            OscoreContext::with_id_context(&secret(), &salt(), &[], &[0x01], &wide).is_ok()
        );

        let mut client =
            OscoreContext::with_id_context(&secret(), &salt(), &[], &[0x01], &ctx).unwrap();
        let mut server =
            OscoreContext::with_id_context(&secret(), &salt(), &[0x01], &[], &ctx).unwrap();
        assert_eq!(
            client.sender_key().as_slice(),
            hex("af2a1300a5e95788b356336eeecd2b92")
        );
        assert_eq!(
            client.recipient_key().as_slice(),
            hex("e39a0c7c77b43f03b4b39ab9a268699f")
        );
        assert_eq!(client.common_iv().as_slice(), hex("2ca58fb85ff1b81c0b7181b85e"));
        assert_eq!(server.sender_key(), client.recipient_key());
        assert_eq!(server.recipient_key(), client.sender_key());
        assert_eq!(server.common_iv(), client.common_iv());
        let shown = format!("{client:?} {client}");
        assert_eq!(shown, "OSCORE context OSCORE context");
        assert!(!shown.contains("37cbf3210017a2d3"));
        assert!(!shown.contains("0102030405060708090a0b0c0d0e0f10"));
        assert!(!shown.contains("af2a1300a5e95788b356336eeecd2b92"));

        let path = WireOptions {
            uri_path: Some(b"tv1".to_vec()),
            ..WireOptions::default()
        };
        client.set_sender_sequence(20);
        let c6 = client.seal_request(0x01, &path, b"").unwrap();
        assert_eq!(c6.header.encode(), hex("19140837cbf3210017a2d3"));
        assert_eq!(c6.ciphertext, hex("72cd7273fd331ac45cffbe55c3"));
        let parsed = OscoreOption::parse(&hex("19140837cbf3210017a2d3")).unwrap();
        assert_eq!(parsed.piv.as_deref(), Some(&[0x14][..]));
        assert_eq!(parsed.kid_context.as_deref(), Some(ctx.as_slice()));
        assert_eq!(parsed.kid.as_deref(), Some(&[][..]));
        assert_eq!(parsed.encode(), c6.header.encode());
        let mut request = hex("44022f8eef9bbf7a396c6f63616c686f7374");
        request.push(0x6b);
        request.extend_from_slice(&c6.header.encode());
        request.push(0xff);
        request.extend_from_slice(&c6.ciphertext);
        assert_eq!(
            request,
            hex("44022f8eef9bbf7a396c6f63616c686f73746b19140837cbf3210017a2d3ff72cd7273fd331ac45cffbe55c3")
        );
        assert_eq!(aad_array(&[], &hex("14")), hex("8501810a40411440"));
        let wrapped = aad_bytes(&[], &hex("14"));
        assert!(!wrapped.windows(ctx.len()).any(|window| window == ctx.as_slice()));

        let opened = server.open_request(&c6.header, &c6.ciphertext).unwrap();
        assert_eq!(opened.plaintext, hex("01b3747631"));

        let mut other =
            OscoreContext::with_id_context(&secret(), &salt(), &[0x01], &[], &hex("0011223344556677"))
                .unwrap();
        assert_eq!(
            other
                .open_request(&c6.header, &[0x00])
                .unwrap_err()
                .to_string(),
            "OSCORE ID Context does not match"
        );

        let mut bare = OscoreContext::new(&secret(), &salt(), &[0x01], &[]).unwrap();
        assert_eq!(
            bare.open_request(&c6.header, &c6.ciphertext)
                .unwrap_err()
                .to_string(),
            "OSCORE ID Context does not match"
        );
        let foreign = OscoreOption {
            piv: Some(hex("14")),
            kid: Some(vec![0x02]),
            kid_context: None,
        };
        assert_eq!(
            bare.open_request(&foreign, &c6.ciphertext)
                .unwrap_err()
                .to_string(),
            "OSCORE kid does not match"
        );
        let mut plain = OscoreContext::new(&secret(), &salt(), &[], &[0x01]).unwrap();
        plain.set_sender_sequence(20);
        let later = plain.seal_request(0x01, &path, b"").unwrap();
        assert_eq!(later.header.encode(), hex("0914"));
        assert_eq!(later.ciphertext, hex("612f1092f1776f1c1668b3825e"));
        let opened_later = bare.open_request(&later.header, &later.ciphertext).unwrap();
        assert_eq!(opened_later.plaintext, hex("01b3747631"));
        assert_eq!(
            bare.open_request(&later.header, &later.ciphertext)
                .unwrap_err()
                .to_string(),
            "OSCORE replay"
        );
    }

    fn fill_key(fill: u8) -> [u8; 32] {
        let mut bytes = [fill; 32];
        bytes[0] ^= 0x5a;
        bytes[31] ^= 0xa5;
        bytes
    }

    fn public_of(private: &[u8; 32]) -> [u8; 32] {
        let secret = StaticSecret::from(*private);
        PublicKey::from(&secret).to_bytes()
    }

    fn inner_packet(plaintext: &[u8], ty: u8, message_id: u16, token: &[u8]) -> crate::coap::Packet {
        crate::coap::decode_plaintext(plaintext, ty, message_id, token, None, None, None).unwrap()
    }

    #[test]
    fn pairwise_unicast_post_returns_code_0_and_the_entry() {
        let secret = b"group-master-secret";
        let salt = b"group-salt";
        let gid = b"gid";
        let cred_a = b"cred-a";
        let cred_b = b"cred-b";
        let entry_a = b"entry-a";
        let entry_b = b"entry-b";
        let key_a = fill_key(0x11);
        let key_b = fill_key(0x22);
        let key_c = fill_key(0x33);
        let public_a = public_of(&key_a);
        let public_b = public_of(&key_b);
        let group_a =
            OscoreContext::with_id_context(secret, salt, &[0x0a], &[0x0b], gid).unwrap();
        let mut group_b =
            OscoreContext::with_id_context(secret, salt, &[0x0b], &[0x0a], gid).unwrap();
        let group_c =
            OscoreContext::with_id_context(secret, salt, &[0x0b], &[0x0a], gid).unwrap();
        assert_eq!(group_c.sender_key(), group_b.sender_key());
        assert_eq!(group_c.recipient_key(), group_b.recipient_key());

        let bare = OscoreContext::new(secret, salt, &[0x0a], &[0x0b]).unwrap();
        assert_eq!(
            bare.pairwise(&key_a, &public_b, cred_a, cred_b)
                .unwrap_err()
                .to_string(),
            "OSCORE ID Context is empty"
        );
        assert_eq!(
            group_a
                .pairwise(&key_a[..31], &public_b, cred_a, cred_b)
                .unwrap_err()
                .to_string(),
            "OSCORE public key is not accepted"
        );
        assert_eq!(
            group_a
                .pairwise(&key_a, &[0_u8; 32], cred_a, cred_b)
                .unwrap_err()
                .to_string(),
            "OSCORE public key is not accepted"
        );

        let mut member_a = group_a
            .pairwise(&key_a, &public_b, cred_a, cred_b)
            .unwrap();
        let mut member_b = group_b
            .pairwise(&key_b, &public_a, cred_b, cred_a)
            .unwrap();
        let mut member_c = group_c
            .pairwise(&key_c, &public_a, cred_b, cred_a)
            .unwrap();
        assert_eq!(
            format!("{member_a:?} {member_a}"),
            "OSCORE context OSCORE context"
        );

        let options = WireOptions::default();
        let sealed = member_a
            .seal_request(crate::coap::CODE_POST, &options, entry_a)
            .unwrap();
        let encoded = sealed.header.encode();
        assert_eq!(encoded[0] & 0b1110_0000, 0);
        let mut reserved = encoded.clone();
        reserved[0] |= 0x40;
        assert_eq!(
            OscoreOption::parse(&reserved).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        reserved[0] = encoded[0] | 0x80;
        assert_eq!(
            OscoreOption::parse(&reserved).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        let mut flagged = encoded.clone();
        flagged[0] |= 0x20;
        assert_eq!(
            OscoreOption::parse(&flagged).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        let piv = sealed.header.piv.clone().unwrap();
        assert_eq!(
            group_aad_array(&[0x0a], &piv, gid, &encoded, cred_a),
            hex("8901840af6f6381a410a41004043676964471900036769640a46637265642d6140")
        );

        let opened = member_b
            .open_request(&sealed.header, &sealed.ciphertext)
            .unwrap();
        let request = inner_packet(&opened.plaintext, TYPE_CON, 1, &[0x01]);
        assert_eq!(request.code, crate::coap::CODE_POST);
        assert_eq!(request.payload, entry_a);
        assert_eq!(
            member_b
                .open_request(&sealed.header, &sealed.ciphertext)
                .unwrap_err()
                .to_string(),
            "OSCORE replay"
        );

        let response = member_b
            .seal_response(crate::coap::CODE_EMPTY, &options, entry_a, &opened.request)
            .unwrap();
        assert!(response.header.encode().is_empty());
        let reply = member_a
            .open_response(&response.header, &response.ciphertext, &opened.request)
            .unwrap();
        let reply_packet = inner_packet(&reply, TYPE_ACK, 1, &[0x01]);
        assert_eq!(reply_packet.code, 0);
        assert_eq!(reply_packet.payload, entry_a);
        assert_ne!(reply_packet.code, 0x81);
        assert_ne!(reply_packet.code, 0x82);

        let later = member_a
            .seal_request(crate::coap::CODE_POST, &options, b"entry-a-next")
            .unwrap();
        let later_opened = member_b
            .open_request(&later.header, &later.ciphertext)
            .unwrap();
        let later_packet = inner_packet(&later_opened.plaintext, TYPE_CON, 2, &[0x02]);
        assert_eq!(later_packet.payload, b"entry-a-next");

        let sealed_b = member_b
            .seal_request(crate::coap::CODE_POST, &options, entry_b)
            .unwrap();
        assert_eq!(sealed_b.header.encode()[0] & 0b0010_0000, 0);
        let opened_b = member_a
            .open_request(&sealed_b.header, &sealed_b.ciphertext)
            .unwrap();
        let request_b = inner_packet(&opened_b.plaintext, TYPE_CON, 3, &[0x03]);
        assert_eq!(request_b.payload, entry_b);
        let response_b = member_a
            .seal_response(
                crate::coap::CODE_EMPTY,
                &options,
                entry_b,
                &opened_b.request,
            )
            .unwrap();
        let reply_b = member_b
            .open_response(
                &response_b.header,
                &response_b.ciphertext,
                &opened_b.request,
            )
            .unwrap();
        let reply_b_packet = inner_packet(&reply_b, TYPE_ACK, 3, &[0x03]);
        assert_eq!(reply_b_packet.code, 0);
        assert_eq!(reply_b_packet.payload, entry_b);

        assert_eq!(
            member_c
                .open_request(&sealed.header, &sealed.ciphertext)
                .unwrap_err()
                .to_string(),
            "OSCORE decryption failed"
        );
        assert!(
            group_b
                .open_request(&sealed.header, &sealed.ciphertext)
                .is_err()
        );
    }

    fn ed25519_public(seed_bytes: &[u8; 32]) -> [u8; 32] {
        let seed = Seed::from_slice(seed_bytes).unwrap();
        let pair = KeyPair::try_from_seed(seed).unwrap();
        let mut out = [0_u8; 32];
        out.copy_from_slice(&pair.pk[..]);
        out
    }

    #[test]
    fn group_post_returns_code_0_from_two_servers() {
        let secret = b"group-master-secret";
        let salt = b"group-salt";
        let gid = b"gid";
        let cred_c = b"cred-c";
        let cred_a = b"cred-a";
        let cred_b = b"cred-b";
        let seed_c = fill_key(0x11);
        let seed_a = fill_key(0x22);
        let seed_b = fill_key(0x33);
        let seed_foreign = fill_key(0x44);
        let public_c = ed25519_public(&seed_c);
        let public_a = ed25519_public(&seed_a);
        let public_b = ed25519_public(&seed_b);

        let bare = OscoreContext::new(secret, salt, &[0x0a], &[0x0b]).unwrap();
        assert_eq!(
            bare.group(secret, salt, &seed_c, &public_a, cred_c, cred_a)
                .unwrap_err()
                .to_string(),
            "OSCORE ID Context is empty"
        );
        let toward_a =
            OscoreContext::with_id_context(secret, salt, &[0x0a], &[0x0b], gid).unwrap();
        assert_eq!(
            toward_a
                .group(secret, salt, &seed_c[..31], &public_a, cred_c, cred_a)
                .unwrap_err()
                .to_string(),
            "OSCORE public key is not accepted"
        );
        assert_eq!(
            toward_a
                .group(secret, salt, &seed_c, &[0_u8; 32], cred_c, cred_a)
                .unwrap_err()
                .to_string(),
            "OSCORE public key is not accepted"
        );
        assert_eq!(
            toward_a
                .group(b"", salt, &seed_c, &public_a, cred_c, cred_a)
                .unwrap_err()
                .to_string(),
            "OSCORE master secret is empty"
        );

        let mut client_a = toward_a
            .group(secret, salt, &seed_c, &public_a, cred_c, cred_a)
            .unwrap();
        let toward_b =
            OscoreContext::with_id_context(secret, salt, &[0x0a], &[0x0c], gid).unwrap();
        let client_b = toward_b
            .group(secret, salt, &seed_c, &public_b, cred_c, cred_b)
            .unwrap();
        let mut server_a = OscoreContext::with_id_context(secret, salt, &[0x0b], &[0x0a], gid)
            .unwrap()
            .group(secret, salt, &seed_a, &public_c, cred_a, cred_c)
            .unwrap();
        let mut server_b = OscoreContext::with_id_context(secret, salt, &[0x0c], &[0x0a], gid)
            .unwrap()
            .group(secret, salt, &seed_b, &public_c, cred_b, cred_c)
            .unwrap();
        let shown = format!("{client_a:?} {client_a}");
        assert_eq!(shown, "OSCORE context OSCORE context");
        let seed_hex = seed_c.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        assert!(!shown.contains(&seed_hex));
        assert_eq!(
            info_array(&[], Some(gid), b"SEKey", 16),
            hex("8540436769640a6553454b657910")
        );
        let request_info = keystream_info(&[0x0a], gid, true);
        assert!(request_info.ends_with(&[0x18, 0x40]));
        assert!(request_info.contains(&0xf5));
        let response_info = keystream_info(&[0x0a], gid, false);
        assert!(response_info.ends_with(&[0x18, 0x40]));
        assert!(response_info.contains(&0xf4));
        assert!(!response_info.contains(&0xf5));

        let options = WireOptions::default();
        let sealed = client_a
            .seal_request(crate::coap::CODE_POST, &options, b"group-post")
            .unwrap();
        let wire = sealed.header.encode_group();
        assert_eq!(wire[0], 0x39);
        assert_eq!(
            OscoreOption::parse(&wire).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            OscoreOption::parse_group(&sealed.header.encode())
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );
        let mut reserved_group = wire.clone();
        reserved_group[0] |= 0x80;
        assert_eq!(
            OscoreOption::parse_group(&reserved_group)
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );
        reserved_group[0] = wire[0] | 0x40;
        assert_eq!(
            OscoreOption::parse_group(&reserved_group)
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );
        let parsed = OscoreOption::parse_group(&wire).unwrap();
        assert_eq!(parsed.encode()[0] & 0x20, 0);
        assert_eq!(parsed.encode_group(), wire);
        assert_eq!(parsed.piv.as_deref(), Some(&[0x00][..]));
        assert_eq!(parsed.kid.as_deref(), Some(&[0x0a][..]));
        assert_eq!(parsed.kid_context.as_deref(), Some(gid.as_slice()));
        let aad = group_mode_aad_array(&[0x0a], parsed.piv.as_ref().unwrap(), gid, &wire, cred_c);
        assert!(aad.starts_with(&hex("8901840a0a27f6")));

        let opened_a = server_a
            .open_request(&parsed, &sealed.ciphertext)
            .unwrap();
        let packet_a = inner_packet(&opened_a.plaintext, TYPE_CON, 1, &[0x01]);
        assert_eq!(packet_a.code, crate::coap::CODE_POST);
        assert_eq!(packet_a.payload, b"group-post");
        let opened_b = server_b
            .open_request(&parsed, &sealed.ciphertext)
            .unwrap();
        let packet_b = inner_packet(&opened_b.plaintext, TYPE_CON, 1, &[0x02]);
        assert_eq!(packet_b.code, crate::coap::CODE_POST);
        assert_eq!(packet_b.payload, b"group-post");

        let response_a = server_a
            .seal_response(
                crate::coap::CODE_EMPTY,
                &options,
                b"from-a",
                &opened_a.request,
            )
            .unwrap();
        let wire_a = response_a.header.encode_group();
        assert_eq!(wire_a[0], 0x28);
        assert!(response_a.header.piv.is_none());
        assert!(response_a.header.kid_context.is_none());
        assert_eq!(response_a.header.kid.as_deref(), Some(&[0x0b][..]));
        assert_eq!(
            OscoreOption::parse(&wire_a).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        let parsed_a = OscoreOption::parse_group(&wire_a).unwrap();
        assert!(parsed_a.piv.is_none());
        assert!(parsed_a.kid_context.is_none());
        assert_eq!(parsed_a.kid.as_deref(), Some(&[0x0b][..]));
        assert_eq!(parsed_a.encode()[0] & 0x20, 0);
        let reply_a = client_a
            .open_response(&parsed_a, &response_a.ciphertext, &opened_a.request)
            .unwrap();
        let reply_packet_a = inner_packet(&reply_a, TYPE_ACK, 1, &[0x01]);
        assert_eq!(reply_packet_a.code, 0);
        assert_eq!(reply_packet_a.payload, b"from-a");
        assert_eq!(
            client_b
                .open_response(&parsed_a, &response_a.ciphertext, &opened_a.request)
                .unwrap_err()
                .to_string(),
            "OSCORE decryption failed"
        );

        let response_b = server_b
            .seal_response(
                crate::coap::CODE_EMPTY,
                &options,
                b"from-b",
                &opened_b.request,
            )
            .unwrap();
        let wire_b = response_b.header.encode_group();
        assert_eq!(wire_b[0], 0x28);
        assert!(response_b.header.piv.is_none());
        assert!(response_b.header.kid_context.is_none());
        assert_eq!(response_b.header.kid.as_deref(), Some(&[0x0c][..]));
        assert_eq!(
            OscoreOption::parse(&wire_b).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        let parsed_b = OscoreOption::parse_group(&wire_b).unwrap();
        let reply_b = client_b
            .open_response(&parsed_b, &response_b.ciphertext, &opened_b.request)
            .unwrap();
        let reply_packet_b = inner_packet(&reply_b, TYPE_ACK, 1, &[0x02]);
        assert_eq!(reply_packet_b.code, 0);
        assert_eq!(reply_packet_b.payload, b"from-b");

        assert_eq!(
            server_a
                .open_request(&parsed, &sealed.ciphertext)
                .unwrap_err()
                .to_string(),
            "OSCORE replay"
        );

        let later = client_a
            .seal_request(crate::coap::CODE_POST, &options, b"group-next")
            .unwrap();
        let later_wire = later.header.encode_group();
        assert_eq!(
            OscoreOption::parse(&later_wire).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        let later_parsed = OscoreOption::parse_group(&later_wire).unwrap();
        let forged = client_a.replace_signature(&later, &seed_foreign).unwrap();
        assert_ne!(forged, later.ciphertext);
        assert_eq!(
            server_a
                .open_request(&later_parsed, &forged)
                .unwrap_err()
                .to_string(),
            "OSCORE decryption failed"
        );
        let opened_later = server_a
            .open_request(&later_parsed, &later.ciphertext)
            .unwrap();
        let later_packet = inner_packet(&opened_later.plaintext, TYPE_CON, 2, &[0x03]);
        assert_eq!(later_packet.payload, b"group-next");
        assert_eq!(
            server_a
                .open_request(&later_parsed, &later.ciphertext)
                .unwrap_err()
                .to_string(),
            "OSCORE replay"
        );

        let after = client_a
            .seal_request(crate::coap::CODE_POST, &options, b"group-after")
            .unwrap();
        let after_parsed = OscoreOption::parse_group(&after.header.encode_group()).unwrap();
        let opened_after = server_a
            .open_request(&after_parsed, &after.ciphertext)
            .unwrap();
        let after_packet = inner_packet(&opened_after.plaintext, TYPE_CON, 3, &[0x04]);
        assert_eq!(after_packet.code, crate::coap::CODE_POST);
        assert_eq!(after_packet.payload, b"group-after");
    }
}

fn aead_open(
    key: &[u8; KEY_LEN],
    nonce: &[u8; IV_LEN],
    aad: &[u8],
    ciphertext: &[u8],
) -> Result<Vec<u8>, TransportError> {
    if ciphertext.len() < TAG_LEN {
        return Err(TransportError::new("OSCORE decryption failed"));
    }
    let cipher = AesCcm::new_from_slice(key)
        .map_err(|_| TransportError::new("OSCORE decryption failed"))?;
    let nonce = GenericArray::from_slice(nonce);
    cipher
        .decrypt(nonce, Payload { msg: ciphertext, aad })
        .map_err(|_| TransportError::new("OSCORE decryption failed"))
}
