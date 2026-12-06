//! OSCORE for one `serve_coap_oscore` socket. RFC 8613, AES-CCM-16-64-128.
//!
//! The caller supplies the Master Secret, Master Salt, Sender ID, and
//! Recipient ID. ID Context is CBOR nil. The replay window records request
//! Partial IV numbers only, and only after AEAD succeeds.

use aes::Aes128;
use ccm::aead::generic_array::GenericArray;
use ccm::aead::{Aead, KeyInit, Payload};
use ccm::{Ccm, consts::U13, consts::U8};
use hkdf::Hkdf;
use json_rpc_transport::TransportError;
use sha2::Sha256;

use crate::coap::{OscoreOption, OscoreRequest, WireOptions, class_e_plaintext};

const KEY_LEN: usize = 16;
const IV_LEN: usize = 13;
const TAG_LEN: usize = 8;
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
        let sender_key = expand(master_secret, salt, &info_bytes(sender_id, b"Key", KEY_LEN as u8))?;
        let recipient_key = expand(
            master_secret,
            salt,
            &info_bytes(recipient_id, b"Key", KEY_LEN as u8),
        )?;
        let common = expand(master_secret, salt, &info_bytes(&[], b"IV", IV_LEN as u8))?;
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
            sender_seq: 0,
            replay: ReplayWindow::default(),
        })
    }

    /// Nonce for `id` and a Partial IV, XORed with this Common IV.
    pub(crate) fn nonce_for(&self, id: &[u8], piv: &[u8]) -> Result<[u8; IV_LEN], TransportError> {
        if id.len() > ID_MAX || piv.is_empty() || piv.len() > PIV_MAX {
            return Err(TransportError::new("OSCORE partial IV is not accepted"));
        }
        let mut block = [0_u8; IV_LEN];
        block[0] = u8::try_from(id.len()).unwrap_or(0);
        let id_at = 1 + (ID_MAX - id.len());
        block[id_at..8].copy_from_slice(id);
        let piv_at = 8 + (PIV_MAX - piv.len());
        block[piv_at..].copy_from_slice(piv);
        for (byte, iv) in block.iter_mut().zip(self.common_iv) {
            *byte ^= iv;
        }
        Ok(block)
    }

    /// Opens a request. The window moves only after AEAD succeeds.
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
                },
            )
        } else {
            let nonce = self.nonce_for(&request.kid, &request.piv)?;
            (
                nonce,
                OscoreOption {
                    piv: None,
                    kid: None,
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
        let piv = self.take_piv()?;
        let nonce = self.nonce_for(&self.sender_id, &piv)?;
        let aad = aad_bytes(&self.sender_id, &piv);
        let plaintext = class_e_plaintext(code, options, payload)?;
        let ciphertext = aead_seal(&self.sender_key, &nonce, &aad, &plaintext)?;
        Ok(Sealed {
            header: OscoreOption {
                piv: Some(piv),
                kid: Some(self.sender_id.clone()),
            },
            ciphertext,
        })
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
    let mut out = Vec::with_capacity(8 + id.len() + label.len());
    out.push(0x85);
    out.push(0x40 + u8::try_from(id.len()).unwrap_or(0));
    out.extend_from_slice(id);
    out.push(0xf6);
    out.push(0x0a);
    out.push(0x60 + u8::try_from(label.len()).unwrap_or(0));
    out.extend_from_slice(label);
    out.push(length);
    out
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

fn aad_bytes(kid: &[u8], piv: &[u8]) -> Vec<u8> {
    let mut array = Vec::with_capacity(8 + kid.len() + piv.len());
    array.push(0x85);
    array.push(0x01);
    array.push(0x81);
    array.push(0x0a);
    push_bstr(&mut array, kid);
    push_bstr(&mut array, piv);
    array.push(0x40);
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
    use crate::coap::{CODE_CHANGED, TYPE_ACK, WireOptions, encode_with};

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
